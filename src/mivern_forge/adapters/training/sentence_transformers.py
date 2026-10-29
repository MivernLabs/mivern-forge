"""Local Sentence Transformers fine-tuning behind the reusable training interface."""

from __future__ import annotations

import hashlib
import json
import math
import os
import stat
from collections.abc import Iterator, Mapping
from contextlib import nullcontext
from pathlib import Path, PurePosixPath
from typing import Literal
from uuid import uuid4

from pandas import DataFrame
from pydantic import BaseModel, ConfigDict, Field, JsonValue, model_validator

from mivern_forge.adapters.base import (
    CallBinding,
    ModelExport,
    TrainingAdapter,
    current_call_binding,
    current_task_context,
)
from mivern_forge.adapters.training.request import TrainingRequest
from mivern_forge.datasets.contracts import DatasetRequirement, RoleRequirement
from mivern_forge.datasets.table import DatasetInput


class SentenceTransformersTrainConfig(BaseModel):
    """Supported objectives and explicit optimizer settings for resolved training.

    Hard-negative and triplet objectives consume one nonempty text negative per
    example. List-valued negatives require a separate explicit preparation step;
    this adapter never chooses or drops candidates implicitly.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True, allow_inf_nan=False)

    objective: Literal["mnrl", "mnrl_hard_negatives", "triplet"] = "mnrl"
    epochs: float = Field(default=1.0, gt=0)
    batch_size: int = Field(default=16, ge=2)
    max_steps: int = -1
    learning_rate: float = Field(default=5e-5, gt=0)
    warmup_ratio: float = Field(default=0.0, ge=0, le=1)
    seed: int = Field(default=42, ge=0)

    @model_validator(mode="after")
    def _valid_steps(self) -> SentenceTransformersTrainConfig:
        if self.max_steps != -1 and self.max_steps <= 0:
            raise ValueError("max_steps must be -1 or a positive integer")
        return self


def _train_config(recipe: Mapping[str, JsonValue] | BaseModel) -> SentenceTransformersTrainConfig:
    raw = (
        recipe.model_dump(mode="python", warnings="error")
        if isinstance(recipe, BaseModel)
        else dict(recipe)
    )
    return SentenceTransformersTrainConfig.model_validate(raw, strict=True)


def _train_roles(config: SentenceTransformersTrainConfig) -> tuple[str, ...]:
    if config.objective == "mnrl":
        return ("query", "positive")
    return ("query", "positive", "negative")


def _training_rows(
    dataset: DatasetInput, config: SentenceTransformersTrainConfig
) -> Iterator[dict[str, str]]:
    context = current_task_context()
    roles = _train_roles(config)
    for batch in dataset.scan(columns=roles, batch_size=1024):
        context.check_cancelled()
        for raw in batch.to_pylist():
            row: object = raw
            if not isinstance(row, dict):
                raise ValueError("Training requires named dataset fields")
            values: dict[str, str] = {}
            for role in roles:
                value = row.get(role)
                if not isinstance(value, str) or not value.strip():
                    raise ValueError(f"Training role {role!r} requires nonempty text")
                values["anchor" if role == "query" else role] = value
            yield values


MAX_MODEL_FILES = 64
MAX_MODEL_BYTES = 256 * 1024 * 1024
MAX_METADATA_BYTES = 1024 * 1024
_NATIVE_MODULES = {
    "sentence_transformers.models.Transformer": "Transformer",
    "sentence_transformers.models.Transformer.Transformer": "Transformer",
    "sentence_transformers.base.modules.transformer.Transformer": "Transformer",
    "sentence_transformers.models.Pooling": "Pooling",
    "sentence_transformers.models.Pooling.Pooling": "Pooling",
    "sentence_transformers.sentence_transformer.modules.pooling.Pooling": "Pooling",
    "sentence_transformers.models.Normalize": "Normalize",
    "sentence_transformers.models.Normalize.Normalize": "Normalize",
    "sentence_transformers.sentence_transformer.modules.normalize.Normalize": "Normalize",
}
_LOADER_OVERRIDES = {
    "model_args",
    "model_kwargs",
    "tokenizer_args",
    "processor_kwargs",
    "config_args",
    "config_kwargs",
    "tokenizer_name_or_path",
    "model_name_or_path",
    "processor_name",
    "processor_name_or_path",
    "pretrained_model_name_or_path",
    "base_model_name_or_path",
    "auto_map",
    "gguf_file",
}
_TOKENIZER_FILE_OVERRIDES = {
    "tokenizer_file",
    "vocab_file",
    "merges_file",
    "spm_file",
    "added_tokens_file",
    "special_tokens_map_file",
    "sentencepiece_model_file",
    "chat_template_file",
}


def _pinned_relative_path(value: object, base: PurePosixPath, files: set[str]) -> str:
    if not isinstance(value, str) or "\\" in value:
        raise ValueError("Model references must use relative paths inside the pinned inventory")
    path = PurePosixPath(value)
    if path.is_absolute() or ".." in path.parts:
        raise ValueError("Model references must stay inside the pinned inventory")
    relative = (base / path).as_posix()
    if relative not in files:
        raise ValueError(f"Model reference is absent from the pinned inventory: {relative}")
    return relative


def _validate_modules(value: object, files: set[str]) -> None:
    if not isinstance(value, list):
        raise ValueError("modules.json must contain a list of native module records")
    for module in value:
        if not isinstance(module, dict):
            raise ValueError("modules.json requires native module records")
        module_type = module.get("type")
        if not isinstance(module_type, str) or module_type not in _NATIVE_MODULES:
            raise ValueError("Only native Transformer, Pooling and Normalize modules are supported")
        path_value = module.get("path")
        if not isinstance(path_value, str) or "\\" in path_value:
            raise ValueError("Module paths must stay inside the pinned inventory")
        module_path = PurePosixPath(path_value)
        if module_path.is_absolute() or ".." in module_path.parts:
            raise ValueError("Module paths must stay inside the pinned inventory")
        # Native Normalize has no persisted state and its export directory can be absent.
        if _NATIVE_MODULES[module_type] == "Normalize":
            continue
        prefix = "" if module_path == PurePosixPath(".") else module_path.as_posix() + "/"
        if not any(name.startswith(prefix) for name in files):
            raise ValueError("Module path has no files inside the pinned inventory")


def _validate_loader_metadata(path: PurePosixPath, content: bytes, files: set[str]) -> None:
    try:
        value: object = json.loads(content)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError(f"Invalid local model metadata: {path}") from error
    if path.name == "modules.json":
        _validate_modules(value, files)
        return
    if not isinstance(value, dict):
        raise ValueError(f"Local model metadata must contain an object: {path}")
    # Saved _name_or_path/name_or_path fields are descriptive metadata, whereas
    # these loader controls can redirect reads to unrelated files or cached models.
    if any(value.get(name) not in (None, {}, "") for name in _LOADER_OVERRIDES):
        raise ValueError(f"Local model loader overrides are unsupported: {path}")
    if path.name == "tokenizer_config.json":
        if value.get("init_inputs") not in (None, []):
            raise ValueError("Saved tokenizer positional loader inputs are unsupported")
        file_overrides = _TOKENIZER_FILE_OVERRIDES | {
            name
            for name in value
            if name.endswith(("_file", "_files")) and name != "fast_tokenizer_files"
        }
        if any(value.get(name) is not None for name in file_overrides):
            raise ValueError("Explicit tokenizer file overrides are unsupported")
        fast_files = value.get("fast_tokenizer_files", [])
        if not isinstance(fast_files, list):
            raise ValueError("fast_tokenizer_files must refer to the pinned inventory")
        for filename in fast_files:
            _pinned_relative_path(filename, path.parent, files)
    configuration_files = value.get("configuration_files", [])
    if not isinstance(configuration_files, list):
        raise ValueError("configuration_files must refer to the pinned inventory")
    for filename in configuration_files:
        _pinned_relative_path(filename, path.parent, files)
    if path.name.endswith(".index.json"):
        weights = value.get("weight_map")
        if not isinstance(weights, dict):
            raise ValueError("Checkpoint index requires a pinned weight_map")
        for filename in weights.values():
            _pinned_relative_path(filename, path.parent, files)


def _is_loader_metadata(path: Path) -> bool:
    return path.name in {"modules.json", "config_sentence_transformers.json"} or path.name.endswith(
        ("config.json", ".index.json")
    )


def _model_files(source: Path) -> list[Path]:
    if source.is_symlink() or not source.is_dir():
        raise ValueError(
            "model must name a local ordinary directory; remote model IDs are unsupported"
        )
    files: list[Path] = []
    directories = [source]
    entries_seen = 0
    while directories:
        directory = directories.pop()
        with os.scandir(directory) as entries:
            for entry in entries:
                entries_seen += 1
                if entries_seen > 2 * MAX_MODEL_FILES:
                    raise ValueError("Local model directory has too many entries")
                if entry.is_symlink():
                    raise ValueError("Local model files and directories must not be symlinks")
                if entry.is_dir(follow_symlinks=False):
                    directories.append(Path(entry.path))
                    continue
                if not entry.is_file(follow_symlinks=False):
                    raise ValueError("Local model inventory requires ordinary files")
                files.append(Path(entry.path))
                if len(files) > MAX_MODEL_FILES:
                    raise ValueError(f"Local model exceeds the {MAX_MODEL_FILES}-file limit")
    if not files:
        raise ValueError("Local model directory is empty")
    return sorted(files)


def _model_inventory(source: Path, destination: Path | None = None) -> list[JsonValue]:
    inventory: list[JsonValue] = []
    total = 0
    model_files = _model_files(source)
    files = {path.relative_to(source).as_posix() for path in model_files}
    json_payloads: dict[str, bytes] = {}
    if any(path.name == "adapter_config.json" for path in model_files):
        raise ValueError("PEFT adapter models with external base weights are unsupported")
    for path in model_files:
        relative = path.relative_to(source)
        metadata_content = bytearray() if path.suffix == ".json" else None
        target = destination / relative if destination is not None else None
        if target is not None:
            target.parent.mkdir(parents=True, exist_ok=True)
        checksum = hashlib.sha256()
        size = 0
        descriptor = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
        with os.fdopen(descriptor, "rb") as stream:
            metadata = os.fstat(stream.fileno())
            if not stat.S_ISREG(metadata.st_mode):
                raise ValueError("Local model inventory requires ordinary files")
            if total + metadata.st_size > MAX_MODEL_BYTES:
                raise ValueError(f"Local model exceeds the {MAX_MODEL_BYTES}-byte limit")
            # Staging uses the same bytes that are hashed, so a later source mutation
            # cannot alter the model loaded by the trainer.
            with target.open("xb") if target is not None else nullcontext() as output:
                while chunk := stream.read(1024 * 1024):
                    size += len(chunk)
                    if total + size > MAX_MODEL_BYTES:
                        raise ValueError(f"Local model exceeds the {MAX_MODEL_BYTES}-byte limit")
                    if metadata_content is not None:
                        if size > MAX_METADATA_BYTES:
                            if _is_loader_metadata(path):
                                raise ValueError(
                                    "Local model loader metadata exceeds the 1-MiB limit"
                                )
                            metadata_content = None
                        else:
                            metadata_content.extend(chunk)
                    checksum.update(chunk)
                    if output is not None:
                        output.write(chunk)
        total += size
        if metadata_content is not None:
            json_payloads[relative.as_posix()] = bytes(metadata_content)
        inventory.append(
            {"path": relative.as_posix(), "size": size, "sha256": checksum.hexdigest()}
        )
    selected = [
        path.relative_to(source).as_posix() for path in model_files if _is_loader_metadata(path)
    ]
    validated: set[str] = set()
    while selected:
        name = selected.pop()
        if name in validated:
            continue
        validated.add(name)
        if name not in json_payloads:
            raise ValueError("Selected model configuration exceeds the 1-MiB metadata limit")
        payload = json_payloads[name]
        _validate_loader_metadata(PurePosixPath(name), payload, files)
        parsed = json.loads(payload)
        if isinstance(parsed, dict):
            for reference in parsed.get("configuration_files", []):
                selected.append(_pinned_relative_path(reference, PurePosixPath(name).parent, files))
    return inventory


def _training_arguments(arguments: Mapping[str, JsonValue]) -> dict[str, JsonValue]:
    allowed = {"query_column", "document_column", "epochs", "batch_size", "max_steps"}
    if set(arguments) - allowed:
        raise ValueError("Unsupported fine_tune argument")
    values: dict[str, JsonValue] = {
        "query_column": "query",
        "document_column": "document",
        "epochs": 1.0,
        "batch_size": 16,
        "max_steps": -1,
        **arguments,
    }
    for name in ("query_column", "document_column"):
        if not isinstance(values[name], str) or not values[name]:
            raise ValueError(f"{name} must be a nonempty column name")
    epochs = values["epochs"]
    if (
        isinstance(epochs, bool)
        or not isinstance(epochs, (int, float))
        or not math.isfinite(epochs)
        or epochs <= 0
    ):
        raise ValueError("epochs must be finite and positive")
    batch_size = values["batch_size"]
    if type(batch_size) is not int or batch_size < 2:
        raise ValueError("batch_size must be an integer of at least 2 for contrastive training")
    max_steps = values["max_steps"]
    if type(max_steps) is not int or (max_steps != -1 and max_steps <= 0):
        raise ValueError("max_steps must be -1 or a positive integer")
    return values


class SentenceTransformersAdapter(TrainingAdapter):
    """Fine-tune a bounded local model and export safe inference files.

    Initial model acquisition is deliberately explicit: pass an existing local
    Sentence Transformers model directory. Binding and execution never download
    models, resume checkpoints, or submit remote compute.
    """

    packages = (
        "pandas",
        "sentence-transformers",
        "datasets",
        "transformers",
        "torch",
        "accelerate",
    )

    def __init__(self, model: str, revision: str | None = None, device: str = "cpu") -> None:
        if not isinstance(model, str) or not model.strip():
            raise ValueError("model must be a nonempty local directory path")
        if revision is not None:
            raise ValueError(
                "revision is unsupported for local models; remote model IDs are unsupported"
            )
        if not isinstance(device, str) or not device.strip():
            raise ValueError("device must be a nonempty device name")
        self.model = model
        self.revision = revision
        self.device = device

    @property
    def model_capability(self) -> str:
        return "mivern.sentence_embeddings/v1"

    def configuration(self) -> dict[str, JsonValue]:
        return {"revision": self.revision, "device": self.device}

    def bind(self, method: str, arguments: Mapping[str, JsonValue], base_dir: Path) -> CallBinding:
        if method == "train":
            if set(arguments) - {"recipe"}:
                raise ValueError("Unsupported train argument")
            recipe = arguments.get("recipe", {})
            if not isinstance(recipe, dict):
                raise ValueError("Training recipe must be an object")
            values: dict[str, JsonValue] = {"recipe": _train_config(recipe).model_dump(mode="json")}
        elif method == "fine_tune":
            values = _training_arguments(arguments)
        else:
            raise ValueError(f"Unsupported SentenceTransformersAdapter operation: {method}")
        model = Path(self.model)
        if not model.is_absolute():
            model = base_dir / model
        model = model.absolute()
        return CallBinding(
            values,
            {"model": _model_inventory(model), "training": values},
            {"model": str(model)},
        )

    def requirements(
        self, method: str, arguments: Mapping[str, JsonValue]
    ) -> dict[str, DatasetRequirement]:
        """Derive semantic roles from the selected objective, independent of physical columns."""
        if method != "train":
            return {}
        recipe = arguments.get("recipe", {})
        if not isinstance(recipe, dict):
            raise ValueError("Training recipe must be an object")
        config = _train_config(recipe)
        return {
            "dataset": DatasetRequirement(
                roles={role: RoleRequirement(kind="text") for role in _train_roles(config)}
            )
        }

    def train(self, request: TrainingRequest) -> ModelExport:
        """Train resolved semantic roles without modifying the source dataset.

        Data is validated and streamed into task-private Arrow shards before model
        loading. Cancellation is cooperative at scan batches and around training;
        an active native optimization call is not forcibly interrupted.
        """
        if not isinstance(request, TrainingRequest) or not isinstance(
            request.dataset, DatasetInput
        ):
            raise ValueError("train requires a TrainingRequest with a resolved DatasetInput")
        dataset = request.dataset
        config = _train_config(request.recipe)
        context = current_task_context()
        binding = current_call_binding()
        context.check_cancelled()
        rows = sum(1 for _ in _training_rows(dataset, config))
        minimum = 1 if config.objective == "triplet" else 2
        if rows < minimum:
            raise ValueError(
                f"Training objective {config.objective!r} requires at least {minimum} rows"
            )
        placement = binding.placement.get("model")
        if not isinstance(placement, str):
            raise ValueError("Training model placement is missing")
        model_input = context.workdir / "model-input"
        model_input.mkdir(parents=True, exist_ok=False)
        values: dict[str, JsonValue] = {"recipe": config.model_dump(mode="json")}
        semantic: dict[str, JsonValue] = {
            "model": _model_inventory(Path(placement), model_input),
            "training": values,
        }
        if semantic != context.semantic_parameters.get("binding"):
            raise ValueError("Training model or recipe differ from their bound pins")
        context.check_cancelled()
        try:
            from datasets import Dataset
            from sentence_transformers import (
                SentenceTransformer,
                SentenceTransformerTrainer,
                SentenceTransformerTrainingArguments,
                losses,
            )
        except ModuleNotFoundError as error:
            raise ImportError(
                "SentenceTransformersAdapter requires the optional training dependencies "
                "(sentence-transformers, datasets, transformers, torch, accelerate)"
            ) from error

        def generate() -> Iterator[dict[str, str]]:
            yield from _training_rows(dataset, config)

        training_data = Dataset.from_generator(
            generate,
            cache_dir=str(context.workdir / "dataset-cache"),
            keep_in_memory=False,
            fingerprint=uuid4().hex,
        )
        if len(training_data) != rows:
            raise ValueError("Training dataset row count changed while staging examples")
        context.check_cancelled()
        context.log(f"Training {rows} local examples with {config.objective} on {self.device}")
        model = SentenceTransformer(
            str(model_input), device=self.device, local_files_only=True, trust_remote_code=False
        )
        training_arguments = SentenceTransformerTrainingArguments(
            output_dir=str(context.workdir / "trainer"),
            num_train_epochs=config.epochs,
            per_device_train_batch_size=config.batch_size,
            max_steps=config.max_steps,
            learning_rate=config.learning_rate,
            warmup_ratio=config.warmup_ratio,
            seed=config.seed,
            save_strategy="no",
            report_to=[],
            push_to_hub=False,
            use_cpu=self.device == "cpu",
        )
        loss = (
            losses.TripletLoss(model)
            if config.objective == "triplet"
            else losses.MultipleNegativesRankingLoss(model)
        )
        trainer = SentenceTransformerTrainer(
            model=model, args=training_arguments, train_dataset=training_data, loss=loss
        )
        trainer.train(resume_from_checkpoint=False)
        context.check_cancelled()
        export = context.workdir / "model-export"
        model.save_pretrained(str(export), safe_serialization=True)
        return ModelExport(export)

    def fine_tune(
        self,
        dataset: DataFrame,
        query_column: str = "query",
        document_column: str = "document",
        epochs: float = 1,
        batch_size: int = 16,
        max_steps: int = -1,
    ) -> ModelExport:
        """Train query/document positives with MultipleNegativesRankingLoss."""
        values = _training_arguments(
            {
                "query_column": query_column,
                "document_column": document_column,
                "epochs": epochs,
                "batch_size": batch_size,
                "max_steps": max_steps,
            }
        )
        context = current_task_context()
        binding = current_call_binding()
        context.check_cancelled()
        if not isinstance(dataset, DataFrame) or len(dataset) < 2:
            raise ValueError(
                "fine_tune requires a DataFrame containing at least two positive pairs"
            )
        if query_column == document_column:
            raise ValueError("query_column and document_column must differ")
        pairs: dict[str, list[str]] = {}
        for column in (query_column, document_column):
            if list(dataset.columns).count(column) != 1:
                raise ValueError(f"Training requires exactly one {column!r} column")
            texts = dataset[column].tolist()
            if any(not isinstance(text, str) or not text.strip() for text in texts):
                raise ValueError(f"Training column {column!r} requires nonempty strings")
            pairs[column] = texts
        placement = binding.placement.get("model")
        if not isinstance(placement, str):
            raise ValueError("Training model placement is missing")
        model_input = context.workdir / "model-input"
        model_input.mkdir(parents=True, exist_ok=False)
        semantic: dict[str, JsonValue] = {
            "model": _model_inventory(Path(placement), model_input),
            "training": values,
        }
        if semantic != context.semantic_parameters.get("binding"):
            raise ValueError("Training model or arguments differ from their bound pins")
        context.check_cancelled()
        try:
            from datasets import Dataset
            from sentence_transformers import (
                SentenceTransformer,
                SentenceTransformerTrainer,
                SentenceTransformerTrainingArguments,
                losses,
            )
        except ModuleNotFoundError as error:
            raise ImportError(
                "SentenceTransformersAdapter requires the optional training dependencies "
                "(sentence-transformers, datasets, transformers, torch, accelerate)"
            ) from error
        context.log(f"Fine-tuning {len(dataset)} local positive pairs on {self.device}")
        model = SentenceTransformer(
            str(model_input), device=self.device, local_files_only=True, trust_remote_code=False
        )
        training_data = Dataset.from_dict(
            {"anchor": pairs[query_column], "positive": pairs[document_column]}
        )
        training_arguments = SentenceTransformerTrainingArguments(
            output_dir=str(context.workdir / "trainer"),
            num_train_epochs=epochs,
            per_device_train_batch_size=batch_size,
            max_steps=max_steps,
            save_strategy="no",
            report_to=[],
            push_to_hub=False,
            use_cpu=self.device == "cpu",
        )
        trainer = SentenceTransformerTrainer(
            model=model,
            args=training_arguments,
            train_dataset=training_data,
            loss=losses.MultipleNegativesRankingLoss(model),
        )
        trainer.train(resume_from_checkpoint=False)
        context.check_cancelled()
        export = context.workdir / "model-export"
        model.save_pretrained(str(export), safe_serialization=True)
        return ModelExport(export)
