"""Local Sentence Transformers fine-tuning behind the reusable training interface."""

from __future__ import annotations

import hashlib
import json
import math
import os
import stat
from collections.abc import Callable, Iterator, Mapping
from contextlib import nullcontext
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any, Literal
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
from mivern_forge.compute.checkpoints import (
    CHECKPOINT_DIR_ENV,
    RESUME_DIR_ENV,
    complete_checkpoint,
)
from mivern_forge.datasets.contracts import DatasetRequirement, RoleRequirement
from mivern_forge.datasets.table import DatasetInput

if TYPE_CHECKING:
    from transformers import TrainerCallback, TrainerControl, TrainerState, TrainingArguments

    from mivern_forge.compute.records import Compute


class SentenceTransformersTrainConfig(BaseModel):
    """Supported objectives and explicit optimizer settings for resolved training.

    Hard-negative and triplet objectives consume one nonempty text negative per
    example. List-valued negatives require a separate explicit preparation step;
    this adapter never chooses or drops candidates implicitly.

    With ``save_steps``, the trainer saves a checkpoint after each such number of steps and after
    the last step. A later attempt of the same step resumes from the newest good one.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True, allow_inf_nan=False)

    objective: Literal["mnrl", "mnrl_hard_negatives", "triplet"] = "mnrl"
    epochs: float = Field(default=1.0, gt=0)
    batch_size: int = Field(default=16, ge=2)
    max_steps: int = -1
    learning_rate: float = Field(default=5e-5, gt=0)
    warmup_ratio: float = Field(default=0.0, ge=0, le=1)
    seed: int = Field(default=42, ge=0)
    save_steps: int | None = Field(default=None, gt=0)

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


def _is_loader_metadata(path: PurePosixPath) -> bool:
    return path.name in {"modules.json", "config_sentence_transformers.json"} or path.name.endswith(
        ("config.json", ".index.json")
    )


def _check_loader_metadata(files: set[str], read: Callable[[str], bytes]) -> None:
    """Refuse a model whose metadata can make the loader run code or read other files."""
    if any(PurePosixPath(name).name == "adapter_config.json" for name in files):
        raise ValueError("PEFT adapter models with external base weights are unsupported")
    selected = [name for name in files if _is_loader_metadata(PurePosixPath(name))]
    validated: set[str] = set()
    while selected:
        name = selected.pop()
        if name in validated:
            continue
        validated.add(name)
        path, payload = PurePosixPath(name), read(name)
        if len(payload) > MAX_METADATA_BYTES:
            raise ValueError(f"Model configuration exceeds the 1-MiB metadata limit: {name}")
        _validate_loader_metadata(path, payload, files)
        parsed = json.loads(payload)
        if isinstance(parsed, dict):
            for reference in parsed.get("configuration_files", []):
                selected.append(_pinned_relative_path(reference, path.parent, files))


def _check_input_model(root: Path) -> None:
    """Check the loader metadata of a model input. Forge has compared its files already."""

    def read(name: str) -> bytes:
        with (root / name).open("rb") as stream:
            return stream.read(MAX_METADATA_BYTES + 1)

    files = {path.relative_to(root).as_posix() for path in root.rglob("*") if path.is_file()}
    _check_loader_metadata(files, read)


def _model_files(source: Path, max_files: int) -> list[Path]:
    if source.is_symlink() or not source.is_dir():
        raise ValueError(
            f"model must name a local ordinary directory, and {source} is not one here; remote "
            "model IDs are unsupported. For a model from the Hub, or for a step at a provider, "
            "put the output of an earlier step in the model of the training request"
        )
    files: list[Path] = []
    directories = [source]
    entries_seen = 0
    while directories:
        directory = directories.pop()
        with os.scandir(directory) as entries:
            for entry in entries:
                entries_seen += 1
                if entries_seen > 2 * max_files:
                    raise ValueError(
                        f"Local model exceeds {2 * max_files} entries; raise max_model_files"
                    )
                if entry.is_symlink():
                    raise ValueError("Local model files and directories must not be symlinks")
                if entry.is_dir(follow_symlinks=False):
                    directories.append(Path(entry.path))
                    continue
                if not entry.is_file(follow_symlinks=False):
                    raise ValueError("Local model inventory requires ordinary files")
                files.append(Path(entry.path))
                if len(files) > max_files:
                    raise ValueError(
                        f"Local model exceeds the {max_files}-file limit; raise max_model_files"
                    )
    if not files:
        raise ValueError("Local model directory is empty")
    return sorted(files)


def _model_inventory(
    source: Path, *, max_bytes: int, max_files: int, destination: Path | None = None
) -> list[JsonValue]:
    inventory: list[JsonValue] = []
    total = 0
    json_payloads: dict[str, bytes] = {}
    oversized = f"Local model exceeds the {max_bytes}-byte limit; raise max_model_bytes"
    for path in _model_files(source, max_files):
        relative = path.relative_to(source)
        # One byte over the limit is enough for the check of the metadata to refuse the file.
        metadata_content = bytearray()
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
            if total + metadata.st_size > max_bytes:
                raise ValueError(oversized)
            # Staging uses the same bytes that are hashed, so a later source mutation
            # cannot alter the model loaded by the trainer.
            with target.open("xb") if target is not None else nullcontext() as output:
                while chunk := stream.read(1024 * 1024):
                    size += len(chunk)
                    if total + size > max_bytes:
                        raise ValueError(oversized)
                    if path.suffix == ".json":
                        left = MAX_METADATA_BYTES + 1 - len(metadata_content)
                        metadata_content.extend(chunk[:left])
                    checksum.update(chunk)
                    if output is not None:
                        output.write(chunk)
        total += size
        json_payloads[relative.as_posix()] = bytes(metadata_content)
        inventory.append(
            {"path": relative.as_posix(), "size": size, "sha256": checksum.hexdigest()}
        )
    _check_loader_metadata(set(json_payloads), json_payloads.__getitem__)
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


_NO_CHECKPOINT_DIR = (
    "save_steps needs a compute request on the step, for example compute: {max_duration: 1h}"
)


def _checkpoint_dir() -> Path:
    folder = os.environ.get(CHECKPOINT_DIR_ENV)
    if folder is None:
        raise ValueError(_NO_CHECKPOINT_DIR)
    return Path(folder)


def _is_last(checkpoint: Path) -> bool:
    state = json.loads((checkpoint / "trainer_state.json").read_text(encoding="utf-8"))
    return bool(state["global_step"] >= state["max_steps"])


def _complete_checkpoints(folder: Path, log: Callable[[str], None]) -> TrainerCallback:
    from transformers import TrainerCallback

    class CompleteCheckpoints(TrainerCallback):
        def on_train_begin(
            self,
            args: TrainingArguments,
            state: TrainerState,
            control: TrainerControl,
            **kwargs: object,
        ) -> None:
            log(f"Training starts after step {state.global_step}")

        def on_save(
            self,
            args: TrainingArguments,
            state: TrainerState,
            control: TrainerControl,
            **kwargs: object,
        ) -> None:
            complete_checkpoint(folder / f"checkpoint-{state.global_step}")

    return CompleteCheckpoints()


class SentenceTransformersAdapter(TrainingAdapter):
    """Fine-tune a Sentence Transformers model and export safe inference files.

    The model of ``train`` is the output of an earlier step, such as a pinned fetch from the Hub,
    or ``model``, an existing local directory. ``fine_tune`` always uses the local directory.
    ``max_model_bytes`` and ``max_model_files`` limit that directory. Binding and execution never
    download models or submit remote compute.
    """

    packages = (
        "pandas",
        "sentence-transformers",
        "datasets",
        "transformers",
        "torch",
        "accelerate",
    )

    def __init__(
        self,
        model: str | None = None,
        revision: str | None = None,
        device: str = "cpu",
        max_model_bytes: int = 256 * 1024**2,
        max_model_files: int = 64,
    ) -> None:
        if model is not None and (not isinstance(model, str) or not model.strip()):
            raise ValueError("model must be a nonempty local directory path")
        if revision is not None:
            raise ValueError(
                "revision is unsupported for local models; remote model IDs are unsupported"
            )
        if not isinstance(device, str) or not device.strip():
            raise ValueError("device must be a nonempty device name")
        if type(max_model_bytes) is not int or max_model_bytes < 1:
            raise ValueError("max_model_bytes must be a positive integer")
        if type(max_model_files) is not int or max_model_files < 1:
            raise ValueError("max_model_files must be a positive integer")
        self.model = model
        self.revision = revision
        self.device = device
        self.max_model_bytes = max_model_bytes
        self.max_model_files = max_model_files

    @property
    def model_capability(self) -> str:
        return "mivern.sentence_embeddings/v1"

    def configuration(self) -> dict[str, JsonValue]:
        # The limits only accept or refuse a directory. They change nothing in the training.
        return {"revision": self.revision, "device": self.device}

    def check_request(self, request: TrainingRequest, compute: Compute | None) -> None:
        if (request.model is None) == (self.model is None):
            raise ValueError(
                "SentenceTransformersAdapter needs exactly one model, either in the training "
                "request or as a local directory in the adapter"
            )
        if _train_config(request.recipe).save_steps is not None and compute is None:
            raise ValueError(_NO_CHECKPOINT_DIR)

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
            if self.model is None:
                raise ValueError(
                    "fine_tune needs a local model directory in the adapter. Use train for a "
                    "model from an earlier step"
                )
        else:
            raise ValueError(f"Unsupported SentenceTransformersAdapter operation: {method}")
        if self.model is None:
            # The model is an input of the step, so its digest counts for the result key already.
            return CallBinding(values, {"training": values})
        model = Path(self.model)
        if not model.is_absolute():
            model = base_dir / model
        model = model.absolute()
        return CallBinding(
            values,
            {"model": self._inventory(model), "training": values},
            {"model": str(model)},
        )

    def _inventory(self, model: Path, destination: Path | None = None) -> list[JsonValue]:
        return _model_inventory(
            model,
            max_bytes=self.max_model_bytes,
            max_files=self.max_model_files,
            destination=destination,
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

    def _bound_model(self, model: object, training: dict[str, JsonValue]) -> Path:
        """Return the folder to load, after a check against what the plan has."""
        context = current_task_context()
        semantic: dict[str, JsonValue] = {"training": training}
        if isinstance(model, ModelExport):
            folder = model.path
            _check_input_model(folder)
        else:
            placement = current_call_binding().placement.get("model")
            if not isinstance(placement, str):
                raise ValueError("Training model placement is missing")
            folder = context.workdir / "model-input"
            folder.mkdir(parents=True, exist_ok=False)
            semantic["model"] = self._inventory(Path(placement), folder)
        if semantic != context.semantic_parameters.get("binding"):
            raise ValueError("Training model or settings differ from their bound pins")
        context.check_cancelled()
        return folder

    def _fit(
        self,
        folder: Path,
        dataset: Callable[[Any], Any],
        *,
        description: str,
        triplets: bool = False,
        save_steps: int | None = None,
        **arguments: Any,
    ) -> ModelExport:
        """Train the model in ``folder`` and export it. Import the ML packages only here.

        ``dataset`` gets the Dataset class of the datasets package and returns the rows.
        """
        context = current_task_context()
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
        training_data = dataset(Dataset)
        context.check_cancelled()
        context.log(f"{description} on {self.device}")
        output = context.workdir / "trainer"
        resume: str | None = None
        callbacks: list[TrainerCallback] = []
        if save_steps is None:
            arguments["save_strategy"] = "no"
        else:
            output, resume = _checkpoint_dir(), os.environ.get(RESUME_DIR_ENV)
            arguments["save_strategy"] = "steps"
            arguments["save_steps"] = save_steps
            # The trainer deletes old folders before the callback completes the new one. With two,
            # a complete one is always there. Forge keeps its own copy of each one that it saved.
            arguments["save_total_limit"] = 2
            callbacks.append(_complete_checkpoints(output, context.log))
        # The trainer would take one more step after its last checkpoint.
        finished = False
        if resume is not None and _is_last(Path(resume)):
            folder, finished = Path(resume), True
        model = SentenceTransformer(
            str(folder), device=self.device, local_files_only=True, trust_remote_code=False
        )
        trainer = SentenceTransformerTrainer(
            model=model,
            args=SentenceTransformerTrainingArguments(
                output_dir=str(output),
                report_to=[],
                push_to_hub=False,
                use_cpu=self.device == "cpu",
                **arguments,
            ),
            train_dataset=training_data,
            loss=losses.TripletLoss(model)
            if triplets
            else losses.MultipleNegativesRankingLoss(model),
            callbacks=callbacks,
        )
        if finished:
            context.log("Training was complete at the last checkpoint")
        else:
            # A checkpoint has the optimizer, the learning rate schedule and the random state. The
            # trainer takes the order of the rows from the seed and the epoch.
            trainer.train(resume_from_checkpoint=resume or False)
        context.check_cancelled()
        export = context.workdir / "model-export"
        model.save_pretrained(str(export), safe_serialization=True)
        return ModelExport(export)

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
        if config.save_steps is not None:
            _checkpoint_dir()  # Refuse now, and not after the scan of the rows.
        context = current_task_context()
        context.check_cancelled()
        rows = sum(1 for _ in _training_rows(dataset, config))
        minimum = 1 if config.objective == "triplet" else 2
        if rows < minimum:
            raise ValueError(
                f"Training objective {config.objective!r} requires at least {minimum} rows"
            )
        folder = self._bound_model(request.model, {"recipe": config.model_dump(mode="json")})

        def generate() -> Iterator[dict[str, str]]:
            yield from _training_rows(dataset, config)

        def stage(datasets: Any) -> Any:
            training_data = datasets.from_generator(
                generate,
                cache_dir=str(context.workdir / "dataset-cache"),
                keep_in_memory=False,
                fingerprint=uuid4().hex,
            )
            if len(training_data) != rows:
                raise ValueError("Training dataset row count changed while staging examples")
            return training_data

        return self._fit(
            folder,
            stage,
            description=f"Training {rows} local examples with {config.objective}",
            triplets=config.objective == "triplet",
            save_steps=config.save_steps,
            num_train_epochs=config.epochs,
            per_device_train_batch_size=config.batch_size,
            max_steps=config.max_steps,
            learning_rate=config.learning_rate,
            warmup_ratio=config.warmup_ratio,
            seed=config.seed,
        )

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
        current_task_context().check_cancelled()
        if not isinstance(dataset, DataFrame) or len(dataset) < 2:
            raise ValueError(
                "fine_tune requires a DataFrame containing at least two positive pairs"
            )
        if query_column == document_column:
            raise ValueError("query_column and document_column must differ")
        pairs: dict[str, list[str]] = {}
        for role, column in (("anchor", query_column), ("positive", document_column)):
            if list(dataset.columns).count(column) != 1:
                raise ValueError(f"Training requires exactly one {column!r} column")
            texts = dataset[column].tolist()
            if any(not isinstance(text, str) or not text.strip() for text in texts):
                raise ValueError(f"Training column {column!r} requires nonempty strings")
            pairs[role] = texts
        return self._fit(
            self._bound_model(None, values),
            lambda datasets: datasets.from_dict(pairs),
            description=f"Fine-tuning {len(dataset)} local positive pairs",
            num_train_epochs=epochs,
            per_device_train_batch_size=batch_size,
            max_steps=max_steps,
        )
