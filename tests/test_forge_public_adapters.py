from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from types import ModuleType
from typing import get_type_hints

import pytest
from pandas import DataFrame
from pydantic import JsonValue

from mivern_forge.adapters.base import CallBinding, ModelExport, task_context
from mivern_forge.adapters.datasets import PandasAdapter
from mivern_forge.adapters.training import SentenceTransformersAdapter
from mivern_forge.pipeline.operations import TaskContext


def _context(root: Path, binding: CallBinding) -> TaskContext:
    return TaskContext(
        workdir=root,
        inputs={},
        input_refs={},
        input_manifests={},
        semantic_parameters={"binding": binding.semantic},
        log=lambda message: None,
        check_cancelled=lambda: None,
    )


def _local_model(root: Path) -> Path:
    model = root / "source-model"
    model.mkdir(parents=True)
    (model / "modules.json").write_text("[]")
    (model / "model.safetensors").write_bytes(b"authored-model-fixture")
    return model


def test_dataset_reader_uses_actual_pandas_rows_and_resolves_type_hints(tmp_path: Path) -> None:
    (tmp_path / "rows.csv").write_text("query,document\nfind sort,sorted(xs)\n")
    adapter = PandasAdapter()
    binding = adapter.bind("read_csv", {"path": "rows.csv"}, tmp_path)
    with task_context(_context(tmp_path / "work", binding), binding):
        rows = adapter.read_csv(str(binding.arguments["path"]))
    assert rows.to_dict(orient="records") == [{"query": "find sort", "document": "sorted(xs)"}]
    assert adapter.concat(rows, rows).to_dict(orient="list") == {
        "query": ["find sort", "find sort"],
        "document": ["sorted(xs)", "sorted(xs)"],
    }
    assert list(adapter.concat(rows, rows).index) == [0, 1]
    assert adapter.dataset_type is DataFrame
    assert get_type_hints(adapter.read_csv)["return"] is DataFrame
    assert get_type_hints(adapter.concat)["return"] is DataFrame
    assert adapter.cache == "reuse"
    assert adapter.replay_safe


def test_dataset_pin_ignores_placement_and_rejects_same_length_mutation(tmp_path: Path) -> None:
    first = tmp_path / "first.csv"
    first.write_text("value\nold\n")
    second = tmp_path / "second.csv"
    shutil.copyfile(first, second)
    adapter = PandasAdapter()
    bound = adapter.bind("read_csv", {"path": "first.csv"}, tmp_path)
    moved = adapter.bind("read_csv", {"path": "second.csv"}, tmp_path)
    assert bound.semantic == moved.semantic
    first.write_text("value\nnew\n")
    with task_context(_context(tmp_path / "work", bound), bound):
        with pytest.raises(ValueError, match="bound source pin"):
            adapter.read_csv(str(first))


@pytest.mark.parametrize("limit", [0, -1, True, 64 * 1024 * 1024 + 1])
def test_dataset_rejects_invalid_bounds(limit: int) -> None:
    with pytest.raises(ValueError, match="max_source_bytes"):
        PandasAdapter(max_source_bytes=limit)


def test_dataset_rejects_oversized_and_symlink_sources(tmp_path: Path) -> None:
    source = tmp_path / "rows.csv"
    source.write_bytes(b"12345")
    with pytest.raises(ValueError, match="limit"):
        PandasAdapter(max_source_bytes=4).bind("read_csv", {"path": str(source)}, tmp_path)
    link = tmp_path / "link.csv"
    link.symlink_to(source)
    with pytest.raises(OSError):
        PandasAdapter().bind("read_csv", {"path": str(link)}, tmp_path)


def test_parquet_reader_uses_pinned_bytes(tmp_path: Path) -> None:
    pytest.importorskip("pyarrow")
    source = tmp_path / "rows.parquet"
    DataFrame({"value": [1, 2]}).to_parquet(source)
    adapter = PandasAdapter()
    binding = adapter.bind("read_parquet", {"path": source.name}, tmp_path)
    with task_context(_context(tmp_path / "work", binding), binding):
        rows = adapter.read_parquet(str(source))
    assert rows.to_dict(orient="list") == {"value": [1, 2]}


def test_core_and_binding_imports_do_not_require_optional_packages() -> None:
    script = """
import importlib.abc
import sys
class BlockOptional(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] in {'pandas', 'torch', 'sentence_transformers', 'datasets'}:
            raise ModuleNotFoundError(fullname, name=fullname)
sys.meta_path.insert(0, BlockOptional())
import mivern_forge
from mivern_forge.adapters.base import DatasetAdapter, TrainingAdapter
try:
    from mivern_forge.adapters.datasets import PandasAdapter
except ImportError as error:
    assert "optional 'pandas'" in str(error)
else:
    raise AssertionError('Optional integration unexpectedly imported')
"""
    completed = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True)
    assert completed.returncode == 0, completed.stderr


def test_training_pins_local_model_and_excludes_placement(tmp_path: Path) -> None:
    source = _local_model(tmp_path)
    relocated = tmp_path / "relocated"
    shutil.copytree(source, relocated)
    first = SentenceTransformersAdapter(model=source.name)
    second = SentenceTransformersAdapter(model=relocated.name)
    binding = first.bind("fine_tune", {"max_steps": 1}, tmp_path)
    other = second.bind("fine_tune", {"max_steps": 1}, tmp_path)
    assert binding.semantic == other.semantic
    assert first.configuration() == second.configuration() == {"device": "cpu", "revision": None}
    assert binding.placement == {"model": str(source)}
    assert binding.arguments == {
        "query_column": "query",
        "document_column": "document",
        "epochs": 1.0,
        "batch_size": 16,
        "max_steps": 1,
    }
    assert first.cache == "never"
    assert not first.replay_safe
    assert get_type_hints(first.fine_tune)["dataset"] is DataFrame
    assert get_type_hints(first.fine_tune)["return"] is ModelExport


def test_training_rejects_remote_model_and_invalid_configuration(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="remote model IDs"):
        SentenceTransformersAdapter(model="organization/model").bind("fine_tune", {}, tmp_path)
    with pytest.raises(ValueError, match="revision"):
        SentenceTransformersAdapter(model="local", revision="a" * 40)
    source = _local_model(tmp_path)
    adapter = SentenceTransformersAdapter(model=str(source))
    for argument in ({"batch_size": 1}, {"epochs": 0}, {"max_steps": 0}, {"callback": "run"}):
        with pytest.raises(ValueError):
            adapter.bind("fine_tune", argument, tmp_path)


def test_training_mutation_is_rejected_before_optional_ml_import(tmp_path: Path) -> None:
    source = _local_model(tmp_path)
    adapter = SentenceTransformersAdapter(model=str(source))
    binding = adapter.bind("fine_tune", {}, tmp_path)
    (source / "model.safetensors").write_bytes(b"changed")
    dataset = DataFrame({"query": ["a", "b"], "document": ["aa", "bb"]})
    with task_context(_context(tmp_path / "work", binding), binding):
        with pytest.raises(ValueError, match="bound pins"):
            adapter.fine_tune(dataset)


@pytest.mark.parametrize("path", ["../outside", "/outside", "missing", "nested/../../outside"])
def test_training_rejects_module_paths_outside_pinned_files(tmp_path: Path, path: str) -> None:
    source = _local_model(tmp_path)
    (source / "modules.json").write_text(
        json.dumps([{"type": "sentence_transformers.models.Transformer", "path": path}])
    )
    with pytest.raises(ValueError, match="[Mm]odule path"):
        SentenceTransformersAdapter(model=str(source)).bind("fine_tune", {}, tmp_path)


def test_training_allows_missing_stateless_normalize_directory_only_for_native_type(
    tmp_path: Path,
) -> None:
    source = _local_model(tmp_path)
    modules = [
        {"type": "sentence_transformers.models.Transformer", "path": ""},
        {"type": "sentence_transformers.models.Normalize", "path": "1_Normalize"},
    ]
    (source / "modules.json").write_text(json.dumps(modules))
    adapter = SentenceTransformersAdapter(model=str(source))
    adapter.bind("fine_tune", {}, tmp_path)
    modules[1]["type"] = "unrelated.Normalize"
    (source / "modules.json").write_text(json.dumps(modules))
    with pytest.raises(ValueError, match="native"):
        adapter.bind("fine_tune", {}, tmp_path)
    modules[1]["type"] = "sentence_transformers.models.Normalize"
    modules[1]["path"] = "../outside"
    (source / "modules.json").write_text(json.dumps(modules))
    with pytest.raises(ValueError, match="inside the pinned inventory"):
        adapter.bind("fine_tune", {}, tmp_path)


@pytest.mark.parametrize(
    ("filename", "metadata", "message"),
    [
        ("adapter_config.json", {"base_model_name_or_path": "/outside"}, "PEFT"),
        (
            "sentence_bert_config.json",
            {"tokenizer_name_or_path": "/outside"},
            "loader overrides",
        ),
        (
            "sentence_bert_config.json",
            {"model_args": {"pretrained_model_name_or_path": "/outside"}},
            "loader overrides",
        ),
        (
            "sentence_bert_config.json",
            {"tokenizer_args": {"tokenizer_file": "/outside/tokenizer.json"}},
            "loader overrides",
        ),
        (
            "sentence_bert_config.json",
            {"processor_kwargs": {"pretrained_model_name_or_path": "/outside"}},
            "loader overrides",
        ),
        (
            "tokenizer_config.json",
            {"tokenizer_file": "/outside/tokenizer.json"},
            "tokenizer file overrides",
        ),
        (
            "tokenizer_config.json",
            {"fast_tokenizer_files": ["../outside/tokenizer.json"]},
            "inside the pinned inventory",
        ),
        (
            "tokenizer_config.json",
            {"init_inputs": ["/outside/vocab.txt"]},
            "positional loader inputs",
        ),
        (
            "config.json",
            {"configuration_files": ["../outside/config.json"]},
            "inside the pinned inventory",
        ),
        (
            "model.safetensors.index.json",
            {"weight_map": {"weights": "../outside/weights.safetensors"}},
            "inside the pinned inventory",
        ),
    ],
)
def test_training_rejects_external_loader_controls(
    tmp_path: Path, filename: str, metadata: dict[str, JsonValue], message: str
) -> None:
    source = _local_model(tmp_path)
    (source / filename).write_text(json.dumps(metadata))
    with pytest.raises(ValueError, match=message):
        SentenceTransformersAdapter(model=str(source)).bind("fine_tune", {}, tmp_path)


def test_training_accepts_pinned_shards_and_descriptive_source_metadata(tmp_path: Path) -> None:
    source = _local_model(tmp_path)
    (source / "model.safetensors.index.json").write_text(
        json.dumps({"weight_map": {"weights": "model.safetensors"}})
    )
    (source / "config.json").write_text(json.dumps({"_name_or_path": "/old/model/location"}))
    (source / "tokenizer_config.json").write_text(
        json.dumps({"name_or_path": "/old/tokenizer/location", "tokenizer_file": None})
    )
    SentenceTransformersAdapter(model=str(source)).bind("fine_tune", {}, tmp_path)


def test_training_uses_private_staged_model_and_safe_inference_export(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = _local_model(tmp_path)
    calls: dict[str, object] = {}

    class FakeDataset:
        @staticmethod
        def from_dict(values: dict[str, list[str]]) -> dict[str, list[str]]:
            calls["dataset"] = values
            return values

    class FakeModel:
        def __init__(self, path: str, **kwargs: object) -> None:
            calls["load"] = {"path": path, **kwargs}
            assert (Path(path) / "model.safetensors").read_bytes() == b"authored-model-fixture"

        def save_pretrained(self, path: str, *, safe_serialization: bool) -> None:
            calls["save"] = safe_serialization
            Path(path).mkdir()
            (Path(path) / "model.safetensors").write_bytes(b"trained-fixture")
            (Path(path) / "modules.json").write_text("[]")

    class FakeArguments:
        def __init__(self, **kwargs: object) -> None:
            calls["arguments"] = kwargs

    class FakeTrainer:
        def __init__(self, **kwargs: object) -> None:
            calls["trainer"] = kwargs

        def train(self, *, resume_from_checkpoint: bool) -> None:
            calls["resume"] = resume_from_checkpoint

    datasets = ModuleType("datasets")
    datasets.__dict__["Dataset"] = FakeDataset
    transformers = ModuleType("sentence_transformers")
    transformers.__dict__.update(
        SentenceTransformer=FakeModel,
        SentenceTransformerTrainingArguments=FakeArguments,
        SentenceTransformerTrainer=FakeTrainer,
    )
    losses = ModuleType("sentence_transformers.losses")
    losses.__dict__["MultipleNegativesRankingLoss"] = lambda model: model
    transformers.__dict__["losses"] = losses
    monkeypatch.setitem(sys.modules, "datasets", datasets)
    monkeypatch.setitem(sys.modules, "sentence_transformers", transformers)
    adapter = SentenceTransformersAdapter(model=str(source))
    binding = adapter.bind("fine_tune", {"max_steps": 1}, tmp_path)
    context = _context(tmp_path / "work", binding)
    dataset = DataFrame({"query": ["a", "b"], "document": ["aa", "bb"]})
    with task_context(context, binding):
        exported = adapter.fine_tune(dataset, max_steps=1)
    assert exported.path == context.workdir / "model-export"
    assert (exported.path / "model.safetensors").read_bytes() == b"trained-fixture"
    assert calls["load"] == {
        "path": str(context.workdir / "model-input"),
        "device": "cpu",
        "local_files_only": True,
        "trust_remote_code": False,
    }
    assert calls["dataset"] == {"anchor": ["a", "b"], "positive": ["aa", "bb"]}
    assert calls["resume"] is False
    assert calls["save"] is True
    assert calls["arguments"] == {
        "output_dir": str(context.workdir / "trainer"),
        "num_train_epochs": 1,
        "per_device_train_batch_size": 16,
        "max_steps": 1,
        "save_strategy": "no",
        "report_to": [],
        "push_to_hub": False,
        "use_cpu": True,
    }


@pytest.mark.skipif(
    os.environ.get("MIVERN_FORGE_TEST_SENTENCE_TRANSFORMERS") != "1",
    reason="Explicit opt-in required for a local ML smoke test",
)
def test_opt_in_actual_local_training_export_loads_for_inference(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HF_HUB_OFFLINE", "1")
    monkeypatch.setenv("TRANSFORMERS_OFFLINE", "1")
    monkeypatch.setenv("HF_DATASETS_OFFLINE", "1")
    import socket

    def deny_network(*args: object, **kwargs: object) -> None:
        raise AssertionError("The local trainer must not access the network")

    monkeypatch.setattr(socket.socket, "connect", deny_network)
    monkeypatch.setattr(socket, "create_connection", deny_network)
    import sentence_transformers.models as models
    from sentence_transformers import SentenceTransformer
    from transformers import BertConfig, BertModel, BertTokenizer

    transformer = tmp_path / "tiny-transformer"
    transformer.mkdir()
    vocabulary = ["[PAD]", "[UNK]", "[CLS]", "[SEP]", "[MASK]", "a", "b", "aa", "bb"]
    (transformer / "vocab.txt").write_text("\n".join(vocabulary) + "\n")
    BertTokenizer(vocab_file=str(transformer / "vocab.txt")).save_pretrained(transformer)
    BertModel(
        BertConfig(
            vocab_size=len(vocabulary),
            hidden_size=8,
            num_hidden_layers=1,
            num_attention_heads=2,
            intermediate_size=16,
        )
    ).save_pretrained(transformer, safe_serialization=True)
    encoder = models.Transformer(str(transformer), max_seq_length=16)
    initial = SentenceTransformer(modules=[encoder, models.Pooling(8)])
    model_dir = tmp_path / "initial-model"
    initial.save_pretrained(model_dir, safe_serialization=True)
    adapter = SentenceTransformersAdapter(model=str(model_dir))
    arguments: dict[str, JsonValue] = {"max_steps": 1, "batch_size": 2}
    binding = adapter.bind("fine_tune", arguments, tmp_path)
    with task_context(_context(tmp_path / "work", binding), binding):
        exported = adapter.fine_tune(
            DataFrame({"query": ["a", "b"], "document": ["aa", "bb"]}),
            max_steps=1,
            batch_size=2,
        )
    loaded = SentenceTransformer(str(exported.path), local_files_only=True, device="cpu")
    assert loaded.encode(["a"]).shape == (1, 8)
    assert not list(exported.path.rglob("*.bin"))
    assert json.loads((exported.path / "modules.json").read_text())

    from mivern_forge import Pipeline, Step
    from mivern_forge.adapters.execution import LocalExecutor

    source = tmp_path / "pairs.csv"
    DataFrame({"query": ["a", "b"], "document": ["aa", "bb"]}).to_csv(source, index=False)
    reader = Step("pairs", PandasAdapter().read_csv, {"path": str(source)})
    trained = Step(
        "trained",
        adapter.fine_tune,
        {
            "dataset": reader.output,
            "max_steps": 1,
            "batch_size": 2,
        },
    )
    result = Pipeline("actual-local", [reader, trained]).run(
        tmp_path / "pipeline",
        executor=LocalExecutor(),
    )
    assert result.status == "succeeded"
    published = SentenceTransformer(str(result[trained].path), local_files_only=True, device="cpu")
    assert published.encode(["a"]).shape == (1, 8)

    from mivern_forge import DatasetBinding
    from mivern_forge.adapters.training import TrainingRequest

    request_source = tmp_path / "triplets.csv"
    DataFrame({"question": ["a", "b"], "answer": ["aa", "bb"], "wrong": ["bb", "aa"]}).to_csv(
        request_source, index=False
    )
    for objective in ("mnrl_hard_negatives", "triplet"):
        rows = Step("rows", PandasAdapter().read_csv, {"path": str(request_source)})
        requested = Step(
            "model",
            adapter.train,
            {
                "request": TrainingRequest(
                    DatasetBinding(
                        rows.output,
                        fields={"query": "question", "positive": "answer", "negative": "wrong"},
                    ),
                    {"objective": objective, "max_steps": 1, "batch_size": 2},
                )
            },
        )
        trained_request = Pipeline("request-training", [rows, requested]).run(tmp_path / objective)
        inference = SentenceTransformer(
            str(trained_request[requested].path), local_files_only=True, device="cpu"
        )
        assert inference.encode(["a"]).shape == (1, 8)


def test_training_rejects_dynamic_dense_activation_loader(tmp_path: Path) -> None:
    root = _local_model(tmp_path / "initial")
    (root / "modules.json").write_text(
        json.dumps([{"type": "sentence_transformers.models.Dense", "path": ""}])
    )
    (root / "config.json").write_text('{"activation_function":"os.abort"}')
    with pytest.raises(ValueError, match="Only native"):
        SentenceTransformersAdapter(str(root)).bind("fine_tune", {}, tmp_path)


def test_selected_versioned_model_configuration_is_validated(tmp_path: Path) -> None:
    root = _local_model(tmp_path / "initial")
    (root / "config.json").write_text('{"configuration_files":["config.1.json"]}')
    (root / "config.1.json").write_text('{"auto_map":{"AutoModel":"outside.Custom"}}')
    with pytest.raises(ValueError, match="loader overrides"):
        SentenceTransformersAdapter(str(root)).bind("fine_tune", {}, tmp_path)
