from __future__ import annotations

import functools
import importlib.util
import subprocess
import sys
from collections.abc import Callable, Iterator
from pathlib import Path
from types import ModuleType

import pytest
from pydantic import BaseModel, JsonValue

from mivern_forge import (
    ArtifactLimits,
    DatasetBinding,
    DatasetMetadata,
    Pipeline,
    Preparation,
    Resolve,
    Step,
)
from mivern_forge.adapters.datasets import PandasAdapter
from mivern_forge.adapters.datasets.parquet import ParquetAdapter, SourceShard
from mivern_forge.adapters.training import SentenceTransformersAdapter, TrainingRequest
from mivern_forge.config import load_pipeline_document
from mivern_forge.datasets import DatasetRequirement, RoleRequirement
from mivern_forge.pipeline.artifacts import ArtifactDraft, ArtifactRef
from mivern_forge.pipeline.declarations import export_pipeline
from mivern_forge.pipeline.operations import BoundParameters, Operation, Port, TaskContext

CODE = """from pathlib import Path
from pandas import DataFrame
from pydantic import BaseModel, JsonValue
from mivern_forge.adapters.base import Adapter
from mivern_forge.datasets import DatasetInput, DatasetDescription

def pairs() -> DataFrame:
    return DataFrame({"question": ["q1", "q2"], "answer": ["p1", "p2"]})

def prepare(dataset: DatasetInput, negative: str) -> DataFrame:
    frame = dataset.to_pandas()
    frame["wrong"] = negative
    return frame

def fields(info: DatasetDescription) -> dict[str, str]:
    return {"query": "question", "positive": "answer", "negative": "wrong"}

def consume(dataset: DatasetInput) -> dict[str, JsonValue]:
    return {"rows": dataset.describe().rows, "columns": list(dataset.describe().columns)}

def describe(info: DatasetDescription) -> int:
    return info.rows or 0

def add(value: int, amount: int = 1) -> int:
    return value + amount

def echo(value: dict[str, JsonValue]) -> dict[str, JsonValue]:
    return value

class ScaleAdapter(Adapter):
    def __init__(self, factor: int = 2) -> None:
        self.factor = factor
    def configuration(self) -> dict[str, JsonValue]:
        return {"factor": self.factor}
    def declaration(self) -> dict[str, JsonValue]:
        return {"python": str(Path(__file__).resolve()) + ":ScaleAdapter", "config": {"factor": self.factor}}
    def apply(self, value: int) -> int:
        return value * self.factor

class UndeclaredAdapter(Adapter):
    def configuration(self) -> dict[str, JsonValue]:
        return {}
    def apply(self, value: int) -> int:
        return value
"""


@pytest.fixture
def module(tmp_path: Path) -> Iterator[ModuleType]:
    source = tmp_path / "tasks.py"
    source.write_text(CODE)
    specification = importlib.util.spec_from_file_location("declaration_fixture", source)
    assert specification is not None and specification.loader is not None
    loaded = importlib.util.module_from_spec(specification)
    sys.modules[specification.name] = loaded
    specification.loader.exec_module(loaded)
    try:
        yield loaded
    finally:
        sys.modules.pop(specification.name, None)


def _function(module: ModuleType, name: str) -> Callable[..., object]:
    value: object = getattr(module, name)
    assert callable(value)
    return value


def test_python_and_file_declarations_have_identical_plan_and_outputs(
    tmp_path: Path, module: ModuleType
) -> None:
    first = Step("first", _function(module, "add"), inputs={"value": 2}, replay_safe=True)
    second = Step("second", _function(module, "add"), inputs={"value": first.output}, needs=[first])
    pipeline = Pipeline("equivalent", [second, first], base_dir=tmp_path, concurrency=2)
    exported = export_pipeline(pipeline)
    assert exported["executor"] == {"type": "local", "concurrency": 2}
    assert exported["steps"] == {
        "second": {
            "operation": {"python": "./tasks.py:add"},
            "inputs": {"value": "step://first/result"},
            "needs": ["first"],
            "cache": None,
            "replay_safe": False,
            "code_dependencies": [],
            "packages": [],
        },
        "first": {
            "operation": {"python": "./tasks.py:add"},
            "inputs": {"value": 2},
            "needs": [],
            "cache": None,
            "replay_safe": True,
            "code_dependencies": [],
            "packages": [],
        },
    }
    restored = load_pipeline_document(exported, base_dir=tmp_path)
    assert pipeline.plan(tmp_path / "plan-a").key == restored.plan(tmp_path / "plan-b").key
    assert pipeline.run(tmp_path / "run-a")[second].value == 4
    assert restored.run(tmp_path / "run-b")["second"].value == 4


def test_table_declaration_preserves_omitted_limit_fields(tmp_path: Path) -> None:
    pins = [SourceShard(path="shard.parquet", sha256="0" * 64, size_bytes=100)]
    source = Step(
        "source",
        ParquetAdapter().read_shards,
        inputs={"files": pins},
        limits=ArtifactLimits(max_files=10_001),
    )
    pipeline = Pipeline("table-declaration", [source], base_dir=tmp_path)
    document = export_pipeline(pipeline)
    steps = document["steps"]
    assert isinstance(steps, dict) and isinstance(entry := steps["source"], dict)
    assert entry["limits"] == {"max_files": 10_001}
    restored = load_pipeline_document(document, base_dir=tmp_path)
    assert export_pipeline(restored) == restored.document
    limits = restored.steps[0].limits
    assert limits is not None and limits.model_fields_set == {"max_files"}
    # A worker rebuilds the step from this document, and an unset field must stay unset there.
    steps = restored.document["steps"]
    assert isinstance(steps, dict) and isinstance(entry := steps["source"], dict)
    assert entry["limits"] == {"max_files": 10_001}


def test_runtime_binding_preparation_metadata_and_requirements_roundtrip(
    tmp_path: Path, module: ModuleType
) -> None:
    source = Step("source", _function(module, "pairs"))
    binding = DatasetBinding(
        source.output,
        fields=Resolve(_function(module, "fields")),
        prepare=[Preparation(_function(module, "prepare"), inputs={"negative": "not relevant"})],
        requirement=DatasetRequirement(
            roles={name: RoleRequirement() for name in ("query", "positive", "negative")}
        ),
    )
    consume = Step("consume", _function(module, "consume"), inputs={"dataset": binding})
    metadata = Step(
        "metadata", _function(module, "describe"), inputs={"info": DatasetMetadata(source.output)}
    )
    pipeline = Pipeline("bindings", [source, consume, metadata], base_dir=tmp_path)
    document = export_pipeline(pipeline)
    restored = load_pipeline_document(document, base_dir=tmp_path)
    assert pipeline.plan(tmp_path / "plan-a").key == restored.plan(tmp_path / "plan-b").key
    result = restored.run(tmp_path / "run")
    assert result["consume"].value == {"rows": 2, "columns": ["query", "positive", "negative"]}
    assert result["metadata"].value == 2


def test_export_does_not_plan_bind_or_open_data_sources(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    tables = PandasAdapter(max_source_bytes=512)
    parquet = ParquetAdapter(max_source_bytes=1024, max_shards=1)
    trainer = SentenceTransformersAdapter(model="/remote/models/minilm", device="cpu")
    csv = Step("csv", tables.read_csv, inputs={"path": "/remote/only/source.csv"})
    concat = Step("concat", tables.concat, inputs={"left": csv.output, "right": csv.output})
    shards = Step(
        "shards",
        parquet.read_shards,
        inputs={
            "files": [SourceShard(path="/remote/pairs.parquet", sha256="a" * 64, size_bytes=123)]
        },
    )
    training = Step(
        "train",
        trainer.train,
        inputs={
            "request": TrainingRequest(
                DatasetBinding(shards.output, fields={"query": "q", "positive": "p"}),
                {"objective": "mnrl"},
            )
        },
    )
    pipeline = Pipeline("remote", [csv, concat, shards, training], base_dir=tmp_path)

    def denied(*args: object, **kwargs: object) -> None:
        raise AssertionError("Export performed binding/planning/data I/O")

    monkeypatch.setattr(Pipeline, "_compile", denied)
    monkeypatch.setattr(PandasAdapter, "bind", denied)
    monkeypatch.setattr(ParquetAdapter, "bind", denied)
    monkeypatch.setattr(SentenceTransformersAdapter, "bind", denied)
    document = export_pipeline(pipeline)
    assert document["adapters"] == {
        "adapter0": {"type": "pandas", "config": {"max_source_bytes": 512}},
        "adapter1": {"type": "parquet", "config": {"max_source_bytes": 1024, "max_shards": 1}},
        "adapter2": {
            "type": "sentence_transformers",
            "config": {"model": "/remote/models/minilm", "revision": None, "device": "cpu"},
        },
    }
    restored = load_pipeline_document(document, base_dir=tmp_path)
    assert len(restored.steps) == 4
    request = restored.steps[-1].inputs["request"]
    assert isinstance(request, TrainingRequest) and isinstance(request.dataset, DatasetBinding)
    files = restored.steps[-2].inputs["files"]
    assert files == [{"path": "/remote/pairs.parquet", "sha256": "a" * 64, "size_bytes": 123}]


def test_custom_adapter_declaration_reuses_instance_alias(
    tmp_path: Path, module: ModuleType
) -> None:
    adapter = module.ScaleAdapter(factor=3)
    first = Step("first", adapter.apply, inputs={"value": 2})
    second = Step("second", adapter.apply, inputs={"value": first.output})
    pipeline = Pipeline("custom", [first, second], base_dir=tmp_path)
    document = export_pipeline(pipeline)
    assert document["adapters"] == {
        "adapter0": {
            "python": str(tmp_path / "tasks.py") + ":ScaleAdapter",
            "config": {"factor": 3},
        }
    }
    restored = load_pipeline_document(document, base_dir=tmp_path)
    assert pipeline.plan(tmp_path / "plan-a").key == restored.plan(tmp_path / "plan-b").key
    assert restored.run(tmp_path / "run")["second"].value == 18


def test_stored_document_is_defensive_and_modified_live_graph_is_rejected(tmp_path: Path) -> None:
    document: dict[str, JsonValue] = {
        "apiVersion": "mivern.forge/v1",
        "kind": "Pipeline",
        "name": "loaded",
        "adapters": {"tables": {"type": "pandas"}},
        "steps": {"read": {"operation": "tables.read_csv", "inputs": {"path": "absent.csv"}}},
    }
    pipeline = load_pipeline_document(document, base_dir=tmp_path)
    exported = export_pipeline(pipeline)
    assert exported == pipeline.document
    baseline = export_pipeline(pipeline)
    exported["name"] = "changed return"
    assert pipeline.document == baseline
    pipeline.steps[0].inputs = {"path": "other.csv"}
    with pytest.raises(ValueError, match="graph changed"):
        export_pipeline(pipeline)


def test_ordinary_json_training_named_keys_are_not_reinterpreted(
    tmp_path: Path, module: ModuleType
) -> None:
    payload: dict[str, JsonValue] = {"dataset": {"from": "literal source"}, "recipe": {"epochs": 2}}
    step = Step("echo", _function(module, "echo"), inputs={"value": payload})
    pipeline = Pipeline("json", [step], base_dir=tmp_path)
    document = export_pipeline(pipeline)
    restored = load_pipeline_document(document, base_dir=tmp_path)
    assert restored.steps[0].inputs["value"] == payload
    assert export_pipeline(restored) == restored.document
    assert restored.run(tmp_path / "run")["echo"].value == payload


def test_explicit_artifact_tag_roundtrips_without_reading_artifact(
    tmp_path: Path, module: ModuleType
) -> None:
    ref = ArtifactRef(
        artifact_id="b" * 64,
        manifest_sha256="b" * 64,
        kind="value",
        contract="mivern.forge.json/v1",
        path="attempts/absent/result",
    )
    pipeline = Pipeline(
        "artifact",
        [Step("echo", _function(module, "echo"), inputs={"value": ref})],
        base_dir=tmp_path,
    )
    document = export_pipeline(pipeline)
    steps = document["steps"]
    assert isinstance(steps, dict)
    entry = steps["echo"]
    assert isinstance(entry, dict)
    assert entry["inputs"] == {"value": {"artifact": ref.model_dump(mode="json")}}
    assert load_pipeline_document(document, base_dir=tmp_path).steps[0].inputs["value"] == ref


def test_closures_and_missing_custom_declarations_are_actionable(
    tmp_path: Path, module: ModuleType
) -> None:
    factor = 3

    def local(value: int) -> int:
        return value * factor

    pipeline = Pipeline("closure", [Step("local", local, inputs={"value": 2})], base_dir=tmp_path)
    with pytest.raises(ValueError, match="module-level"):
        export_pipeline(pipeline)
    decorated = functools.wraps(module.add)(lambda value: module.add(value))
    pipeline = Pipeline("wraps", [Step("add", decorated, inputs={"value": 2})], base_dir=tmp_path)
    with pytest.raises(ValueError, match="decorated function add. Write a plain function"):
        export_pipeline(pipeline)
    adapter = module.UndeclaredAdapter()
    with pytest.raises(ValueError, match="declare"):
        export_pipeline(
            Pipeline(
                "custom", [Step("apply", adapter.apply, inputs={"value": 2})], base_dir=tmp_path
            )
        )


def _bind(raw: BaseModel, base: Path) -> BoundParameters:
    return BoundParameters(raw, {})


def _execute(context: TaskContext, raw: BaseModel) -> dict[str, ArtifactDraft]:
    raise AssertionError("Declaration must not execute")


def test_registered_operation_requires_explicit_registry_factory(tmp_path: Path) -> None:
    operation = Operation(
        name="fixture.emit@1",
        parameters=BaseModel,
        bind=_bind,
        execute=_execute,
        inputs={},
        outputs={"result": Port(kind="value", contract="mivern.forge.json/v1")},
        code_sha256="a" * 64,
        environment_sha256="b" * 64,
    )
    with pytest.raises(ValueError, match="registry factory"):
        export_pipeline(Pipeline("registry", [Step("emit", operation)], base_dir=tmp_path))


def test_external_source_loader_reference_never_exports_ephemeral_module(tmp_path: Path) -> None:
    code = tmp_path / "code"
    code.mkdir()
    source = code / "external.py"
    source.write_text("def add(value: int) -> int:\n    return value + 1\n")
    base = tmp_path / "resources"
    base.mkdir()
    original: dict[str, JsonValue] = {
        "apiVersion": "mivern.forge/v1",
        "kind": "Pipeline",
        "name": "external",
        "steps": {"add": {"operation": {"python": f"{source}:add"}, "inputs": {"value": 1}}},
    }
    pipeline = load_pipeline_document(original, base_dir=base)
    assert export_pipeline(pipeline) == pipeline.document


def test_nonfinite_literals_rejected_before_json_serialization(
    tmp_path: Path, module: ModuleType
) -> None:
    step = Step("echo", _function(module, "echo"), inputs={"value": {"loss": float("nan")}})
    with pytest.raises(ValueError, match="finite"):
        export_pipeline(Pipeline("nan", [step], base_dir=tmp_path))


def test_training_document_is_preserved_without_reading_initial_model(tmp_path: Path) -> None:
    original: dict[str, JsonValue] = {
        "apiVersion": "mivern.forge/v1",
        "kind": "Pipeline",
        "name": "train",
        "adapters": {
            "tables": {"type": "pandas"},
            "trainer": {"type": "sentence_transformers", "config": {"model": "/remote/model"}},
        },
        "steps": {
            "read": {"operation": "tables.read_csv", "inputs": {"path": "/remote/pairs.csv"}},
            "train": {
                "operation": "trainer.train",
                "inputs": {
                    "request": {
                        "dataset": {
                            "from": "step://read/result",
                            "fields": {"query": "q", "positive": "p"},
                        },
                        "recipe": {"objective": "mnrl"},
                    }
                },
            },
        },
    }
    pipeline = load_pipeline_document(original, base_dir=tmp_path)
    assert export_pipeline(pipeline) == pipeline.document


def test_file_requirement_defaults_match_exported_runtime_requirements(
    tmp_path: Path, module: ModuleType
) -> None:
    document: dict[str, JsonValue] = {
        "apiVersion": "mivern.forge/v1",
        "kind": "Pipeline",
        "name": "requirements",
        "steps": {
            "source": {"operation": {"python": "./tasks.py:pairs"}},
            "consume": {
                "operation": {"python": "./tasks.py:consume"},
                "inputs": {
                    "dataset": {
                        "from": "step://source/result",
                        "fields": {"query": "question"},
                        "requirement": {"roles": {"query": {"kind": "text"}}},
                    }
                },
            },
        },
    }
    pipeline = load_pipeline_document(document, base_dir=tmp_path)
    assert pipeline.to_document() == pipeline.document


def test_runtime_code_patch_cannot_be_exported_as_unchanged_source(
    tmp_path: Path, module: ModuleType
) -> None:
    function = _function(module, "add")
    pipeline = Pipeline("code", [Step("add", function, inputs={"value": 1})], base_dir=tmp_path)
    module.add.__code__ = module.describe.__code__
    with pytest.raises(ValueError, match="code no longer matches"):
        export_pipeline(pipeline)


def test_changed_callable_defaults_cannot_export_different_remote_behavior(
    tmp_path: Path, module: ModuleType
) -> None:
    module.add.__defaults__ = (7,)
    pipeline = Pipeline(
        "defaults", [Step("add", _function(module, "add"), inputs={"value": 2})], base_dir=tmp_path
    )
    assert pipeline.run(tmp_path / "local")["add"].value == 9
    with pytest.raises(ValueError, match="default"):
        pipeline.to_document()


def test_changed_local_concurrency_is_not_silently_discarded(
    tmp_path: Path, module: ModuleType
) -> None:
    document = Pipeline(
        "executor", [Step("add", _function(module, "add"), inputs={"value": 2})], base_dir=tmp_path
    ).to_document()
    loaded = load_pipeline_document(document, base_dir=tmp_path)
    loaded.concurrency = 2
    with pytest.raises(ValueError, match="graph changed"):
        loaded.to_document()


def test_literal_reserved_mapping_is_rejected_instead_of_becoming_a_binding(
    tmp_path: Path, module: ModuleType
) -> None:
    step = Step("echo", _function(module, "echo"), inputs={"value": {"metadata_of": "literal"}})
    with pytest.raises(ValueError, match="reserved dataset"):
        export_pipeline(Pipeline("literal", [step], base_dir=tmp_path))


def test_declarations_import_without_optional_data_ml_or_provider_packages() -> None:
    script = """import importlib.abc
import sys
class Block(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] in {'pandas','pyarrow','torch','sentence_transformers','transformers','datasets','modal','modal_proto','mivern_embed'}:
            raise AssertionError(fullname)
sys.meta_path.insert(0, Block())
from mivern_forge import Pipeline, Step
from mivern_forge.pipeline.declarations import export_pipeline
from importlib.util import find_spec
from mivern_forge import Adapter, ModelExport, current_task_context, load_profile
from mivern_forge.adapters.base import Adapter as InternalAdapter
from mivern_forge.adapters.base import ModelExport as InternalModelExport
from mivern_forge.adapters.base import current_task_context as internal_current_task_context
from mivern_forge.compute.profile import load_profile as internal_load_profile
assert Adapter is InternalAdapter
assert ModelExport is InternalModelExport
assert current_task_context is internal_current_task_context
assert load_profile is internal_load_profile
assert find_spec('mivern_forge.adapters.execution') is None
assert find_spec('mivern_forge.execution') is None
"""
    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
