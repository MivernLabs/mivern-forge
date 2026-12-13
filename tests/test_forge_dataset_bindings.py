from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path

import pytest
from pandas import DataFrame
from pydantic import JsonValue

from mivern_forge import DatasetBinding, DatasetMetadata, Pipeline, Preparation, Resolve, Step
from mivern_forge.adapters.base import ModelExport, TrainingAdapter, current_task_context
from mivern_forge.adapters.training import TrainingRequest
from mivern_forge.datasets import (
    DatasetDescription,
    DatasetInput,
    DatasetRequirement,
    RoleRequirement,
    TableExport,
)

TRAIN_CALLS: list[str] = []


def source_pairs() -> DataFrame:
    return DataFrame({"question": ["find a", "find b"], "answer": ["a()", "b()"], "unused": [1, 2]})


def resolve_fields(info: DatasetDescription, suffix: str = "answer") -> dict[str, str]:
    if info.rows != 2 or "question" not in info.columns:
        raise ValueError("Unexpected source metadata")
    return {"query": "question", "positive": suffix}


def consume(dataset: DatasetInput) -> dict[str, JsonValue]:
    return {
        "columns": list(dataset.describe().columns),
        "rows": sum(batch.num_rows for batch in dataset.scan()),
    }


def consume_dataframe(dataset: DataFrame) -> list[str]:
    return list(dataset.columns)


def describe(info: DatasetDescription) -> int:
    return info.rows or 0


def prepare_negatives(dataset: DatasetInput, value: str) -> DataFrame:
    frame = dataset.to_pandas()
    frame["negative"] = value
    return frame


def shard_source() -> TableExport:
    root = current_task_context().workdir / "shards"
    root.mkdir()
    for index in range(2):
        DataFrame({"question": [f"find {index}"], "answer": [f"call_{index}()"]}).to_parquet(
            root / f"{index}.parquet", index=False
        )
    return TableExport(root)


class FixtureTrainer(TrainingAdapter):
    @property
    def model_capability(self) -> str:
        return "fixture/v1"

    def configuration(self) -> dict[str, JsonValue]:
        return {}

    def requirements(
        self, method: str, arguments: Mapping[str, JsonValue]
    ) -> dict[str, DatasetRequirement]:
        recipe = arguments.get("recipe", {})
        roles = {"query": RoleRequirement(), "positive": RoleRequirement()}
        if isinstance(recipe, dict) and recipe.get("objective") == "triplet":
            roles["negative"] = RoleRequirement()
        return {"dataset": DatasetRequirement(roles=roles)}

    def train(self, request: TrainingRequest) -> ModelExport:
        if not isinstance(request.dataset, DatasetInput):
            raise ValueError("Expected a resolved dataset")
        TRAIN_CALLS.append("trained")
        root = current_task_context().workdir / "model"
        root.mkdir()
        (root / "fixture.json").write_text(str(request.dataset.describe().rows))
        return ModelExport(root)


def test_runtime_mapping_is_visible_recorded_and_preserves_source(tmp_path: Path) -> None:
    source = Step("source", source_pairs)
    bound = DatasetBinding(
        source.output,
        fields=Resolve(resolve_fields),
        requirement=DatasetRequirement(
            roles={"query": RoleRequirement(), "positive": RoleRequirement()}
        ),
    )
    model = Step("consume", consume, inputs={"dataset": bound})
    pipeline = Pipeline("bindings", [model, source])
    planned = pipeline.plan(tmp_path / "store")
    names = {step.name for step in planned.steps}
    assert {
        "consume.dataset.describe",
        "consume.dataset.resolve",
        "consume.dataset.validate",
    } <= names
    assert not (tmp_path / "store").exists()
    result = pipeline.run(tmp_path / "store")
    assert result[model].value == {"columns": ["positive", "query"], "rows": 2}
    original = result[source].value
    assert isinstance(original, DataFrame)
    assert list(original.columns) == ["question", "answer", "unused"]
    evidence = result["consume.dataset.validate"].value
    assert isinstance(evidence, dict)
    assert evidence["unused_columns"] == ["unused"]
    assert isinstance(model.inputs["dataset"], DatasetBinding)
    assert pipeline.plan(tmp_path / "store").key == planned.key


def test_training_request_preparation_adds_missing_negative(tmp_path: Path) -> None:
    TRAIN_CALLS.clear()
    source = Step("source", source_pairs)
    dataset = DatasetBinding(
        source.output,
        fields={"query": "question", "positive": "answer", "negative": "negative"},
        prepare=[Preparation(prepare_negatives, inputs={"value": "wrong()"})],
    )
    model = Step(
        "training",
        FixtureTrainer().train,
        inputs={"request": TrainingRequest(dataset, {"objective": "triplet"})},
    )
    result = Pipeline("training", [source, model]).run(tmp_path / "store")
    assert result.status == "succeeded"
    assert TRAIN_CALLS == ["trained"]
    assert "training.dataset.prepare.0" in result.outputs
    assert result[model].path.joinpath("fixture.json").read_text() == "2"


def test_missing_negative_blocks_trainer(tmp_path: Path) -> None:
    TRAIN_CALLS.clear()
    source = Step("source", source_pairs)
    dataset = DatasetBinding(source.output, fields={"query": "question", "positive": "answer"})
    model = Step(
        "training",
        FixtureTrainer().train,
        inputs={"request": TrainingRequest(dataset, {"objective": "triplet"})},
    )
    with pytest.raises(ValueError, match="negative"):
        Pipeline("training", [source, model]).run(tmp_path / "store")
    assert TRAIN_CALLS == []


def test_metadata_and_dataframe_function_bindings(tmp_path: Path) -> None:
    source = Step("source", source_pairs)
    info = Step("info", describe, inputs={"info": DatasetMetadata(source.output)})
    selected = Step(
        "selected",
        consume_dataframe,
        inputs={"dataset": DatasetBinding(source.output, fields={"query": "question"})},
    )
    result = Pipeline("views", [selected, source, info]).run(tmp_path / "store")
    assert result[info].value == 2
    assert result[selected].value == ["query"]


def test_new_sharded_codec_consumes_without_dataframe_materialization(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = Step("source", shard_source)
    selected = Step(
        "selected",
        consume,
        inputs={
            "dataset": DatasetBinding(
                source.output, fields={"query": "question", "positive": "answer"}
            )
        },
    )

    def denied(*args: object, **kwargs: object) -> None:
        raise AssertionError("Table scans must not call read_parquet")

    monkeypatch.setattr("pandas.read_parquet", denied)
    result = Pipeline("shards", [source, selected]).run(tmp_path / "store")
    assert result[selected].value == {"columns": ["positive", "query"], "rows": 2}
    assert result[source].ref.contract == "mivern.forge.table/v1"


def test_mapping_changes_task_identity_but_not_source_identity(tmp_path: Path) -> None:
    source = Step("source", source_pairs, cache="reuse", replay_safe=True)
    first = Step(
        "selected",
        consume,
        inputs={"dataset": DatasetBinding(source.output, fields={"query": "question"})},
        cache="reuse",
        replay_safe=True,
    )
    left = Pipeline("binding", [source, first]).run(tmp_path / "store", run_id="first")
    second = Step(
        "selected",
        consume,
        inputs={"dataset": DatasetBinding(source.output, fields={"positive": "answer"})},
        cache="reuse",
        replay_safe=True,
    )
    right = Pipeline("binding", [source, second]).run(tmp_path / "store", run_id="second")
    assert left[source].ref.identity() == right[source].ref.identity()
    assert left[first].ref.identity() != right[second].ref.identity()


def test_binding_external_dependency_and_generated_name_collision_reject(tmp_path: Path) -> None:
    outside = Step("outside", source_pairs)
    selected = Step("selected", consume, inputs={"dataset": DatasetBinding(outside.output)})
    with pytest.raises(ValueError, match="outside"):
        Pipeline("bad", [selected]).plan(tmp_path / "store")
    source = Step("source", source_pairs)
    selected = Step("selected", consume, inputs={"dataset": DatasetBinding(source.output)})
    collision = Step("selected.dataset.validate", source_pairs)
    with pytest.raises(ValueError, match="conflict"):
        Pipeline("bad", [source, selected, collision]).plan(tmp_path / "store")


def merge_bound(dataset: DatasetInput, right: DatasetInput) -> DataFrame:
    frame = dataset.to_pandas()
    other = right.to_pandas()
    frame["negative"] = list(other["query"])
    return frame


def metadata_fields(info: DatasetDescription, other: DatasetDescription) -> dict[str, str]:
    if list(other.columns) != ["query"]:
        raise ValueError("Nested metadata view was not applied")
    return {"query": "question", "positive": "answer"}


def test_nested_preparation_and_resolver_bindings_are_lowered(tmp_path: Path) -> None:
    source = Step("source", source_pairs)
    other = Step("other", source_pairs)
    right = DatasetBinding(other.output, fields={"query": "question"})
    binding = DatasetBinding(
        source.output,
        prepare=[Preparation(merge_bound, inputs={"right": right})],
        fields=Resolve(metadata_fields, inputs={"other": DatasetMetadata(right)}),
    )
    selected = Step("selected", consume, inputs={"dataset": binding})
    result = Pipeline("nested", [selected, source, other]).run(tmp_path / "store")
    assert result[selected].value == {"columns": ["positive", "query"], "rows": 2}
    assert "selected.dataset.prepare.0.right.validate" in result.outputs
    assert "selected.dataset.resolve.other.describe.input.validate" in result.outputs


def test_inherited_training_implementation_changes_plan_identity(tmp_path: Path) -> None:
    from mivern_forge.config import _PythonReferences

    base = tmp_path / "base_trainer.py"
    custom = tmp_path / "custom_trainer.py"
    template = """from mivern_forge.adapters.base import TrainingAdapter, ModelExport
from mivern_forge.adapters.training.request import TrainingRequest
from pydantic import JsonValue
class Base(TrainingAdapter):
    @property
    def model_capability(self) -> str:
        return "fixture/v1"
    def configuration(self) -> dict[str, JsonValue]:
        return {}
    def train(self, request: TrainingRequest) -> ModelExport:
        raise ValueError("MARKER")
"""
    custom.write_text("from base_trainer import Base\nclass Custom(Base):\n    pass\n")
    keys = []
    for marker in ("one", "two"):
        base.write_text(template.replace("MARKER", marker))
        factory = _PythonReferences(tmp_path, [base]).load("./custom_trainer.py:Custom")
        if not callable(factory):
            raise TypeError("Expected a trainer class")
        adapter = factory()
        if not isinstance(adapter, TrainingAdapter):
            raise TypeError("Expected a training adapter")
        source = Step("source", source_pairs)
        training = Step(
            "training",
            adapter.train,
            inputs={"request": TrainingRequest(DatasetBinding(source.output))},
        )
        keys.append(Pipeline("inherited", [source, training]).plan(tmp_path / "store").key)
    assert keys[0] != keys[1]
