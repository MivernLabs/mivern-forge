from __future__ import annotations

import json
import sys
from collections.abc import Callable, Iterator
from pathlib import Path
from types import ModuleType

import pytest
from pandas import DataFrame
from pydantic import JsonValue, ValidationError

from mivern_forge.adapters.base import CallBinding, task_context
from mivern_forge.adapters.training import (
    SentenceTransformersAdapter,
    SentenceTransformersTrainConfig,
    TrainingRequest,
)
from mivern_forge.datasets.table import DatasetInput
from mivern_forge.pipeline.operations import TaskContext


def _model(root: Path) -> Path:
    source = root / "source"
    source.mkdir()
    (source / "modules.json").write_text("[]")
    (source / "model.safetensors").write_bytes(b"authored-model")
    return source


def _context(
    root: Path, binding: CallBinding, check: Callable[[], None] | None = None
) -> TaskContext:
    return TaskContext(
        workdir=root,
        inputs={},
        input_refs={},
        input_manifests={},
        semantic_parameters={"binding": binding.semantic},
        log=lambda message: None,
        check_cancelled=check or (lambda: None),
    )


def _dataset(*, negative: bool = True) -> DatasetInput:
    rows: dict[str, list[str]] = {
        "question": ["find sort", "find map"],
        "answer": ["sorted(xs)", "map(f, xs)"],
        "extra": ["retain one", "retain two"],
    }
    if negative:
        rows["wrong"] = ["map(f, xs)", "sorted(xs)"]
    source = DatasetInput.from_dataframe(DataFrame(rows))
    fields = {"query": "question", "positive": "answer"}
    if negative:
        fields["negative"] = "wrong"
    return source.select(fields)


def _inject_training(monkeypatch: pytest.MonkeyPatch) -> dict[str, object]:
    calls: dict[str, object] = {}

    class FakeDataset:
        @staticmethod
        def from_generator(
            generate: Callable[[], Iterator[dict[str, str]]], **kwargs: object
        ) -> list[dict[str, str]]:
            rows = list(generate())
            calls["rows"] = rows
            calls["dataset_args"] = kwargs
            return rows

    class FakeModel:
        def __init__(self, path: str, **kwargs: object) -> None:
            calls["load"] = {"path": path, **kwargs}
            assert (Path(path) / "model.safetensors").read_bytes() == b"authored-model"

        def save_pretrained(self, path: str, *, safe_serialization: bool) -> None:
            calls["safe_serialization"] = safe_serialization
            Path(path).mkdir()
            (Path(path) / "model.safetensors").write_bytes(b"trained-model")
            (Path(path) / "modules.json").write_text("[]")

    class FakeArguments:
        def __init__(self, **kwargs: object) -> None:
            calls["arguments"] = kwargs

    class FakeTrainer:
        def __init__(self, **kwargs: object) -> None:
            calls["trainer"] = kwargs

        def train(self, *, resume_from_checkpoint: bool) -> None:
            calls["resume"] = resume_from_checkpoint

    class FakeMNRL:
        def __init__(self, model: object) -> None:
            calls["loss"] = "mnrl"

    class FakeTriplet:
        def __init__(self, model: object) -> None:
            calls["loss"] = "triplet"

    datasets = ModuleType("datasets")
    datasets.__dict__["Dataset"] = FakeDataset
    transformers = ModuleType("sentence_transformers")
    losses = ModuleType("sentence_transformers.losses")
    losses.__dict__.update(MultipleNegativesRankingLoss=FakeMNRL, TripletLoss=FakeTriplet)
    transformers.__dict__.update(
        SentenceTransformer=FakeModel,
        SentenceTransformerTrainer=FakeTrainer,
        SentenceTransformerTrainingArguments=FakeArguments,
        losses=losses,
    )
    monkeypatch.setitem(sys.modules, "datasets", datasets)
    monkeypatch.setitem(sys.modules, "sentence_transformers", transformers)
    return calls


@pytest.mark.parametrize(
    ("objective", "roles"),
    [
        ("mnrl", {"query", "positive"}),
        ("mnrl_hard_negatives", {"query", "positive", "negative"}),
        ("triplet", {"query", "positive", "negative"}),
    ],
)
def test_requirements_follow_objective(objective: str, roles: set[str]) -> None:
    adapter = SentenceTransformersAdapter("local")
    requirements = adapter.requirements("train", {"recipe": {"objective": objective}})
    assert set(requirements["dataset"].roles) == roles
    assert all(role.kind == "text" for role in requirements["dataset"].roles.values())
    assert adapter.requirements("fine_tune", {}) == {}
    assert adapter.cache == "never" and not adapter.replay_safe


@pytest.mark.parametrize(
    "recipe",
    [
        {"objective": "unknown"},
        {"epochs": 0},
        {"epochs": float("nan")},
        {"batch_size": 1},
        {"batch_size": True},
        {"max_steps": 0},
        {"learning_rate": float("inf")},
        {"learning_rate": 0},
        {"warmup_ratio": 1.1},
        {"seed": -1},
        {"resume_from": "checkpoint"},
        {"negative_format": "text_list"},
    ],
)
def test_recipe_is_strict_and_rejects_unsupported_policy(recipe: dict[str, JsonValue]) -> None:
    with pytest.raises(ValidationError):
        SentenceTransformersAdapter("local").requirements("train", {"recipe": recipe})


def test_recipe_and_model_changes_affect_binding(tmp_path: Path) -> None:
    source = _model(tmp_path)
    adapter = SentenceTransformersAdapter(str(source))
    default = adapter.bind("train", {}, tmp_path)
    changed = adapter.bind("train", {"recipe": {"learning_rate": 1e-4}}, tmp_path)
    assert default.semantic != changed.semantic
    assert default.arguments == {
        "recipe": SentenceTransformersTrainConfig().model_dump(mode="json")
    }
    (source / "model.safetensors").write_bytes(b"another-model")
    assert adapter.bind("train", {}, tmp_path).semantic != default.semantic


@pytest.mark.parametrize("objective", ["mnrl", "mnrl_hard_negatives", "triplet"])
def test_train_owns_streamed_conversion_loss_and_safe_export(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, objective: str
) -> None:
    source = _model(tmp_path)
    adapter = SentenceTransformersAdapter(str(source))
    recipe: dict[str, JsonValue] = {
        "objective": objective,
        "epochs": 2.0,
        "batch_size": 4,
        "max_steps": 3,
        "learning_rate": 1e-4,
        "warmup_ratio": 0.2,
        "seed": 7,
    }
    binding = adapter.bind("train", {"recipe": recipe}, tmp_path)
    context = _context(tmp_path / "work", binding)
    dataset = _dataset()
    before = dataset.to_pandas().copy(deep=True)
    calls = _inject_training(monkeypatch)
    with task_context(context, binding):
        exported = adapter.train(TrainingRequest(dataset, recipe))
    assert exported.path == context.workdir / "model-export"
    assert (exported.path / "model.safetensors").read_bytes() == b"trained-model"
    expected = [
        {"anchor": "find sort", "positive": "sorted(xs)"},
        {"anchor": "find map", "positive": "map(f, xs)"},
    ]
    if objective != "mnrl":
        expected[0]["negative"] = "map(f, xs)"
        expected[1]["negative"] = "sorted(xs)"
    assert calls["rows"] == expected
    assert calls["loss"] == ("triplet" if objective == "triplet" else "mnrl")
    assert calls["resume"] is False and calls["safe_serialization"] is True
    assert calls["load"] == {
        "path": str(context.workdir / "model-input"),
        "device": "cpu",
        "local_files_only": True,
        "trust_remote_code": False,
    }
    assert calls["arguments"] == {
        "output_dir": str(context.workdir / "trainer"),
        "num_train_epochs": 2.0,
        "per_device_train_batch_size": 4,
        "max_steps": 3,
        "learning_rate": 1e-4,
        "warmup_ratio": 0.2,
        "seed": 7,
        "save_strategy": "no",
        "report_to": [],
        "push_to_hub": False,
        "use_cpu": True,
    }
    dataset_args = calls["dataset_args"]
    assert isinstance(dataset_args, dict)
    assert dataset_args["cache_dir"] == str(context.workdir / "dataset-cache")
    assert dataset_args["keep_in_memory"] is False
    assert len(str(dataset_args["fingerprint"])) == 32
    assert dataset.to_pandas().equals(before)
    assert json.loads((source / "modules.json").read_text()) == []


@pytest.mark.parametrize(
    "values",
    [
        {"query": ["a", "b"], "positive": ["aa", ""]},
        {"query": ["a", None], "positive": ["aa", "bb"]},
        {"query": ["a", "b"], "positive": [1, 2]},
        {"query": ["a", "b"], "positive": ["aa", "bb"], "negative": [["x"], ["y"]]},
    ],
)
def test_invalid_effective_values_fail_before_model_loader(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, values: dict[str, list[object]]
) -> None:
    adapter = SentenceTransformersAdapter(str(_model(tmp_path)))
    recipe: dict[str, JsonValue] = (
        {"objective": "mnrl_hard_negatives"} if "negative" in values else {}
    )
    binding = adapter.bind("train", {"recipe": recipe}, tmp_path)
    calls = _inject_training(monkeypatch)
    dataset = DatasetInput.from_dataframe(DataFrame(values))
    with task_context(_context(tmp_path / "work", binding), binding):
        with pytest.raises(ValueError, match="nonempty text"):
            adapter.train(TrainingRequest(dataset, recipe))
    assert calls == {}
    assert not (tmp_path / "work").exists()


def test_bound_model_and_recipe_rechecked_before_loader(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = _model(tmp_path)
    adapter = SentenceTransformersAdapter(str(source))
    binding = adapter.bind("train", {}, tmp_path)
    calls = _inject_training(monkeypatch)
    with task_context(_context(tmp_path / "recipe-work", binding), binding):
        with pytest.raises(ValueError, match="bound pins"):
            adapter.train(TrainingRequest(_dataset(), {"seed": 7}))
    (source / "model.safetensors").write_bytes(b"mutated-model")
    with task_context(_context(tmp_path / "model-work", binding), binding):
        with pytest.raises(ValueError, match="bound pins"):
            adapter.train(TrainingRequest(_dataset()))
    assert calls == {}


def test_unresolved_requests_and_insufficient_examples_rejected(tmp_path: Path) -> None:
    adapter = SentenceTransformersAdapter(str(_model(tmp_path)))
    with pytest.raises(ValueError, match="resolved DatasetInput"):
        adapter.train(TrainingRequest("upstream-reference"))
    binding = adapter.bind("train", {}, tmp_path)
    one = DatasetInput.from_dataframe(DataFrame({"query": ["q"], "positive": ["p"]}))
    with task_context(_context(tmp_path / "work", binding), binding):
        with pytest.raises(ValueError, match="at least 2"):
            adapter.train(TrainingRequest(one))


def test_pydantic_recipe_is_revalidated_before_serialization(tmp_path: Path) -> None:
    adapter = SentenceTransformersAdapter(str(_model(tmp_path)))
    binding = adapter.bind("train", {}, tmp_path)
    forged = SentenceTransformersTrainConfig.model_construct(learning_rate=float("nan"))
    with task_context(_context(tmp_path / "work", binding), binding):
        with pytest.raises(ValidationError):
            adapter.train(TrainingRequest(_dataset(), forged))
