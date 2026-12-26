"""One step runs once for every value of a list, as ``each={"file": files.output}``."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

import pandas as pd
import pytest
import yaml
from forge_number_fixture import fixture_registry, unexpected_execution

from mivern_forge import Compute, FileExport, Pipeline, Step
from mivern_forge.adapters.base import (
    Adapter,
    CallBinding,
    ModelExport,
    TrainingAdapter,
    current_task_context,
)
from mivern_forge.adapters.training import TrainingRequest
from mivern_forge.config import load_pipeline, load_pipeline_document
from mivern_forge.datasets.table import DatasetInput
from mivern_forge.pipeline.bindings import DatasetBinding
from mivern_forge.pipeline.carry import preview_carry
from mivern_forge.pipeline.declarations import export_pipeline
from mivern_forge.pipeline.parts import MAX_PARTS
from mivern_forge.pipeline.state import StateStore


def listed(names: list[str]) -> list[str]:
    return names


def clean(file: str, language: str = "en") -> FileExport:
    path = current_task_context().workdir / "clean.txt"
    path.write_text(f"{file} {language}")
    return FileExport(path)


def report(cleaned: list[Path]) -> list[str]:
    return [path.read_text() for path in cleaned]


def _files(*names: str) -> Step:
    return Step("files", listed, inputs={"names": list(names)}, replay_safe=True)


def _clean(values: object, operation: Any = clean, **options: Any) -> Step:
    return Step("clean", operation, **{"each": {"file": values}, "replay_safe": True, **options})


def _corpus(*names: str, **options: Any) -> Pipeline:
    """Clean each of these files, and read all the results in one step."""
    files = _files(*names)
    cleaned = _clean(files.output, **options)
    return Pipeline("corpus", [files, cleaned, _report(cleaned)])


def _report(cleaned: Step, **options: Any) -> Step:
    return Step("report", report, inputs={"cleaned": cleaned.output}, replay_safe=True, **options)


def test_the_plan_has_one_entry_with_the_reference(tmp_path: Path) -> None:
    plan = _corpus("a", "b").plan(tmp_path)
    assert [step.name for step in plan.steps] == ["files", "clean", "report"]
    entry = plan.snapshot["steps"]["clean"]
    assert entry["each"] == {"file": "step://files/result"}
    assert (entry["inputs"], entry["needs"]) == ({}, ["files"])
    assert all("each" not in plan.snapshot["steps"][name] for name in ("files", "report"))


def test_each_counts_for_the_plan_key(tmp_path: Path) -> None:
    lists: list[object] = [["a"], ["a", "b"], ["b", "a"], []]
    plans = [Pipeline("x", [_clean(values)]).plan(tmp_path) for values in lists]
    assert [plan.snapshot["steps"]["clean"]["each"]["file"] for plan in plans] == lists
    plain = Pipeline("x", [_clean([], each={}, inputs={"file": "a"})]).plan(tmp_path)
    assert len({plan.key for plan in (*plans, plain)}) == 5


def test_python_yaml_and_export_agree(tmp_path: Path) -> None:
    (tmp_path / "steps.py").write_text(
        "def files() -> list[str]:\n    return ['a', 'b']\n\n"
        "def clean(file: str, language: str) -> str:\n    return file + language\n\n"
        "def report(cleaned: list[str]) -> list[str]:\n    return cleaned\n"
    )
    document = """
apiVersion: mivern.forge/v1
kind: Pipeline
name: x
steps:
  files: {operation: {python: "./steps.py:files"}}
  clean:
    operation: {python: "./steps.py:clean"}
    each: {file: LIST}
    inputs: {language: en}
    replay_safe: true
  report:
    operation: {python: "./steps.py:report"}
    inputs: {cleaned: step://clean/result}
"""
    for name, written in (("ref", "step://files/result"), ("literal", "[a, b]")):
        path = tmp_path / f"{name}.yaml"
        path.write_text(document.replace("LIST", written))
        loaded = load_pipeline(path)
        functions = {step.name: step.operation for step in loaded.steps}
        files = Step("files", functions["files"])
        values: object = files.output if name == "ref" else ["a", "b"]
        each = Step(
            "clean",
            functions["clean"],
            each={"file": values},
            inputs={"language": "en"},
            replay_safe=True,
        )
        last = Step("report", functions["report"], inputs={"cleaned": each.output})
        written_pipeline = Pipeline("x", [files, each, last], base_dir=tmp_path)
        exported = export_pipeline(written_pipeline)
        assert exported["steps"]["clean"]["each"] == {  # type: ignore[index, call-overload]
            "file": yaml.safe_load(written)
        }
        again = load_pipeline_document(exported, base_dir=tmp_path)
        export_pipeline(loaded)  # It compares the graph with the document.
        keys = {item.plan(tmp_path / "runs").key for item in (loaded, written_pipeline, again)}
        assert len(keys) == 1


class Tool(Adapter):
    """It keeps the binding of its base class."""

    def configuration(self) -> dict[str, Any]:
        return {}

    def clean(self, file: str) -> str:
        return file


class Bound(Tool):
    def bind(self, method: str, arguments: Mapping[str, Any], base_dir: Path) -> CallBinding:
        return CallBinding(dict(arguments), {"size": len(arguments["file"])})


def frame(value: str) -> pd.DataFrame:
    return pd.DataFrame({"text": [value]})


def train(data: DatasetInput) -> int:
    return 1


def read_model(file: ModelExport) -> str:
    return ""


class Trainer(TrainingAdapter):
    model_capability = "none"

    def configuration(self) -> dict[str, Any]:
        return {}

    def train(self, request: TrainingRequest) -> ModelExport:
        raise AssertionError


def pair(cleaned: tuple[Path, ...]) -> int:
    return 0


@pytest.mark.parametrize(
    ("step", "message"),
    [
        (lambda f: _clean(f, inputs={"file": "a"}), "has file in each and in inputs"),
        (lambda f: _clean(f, replay_safe=False), "it needs replay_safe=True"),
        (lambda f: _clean(f, each={"file": f, "language": f}), "names one parameter"),
        (lambda f: _clean(f, each=["a"]), "names one parameter"),
        (lambda f: _clean(f, each={"other": f}), "missing a required argument: 'file'"),
        (lambda f: _clean("a"), "needs a list of plain values"),
        (lambda f: _clean([f]), "needs a list of plain values"),
        (lambda f: _clean(DatasetBinding(f)), "needs a list of plain values"),
        (lambda f: _clean(["a", 1]), "does not fit file. "),
        (lambda f: _clean(["a"] * (MAX_PARTS + 1)), "at most 10000 parts"),
        (lambda f: _clean(["a" * 1024 * 1024]), "exceeds 1 MiB"),
        (lambda f: _clean(f, operation=Bound().clean), "not possible with Bound"),
        (lambda f: _clean(["a"], operation=read_model), "JSON value, and the parameter has"),
        (lambda f: _clean(Step("away", listed).output), "outside the pipeline"),
    ],
)
def test_wrong_each_fails_at_planning(
    tmp_path: Path, step: Callable[[object], Step], message: str
) -> None:
    files = _files("a")
    with pytest.raises((ValueError, TypeError), match=message):
        Pipeline("x", [files, step(files.output)]).plan(tmp_path / "runs")
    assert not (tmp_path / "runs").exists()


def test_an_adapter_without_its_own_bind_takes_each(tmp_path: Path) -> None:
    plan = Pipeline("x", [_clean(["a"], Tool().clean)]).plan(tmp_path)
    assert plan.snapshot["steps"]["clean"]["each"] == {"file": ["a"]}


@pytest.mark.parametrize(
    ("reader", "message"),
    [
        (lambda c: Step("r", clean, inputs={"file": c}), "such as list"),
        (lambda c: Step("r", pair, inputs={"cleaned": c}), "such as list"),
        (lambda c: Step("r", report, inputs={"cleaned": [c]}), "cannot be an entry of the list"),
        (lambda c: Step("r", train, inputs={"data": DatasetBinding(c)}), "cannot be a dataset"),
        (
            lambda c: Step("r", Trainer().train, inputs={"request": TrainingRequest(c)}),
            "cannot be a dataset",
        ),
        (
            lambda c: Step("r", clean, each={"file": c}, replay_safe=True),
            "takes the output of step clean, which has each too",
        ),
    ],
)
def test_wrong_readers_fail_at_planning(
    tmp_path: Path, reader: Callable[[object], Step], message: str
) -> None:
    cleaned = _clean(["a"])
    with pytest.raises(ValueError, match=message):
        Pipeline("x", [cleaned, reader(cleaned.output)]).plan(tmp_path)


def test_a_file_is_no_list(tmp_path: Path) -> None:
    first = Step("first", clean, inputs={"file": "a"})
    with pytest.raises(ValueError, match="needs a list that step first returns as JSON"):
        Pipeline("x", [first, _clean(first.output)]).plan(tmp_path)


def test_registered_operations_take_no_part_in_each(tmp_path: Path) -> None:
    registry = fixture_registry(unexpected_execution)
    operation = registry.require("example.number@1")
    step = Step("clean", operation, each={"value": [1]}, params={"value": 1}, replay_safe=True)
    with pytest.raises(ValueError, match="the step has a registered operation"):
        Pipeline("x", [step], registry=registry).plan(tmp_path)
    cleaned = _clean(["a"])
    reader = Step("r", operation, inputs={"cleaned": cleaned.output}, params={"value": 1})
    with pytest.raises(ValueError, match="the registered operation of step r cannot take a list"):
        Pipeline("x", [cleaned, reader], registry=registry).plan(tmp_path)


def test_a_carry_of_each_is_refused(tmp_path: Path) -> None:
    plan = _corpus("a").plan(tmp_path)
    with pytest.raises(ValueError, match="Step clean cannot be carried, because it has each"):
        preview_carry(plan, StateStore(tmp_path), {"clean": "earlier"})


@pytest.mark.parametrize("compute", [None, Compute()])
def test_a_run_is_refused_for_now(tmp_path: Path, compute: Compute | None) -> None:
    with pytest.raises(ValueError, match="Step clean has each. .* cannot run one yet"):
        _corpus("a", compute=compute).run(tmp_path / "runs")
    assert not (tmp_path / "runs" / "control.sqlite").exists()
