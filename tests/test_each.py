"""One step runs once for every value of a list, as ``each={"file": files.output}``."""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from collections import Counter
from collections.abc import Callable, Mapping
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from typing import Any

import pandas as pd
import pytest
import yaml
from each_steps import clean, length, listed, report, saved_list
from forge_number_fixture import fixture_registry, unexpected_execution

from mivern_forge import Compute, Pipeline, Step, Workspace
from mivern_forge.adapters.base import (
    Adapter,
    CallBinding,
    ModelExport,
    TrainingAdapter,
    current_task_context,
)
from mivern_forge.adapters.training import TrainingRequest
from mivern_forge.compute.targets import Targets
from mivern_forge.config import load_pipeline, load_pipeline_document
from mivern_forge.datasets.table import DatasetInput
from mivern_forge.pipeline.authoring import PartsValue
from mivern_forge.pipeline.bindings import DatasetBinding
from mivern_forge.pipeline.carry import preview_carry
from mivern_forge.pipeline.declarations import export_pipeline
from mivern_forge.pipeline.diagnostics import RunDiagnostics, StepFailure
from mivern_forge.pipeline.identity_environment import SourceInventory
from mivern_forge.pipeline.part_steps import with_part_inputs
from mivern_forge.pipeline.parts import MAX_PARTS, PartList
from mivern_forge.pipeline.runner import LocalRunner
from mivern_forge.pipeline.state import StateStore
from mivern_forge.pruning import plan_prune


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
            "Input file of step r is a file, and its parameter has the type str",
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


def _made(path: Path) -> Counter[str]:
    """Count the attempts of each step and part in a workspace."""
    with closing(sqlite3.connect(path / "control.sqlite")) as db:
        return Counter(name for (name,) in db.execute("SELECT step FROM attempts"))


def _order(path: Path) -> list[str]:
    with closing(sqlite3.connect(path / "control.sqlite")) as db:
        return [name for (name,) in db.execute("SELECT step FROM attempts ORDER BY rowid")]


def _change(path: Path, sql: str) -> None:
    with closing(sqlite3.connect(path / "control.sqlite")) as db, db:
        db.execute(sql)


def _damage(path: Path, run_id: str, name: str) -> None:
    ref = StateStore(path).task(run_id, name)["outputs_json"]
    folder = path / "artifacts" / json.loads(ref)["result"]["path"] / "payload"
    file = next(item for item in folder.iterdir())
    file.chmod(0o644)
    file.write_bytes(b"x" * file.stat().st_size)


@pytest.mark.parametrize("compute", [None, Compute()])
@pytest.mark.parametrize("concurrency", [1, 4])
def test_parts_run_once_and_arrive_in_order(
    tmp_path: Path, concurrency: int, compute: Compute | None
) -> None:
    result = _corpus("b", "a", "b", compute=compute).run(tmp_path, concurrency=concurrency)
    assert result["report"].value == ["b en", "a en", "b en"]
    parts = result["clean"].value
    assert isinstance(parts, list)
    assert [item.path.read_text() for item in parts] == ["b en", "a en", "b en"]
    assert _made(tmp_path) == dict.fromkeys(["files", "clean:0", "clean:1", "clean", "report"], 1)
    assert set(result.outputs) == {"files", "clean", "report"}


def test_the_value_and_the_paths_of_the_output(tmp_path: Path) -> None:
    result = Pipeline("x", [_clean(["b", "a"], length)]).run(tmp_path)["clean"]
    assert result.value == [1, 1]
    output = result.outputs["result"]
    assert isinstance(output, PartsValue)
    assert [part.path.name for part in output.parts] == ["payload"] * 2
    listed = json.loads((output.path / "parts.json").read_text())
    assert listed["artifacts"] == [part.ref.artifact_id for part in output.parts]


@pytest.mark.parametrize("compute", [None, Compute()])
def test_an_empty_list(tmp_path: Path, compute: Compute | None) -> None:
    files = _files()
    cleaned = _clean(files.output)
    result = Pipeline("x", [files, cleaned, _report(cleaned, compute=compute)]).run(tmp_path)
    assert (result["clean"].value, result["report"].value) == ([], [])


def test_a_part_has_the_key_of_the_same_step_with_that_argument(tmp_path: Path) -> None:
    _corpus("a", "b", cache="reuse").run(tmp_path)
    before = _made(tmp_path)
    plain = _clean([], each={}, inputs={"file": "b"}, cache="reuse")
    assert Pipeline("x", [plain]).run(tmp_path)["clean"].path.joinpath("clean.txt").is_file()
    assert _made(tmp_path) == before


@pytest.mark.parametrize("compute", [None, Compute()])
def test_a_reader_has_the_key_of_the_same_step_with_a_list_of_steps(
    tmp_path: Path, compute: Compute | None
) -> None:
    """With the same files, that is. The name of a step counts for the identity of its files."""
    cleaned = _clean(["a", "b", "a"])
    pipeline = Pipeline("x", [cleaned, _report(cleaned, compute=compute)])
    result = pipeline.run(tmp_path)
    parts = result["clean"].outputs["result"]
    assert isinstance(parts, PartsValue)
    refs = {f"cleaned.{index}": part.ref for index, part in enumerate(parts.parts)}
    planned = pipeline._compile_local_plan(tmp_path)[0].steps[-1]
    reader = with_part_inputs(planned, {"clean": PartList.of(["a", "b", "a"])})

    a, b = (Step(name, clean, inputs={"file": name}, replay_safe=True) for name in "ab")
    inputs = {"cleaned": [a.output, b.output, a.output]}
    last = Step("report", report, inputs=inputs, replay_safe=True, compute=compute)
    by_hand = Pipeline("x", [a, b, last])._compile_local_plan(tmp_path)[0].steps[-1]
    assert reader.result_key(refs) == by_hand.result_key(refs)
    assert reader.compute == by_hand.compute


def test_parts_get_the_other_inputs(tmp_path: Path) -> None:
    files, language = _files("a", "b"), Step("language", length, inputs={"file": "abc"})
    cleaned = _clean(files.output, pack, inputs={"size": language.output})
    result = Pipeline("x", [files, language, cleaned]).run(tmp_path)
    assert result["clean"].value == [["a", 3], ["b", 3]]


def pack(file: str, size: int) -> list[object]:
    return [file, size]


def test_a_step_with_each_reads_the_parts_of_another(tmp_path: Path) -> None:
    first = Step("first", length, each={"file": ["a", "bb"]}, replay_safe=True)
    second = _clean(["x", "y"], total, inputs={"sizes": first.output})
    assert Pipeline("x", [first, second]).run(tmp_path)["clean"].value == ["x3", "y3"]


def total(file: str, sizes: list[int]) -> str:
    return f"{file}{sum(sizes)}"


def test_a_new_order_or_a_longer_list_reuses_the_known_parts(tmp_path: Path) -> None:
    _corpus("a", "b", "c", cache="reuse").run(tmp_path, run_id="one")
    result = _corpus("d", "c", "a", "b", cache="reuse").run(tmp_path, run_id="two")
    assert result["report"].value == ["d en", "c en", "a en", "b en"]
    made = _made(tmp_path)
    assert [made[f"clean:{index}"] for index in range(4)] == [2, 1, 1, 0]


def test_a_step_that_never_reuses_makes_every_part_again(tmp_path: Path) -> None:
    for run_id in ("one", "two"):
        _corpus("a", "b", cache="never").run(tmp_path, run_id=run_id)
    assert _made(tmp_path)["clean:1"] == 2


def test_an_ordinary_step_goes_before_the_waiting_parts(tmp_path: Path) -> None:
    files = _files("a", "b", "c")
    quick = Step("quick", length, inputs={"file": "a"}, needs=[files])
    late = Step("late", length, inputs={"file": "a"}, needs=[quick])
    Pipeline("x", [files, _clean(files.output), quick, late]).run(tmp_path)
    assert _order(tmp_path) == ["files", "quick", "late", "clean:0", "clean:1", "clean:2", "clean"]


def in_main_thread(file: str) -> bool:
    return threading.current_thread() is threading.main_thread()


@pytest.mark.parametrize("concurrency", [1, 2])
def test_one_at_a_time_means_the_main_thread(tmp_path: Path, concurrency: int) -> None:
    pipeline = Pipeline("x", [_clean(["a", "b"], in_main_thread)], concurrency=concurrency)
    assert pipeline.run(tmp_path)["clean"].value == [concurrency == 1] * 2


def read(file: str) -> str:
    return Path(file).read_text()


def texts(cleaned: list[str]) -> list[str]:
    return cleaned


def _readers(folder: Path, names: str, **options: Any) -> Pipeline:
    """Read one real file in each part. A part fails until its file is there."""
    folder.mkdir(exist_ok=True)
    cleaned = _clean([str(folder / name) for name in names], read, **options)
    last = Step("report", texts, inputs={"cleaned": cleaned.output}, replay_safe=True)
    return Pipeline("x", [cleaned, last])


def _write(folder: Path, names: str) -> None:
    folder.mkdir(exist_ok=True)
    for name in names:
        (folder / name).write_text(name)


@pytest.mark.parametrize("compute", [None, Compute()])
@pytest.mark.parametrize("concurrency", [1, 3])
def test_a_failed_part_lets_the_others_go_on(
    tmp_path: Path, concurrency: int, compute: Compute | None
) -> None:
    folder, runs = tmp_path / "data", tmp_path / "runs"
    _write(folder, "acd")
    pipeline = _readers(folder, "abcdb", compute=compute)
    with pytest.raises(ValueError) as caught:
        pipeline.run(runs, run_id="r", concurrency=concurrency)
    message = str(caught.value)
    assert message.startswith("2 of 5 parts of step clean failed.\n  Part 1 and 1 equal part, ")
    assert "FileNotFoundError" in message and "3 parts have a saved result." in message
    assert "Resume the run" in message and "use a new run ID" in message
    assert _made(runs) == {f"clean:{index}": 1 for index in range(4)}  # The reader did not start.
    status = StateStore(runs).status("r")
    found = {task["name"]: task["status"] for task in status["tasks"]}
    assert (status["status"], found) == ("failed", {"clean": "failed", "report": "pending"})

    _write(folder, "b")
    result = pipeline.run(runs, run_id="r", resume=True, concurrency=concurrency)
    assert result["report"].value == list("abcdb")
    assert _made(runs) == {
        **{"clean:0": 1, "clean:1": 2, "clean:2": 1, "clean:3": 1},
        **{"clean": 1, "report": 1},
    }


@pytest.mark.parametrize("concurrency", [1, 4])
def test_ten_failed_parts_stop_the_step(tmp_path: Path, concurrency: int) -> None:
    folder, runs = tmp_path / "data", tmp_path / "runs"
    names = "abcdefghijklmnopqrstuvwxyz"
    _write(folder, "az")
    pipeline = _readers(folder, names)
    with pytest.raises(ValueError, match="stops a step after 10 different ones") as caught:
        pipeline.run(runs, run_id="r", concurrency=concurrency)
    assert str(caught.value).count("\n  Part ") == 10
    assert len(_made(runs)) <= 11 + concurrency
    _write(folder, names)
    result = pipeline.run(runs, run_id="r", resume=True, concurrency=concurrency)
    assert result["report"].value == list(names)


def bad(file: str) -> str:
    """Fail at once, or only after ten other parts have failed."""
    if file == "late":
        state = StateStore(current_task_context().workdir.parent.parent)
        while len(state.failed_parts("r", "clean")) < 10:
            time.sleep(0.01)
    raise ValueError(f"{file} is bad")


def test_the_message_counts_a_part_that_fails_after_the_tenth(tmp_path: Path) -> None:
    names = ["late", *(str(index) for index in range(30))]
    pipeline = Pipeline("x", [_clean(names, bad)])
    with pytest.raises(ValueError, match="stops a step after 10 different ones") as caught:
        pipeline.run(tmp_path, run_id="r", concurrency=2)
    failed = StateStore(tmp_path).failed_parts("r", "clean")
    assert "clean:0" in failed and len(failed) == 11
    assert str(caught.value).startswith("11 of 31 parts of step clean failed")


def test_a_failed_part_needs_a_resume_after_a_restart(tmp_path: Path) -> None:
    folder, runs = tmp_path / "data", tmp_path / "runs"
    _write(folder, "a")
    pipeline = _readers(folder, "abc")
    with pytest.raises(ValueError, match="2 of 3 parts of step clean failed"):
        pipeline.run(runs, run_id="r")
    # The state of a Forge process that was killed after the first failure.
    _change(runs, "UPDATE runs SET status='running'")
    _change(runs, "UPDATE tasks SET status='pending', attempt_id=NULL WHERE name='clean:2'")
    _write(folder, "bc")
    with pytest.raises(
        ValueError,
        match=r"(?s)1 of 3 parts of step clean failed.\n  Part 1, [^\n]*/data/b\". .*Resume the run",
    ):
        pipeline.run(runs, run_id="r")
    assert _made(runs)["clean:1"] == 1 and _made(runs)["clean:2"] == 2
    assert pipeline.run(runs, run_id="r", resume=True)["report"].value == list("abc")


def interrupt(file: str) -> str:
    if not Path(file).exists():
        raise KeyboardInterrupt
    return read(file)


def test_ctrl_c_in_a_part_and_a_second_start(tmp_path: Path) -> None:
    folder, runs = tmp_path / "data", tmp_path / "runs"
    _write(folder, "a")
    pipeline = _readers(folder, "abc")
    pipeline.steps = (replace(pipeline.steps[0], operation=interrupt), *pipeline.steps[1:])
    pipeline.steps[1].inputs = {"cleaned": pipeline.steps[0].output}
    with pytest.raises(KeyboardInterrupt):
        pipeline.run(runs, run_id="r")
    assert _order(runs) == ["clean:0", "clean:1"]
    _write(folder, "bc")
    assert pipeline.run(runs, run_id="r")["report"].value == list("abc")
    assert _made(runs)["clean:0"] == 1


@pytest.mark.parametrize("concurrency", [1, 3])
def test_a_cancel_leaves_every_part_an_answer(tmp_path: Path, concurrency: int) -> None:
    folder, runs = tmp_path / "data", tmp_path / "runs"
    _write(folder, "abcdef")
    pipeline = _readers(folder, "abcdef")
    pipeline.steps = (replace(pipeline.steps[0], operation=cancel_at_c), *pipeline.steps[1:])
    pipeline.steps[1].inputs = {"cleaned": pipeline.steps[0].output}
    stopped = pipeline.run(runs, run_id="r", concurrency=concurrency)
    assert stopped.status == "cancelled" and _made(runs)["report"] == 0
    (folder / "done").touch()
    result = pipeline.run(runs, run_id="r", resume=True, concurrency=concurrency)
    assert result["report"].value == list("abcdef")


def cancel_at_c(file: str) -> str:
    path = Path(file)
    if path.name == "c" and not (path.parent / "done").exists():
        StateStore(path.parent.parent / "runs").cancel("r")
        current_task_context().check_cancelled()
    return path.read_text()


def test_the_list_of_a_run_never_changes(tmp_path: Path) -> None:
    source, runs = tmp_path / "list.txt", tmp_path / "runs"
    source.write_text("a b")
    files = Step("files", saved_list, inputs={"file": str(source)}, replay_safe=True)
    cleaned = _clean(files.output, length, cache="reuse")
    pipeline = Pipeline("x", [files, cleaned])
    pipeline.run(runs, run_id="r")
    made = _made(runs)
    _damage(runs, "r", "files")
    source.write_text("b a c")
    with pytest.raises(ValueError, match="another list of 2 values, .* now has 3. .* new run ID"):
        pipeline.run(runs, run_id="r", resume=True)
    assert _made(runs) == made + Counter(["files"])
    status = StateStore(runs).status("r")
    assert len(status["parts"]["clean"]) == 2
    # The step did not fail. This run only cannot go on.
    assert {task["name"]: task["status"] for task in status["tasks"]}["clean"] == "pending"
    assert pipeline.run(runs, run_id="new")["clean"].value == [1, 1, 1]
    assert _made(runs)["clean:2"] == 1 and _made(runs)["clean:0"] == 1


def saved_json(file: str) -> object:
    return json.loads(Path(file).read_text())


def twice(file: int) -> int:
    return file * 2


def test_a_list_with_the_same_values_after_conversion_goes_on(tmp_path: Path) -> None:
    source, runs = tmp_path / "list.json", tmp_path / "runs"
    source.write_text('["1", 2]')
    files = Step("files", saved_json, inputs={"file": str(source)}, replay_safe=True)
    pipeline = Pipeline("x", [files, _clean(files.output, twice)])
    pipeline.run(runs, run_id="r")
    made = _made(runs)
    _damage(runs, "r", "files")
    source.write_text("[1, 2]")
    assert pipeline.run(runs, run_id="r", resume=True)["clean"].value == [2, 4]
    assert _made(runs) == made + Counter(["files"])
    with closing(sqlite3.connect(runs / "control.sqlite")) as db:
        ((saved,),) = db.execute("SELECT source_json FROM part_lists")
    outputs = json.loads(StateStore(runs).task("r", "files")["outputs_json"])
    assert json.loads(saved)["artifact_id"] == outputs["result"]["artifact_id"]


def anything(names: object) -> object:
    return names


@pytest.mark.parametrize(
    ("value", "message"),
    [
        ({"a": 1}, "each of step clean needs a list for file, and it got a dict"),
        (["a", 1], "has a value that does not fit file"),
        ([0] * (MAX_PARTS + 1), "at most 10000 parts"),
    ],
)
def test_a_wrong_list_fails_before_any_part(tmp_path: Path, value: object, message: str) -> None:
    files = Step("files", anything, inputs={"names": value})
    with pytest.raises(ValueError, match=message):
        Pipeline("x", [files, _clean(files.output)]).run(tmp_path, run_id="r")
    assert _made(tmp_path) == {"files": 1}
    tasks = {task["name"]: task["status"] for task in StateStore(tmp_path).status("r")["tasks"]}
    assert tasks == {"files": "succeeded", "clean": "failed"}


@pytest.mark.parametrize("compute", [None, Compute()])
def test_a_resume_makes_only_the_damaged_part_again(
    tmp_path: Path, compute: Compute | None
) -> None:
    pipeline = _corpus("a", "b", "c", compute=compute)
    pipeline.run(tmp_path, run_id="r")
    made = _made(tmp_path)
    _damage(tmp_path, "r", "clean:1")
    result = pipeline.run(tmp_path, run_id="r", resume=True)
    assert result["report"].value == ["a en", "b en", "c en"]
    assert _made(tmp_path) == made + Counter(["clean:1"])


def label(text: str, n: int, stop: str) -> str:
    if Path(stop).exists():
        raise KeyboardInterrupt
    return f"{text}-{n}"


def test_a_part_has_no_value_from_an_input_that_changed(tmp_path: Path) -> None:
    source, stop, runs = tmp_path / "source", tmp_path / "stop", tmp_path / "runs"
    source.write_text("old", encoding="utf-8")
    base = Step("base", read, inputs={"file": str(source)}, replay_safe=True)
    inputs = {"text": base.output, "stop": str(stop)}
    work = Step("work", label, inputs=inputs, each={"n": [1, 2]}, replay_safe=True)
    pipeline = Pipeline("labels", [base, work])
    pipeline.run(runs, run_id="r")
    _damage(runs, "r", "base")
    source.write_text("new", encoding="utf-8")
    stop.touch()
    with pytest.raises(KeyboardInterrupt):
        pipeline.run(runs, run_id="r", resume=True)
    workspace = Workspace(runs)
    for part in (0, 1):
        with pytest.raises(ValueError, match=f"part {part} of step 'work'"):
            workspace.result("r", "work", part=part)
    stop.unlink()
    assert pipeline.run(runs, run_id="r", resume=True)["work"].value == ["new-1", "new-2"]


def damage(workspace: str) -> int:
    _damage(Path(workspace), "r", "clean:0")
    return 1


@pytest.mark.parametrize("compute", [None, Compute()])
def test_the_reader_checks_every_part(tmp_path: Path, compute: Compute | None) -> None:
    cleaned = _clean(["a", "b", "a"])
    harm = Step("harm", damage, inputs={"workspace": str(tmp_path)}, needs=[cleaned])
    last = _report(cleaned, needs=[harm], compute=compute)
    pipeline = Pipeline("x", [cleaned, harm, last])
    with pytest.raises(ValueError, match=r"step clean:0 \(and 1 equal part\) failed its check"):
        pipeline.run(tmp_path, run_id="r")
    assert _made(tmp_path)["report"] == 0
    result = pipeline.run(tmp_path, run_id="r", resume=True)
    assert result["report"].value == ["a en", "b en", "a en"]
    made = _made(tmp_path)
    assert (made["clean:0"], made["clean:1"], made["report"]) == (2, 1, 1)


def test_a_reader_cannot_be_carried_without_its_parts(tmp_path: Path) -> None:
    pipeline = _corpus("a", cache="reuse")
    pipeline.run(tmp_path, run_id="r")
    plan, runner = pipeline._compile_local_plan(tmp_path)
    with pytest.raises(ValueError, match="Step clean cannot be carried, .* Step report read its"):
        preview_carry(plan, runner.state, {"report": "r"})


def test_an_observer_of_completed_steps_hears_no_parts(tmp_path: Path) -> None:
    spec, registry = _corpus("a", "b")._compile(SourceInventory(tmp_path))
    heard: list[str] = []
    LocalRunner(tmp_path, registry).run_spec(
        spec, base_dir=Path.cwd(), on_step_completed=lambda step: heard.append(step.step)
    )
    assert heard == ["files", "clean", "report"]


def test_prune_takes_the_work_of_parts(tmp_path: Path) -> None:
    _corpus("a", "b", compute=Compute()).run(tmp_path, run_id="r")
    preview = plan_prune(StateStore(tmp_path), ["r"], None, Targets())
    steps = Counter(item.step for item in preview.items if item.kind == "work")
    assert steps["clean:0"] == steps["clean:1"] == steps["report"] == 1


def test_the_work_of_the_state_grows_with_the_parts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A query that reads every attempt for each part makes a long list take much longer."""
    steps = 0

    def count_steps() -> int:
        nonlocal steps
        steps += 1
        return 0

    open_database = StateStore._open

    def counted(self: StateStore, mode: str) -> Any:
        database = open_database(self, mode)
        database.set_progress_handler(count_steps, 10)
        return database

    monkeypatch.setattr(StateStore, "_open", counted)
    work: dict[str, list[float]] = {"first": [], "resume": [], "reuse": []}
    for size in (40, 160):
        values = [f"{size}-{index}" for index in range(size)]
        pipeline, runs = (
            Pipeline("x", [_clean(values, length, cache="reuse")]),
            tmp_path / str(size),
        )
        for kind, run_id in (("first", "one"), ("resume", "one"), ("reuse", "two")):
            steps = 0
            pipeline.run(runs, run_id=run_id, resume=kind == "resume")
            work[kind].append(steps / size)
        assert _made(runs).total() == size + 1
    for small, large in work.values():
        assert large < 1.2 * small, work


def test_a_caller_hears_of_a_list_that_forge_cannot_use(tmp_path: Path) -> None:
    files = Step("files", anything, inputs={"names": {"a": 1}})
    spec, registry = Pipeline("x", [files, _clean(files.output)])._compile(
        SourceInventory(tmp_path)
    )
    diagnostics = RunDiagnostics(waiting=lambda steps: None)
    runner = LocalRunner(tmp_path / "runs", registry, diagnostics=diagnostics)
    with pytest.raises(ValueError, match="needs a list for file") as caught:
        runner.run_spec(spec, base_dir=Path.cwd(), run_id="r")
    assert diagnostics.failures() == ((caught.value, StepFailure("clean", "r", worker=True)),)


def test_a_caller_hears_one_failure_for_the_step(tmp_path: Path) -> None:
    folder = tmp_path / "data"
    spec, registry = _readers(folder, "abc")._compile(SourceInventory(tmp_path))
    diagnostics = RunDiagnostics(waiting=lambda steps: None)
    runner = LocalRunner(tmp_path / "runs", registry, diagnostics=diagnostics)
    with pytest.raises(ValueError, match="3 of 3 parts of step clean failed") as caught:
        runner.run_spec(spec, base_dir=Path.cwd(), run_id="r")
    ((error, failure),) = diagnostics.failures()
    assert error is caught.value and failure == StepFailure("clean", "r", worker=True)
    assert isinstance(caught.value.__cause__, FileNotFoundError)


def spoil(workspace: str) -> int:
    _damage(Path(workspace), "r", "size")
    return 1


@pytest.mark.parametrize("compute", [None, Compute()])
def test_a_bad_external_input_of_all_parts_stops_the_run(
    tmp_path: Path, compute: Compute | None
) -> None:
    result = Pipeline("x", [Step("size", length, inputs={"file": "abc"})]).run(tmp_path, run_id="r")
    harm = Step("harm", spoil, inputs={"workspace": str(tmp_path)})  # Planning reads the file too.
    inputs = {"size": result["size"].ref}
    cleaned = _clean(["a", "b"], pack, inputs=inputs, needs=[harm], compute=compute)
    with pytest.raises(ValueError, match="Unverified artifact"):
        Pipeline("y", [harm, cleaned]).run(tmp_path, run_id="s")
    assert _made(tmp_path) == {"size": 1, "harm": 1}
