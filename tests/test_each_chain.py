"""A step with ``each`` over the results of another step with ``each``."""

from __future__ import annotations

import json
import sqlite3
from collections import Counter
from collections.abc import Callable
from contextlib import closing
from pathlib import Path
from typing import Any

import pandas as pd
import pytest
from each_steps import clean, count_words, listed, lower, report
from pydantic import JsonValue

from mivern_forge import (
    Compute,
    DirectoryExport,
    Evaluation,
    FileExport,
    Metric,
    Pipeline,
    Score,
    Step,
    Workspace,
)
from mivern_forge.adapters.base import ModelExport, current_task_context
from mivern_forge.config import load_pipeline
from mivern_forge.datasets.table import DatasetInput, TableExport
from mivern_forge.pipeline.declarations import export_pipeline
from mivern_forge.pipeline.state import StateStore
from mivern_forge.pipeline.values import PORTS


def _each(name: str, operation: Callable[..., object], **options: Any) -> Step:
    return Step(name, operation, replay_safe=True, **options)


def _made(path: Path, run_id: str | None = None) -> Counter[str]:
    """Count the attempts of each step and part."""
    with closing(sqlite3.connect(path / "control.sqlite")) as db:
        rows = db.execute("SELECT step FROM attempts WHERE ? IN (run_id, '')", (run_id or "",))
        return Counter(name for (name,) in rows)


def _parts(path: Path, run_id: str) -> list[str]:
    return sorted(name for name in _made(path, run_id) if ":" in name)


def _damage(path: Path, run_id: str, name: str) -> None:
    ref = StateStore(path).task(run_id, name)["outputs_json"]
    folder = path / "artifacts" / json.loads(ref)["result"]["path"] / "payload"
    (file,) = folder.iterdir()
    file.chmod(0o644)
    file.write_bytes(b"x" * file.stat().st_size)


def _chain(*names: str, **options: Any) -> Pipeline:
    """Clean each file, count the words of each cleaned file, and read all the counts."""
    files = Step("files", listed, inputs={"names": list(names)}, replay_safe=True)
    cleaned = _each("clean", clean, each={"file": files.output}, cache="reuse", **options)
    counts = _each("count", count_words, each={"path": cleaned.output}, cache="reuse", **options)
    return Pipeline("chain", [files, cleaned, counts, _total(counts)])


def _total(counts: Step) -> Step:
    return Step("total", total, inputs={"counts": counts.output}, replay_safe=True)


def total(counts: list[int]) -> list[int]:
    return counts


def benchmark() -> FileExport:
    path = current_task_context().workdir / "data.txt"
    path.write_text("shared")
    return FileExport(path)


def make_json(file: str, data: Path) -> dict[str, int]:
    return {"size": len(file)}


def read_json(result: dict[str, int]) -> int:
    return result["size"]


def make_text(file: str, data: Path) -> str:
    return file


def read_text(result: str) -> int:
    return len(result)


def make_file(file: str, data: Path) -> FileExport:
    path = current_task_context().workdir / "file.txt"
    path.write_text(file)
    return FileExport(path)


def read_file(result: Path) -> int:
    return len(result.read_text())


def make_folder(file: str, data: Path) -> DirectoryExport:
    path = current_task_context().workdir / "folder"
    path.mkdir()
    (path / "file.txt").write_text(file)
    return DirectoryExport(path)


def read_folder(result: Path) -> int:
    return len((result / "file.txt").read_text())


def make_model(file: str, data: Path) -> ModelExport:
    return ModelExport(make_folder(file, data).path)


def read_model(result: ModelExport) -> int:
    return read_folder(result.path)


def make_frame(file: str, data: Path) -> pd.DataFrame:
    return pd.DataFrame({"text": list(file)})


def make_table(file: str, data: Path) -> TableExport:
    path = current_task_context().workdir / "table"
    path.mkdir()
    make_frame(file, data).to_parquet(path / "part.parquet", index=False)
    return TableExport(path)


def read_table(result: DatasetInput) -> int:
    return len(result.to_pandas())


def make_evaluation(file: str, data: Path) -> Evaluation:
    score = Score(Metric("size", "1", True), float(len(file)), evaluated=1, expected=1)
    return Evaluation(benchmark="data", settings={}, scores=[score])


def read_evaluation(result: Evaluation) -> int:
    value = result.scores[0].value
    assert value is not None
    return int(value)


@pytest.mark.parametrize("compute", [None, Compute()])
@pytest.mark.parametrize(
    ("make", "read"),
    [
        (make_json, read_json),
        (make_text, read_text),
        (make_file, read_file),
        (make_folder, read_folder),
        (make_model, read_model),
        (make_frame, read_table),
        (make_table, read_table),
        (make_evaluation, read_evaluation),
    ],
)
def test_each_kind_of_result_reaches_its_part(
    tmp_path: Path,
    make: Callable[..., object],
    read: Callable[..., object],
    compute: Compute | None,
) -> None:
    data = Step("data", benchmark)
    made = _each("make", make, each={"file": ["a", "ccc"]}, inputs={"data": data.output})
    made.compute = compute
    reader = _each("read", read, each={"result": made.output}, compute=compute)
    assert Pipeline("x", [data, made, reader]).run(tmp_path)["read"].value == [1, 3]


def test_the_plan_has_the_reference_and_the_type_of_one_result(tmp_path: Path) -> None:
    steps = _chain("a").plan(tmp_path).snapshot["steps"]
    chained = steps["count"]
    assert chained["each"] == {"path": "step://clean/result"}
    assert (chained["inputs"], chained["needs"]) == ({}, ["clean"])
    assert chained["operation"]["inputs"] == {"path": PORTS["file"].model_dump()}
    # A step whose list has plain values keeps the entry, and so the keys, that it always had.
    assert steps["clean"]["operation"]["inputs"] == {}


def test_python_yaml_and_export_agree(tmp_path: Path) -> None:
    (tmp_path / "steps.py").write_text(
        "def clean(file: str) -> str:\n    return file.upper()\n\n"
        "def size(shard: str) -> int:\n    return len(shard)\n"
    )
    path = tmp_path / "chain.yaml"
    path.write_text(
        "apiVersion: mivern.forge/v1\nkind: Pipeline\nname: x\nsteps:\n"
        '  clean: {operation: {python: "./steps.py:clean"}, each: {file: [a, bb]}, '
        "replay_safe: true}\n"
        '  size: {operation: {python: "./steps.py:size"}, each: {shard: step://clean/result}, '
        "replay_safe: true}\n"
    )
    loaded = load_pipeline(path)
    functions = {step.name: step.operation for step in loaded.steps}
    cleaned = Step("clean", functions["clean"], each={"file": ["a", "bb"]}, replay_safe=True)
    size = Step("size", functions["size"], each={"shard": cleaned.output}, replay_safe=True)
    written = Pipeline("x", [cleaned, size], base_dir=tmp_path)
    assert written.plan(tmp_path / "runs").key == loaded.plan(tmp_path / "runs").key
    exported: Any = export_pipeline(written)
    assert exported["steps"]["size"]["each"] == {"shard": "step://clean/result"}
    assert written.run(tmp_path / "runs")["size"].value == [1, 2]


@pytest.mark.parametrize("concurrency", [1, 4])
def test_a_change_repeats_only_its_own_parts(tmp_path: Path, concurrency: int) -> None:
    def run(run_id: str, *names: str) -> object:
        return _chain(*names).run(tmp_path, run_id=run_id, concurrency=concurrency)["total"].value

    assert run("one", "a", "b c", "a", "d") == [2, 3, 2, 2]
    assert _parts(tmp_path, "one") == [
        *("clean:0", "clean:1", "clean:3"),
        *("count:0", "count:1", "count:3"),
    ]
    # Another order and more values. Only the two new values run, each in both steps.
    assert run("two", "d", "x y z", "a", "b c", "e") == [2, 4, 2, 3, 2]
    assert _parts(tmp_path, "two") == ["clean:1", "clean:4", "count:1", "count:4"]
    assert run("three", "e", "a") == [2, 2]
    assert _parts(tmp_path, "three") == []


def test_another_second_step_repeats_no_first_part(tmp_path: Path) -> None:
    _chain("a", "b").run(tmp_path, run_id="one")
    cleaned = _each("clean", clean, each={"file": ["a", "b"]}, cache="reuse")
    lowered = _each("count", lower, each={"path": cleaned.output})
    result = Pipeline("chain", [cleaned, lowered]).run(tmp_path, run_id="two")
    assert result["count"].value == ["a en", "b en"]
    assert _parts(tmp_path, "two") == ["count:0", "count:1"]


@pytest.mark.parametrize("compute", [None, Compute()])
def test_a_part_has_the_key_of_the_same_step_with_that_input(
    tmp_path: Path, compute: Compute | None
) -> None:
    chain = _chain("a", compute=compute)
    chain.run(tmp_path, run_id="one")
    one = Step("clean", clean, inputs={"file": "a"}, replay_safe=True, compute=compute)
    two = Step("count", count_words, inputs={"path": one.output}, replay_safe=True, compute=compute)
    Pipeline("by hand", [one, two]).run(tmp_path, run_id="two")
    state = StateStore(tmp_path)
    for step in ("clean", "count"):
        by_hand, part = state.task("two", step), state.task("one", f"{step}:0")
        assert by_hand["task_key"] == part["task_key"]


def suffix(text: str, end: str = "!") -> str:
    return text + end


def count_all(text: str, all_of_them: list[str]) -> list[object]:
    return [text, len(all_of_them)]


def join(texts: list[str], others: list[list[object]]) -> list[object]:
    return [texts, others]


def test_three_steps_a_second_input_and_two_readers(tmp_path: Path) -> None:
    end = Step("end", suffix, inputs={"text": "", "end": "?"})
    first = _each("first", suffix, each={"text": ["a", "b", "a"]})
    second = _each("second", suffix, each={"text": first.output}, inputs={"end": end.output})
    third = _each("third", suffix, each={"text": second.output})
    # The other reader of the first step gets one of its results, and the list of all of them.
    other = _each(
        "other", count_all, each={"text": first.output}, inputs={"all_of_them": first.output}
    )
    last = Step("last", join, inputs={"texts": third.output, "others": other.output})
    result = Pipeline("x", [end, first, second, third, other, last]).run(tmp_path, run_id="r")
    assert result["last"].value == [
        ["a!?!", "b!?!", "a!?!"],
        [["a!", 3], ["b!", 3], ["a!", 3]],
    ]
    names = ("first", "second", "third", "other")
    assert _parts(tmp_path, "r") == sorted(f"{name}:{index}" for name in names for index in (0, 1))
    # Every step of the chain shows the values that the user wrote.
    record = Workspace(tmp_path).run("r")
    for name in names:
        parts = record.steps[name].parts
        assert parts is not None and parts.values == ("a", "b", "a")


@pytest.mark.parametrize("compute", [None, Compute()])
def test_an_empty_list(tmp_path: Path, compute: Compute | None) -> None:
    result = _chain(compute=compute).run(tmp_path)
    assert (result["count"].value, result["total"].value) == ([], [])


def letters(word: str) -> list[str]:
    return list(word)


def size(letters: list[str]) -> int:
    return len(letters)


def test_a_part_gets_the_whole_list_that_a_part_returned(tmp_path: Path) -> None:
    first = _each("first", letters, each={"word": ["ab", "cde"]})
    second = _each("second", size, each={"letters": first.output})
    assert Pipeline("x", [first, second]).run(tmp_path)["second"].value == [2, 3]


def wrong_type(path: str) -> int:
    return 0


def whole_list(path: list[Path]) -> int:
    return 0


@pytest.mark.parametrize("reader", [wrong_type, read_model, read_table, whole_list])
def test_a_wrong_type_fails_at_planning(tmp_path: Path, reader: Callable[..., object]) -> None:
    cleaned = _each("clean", clean, each={"file": ["a"]})
    parameter = "path" if reader in (wrong_type, whole_list) else "result"
    read = _each("read", reader, each={parameter: cleaned.output})
    message = f"Input {parameter} of step read is a file, and its parameter has the type"
    with pytest.raises(ValueError, match=message):
        Pipeline("x", [cleaned, read]).plan(tmp_path)


def gate(path: str, folder: str) -> str:
    """Read a file, or fail for one that is not there. An empty file interrupts the run."""
    file = Path(folder, path.rpartition("/")[2])
    if not file.exists():
        raise ValueError(f"{file.name} is not there")
    if not file.read_text():
        raise KeyboardInterrupt
    return path


def _gates(folder: Path) -> Pipeline:
    """Two steps that read a file for each part. The second looks in another folder."""
    for name in ("one", "two"):
        (folder / name).mkdir(parents=True, exist_ok=True)
        for letter in "abc":
            (folder / name / letter).write_text("open")
    one = _each("one", gate, each={"path": ["a", "b", "c"]}, inputs={"folder": str(folder / "one")})
    two = _each("two", gate, each={"path": one.output}, inputs={"folder": str(folder / "two")})
    last = Step("last", report_text, inputs={"texts": two.output}, replay_safe=True)
    return Pipeline("x", [one, two, last])


def report_text(texts: list[str]) -> list[str]:
    return texts


@pytest.mark.parametrize("concurrency", [1, 3])
def test_a_failed_part_of_the_first_step_keeps_the_second_from_starting(
    tmp_path: Path, concurrency: int
) -> None:
    folder, runs = tmp_path / "data", tmp_path / "runs"
    pipeline = _gates(folder)
    (folder / "one/b").unlink()
    with pytest.raises(ValueError, match='1 of 3 parts of step one failed.\n  Part 1, "b"'):
        pipeline.run(runs, run_id="r", concurrency=concurrency)
    assert _parts(runs, "r") == ["one:0", "one:1", "one:2"]
    steps = Workspace(runs).run("r").steps
    assert (steps["one"].status, steps["two"].status, steps["two"].parts) == (
        *("failed", "pending"),
        None,
    )
    (folder / "one/b").write_text("open")
    result = pipeline.run(runs, run_id="r", resume=True, concurrency=concurrency)
    assert result["last"].value == ["a", "b", "c"]
    assert _made(runs) == Counter(
        {name: 1 for step in ("one", "two") for name in (step, *(f"{step}:{i}" for i in range(3)))}
        | {"last": 1, "one:1": 2}
    )


def test_a_failed_part_of_the_second_step_names_the_first_value(tmp_path: Path) -> None:
    folder, runs = tmp_path / "data", tmp_path / "runs"
    pipeline = _gates(folder)
    (folder / "two/b").unlink()
    with pytest.raises(ValueError, match='1 of 3 parts of step two failed.\n  Part 1, "b"'):
        pipeline.run(runs, run_id="r")
    (folder / "two/b").write_text("open")
    before = _made(runs)
    assert pipeline.run(runs, run_id="r", resume=True)["last"].value == ["a", "b", "c"]
    assert _made(runs) - before == Counter(["two:1", "two", "last"])


@pytest.mark.parametrize("step", ["one", "two"])
def test_ctrl_c_in_either_step_and_a_resume(tmp_path: Path, step: str) -> None:
    folder, runs = tmp_path / "data", tmp_path / "runs"
    pipeline = _gates(folder)
    (folder / step / "b").write_text("")
    with pytest.raises(KeyboardInterrupt):
        pipeline.run(runs, run_id="r")
    done = [f"one:{index}" for index in range(3)] if step == "two" else []
    assert _parts(runs, "r") == [*done, f"{step}:0", f"{step}:1"]
    (folder / step / "b").write_text("open")
    before = _made(runs)
    assert pipeline.run(runs, run_id="r", resume=True)["last"].value == ["a", "b", "c"]
    again = [f"{step}:1", f"{step}:2", step]
    if step == "one":
        again += ["two:0", "two:1", "two:2", "two"]
    assert _made(runs) - before == Counter([*again, "last"])


@pytest.mark.parametrize("compute", [None, Compute()])
def test_a_resume_repairs_a_damaged_first_result(tmp_path: Path, compute: Compute | None) -> None:
    pipeline = _chain("a", "b c", compute=compute)
    pipeline.run(tmp_path, run_id="r")
    before = _made(tmp_path)
    _damage(tmp_path, "r", "clean:1")
    assert pipeline.run(tmp_path, run_id="r", resume=True)["total"].value == [2, 3]
    # The new files have the same content, so the result of the second part still fits.
    assert _made(tmp_path) - before == Counter(["clean:1"])


def first_text(name: str, folder: str) -> str:
    return Path(folder, name).read_text()


def second_text(text: str, stop: str) -> str:
    if Path(stop).exists():
        raise KeyboardInterrupt
    return text + "!"


def test_a_part_has_no_value_from_a_first_result_that_changed(tmp_path: Path) -> None:
    folder, stop, runs = tmp_path / "data", tmp_path / "stop", tmp_path / "runs"
    folder.mkdir()
    for name in "ab":
        (folder / name).write_text(name)
    first = _each("first", first_text, each={"name": ["a", "b"]}, inputs={"folder": str(folder)})
    second = _each("second", second_text, each={"text": first.output}, inputs={"stop": str(stop)})
    pipeline = Pipeline("chain", [first, second])
    pipeline.run(runs, run_id="r")
    _damage(runs, "r", "first:1")
    _damage(runs, "r", "second:0")  # The resume stops in this part, before the other one.
    (folder / "b").write_text("new")
    stop.touch()
    with pytest.raises(KeyboardInterrupt):
        pipeline.run(runs, run_id="r", resume=True)
    workspace = Workspace(runs)
    assert workspace.result("r", "first", part=1).value == "new"
    with pytest.raises(ValueError, match="part 1 of step 'second'"):
        workspace.result("r", "second", part=1)
    stop.unlink()
    assert pipeline.run(runs, run_id="r", resume=True)["second"].value == ["a!", "new!"]


def harm(workspace: str) -> str:
    _damage(Path(workspace), "r", "clean:1")
    return "done"


@pytest.mark.parametrize("compute", [None, Compute()])
def test_a_part_checks_its_input_and_the_message_names_the_first_part(
    tmp_path: Path, compute: Compute | None
) -> None:
    cleaned = _each("clean", clean, each={"file": ["a", "b", "b"]})
    damage = Step("harm", harm, inputs={"workspace": str(tmp_path)}, needs=[cleaned])
    counts = _each("count", count_words, each={"path": cleaned.output}, compute=compute)
    counts.needs = (damage,)
    pipeline = Pipeline("x", [cleaned, damage, counts, _total(counts)])
    with pytest.raises(ValueError, match=r"step clean:1 \(and 1 equal part\) failed its check"):
        pipeline.run(tmp_path, run_id="r")
    assert _made(tmp_path)["total"] == 0
    assert pipeline.run(tmp_path, run_id="r", resume=True)["total"].value == [2, 2, 2]
    made = _made(tmp_path)
    assert (made["clean:0"], made["clean:1"], made["count:0"]) == (1, 2, 1)


def train(parts: list[Path], out: str = "model") -> ModelExport:
    path = current_task_context().workdir / out
    path.mkdir()
    (path / "weights.txt").write_text(" ".join(part.read_text() for part in parts))
    return ModelExport(path)


def test_a_release_of_a_model_that_was_made_from_a_chain(tmp_path: Path) -> None:
    runs = tmp_path / "runs"
    cleaned = _each("clean", clean, each={"file": ["a", "b"]})
    again = _each("again", copy_text, each={"path": cleaned.output})
    model = Step("train", train, inputs={"parts": again.output})
    Pipeline("x", [cleaned, again, model]).run(runs, run_id="r")
    card = tmp_path / "card.md"
    card.write_text("---\nlicense: apache-2.0\n---\n# Model\n")
    bundle = Workspace(runs).release("r", model="train", card=card)
    assert Workspace(runs).open_release(bundle.id) == bundle


def copy_text(path: Path) -> FileExport:
    out = current_task_context().workdir / "copy.txt"
    out.write_text(path.read_text())
    return FileExport(out)


def test_one_json_list_between_two_steps_still_works(tmp_path: Path) -> None:
    cleaned = _each("clean", clean, each={"file": ["b", "a"]})
    texts = Step("texts", report, inputs={"cleaned": cleaned.output}, replay_safe=True)
    ends = _each("ends", suffix, each={"text": texts.output})
    result = Pipeline("x", [cleaned, texts, ends]).run(tmp_path, run_id="r")
    assert result["ends"].value == ["b en!", "a en!"]
    parts = Workspace(tmp_path).run("r").steps["ends"].parts
    values: tuple[JsonValue, ...] = ("b en", "a en")
    assert parts is not None and parts.values == values
