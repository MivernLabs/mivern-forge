"""Carry the finished parts of a step with ``each`` into a new run after a change of its code."""

from __future__ import annotations

import json
import re
import sqlite3
import time
from collections import Counter
from collections.abc import Iterator, Mapping
from contextlib import closing
from pathlib import Path
from typing import Any

import pytest

from mivern_forge import CarryNotConfirmed, CarryPreview, PipelineResult, Workspace
from mivern_forge.cli import main
from mivern_forge.config import load_pipeline
from mivern_forge.explanation import explain_step
from mivern_forge.pipeline import authoring, identity_code
from mivern_forge.pipeline.carry import with_known_counts, with_saved_choice
from mivern_forge.pipeline.state import PlanChanged, StateStore

REASON = "Only the message changed"
STEPS = """
import json
from pathlib import Path

from mivern_forge import FileExport, current_task_context


def files(folder):
    return json.loads(Path(folder, "list.json").read_text())


def clean(file, folder, scale=1):
    Path(folder, "started").open("a").write(f"{json.dumps(file)}\\n")
    if Path(folder, f"{file}.bad").exists():
        raise ValueError(f"{file} is bad")
    return f"{json.dumps(file)} v1"


def tokenize(text):
    return f"{text} token1"


def count(parts):
    return parts


def export(text, folder) -> FileExport:
    path = current_task_context().workdir / "text.txt"
    path.write_text(text)
    return FileExport(path)


def read(file: Path):
    return f"{file.read_text()} read1"
"""


def _step(operation: str, **settings: object) -> dict[str, Any]:
    return {"operation": {"python": f"./steps.py:{operation}"}, **settings}


class Project:
    """A pipeline in a folder, whose code changes from run to run."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.workspace = root / "runs"
        self.steps = root / "steps.py"
        self.steps.write_text(STEPS)
        self.concurrency = 1

    def write_list(self, *values: object) -> None:
        (self.root / "list.json").write_text(json.dumps(values))

    def edit(self, before: str, after: str) -> None:
        text = self.steps.read_text()
        assert before in text
        self.steps.write_text(text.replace(before, after))

    def damage(self, run_id: str, part: str) -> None:
        saved = json.loads(StateStore(self.workspace).task(run_id, part)["outputs_json"])
        folder = self.workspace / "artifacts" / saved["result"]["path"] / "payload"
        (file,) = folder.iterdir()
        file.chmod(0o644)
        file.write_bytes(b"x" * file.stat().st_size)

    def pipeline(self, **steps: object) -> None:
        document = {
            "apiVersion": "mivern.forge/v1",
            "kind": "Pipeline",
            "name": "parts",
            "executor": {"type": "local", "concurrency": self.concurrency},
            "steps": steps,
        }
        (self.root / "pipeline.json").write_text(json.dumps(document))

    def cleaning(self, each: object = "step://files/result", **more: object) -> None:
        """Write a pipeline with ``clean`` and the given later steps."""
        folder = {"folder": str(self.root)}
        steps: dict[str, object] = {"files": _step("files", inputs=folder)}
        if each != "step://files/result":
            steps = {}
        clean = _step("clean", inputs=folder, each={"file": each}, replay_safe=True)
        self.pipeline(**steps, clean=clean, **more)

    def preview(self, **carry: str) -> CarryPreview:
        pipeline = load_pipeline(self.root / "pipeline.json")
        return pipeline.preview_carry(carry, workspace=self.workspace)

    def run(self, run_id: str, **options: Any) -> PipelineResult:
        pipeline = load_pipeline(self.root / "pipeline.json")
        return pipeline.run(self.workspace, run_id=run_id, **options)

    def carry(self, run_id: str, **carry: str) -> PipelineResult:
        code = self.preview(**carry).code
        return self.run(run_id, carry=carry, confirm=code, reason=REASON)

    def started(self) -> list[object]:
        """Return the values of ``clean`` that started since the last call."""
        path = self.root / "started"
        lines = path.read_text().splitlines() if path.exists() else []
        path.write_text("")
        return [json.loads(line) for line in lines]

    def attempts(self, run_id: str) -> Counter[str]:
        with closing(sqlite3.connect(self.workspace / "control.sqlite")) as db:
            rows = db.execute("SELECT step FROM attempts WHERE run_id=?", (run_id,))
            return Counter(name for (name,) in rows)


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Project]:
    # A test changes the code after the process started, and loads it again for each run.
    monkeypatch.setattr(identity_code, "process_started_ns", time.time_ns)
    yield Project(tmp_path)


def _v1(*values: object) -> list[str]:
    return [f"{json.dumps(value)} v1" for value in values]


def _v2(*values: object) -> list[str]:
    return [f"{json.dumps(value)} v2" for value in values]


COUNT = {"count": _step("count", inputs={"parts": "step://clean/result"})}
CHAIN = {
    "tokenize": _step("tokenize", each={"text": "step://clean/result"}, replay_safe=True),
    "count": _step("count", inputs={"parts": "step://tokenize/result"}),
}


def _text(preview: CarryPreview) -> str:
    return "\n".join(preview.lines())


@pytest.mark.parametrize("concurrency", [1, 4])
def test_new_and_failed_parts_run_beside_the_carried_ones(
    project: Project, concurrency: int
) -> None:
    project.concurrency = concurrency
    project.write_list("a", "b", "c")
    project.cleaning(**COUNT)
    (project.root / "b.bad").touch()
    with pytest.raises(ValueError, match="b is bad"):
        project.run("first")
    project.started()
    (project.root / "b.bad").unlink()
    project.edit(" v1", " v2")
    project.write_list("new", "c", "b", "a")

    before = StateStore(project.workspace).path.read_bytes()
    preview = project.preview(clean="first")
    assert StateStore(project.workspace).path.read_bytes() == before
    (parts,) = preview.parts
    assert (parts.taken, parts.saved_parts, parts.values, parts.parts_to_run) == (2, 3, None, None)
    text = _text(preview)
    assert "Carry the parts of clean from run first" in text
    assert "2 of its 3 parts have a result that this run can take" in text
    assert "Forge knows how many when files is done" in text
    assert "These steps will not run" not in text

    result = project.carry("second", clean="first")
    # The list has another order, so a match by position would give other values.
    assert result["count"].value == [*_v2("new"), *_v1("c"), *_v2("b"), *_v1("a")]
    assert sorted(map(str, project.started())) == ["b", "new"]
    assert project.attempts("second") == dict.fromkeys(
        ["files", "clean:0", "clean:2", "clean", "count"], 1
    )
    events = [e for e in Workspace(project.workspace).logs("second") if e.event == "carried"]
    assert [(event.step, event.detail) for event in events] == [
        ("clean", "2 of 4 parts from run first")
    ]


def test_a_literal_list_gives_exact_numbers_and_equal_values_share(project: Project) -> None:
    project.cleaning(["a", "b", "b", "c"])
    project.run("first")
    project.started()
    project.edit(" v1", " v2")
    project.cleaning(["b", "c", "b", "d"])
    preview = project.preview(clean="first")
    (parts,) = preview.parts
    assert (parts.taken, parts.values, parts.parts_to_run) == (3, 4, 1)
    assert [group.parts for group in parts.groups] == [3]
    assert "3 of 4 values take a result, and 1 run" in _text(preview)
    result = project.carry("second", clean="first")
    assert result["clean"].value == [*_v1("b", "c", "b"), *_v2("d")]
    assert project.started() == ["d"]


@pytest.mark.parametrize("values", [["a", "b"], ["b", "a", "a"]])
def test_steps_whose_parts_all_take_a_result_do_not_run(
    project: Project, values: list[str]
) -> None:
    project.cleaning(["a", "b"])
    project.run("first")
    project.started()
    project.edit(" v1", " v2")
    project.cleaning(values)
    assert _text(project.preview(clean="first")).endswith("\nThese steps will not run.")
    assert project.carry("second", clean="first")["clean"].value == _v1(*values)
    assert project.started() == []


def test_a_chain_takes_a_part_only_with_the_part_before_it(project: Project) -> None:
    project.write_list("a", "b", "c")
    project.cleaning(**CHAIN)
    project.run("first")
    project.started()
    project.edit(" v1", " v2")
    project.edit("token1", "token2")
    project.write_list("a", "changed", "c")
    preview = project.preview(tokenize="first")
    assert [(item.step, item.read_by, item.taken) for item in preview.parts] == [
        ("clean", "tokenize", 3),
        ("tokenize", None, 3),
    ]
    assert not preview.steps  # The step that makes the list runs again.
    result = project.carry("second", tokenize="first")
    assert result["count"].value == [
        '"a" v1 token1',
        '"changed" v2 token2',
        '"c" v1 token1',
    ]
    ran = project.attempts("second")
    assert {name for name in ran if ":" in name} == {"clean:1", "tokenize:1"}


def test_a_chain_leaves_out_a_part_whose_input_is_damaged(project: Project) -> None:
    project.cleaning(["a", "b"], **CHAIN)
    project.run("first")
    project.edit(" v1", " v2")
    project.damage("first", "clean:0")
    preview = project.preview(tokenize="first")
    assert [(item.step, item.taken, item.parts_to_run) for item in preview.parts] == [
        ("clean", 1, 1),
        ("tokenize", 1, 1),
    ]
    result = project.carry("second", tokenize="first")
    assert result["count"].value == ['"a" v2 token1', '"b" v1 token1']


def test_an_empty_new_list_finishes(project: Project) -> None:
    project.write_list("a")
    project.cleaning(**COUNT)
    project.run("first")
    project.edit(" v1", " v2")
    project.write_list()
    assert project.carry("second", clean="first")["count"].value == []


def test_an_empty_source_list_has_nothing_to_carry(project: Project) -> None:
    project.write_list()
    project.cleaning()
    project.run("first")
    with pytest.raises(ValueError, match="Run first has no result that a part of step clean can"):
        project.preview(clean="first")


@pytest.mark.parametrize("listed", [False, True])
def test_a_known_empty_list_finishes(project: Project, listed: bool) -> None:
    """The list is empty in the pipeline or in the carried result of ``files``."""
    project.write_list()
    project.cleaning(**CHAIN)
    project.run("empty")
    project.write_list("a")
    project.run("first")
    project.edit(" v1", " v2")
    if not listed:
        project.cleaning([], **CHAIN)
    carry = {"tokenize": "first", **({"files": "empty"} if listed else {})}
    preview = project.preview(**carry)
    assert [(item.step, item.values, item.parts_to_run) for item in preview.parts] == [
        ("clean", 0, 0),
        ("tokenize", 0, 0),
    ]
    text = _text(preview)
    assert text.count("  The list is empty now, so no part runs\n") == 2
    assert project.carry("second", **carry)["count"].value == []
    assert project.run("second", resume=True)["count"].value == []


def test_the_list_of_a_carried_step_is_known(project: Project) -> None:
    project.write_list("a", "d")
    project.cleaning()
    project.run("other")
    project.write_list("a", "b", "c")
    project.run("first")
    project.started()
    project.edit(" v1", " v2")
    carry = {"files": "other", "clean": "first"}
    preview = project.preview(**carry)
    (parts,) = preview.parts
    assert (parts.taken, parts.values, parts.parts_to_run) == (1, 2, 1)
    assert "1 of 2 values take a result, and 1 run" in _text(preview)
    assert project.carry("second", **carry)["clean"].value == [*_v1("a"), *_v2("d")]
    assert project.started() == ["d"]


def test_a_damaged_list_of_a_carried_step_is_refused(project: Project) -> None:
    project.write_list("a", "d")
    project.cleaning()
    project.run("other")
    project.write_list("a", "b")
    project.run("first")
    project.damage("other", "files")
    with pytest.raises(ValueError, match="Step files cannot be carried from run other"):
        project.preview(files="other", clean="first")


def test_no_matching_value_starts_no_part(
    project: Project, capsys: pytest.CaptureFixture[str]
) -> None:
    project.write_list("a", "b")
    project.cleaning()
    project.run("first")
    project.started()
    project.write_list("A", "B")
    with pytest.raises(ValueError, match=r"No value of step clean .* so Forge started no part"):
        project.carry("second", clean="first")
    assert project.started() == []
    run = Workspace(project.workspace).run("second")
    assert run.status == "failed" and run.carried_parts("clean") is None
    assert "Reason:" not in _forge(project, capsys, "explain", "second", "clean")


def test_a_step_that_read_the_whole_list_brings_all_of_it(project: Project) -> None:
    project.write_list("a", "b")
    project.cleaning(**COUNT)
    first = project.run("first")
    project.started()
    project.edit(" v1", " v2")
    project.edit("return parts", "return parts[:0]")
    project.write_list("a", "b", "c")  # The run does not see it, because the list comes along.
    preview = project.preview(count="first")
    assert [item.step for item in preview.steps] == ["files", "count"]
    assert [(item.step, item.read_by, item.parts_to_run) for item in preview.parts] == [
        ("clean", "count", 0)
    ]
    text = _text(preview)
    assert "Carry the parts of clean from run first, because count read them" in text
    assert text.endswith("\nThese steps will not run.")
    second = project.carry("second", count="first")
    assert second["count"].value == first["count"].value == _v1("a", "b")
    assert project.started() == []
    assert project.attempts("second") == {"clean": 1}


@pytest.mark.parametrize(
    ("values", "problem"),
    [(["a", "b"], "1 of 2 cannot"), (["b", "a"], "its list is different now")],
)
def test_a_reader_of_the_whole_list_needs_every_part(
    project: Project, values: list[str], problem: str
) -> None:
    project.cleaning(["a", "b"], **COUNT)
    project.run("first")
    if values == ["a", "b"]:
        project.damage("first", "clean:1")
    project.cleaning(values, **COUNT)
    expected = f"but {problem}. Carry step clean instead, and let count run"
    with pytest.raises(ValueError, match=re.escape(expected)):
        project.preview(count="first")


@pytest.mark.parametrize("damaged", [False, True])
def test_a_refused_reader_of_a_chain_is_the_one_that_read_the_list(
    project: Project, damaged: bool
) -> None:
    project.cleaning(["a", "b"], **CHAIN)
    project.run("first")
    if damaged:
        project.damage("first", "clean:1")
    else:
        project.cleaning(["a", "c"], **CHAIN)
    problem = "1 of 2 cannot" if damaged else "its list is different now"
    expected = (
        "Step count read the results of all parts of step tokenize in run first, so all of them "
        f"have to come too, but {problem}. Carry step tokenize instead, and let count run"
    )
    with pytest.raises(ValueError, match=re.escape(expected)):
        project.preview(count="first")


def test_a_chain_without_later_results_names_the_step_to_carry(project: Project) -> None:
    project.cleaning(["a", "b"], **CHAIN)
    (project.root / "b.bad").touch()
    with pytest.raises(ValueError, match="b is bad"):
        project.run("first")
    project.edit(" v1", " v2")
    with pytest.raises(ValueError, match="Carry step clean instead, and let tokenize run"):
        project.preview(tokenize="first")


def test_a_list_of_files_is_a_chain(project: Project) -> None:
    folder = {"folder": str(project.root)}
    export = _step("export", inputs=folder, each={"text": ["a", "b"]}, replay_safe=True)
    read = _step("read", each={"file": "step://export/result"}, replay_safe=True)
    project.pipeline(export=export, read=read)
    project.run("first")
    project.edit("read1", "read2")
    export["each"] = {"text": ["b", "c"]}
    project.pipeline(export=export, read=read)
    result = project.carry("second", read="first")
    assert result["read"].value == ["b read1", "c read2"]
    assert project.attempts("second") == dict.fromkeys(["export:1", "export", "read:1", "read"], 1)


def test_carried_parts_are_carried_again_in_a_group_for_each_code(project: Project) -> None:
    project.cleaning(["a", "b"])
    project.run("one")
    project.edit(" v1", " v2")
    project.cleaning(["a", "b", "c"])
    project.carry("two", clean="one")
    project.edit(" v2", " v3")
    project.started()
    project.cleaning(["c", "d", "a", "b"])
    preview = project.preview(clean="two")
    (parts,) = preview.parts
    groups = {group.run_id: (group.runs, group.parts, group.changed) for group in parts.groups}
    assert groups == {"one": (1, 2, ("code_sha256",)), "two": (1, 1, ("code_sha256",))}
    result = project.carry("three", clean="two")
    assert result["clean"].value == ['"c" v2', '"d" v3', '"a" v1', '"b" v1']
    assert project.started() == ["d"]
    entry = StateStore(project.workspace).saved_plan("three")["steps"]["clean"]
    # A list, because Forge 0.3 prints a long record in full.
    assert isinstance(entry["carried_parts"], list)
    assert [item["run_id"] for item in entry["carried_parts"]] == ["two", "two"]


def test_parts_of_several_runs_with_one_code_are_one_group(project: Project) -> None:
    folder = {"folder": str(project.root)}

    def pipeline(*values: str) -> None:
        clean = _step(
            "clean", inputs=folder, each={"file": list(values)}, replay_safe=True, cache="reuse"
        )
        project.pipeline(clean=clean)

    for number in range(1, 4):
        pipeline(*"abc"[:number])
        project.run(f"day{number}")
    project.edit(" v1", " v2")
    preview = project.preview(clean="day3")
    (group,) = preview.parts[0].groups
    assert (group.run_id, group.runs, group.parts) == ("day3", 3, 3)
    assert "3 parts made in run day3 and 2 earlier runs, " in _text(preview)


def test_a_run_without_the_order_of_entries(
    project: Project, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Forge 0.1 has no digest of the order, neither in its keys nor in its plans."""
    values = [{"name": "a", "digest": 1}, {"name": "b", "digest": 2}]
    project.write_list(*values)
    project.cleaning()
    with monkeypatch.context() as patch:
        patch.setattr(authoring, "with_order", dict)
        project.run("first")
    with closing(sqlite3.connect(project.workspace / "control.sqlite")) as db, db:
        ((text,),) = db.execute("SELECT plan_json FROM runs").fetchall()
        plan = json.loads(text)
        for entry in plan["steps"].values():
            del entry["order"]
            entry["params"].pop("order", None)
        db.execute("UPDATE runs SET plan_json=?", (json.dumps(plan),))
    project.started()
    project.edit(" v1", " v2")
    project.write_list({"name": "new", "digest": 3}, *reversed(values))
    result = project.carry("second", clean="first")
    assert result["clean"].value == [*_v2({"name": "new", "digest": 3}), *_v1(*reversed(values))]
    assert project.started() == [{"name": "new", "digest": 3}]


@pytest.mark.parametrize("change", ["parameter", "function", "each"])
def test_other_changes_are_refused(project: Project, change: str) -> None:
    folder = {"folder": str(project.root)}
    project.cleaning(["a"])
    project.run("first")
    clean = _step("clean", inputs=folder, each={"file": ["a"]}, replay_safe=True)
    if change == "parameter":
        clean["inputs"] = {**folder, "scale": 2}
    elif change == "function":
        project.edit("def clean(", "def wash(")
        clean["operation"] = {"python": "./steps.py:wash"}
    else:
        clean["inputs"] = {**folder, "file": "a"}
        del clean["each"]
    project.pipeline(clean=clean)
    with pytest.raises(ValueError, match="Only its code and packages may differ, and this differs"):
        project.preview(clean="first")


def test_two_carried_steps_need_the_same_parts(project: Project) -> None:
    more = {
        "tokenize": CHAIN["tokenize"],
        "count": _step("count", inputs={"parts": "step://clean/result"}),
    }
    project.cleaning(["a"], **more)
    project.run("first")
    project.run("other")
    with pytest.raises(ValueError, match="Step clean would come from different results"):
        project.preview(tokenize="first", count="other")
    assert len(project.preview(tokenize="first", count="first").parts) == 2


def test_the_code_stands_for_the_results_and_not_for_the_new_parts(project: Project) -> None:
    project.write_list("a", "b")
    project.cleaning(**COUNT)
    project.run("first")
    project.edit(" v1", " v2")
    code = project.preview(clean="first").code
    project.write_list("a", "b", "c", "d")
    project.edit("return parts", "return parts[:]")
    assert project.preview(clean="first").code == code
    project.edit(" v2", " v3")
    changed = project.preview(clean="first").code
    assert changed != code
    with pytest.raises(CarryNotConfirmed) as refused:
        project.run("second", carry={"clean": "first"}, confirm=code, reason=REASON)
    assert refused.value.preview.code == changed
    details = refused.value.preview.parts[0].groups[0].change_details["code_sha256"]
    assert any("steps.py" in line for line in details)
    assert [run.run_id for run in Workspace(project.workspace).runs()] == ["first"]


def test_an_interrupted_run_keeps_its_parts_and_a_resume_its_choice(project: Project) -> None:
    project.write_list("a", "b", "c")
    project.cleaning(**COUNT)
    (project.root / "b.bad").touch()
    with pytest.raises(ValueError, match="b is bad"):
        project.run("first")
    project.edit(" v1", " v2")
    code = project.preview(clean="first").code
    options = {"carry": {"clean": "first"}, "confirm": code, "reason": REASON}
    with pytest.raises(ValueError, match="b is bad"):
        project.run("second", **options)
    project.started()
    (project.root / "b.bad").unlink()
    with pytest.raises(PlanChanged, match="has a saved carry. Resume it"):
        project.run("second", **options)
    result = project.run("second", resume=True)
    assert result["count"].value == [*_v1("a"), *_v2("b"), *_v1("c")]
    assert project.started() == ["b"]
    assert project.run("second", resume=True)["count"].value == result["count"].value
    assert project.started() == []


@pytest.mark.parametrize("listed", ["pipeline", "carried", "saved", "unknown"])
def test_a_resume_knows_how_many_parts_run(
    project: Project, monkeypatch: pytest.MonkeyPatch, listed: str
) -> None:
    project.write_list("a", "d")
    project.cleaning(**CHAIN)
    project.run("other")
    project.write_list("a", "b")
    project.run("first")
    project.edit(" v1", " v2")
    carry = {"tokenize": "first", **({"files": "other"} if listed == "carried" else {})}
    if listed == "pipeline":
        project.cleaning(["a", "a", "d"], **CHAIN)
    project.write_list("a", "d")

    def interrupt(*_: object, **__: object) -> None:
        raise KeyboardInterrupt

    # The run stops before it saves its list, or right after that.
    name = "accept_carried_parts" if listed == "saved" else "open_parts"
    with monkeypatch.context() as patch, pytest.raises(KeyboardInterrupt):
        patch.setattr(StateStore, name, interrupt)
        project.carry("second", **carry)
    pipeline = load_pipeline(project.root / "pipeline.json")
    plan, runner = pipeline._compile_local_plan(project.workspace)
    saved = with_saved_choice(plan, runner.state.saved_plan("second"))
    counted = with_known_counts(saved, runner.state, "second", open_store=runner.open_store)
    counts = {step.name: step.parts_to_run for step in counted.steps if step.carried_parts}
    # The run saved the list of clean, and tokenize has the same one.
    assert counts == dict.fromkeys(["clean", "tokenize"], None if listed == "unknown" else 1)
    assert counted.key == saved.key


def test_a_part_that_is_damaged_before_the_preview_runs(project: Project) -> None:
    project.write_list("a", "b", "c")
    project.cleaning()
    project.run("first")
    project.edit(" v1", " v2")
    project.damage("first", "clean:1")
    preview = project.preview(clean="first")
    (parts,) = preview.parts
    assert (parts.taken, parts.saved_parts) == (2, 3)
    (line,) = parts.damaged
    assert line.startswith('Part 1, "b". ')
    project.started()
    # The confirmation reads the files only because the code differs without that.
    result = project.carry("second", clean="first")
    assert result["clean"].value == [*_v1("a"), *_v2("b"), *_v1("c")]
    assert project.started() == ["b"]


def test_damage_after_the_preview_starts_no_part(project: Project) -> None:
    project.write_list("a", "b")
    project.cleaning()
    project.run("first")
    project.edit(" v1", " v2")
    code = project.preview(clean="first").code
    project.damage("first", "clean:1")
    project.write_list("new", "a", "b")  # A new part comes first, and the damaged one last.
    project.started()
    options = {"carry": {"clean": "first"}, "confirm": code, "reason": REASON}
    with pytest.raises(ValueError, match="cannot use 1 of the 2 results") as stopped:
        project.run("second", **options)
    assert '  Part 2, "b". ' in str(stopped.value)
    assert "it started no part" in str(stopped.value)
    with pytest.raises(ValueError, match="The result failed an earlier check"):
        project.run("second", resume=True)
    assert project.started() == []
    assert not any(":" in name for name in project.attempts("second"))
    # The next preview leaves the part out.
    assert project.preview(clean="first").parts[0].taken == 1
    result = project.carry("third", clean="first")
    assert result["clean"].value == [*_v2("new"), *_v1("a"), *_v2("b")]


def test_a_store_that_is_away_refuses_the_preview(project: Project) -> None:
    project.cleaning(["a"])
    project.run("first")
    artifacts = project.workspace / "artifacts"
    artifacts.rename(project.workspace / "away")
    with pytest.raises(ValueError, match="Forge cannot read the results of step clean"):
        project.preview(clean="first")
    (project.workspace / "away").rename(artifacts)
    assert project.preview(clean="first").parts[0].taken == 1


def test_a_failed_run_with_carried_parts_gives_all_of_them(project: Project) -> None:
    project.write_list("a", "b")
    project.cleaning()
    project.run("first")
    project.edit(" v1", " v2")
    project.write_list("a", "b", "c", "d")
    (project.root / "d.bad").touch()
    with pytest.raises(ValueError, match="d is bad"):
        project.carry("second", clean="first")
    (project.root / "d.bad").unlink()
    project.edit(" v2", " v3")
    project.started()
    result = project.carry("third", clean="second")
    assert result["clean"].value == ['"a" v1', '"b" v1', '"c" v2', '"d" v3']
    assert project.started() == ["d"]


def test_a_list_step_can_come_from_the_same_run(project: Project) -> None:
    project.write_list("a", "b")
    project.cleaning()
    project.run("first")
    project.edit(" v1", " v2")
    project.write_list("other")
    preview = project.preview(files="first", clean="first")
    assert preview.parts[0].parts_to_run == 0
    assert project.carry("second", files="first", clean="first")["clean"].value == _v1("a", "b")


def test_a_plan_without_such_a_carry_keeps_its_fields(project: Project) -> None:
    project.cleaning(["a"])
    project.run("first")
    entries: Mapping[str, Any] = StateStore(project.workspace).saved_plan("first")["steps"]
    assert "carried_parts" not in entries["clean"]
    preview = json.loads(project.preview(clean="first").model_dump_json())
    assert "results" not in preview["parts"][0]


def _forge(project: Project, capsys: pytest.CaptureFixture[str], *arguments: str) -> str:
    capsys.readouterr()
    assert main([*arguments, "--workspace", str(project.workspace)]) == 0
    out, err = capsys.readouterr()
    return out + err


def test_show_and_explain_name_the_carried_parts(
    project: Project, capsys: pytest.CaptureFixture[str]
) -> None:
    project.cleaning(["a", "b"])
    project.run("first")
    project.edit(" v1", " v2")
    project.cleaning(["b", "b", "c"])
    project.carry("second", clean="first")

    assert "    2 parts carried from run first\n" in _forge(project, capsys, "show", "second")
    explained = _forge(project, capsys, "explain", "second", "clean")
    assert (
        "The step has 3 parts. 2 were carried from run first and 1 ran in this run. The step uses "
        f'cache="never".\n  Reason: {REASON}\n'
    ) in explained
    assert "carried_parts" not in explained
    record = explain_step(Workspace(project.workspace), "second", "clean")
    assert record.against == "first" and record.decision == "ran" and record.carried is None
    assert record.carried_parts is not None
    assert (record.carried_parts.taken, record.carried_parts.values) == (2, 3)

    part = _forge(project, capsys, "explain", "second", "clean", "--part", "1")
    assert "Position 1 has the same value as position 0" in part
    assert f"The result was carried from run first.\n  Reason: {REASON}\n" in part
    assert "It keeps the result key that it got in run first." in part
    assert "code_sha256" in part
    ran = _forge(project, capsys, "explain", "second", "clean", "--part", "2")
    assert "carried" not in ran

    project.edit(" v2", " v3")
    project.cleaning(["b"])
    project.carry("third", clean="second")
    part = _forge(project, capsys, "explain", "third", "clean", "--part", "0")
    assert "The result was carried from run second." in part
    assert "The result comes from run first." in part
    # The comparison is with the attempt that made the result, whatever run the user named.
    assert "It keeps the result key that it got in run first." in part
    assert "Changed since run first:\n  code_sha256\n" in part
    named = _forge(project, capsys, *"explain third clean --part 0 --against second".split())
    assert "The result in run second was carried from run first" in named
    assert "The step has 1 part. 1 was carried from run second." in _forge(
        project, capsys, "explain", "third", "clean"
    )


def test_a_second_carry_compares_with_the_code_that_made_the_result(
    project: Project, capsys: pytest.CaptureFixture[str]
) -> None:
    """The code changed before the second run, and the third one has the code of the second."""
    whole = {"tokenize": _step("tokenize", inputs={"text": "x"}, replay_safe=True)}
    project.cleaning(["a", "b"], **whole)
    project.run("first")
    project.edit(" v1", " v2")
    project.edit("token1", "token2")
    project.cleaning(["b"], **whole)
    project.carry("second", clean="first", tokenize="first")
    project.cleaning(["c", "b"], **whole)
    project.carry("third", clean="second", tokenize="second")
    part = _forge(project, capsys, "explain", "third", "clean", "--part", "1")
    assert "The result was carried from run second." in part
    assert "Changed since run first:\n  code_sha256\n" in part
    step = _forge(project, capsys, "explain", "third", "tokenize")
    assert "The result was carried from run first." in step
    assert "Changed since run first:\n  code_sha256\n" in step


def test_a_part_that_ran_beside_carried_ones_compares_with_the_named_run(
    project: Project, capsys: pytest.CaptureFixture[str]
) -> None:
    project.cleaning(["a", "b"])
    project.run("first")
    project.damage("first", "clean:1")
    project.edit(" v1", " v2")
    project.carry("second", clean="first")
    part = _forge(project, capsys, "explain", "second", "clean", "--part", "1")
    assert "Changed since run first:\n  code_sha256\n" in part


def test_a_retry_does_not_repeat_a_carried_part(
    project: Project, capsys: pytest.CaptureFixture[str]
) -> None:
    project.cleaning(["a"])
    project.run("first")
    project.edit(" v1", " v2")
    project.cleaning(["a", "b"])
    (project.root / "b.bad").touch()
    with pytest.raises(ValueError, match="b is bad"):
        project.carry("second", clean="first")
    (project.root / "b.bad").unlink()
    project.started()
    retry = ["retry", "second", "clean", "--workspace", str(project.workspace)]
    assert main([*retry, "--part", "0"]) == 1
    assert "already has a result" in capsys.readouterr().err
    assert project.started() == []
    assert main(retry) == 0
    assert project.started() == ["b"]


@pytest.mark.parametrize("concurrency", [1, 4])
def test_a_retry_before_the_parts_take_their_results(
    project: Project,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    concurrency: int,
) -> None:
    """A run can stop after it saved the list and before it took the carried results."""
    project.concurrency = concurrency
    project.cleaning(["a"])
    project.run("first")
    project.edit(" v1", " v2")
    project.cleaning(["a", "b", "c"])
    project.started()

    def interrupt(*_: object, **__: object) -> None:
        raise KeyboardInterrupt

    with monkeypatch.context() as patch, pytest.raises(KeyboardInterrupt):
        patch.setattr(StateStore, "accept_carried_parts", interrupt)
        project.carry("second", clean="first")
    retry = ["retry", "second", "clean", "--workspace", str(project.workspace), "--part"]
    for _ in range(2):  # The first call also takes the carried results.
        assert main([*retry, "0"]) == 1
        assert "clean:0 already has a result in run second" in capsys.readouterr().err
        assert project.started() == []
    assert main([*retry, "1"]) == 0
    assert sorted(map(str, project.started())) == ["b", "c"]


def test_a_retry_of_a_damaged_carried_part_starts_no_part(
    project: Project, capsys: pytest.CaptureFixture[str]
) -> None:
    project.cleaning(["a", "b"])
    project.run("first")
    project.edit(" v1", " v2")
    project.cleaning(["a", "b", "c"])
    (project.root / "c.bad").touch()
    with pytest.raises(ValueError, match="c is bad"):
        project.carry("second", clean="first")
    (project.root / "c.bad").unlink()
    project.damage("first", "clean:0")
    project.started()
    retry = ["retry", "second", "clean", "--workspace", str(project.workspace), "--part", "0"]
    for _ in range(2):
        assert main(retry) == 1
        shown = capsys.readouterr().err
        assert "cannot use 1 of the 2 results of step clean carried from run first" in shown
        assert 'Part 0, "a". ' in shown
    assert project.started() == []


def test_old_failures_do_not_count_in_the_new_run(project: Project) -> None:
    def clean(*names: str) -> None:
        folder = {"folder": str(project.root)}
        step = _step("clean", inputs=folder, each={"file": list(names)}, replay_safe=True)
        project.pipeline(clean={**step, "max_failed_parts": 2})

    clean("a", "b", "c", "d")
    for name in "bc":
        (project.root / f"{name}.bad").touch()
    with pytest.raises(ValueError, match="Forge stops a step after 2 different ones"):
        project.run("first")
    assert project.started() == ["a", "b", "c"]
    project.edit(" v1", " v2")
    (project.root / "b.bad").unlink()
    with pytest.raises(ValueError, match="1 of 4 parts of step clean failed[.]"):
        project.carry("second", clean="first")
    assert project.started() == ["b", "c", "d"]
    (project.root / "c.bad").unlink()
    result = project.run("second", resume=True)
    assert result["clean"].value == [*_v1("a"), *_v2("b", "c", "d")]


@pytest.mark.parametrize("cache", ["reuse", "never"])
def test_a_failed_step_says_how_to_keep_its_results(project: Project, cache: str) -> None:
    def clean(*names: str) -> None:
        folder = {"folder": str(project.root)}
        each = {"file": list(names)}
        project.pipeline(
            clean=_step("clean", inputs=folder, each=each, replay_safe=True, cache=cache)
        )

    (project.root / "b.bad").touch()
    clean("a", "b")
    with pytest.raises(ValueError, match="b is bad") as failed:
        project.run("first")
    assert "every part runs again unless you carry these results" in str(failed.value)
    project.edit(" v1", " v2")
    with pytest.raises(ValueError, match="b is bad") as failed:
        project.carry("second", clean="first")
    assert str(failed.value).endswith(
        "After a change of the code or the list, use a new run ID and carry these results again."
    )
    # The advice is true. The carried result comes along only with another carry.
    project.edit(" v2", " v3")
    (project.root / "b.bad").unlink()
    clean("a", "b", "c")
    result = project.carry("third", clean="second")
    assert result["clean"].value == ['"a" v1', '"b" v3', '"c" v3']


def test_comparison_and_ranking_say_that_parts_were_carried(
    project: Project, capsys: pytest.CaptureFixture[str]
) -> None:
    def evaluation(*values: int) -> None:
        data = _step("data")
        inputs = {"data": "step://data/result"}
        evaluate = _step("evaluate", inputs=inputs, each={"value": list(values)}, replay_safe=True)
        project.pipeline(data=data, evaluate=evaluate)

    project.steps.write_text(
        "from pathlib import Path\n"
        "from mivern_forge import Evaluation, FileExport, Metric, Score, current_task_context\n"
        "def data() -> FileExport:\n"
        "    path = current_task_context().workdir / 'data.txt'\n"
        "    path.write_text('rows')\n"
        "    return FileExport(path)\n"
        "def evaluate(data: Path, value: int) -> Evaluation:\n"
        "    metric = Metric('errors', '1', higher_is_better=False)\n"
        "    score = Score(metric, value * 1, expected=5, evaluated=5)\n"
        "    return Evaluation(benchmark='data', settings={}, scores=[score])\n"
    )
    evaluation(1, 2, 3)
    project.run("first")
    project.edit("value * 1", "value * 1 + 0")
    evaluation(4, 1, 2, 3)
    project.carry("second", evaluate="first")

    compared = _forge(project, capsys, "compare", "first", "second")
    assert "B took 3 of 4 parts of evaluate from run first" in compared
    comparison = Workspace(project.workspace).compare("first", "second")
    data, item = comparison.carried
    assert (data.step, data.parts) == ("data", None)
    assert (item.run, item.step, item.run_id, item.parts, item.values) == (
        ("b", "evaluate", "first", 3, 4)
    )
    ranked = _forge(project, capsys, "compare", "second", "--step", "evaluate")
    assert "second took 3 of 4 parts of evaluate from run first" in ranked
    # The first part is new, so the code of each carried one is another.
    assert ranked.count("Step code differs") == 1
    assert "Step code differs for 3 of 4 parts (" in ranked
    _, carry = Workspace(project.workspace).rank("second", step="evaluate").carried
    assert (carry.source_run_id, carry.parts, carry.values) == ("first", 3, 4)


def test_a_plan_says_how_many_parts_run(
    project: Project, capsys: pytest.CaptureFixture[str]
) -> None:
    project.write_list("a", "b")
    project.cleaning()
    project.run("first")
    project.edit(" v1", " v2")
    pipeline = str(project.root / "pipeline.json")

    def planned() -> str:
        return _forge(project, capsys, "plan", pipeline, "--carry", "clean=first")

    before = _forge(project, capsys, "plan", pipeline)
    shown = planned()
    assert (
        "clean runs once for each value of file in the result of files that takes no carried "
        "result. Forge knows the number when files has a result"
    ) in shown
    # The plan and its key do not have a choice that nobody confirmed.
    key = re.search('"plan_key": "[0-9a-f]+"', before)
    assert key is not None and key[0] in shown and '"carried_parts": ' not in shown
    project.cleaning(["a", "b", "c"])
    assert "clean runs for 1 part. The others take a carried result" in planned()
    project.cleaning(["a", "b"])
    shown = planned()
    assert "clean runs" not in shown and '"status": "carries"' in shown
