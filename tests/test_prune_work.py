"""``--prune-work`` and ``prune_work=True``, which delete the working copy of each finished step."""

from __future__ import annotations

import json
import os
import shlex
import shutil
import signal
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pandas as pd
import pytest
from each_steps import clean, report
from test_checkpoints import DONE, Training, saves
from test_remote_steps import NUMBERS, VALUES, Forge, Project, remote
from test_remote_steps import forge as forge
from test_remote_steps import project as plain_project  # noqa: F401 - a fixture

from mivern_forge import (
    Compute,
    DirectoryExport,
    Evaluation,
    Metric,
    Pipeline,
    Score,
    Step,
    Workspace,
    current_task_context,
)
from mivern_forge.datasets.table import TableExport
from mivern_forge.pipeline import authoring, runner

PRUNE = "--prune-work"
SAID = "Forge could not delete the working copy of step"
SIZE = 50_000
_STEPS = f"""
from mivern_forge import DirectoryExport, FileExport, current_task_context


def piece(name: str, folder: str) -> FileExport:
    work = current_task_context().workdir
    # A step in its own process has its folder one level deeper.
    root = next(parent for parent in work.parents if parent.name == "work")
    Path(folder, f"{{name}}.seen").write_text(str(len(list(root.iterdir()))))
    path = work / "piece.bin"
    path.write_bytes(name.encode() * {SIZE})
    if Path(folder, f"{{name}}.bad").exists():
        raise ValueError(f"{{name}} is bad")
    if Path(folder, f"{{name}}.lock").exists():
        (work / "locked").mkdir()
        (work / "locked/file").touch()
        (work / "locked").chmod(0o500)
    if Path(folder, "outside").exists():
        (work / "folder").symlink_to(Path(folder, "outside"))
        (work / "file").symlink_to(Path(folder, "outside/file"))
    return FileExport(path)


def sizes(pieces: list[Path]) -> list[int]:
    return [path.stat().st_size for path in pieces]
"""


@pytest.fixture
def project(plain_project: Project) -> Iterator[Project]:  # noqa: F811 - the fixture
    steps = plain_project.root / "steps.py"
    steps.write_text(steps.read_text() + _STEPS)
    yield plain_project
    for path, _, _ in os.walk(plain_project.workspace):
        os.chmod(path, 0o755)


def parts(project: Project, names: str = "abc", concurrency: int = 1, **settings: Any) -> None:
    project.pipeline(
        concurrency=concurrency,
        piece={
            "operation": "piece",
            "inputs": {"folder": str(project.shared)},
            "each": {"name": list(names)},
            "replay_safe": True,
            "cache": "reuse",
            **settings,
        },
        sizes={
            "operation": "sizes",
            "inputs": {"pieces": "step://piece/result"},
            "cache": "reuse",
        },
    )


def work(project: Project) -> list[str]:
    """Return the attempts that have a working copy."""
    folder = project.workspace / "work"
    return sorted(path.name for path in folder.iterdir()) if folder.exists() else []


def used(folder: Path) -> int:
    return sum(path.lstat().st_size for path in folder.rglob("*") if path.is_file())


def run_process(project: Project, run_id: str, *options: str) -> str:
    """Run in a new process, because Forge reuses no code that changed after Python started."""
    with project.start(*project.command(run_id, *options, remote=False)) as process:
        _, said = process.communicate(timeout=60)
    assert process.returncode == 0, said
    return said


def seen(project: Project, names: str = "abc") -> list[int]:
    """Return how many working copies each part found when it started."""
    return [int((project.shared / f"{name}.seen").read_text()) for name in names]


def failed_attempts(project: Project, step: str) -> list[str]:
    run = Workspace(project.workspace).run("one")
    found = run.steps[step]
    attempts = list(found.attempts)
    if found.parts is not None:
        attempts += [attempt for part in found.parts.unfinished() for attempt in part.attempts]
    return [attempt.attempt_id for attempt in attempts if attempt.status == "failed"]


def prune(project: Project, forge: Forge) -> dict[str, Any]:
    """Delete what ``forge prune`` lists."""
    place = ("--workspace", str(project.workspace), "--json")
    code = json.loads(forge("prune", *place))["code"]
    deleted: dict[str, Any] = json.loads(forge("prune", *place, "--confirm", code))
    return deleted


# What goes, and what stays.


@pytest.mark.parametrize("compute", [False, True], ids=["in-process", "compute"])
def test_disk_use_of_several_parts(project: Project, forge: Forge, compute: bool) -> None:
    settings: dict[str, Any] = {"compute": {"max_duration": 60}} if compute else {}
    parts(project, **settings)
    snapshot = project.workspace / "code-snapshots/past.tar"
    forge.run("kept", remote=False)
    assert seen(project) == [1, 2, 3]
    assert used(project.workspace / "work") >= 3 * SIZE
    shutil.rmtree(project.workspace)
    snapshot.parent.mkdir(parents=True)
    snapshot.touch()

    forge.run("one", PRUNE, remote=False)
    assert seen(project) == [1, 1, 1]  # Only its own.
    assert work(project) == []
    assert used(project.workspace / "artifacts") >= 3 * SIZE
    assert project.value("sizes") == [SIZE] * 3
    assert len(project.events("work-prune-started")) == 5  # The parts, their list and ``sizes``.
    if compute:
        assert len(list(project.workspace.glob("artifacts/attempts/*/gen-*/log.txt"))) == 3
        assert len(list(project.workspace.glob("artifacts/attempts/*/gen-*/receipt.json"))) == 3
    assert snapshot.exists()


def test_parts_that_run_together(project: Project, forge: Forge) -> None:
    names = "abcdefghijkl"
    parts(project, names, concurrency=4)
    assert SAID not in forge.run("one", PRUNE, remote=False)
    assert max(seen(project, names)) <= 4
    assert work(project) == [] and project.value("sizes") == [SIZE] * len(names)


def test_failed_part_keeps_its_folder(project: Project, forge: Forge) -> None:
    parts(project)
    (project.shared / "b.bad").touch()
    said = forge.run("one", PRUNE, code=1, remote=False)
    first = failed_attempts(project, "piece")
    assert work(project) == first and len(first) == 1
    # The commands that Forge prints next keep the option.
    (hint,) = [line for line in said.splitlines() if "forge retry" in line]
    assert PRUNE in shlex.split(hint)

    # Another failure keeps another folder, and a success deletes only its own.
    forge.retry("--part", "1", PRUNE, step="piece", code=1)
    both = failed_attempts(project, "piece")
    assert work(project) == sorted(both) and len(both) == 2
    (project.shared / "b.bad").unlink()
    forge.retry("--part", "1", PRUNE, step="piece")
    assert work(project) == sorted(both) and project.status() == "succeeded"
    assert len(prune(project, forge)["deleted"]) == 2
    assert work(project) == []


def test_reuse_after_the_deletion(project: Project, forge: Forge) -> None:
    parts(project)
    run_process(project, "one", PRUNE)
    run_process(project, "one", "--resume")
    said = run_process(project, "two", PRUNE)
    assert len(project.events("reused", "two")) == 5
    assert SAID not in said and work(project) == []
    assert project.value("sizes", "two") == [SIZE] * 3
    place = ("--workspace", str(project.workspace))
    copied = project.shared / "copied"
    forge("get", "two", "piece", "--part", "2", "--to", str(copied), *place)
    assert copied.stat().st_size == SIZE


def test_a_result_of_another_run_deletes_nothing_there(project: Project) -> None:
    parts(project)
    run_process(project, "one")
    before = work(project)
    assert len(before) == 5
    run_process(project, "two", PRUNE)
    assert len(project.events("reused", "two")) == 5
    assert work(project) == before


def test_resume_decides_for_itself(project: Project, forge: Forge) -> None:
    """The option belongs to the command, and it covers what the run finished before."""
    parts(project)
    (project.shared / "b.bad").touch()
    forge.run("one", PRUNE, code=1, remote=False)
    key = Workspace(project.workspace).run("one").plan_key
    (failed,) = work(project)
    (project.shared / "b.bad").unlink()
    forge.run("one", "--resume", remote=False)
    assert len(work(project)) == 4  # The failed one, its new attempt, the list and ``sizes``.
    forge.run("one", "--resume", PRUNE, remote=False)
    assert work(project) == [failed]
    run = Workspace(project.workspace).run("one")
    assert run.plan_key == key
    saved = json.dumps([run.plan, run.source, run.details])
    assert "prune_work" not in saved and PRUNE not in saved


def test_checkpoints_stay(project: Project, forge: Forge) -> None:
    training = Training(project, forge, remote=False)
    training.script([*saves("a", "b"), "fail"], DONE)
    forge.run("one", PRUNE, code=1, remote=False)
    (first,) = [attempt.attempt_id for attempt in project.attempts()]
    assert work(project) == [first]
    forge.retry(PRUNE)
    assert training.found() == [None, "b"]
    assert work(project) == [first] and training.saved() == ["a", "b"]
    assert project.events("checkpoints-prune-started") == []


def test_checkpoints_of_a_finished_attempt_stay(project: Project, forge: Forge) -> None:
    training = Training(project, forge, remote=False)
    training.script([*saves("a", "b")])
    forge.run("one", PRUNE, remote=False)
    assert work(project) == [] and training.saved() == ["a", "b"]


def test_remote_steps(project: Project, forge: Forge) -> None:
    project.pipeline(
        data=NUMBERS,
        fit=remote("total", **VALUES),
        last={"operation": "double", "inputs": {"value": "step://fit/result"}},
    )
    assert SAID not in forge.run("one", PRUNE)
    assert work(project) == []
    # The remote step had no folder here, and its files and their copies stay.
    assert len(project.events("work-prune-started")) == 2
    assert [project.value(step) for step in ("data", "fit", "last")] == [[1, 2], 3, 6]
    assert len(list((project.workspace / "artifacts/copies").iterdir())) == 1
    forge.run("one", "--resume", PRUNE)
    assert project.jobs() == 1


# Links and errors.


def test_link_to_a_folder_outside(project: Project, forge: Forge) -> None:
    outside = project.shared / "outside"
    outside.mkdir()
    (outside / "file").write_text("precious")
    parts(project)
    assert SAID not in forge.run("one", PRUNE, remote=False)
    assert work(project) == [] and (outside / "file").read_text() == "precious"


def test_work_folder_that_is_a_link(project: Project, forge: Forge, tmp_path: Path) -> None:
    (tmp_path / "scratch").mkdir()
    project.workspace.mkdir()
    (project.workspace / "work").symlink_to(tmp_path / "scratch")
    parts(project)
    said = forge.run("one", PRUNE, remote=False)
    assert said.count(SAID) == 1 and "is a link or a file, and Forge deletes only real" in said
    assert len(work(project)) == 5 and project.status() == "succeeded"


@pytest.mark.skipif(os.geteuid() == 0, reason="Root can delete from every folder")
@pytest.mark.parametrize("concurrency", [1, 3])
def test_error_fails_nothing(project: Project, forge: Forge, concurrency: int) -> None:
    for name in "ab":
        (project.shared / f"{name}.lock").touch()
    parts(project, concurrency=concurrency)
    said = forge.run("one", PRUNE, remote=False)
    assert said.count(SAID) == 1 and "Permission denied" in said
    assert project.status() == "succeeded" and project.value("sizes") == [SIZE] * 3
    assert len(work(project)) == 2
    for path in project.workspace.glob("work/*/locked"):
        path.chmod(0o700)
    assert len(prune(project, forge)["deleted"]) == 2 and work(project) == []


# A stop between the commit and the deletion, and during the deletion.


def _stop_after_one_file(path: Path) -> None:
    next(file for file in path.rglob("*") if file.is_file()).unlink()
    raise KeyboardInterrupt


@pytest.mark.parametrize("point", ["before", "during"])
def test_ctrl_c(
    project: Project, forge: Forge, monkeypatch: pytest.MonkeyPatch, point: str
) -> None:
    def stop(*arguments: object) -> None:
        raise KeyboardInterrupt

    parts(project)
    with monkeypatch.context() as patch:
        if point == "before":
            patch.setattr(runner, "prune_finished_work", stop)
        else:
            patch.setattr(shutil, "rmtree", _stop_after_one_file)
        said = forge.run("one", PRUNE, code=130, remote=False)
    (command,) = [line for line in said.splitlines() if line.startswith("forge run ")]
    assert "--resume" in command and PRUNE in shlex.split(command)
    assert len(work(project)) == 1
    assert len(prune(project, forge)["deleted"]) == 1 and work(project) == []
    forge(*shlex.split(command)[1:])
    assert work(project) == [] and project.value("sizes") == [SIZE] * 3
    # The part that finished did not run again.
    assert len(project.events("started")) == 5


_KILLED = """
import os, signal, shutil, sys
from pathlib import Path
from mivern_forge.cli import main
from mivern_forge.pipeline import runner

def die(*arguments):
    os.kill(os.getpid(), signal.SIGKILL)

def die_later(path):
    next(file for file in Path(path).rglob("*") if file.is_file()).unlink()
    die()

if sys.argv[1] == "before":
    runner.prune_finished_work = die
else:
    shutil.rmtree = die_later
main(sys.argv[2:])
"""


@pytest.mark.parametrize("compute", [False, True], ids=["in-process", "compute"])
@pytest.mark.parametrize("point", ["before", "during"])
def test_killed_forge(project: Project, forge: Forge, point: str, compute: bool) -> None:
    settings: dict[str, Any] = {"compute": {"max_duration": 60}} if compute else {}
    parts(project, **settings)
    command = project.command("one", PRUNE, remote=False)
    done = subprocess.run((sys.executable, "-c", _KILLED, point, *command), capture_output=True)
    assert done.returncode == -signal.SIGKILL, done.stderr
    assert len(work(project)) == 1
    assert len(prune(project, forge)["deleted"]) == 1 and work(project) == []
    forge.run("one", "--resume", PRUNE, remote=False)
    assert project.value("sizes") == [SIZE] * 3
    assert len(project.events("started")) == 5


# Python.


def frame() -> pd.DataFrame:
    return pd.DataFrame({"text": ["a", "b"]})


def table() -> TableExport:
    path = current_task_context().workdir / "table"
    path.mkdir()
    frame().to_parquet(path / "part-0.parquet")
    return TableExport(path)


def folder() -> DirectoryExport:
    path = current_task_context().workdir / "folder"
    path.mkdir()
    (path / "text").write_text("a")
    return DirectoryExport(path)


def switch() -> int:
    if os.environ.get("FORGE_TEST_SWITCH") == "off":
        raise ValueError("The switch is off")
    return 1


def score(benchmark: pd.DataFrame) -> Evaluation:
    metric = Metric(name="rows", version="1", higher_is_better=True)
    count = len(benchmark)
    found = Score(metric, 1.0, evaluated=count, expected=count)
    return Evaluation(benchmark="benchmark", settings={}, scores=(found,))


@pytest.mark.parametrize("compute", [None, Compute()], ids=["in-process", "compute"])
def test_python_values(tmp_path: Path, compute: Compute | None) -> None:
    rows = Step("rows", frame, compute=compute)
    cleaned = Step("clean", clean, each={"file": ["a", "b"]}, replay_safe=True, compute=compute)
    steps = [
        rows,
        cleaned,
        Step("table", table, compute=compute),
        Step("folder", folder, compute=compute),
        Step("score", score, inputs={"benchmark": rows.output}, compute=compute),
        Step("report", report, inputs={"cleaned": cleaned.output}, compute=compute),
    ]
    result = Pipeline("x", steps, base_dir=Path(__file__).parent).run(tmp_path, prune_work=True)
    assert list((tmp_path / "work").iterdir()) == []
    values: dict[str, Any] = {step.name: result[step].value for step in steps}
    assert values["rows"].equals(frame()) and values["table"].to_pandas().equals(frame())
    assert (values["folder"].path / "text").read_text() == "a"
    assert values["score"].scores[0].evaluated == 2
    assert [part.path.read_text() for part in values["clean"]] == ["a en", "b en"]
    assert values["report"] == ["a en", "b en"]


def test_python_message_and_retry(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    pipeline = Pipeline("x", [Step("rows", frame), Step("folder", folder)])

    def refuse(path: Path) -> None:
        raise PermissionError(13, "Permission denied", str(path))

    with monkeypatch.context() as patch:
        patch.setattr(shutil, "rmtree", refuse)
        pipeline.run(tmp_path, run_id="one", prune_work=True)
    assert capsys.readouterr().err.count(f"forge: {SAID}") == 1
    assert len(list((tmp_path / "work").iterdir())) == 2
    pipeline.run(tmp_path, run_id="one", resume=True, prune_work=True)
    assert list((tmp_path / "work").iterdir()) == []

    monkeypatch.setenv("FORGE_TEST_SWITCH", "off")
    switched = Pipeline("switch", [Step("switch", switch)])
    with pytest.raises(ValueError, match="The switch is off"):
        switched.run(tmp_path, run_id="two", prune_work=True)
    assert len(list((tmp_path / "work").iterdir())) == 1
    monkeypatch.delenv("FORGE_TEST_SWITCH")
    switched.retry("switch", tmp_path, run_id="two", prune_work=True)
    assert len(list((tmp_path / "work").iterdir())) == 1  # That of the failed attempt.


def move_into_the_work_folder() -> str:
    os.chdir(current_task_context().workdir)
    return "done"


def current_folder() -> str:
    return str(Path.cwd())


def test_the_current_folder_stays(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    moves = Step("moves", move_into_the_work_folder)
    pipeline = Pipeline("x", [moves, Step("here", current_folder, needs=[moves])])
    here = pipeline.run(tmp_path / "runs", run_id="one", prune_work=True)["here"].value
    assert Path(str(here)).is_dir()
    assert len(list((tmp_path / "runs/work").iterdir())) == 1


def test_a_message_that_nobody_reads_fails_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(path: Path) -> None:
        raise PermissionError(13, "Permission denied", str(path))

    def closed(message: str) -> None:
        raise BrokenPipeError(32, "Broken pipe")

    monkeypatch.setattr(shutil, "rmtree", refuse)
    monkeypatch.setattr(authoring, "_say", closed)
    pipeline = Pipeline("x", [Step("rows", frame)])
    pipeline.run(tmp_path, run_id="one", prune_work=True)
    assert Workspace(tmp_path).run("one").status == "succeeded"
