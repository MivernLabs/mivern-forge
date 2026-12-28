"""Steps with ``each`` at a provider, after a stopped Forge process, and with ``forge retry``."""

from __future__ import annotations

import json
import re
import signal
import sqlite3
import sys
from collections.abc import Iterator
from contextlib import closing
from io import StringIO
from pathlib import Path
from threading import Timer
from typing import Any

import pytest
from remote_fakes import APP_KIND, CALL_KIND, FakeFiles
from test_remote_steps import IMAGE, Forge, Project, remote, until
from test_remote_steps import forge as forge
from test_remote_steps import project as plain_project  # noqa: F401 - a fixture

from mivern_forge.cli_output import show_run
from mivern_forge.compute.remote import (
    Note,
    ProviderRefused,
    ProviderUnavailable,
    RemoteJob,
    SaveId,
)
from mivern_forge.pipeline import part_steps, runner
from mivern_forge.pipeline.state import StateStore
from mivern_forge.terminal import Terminal
from mivern_forge.workspace import Workspace

_STEPS = """
from mivern_forge import complete_checkpoint


def part(name: str, folder: str) -> str:
    here = Path(folder)
    (here / f"{name}.ran").touch()
    while (here / f"{name}.hold").exists():
        time.sleep(0.02)
    if (here / f"{name}.bad").exists():
        raise ValueError(f"{name} is bad")
    return name.upper()


def again(name: str, folder: str) -> str:
    return part(f"{name}-again", folder)


def joined(parts: list[str]) -> str:
    return ",".join(parts)


def saving(name: str, store: str) -> str:
    if (resume := os.environ.get("FORGE_RESUME_DIR")) is not None:
        return Path(resume, "data").read_text()
    for save in ("early", "late"):
        path = Path(os.environ["FORGE_CHECKPOINT_DIR"], save)
        path.mkdir()
        (path / "data").write_text(f"{name} {save}")
        complete_checkpoint(path)
        # Forge skips a checkpoint if a newer one is there before it can save it.
        while not any(
            data.read_text() == f"{name} {save}"
            for record in Path(store).glob("attempts/*/gen-*/checkpoints/*/checkpoint.json")
            for data in record.parent.rglob("data")
        ):
            time.sleep(0.02)
    raise ValueError(f"{name} is bad")


def letters(folder: str) -> list[str]:
    while not list(Path(folder).glob("*.ran")):  # The other job runs.
        time.sleep(0.02)
    return ["a", "b"]


def settings() -> str:
    return "fine"


def part_with(name: str, folder: str, settings: str) -> str:
    return part(name, folder) + settings


def gated(parts: list[str], folder: str) -> str:
    if not Path(folder, "ready").exists():
        raise ValueError("The gate is closed")
    return ",".join(parts)
"""


@pytest.fixture
def project(plain_project: Project) -> Iterator[Project]:  # noqa: F811 - the fixture
    steps = plain_project.root / "steps.py"
    steps.write_text(steps.read_text() + _STEPS)
    yield plain_project


def _clean(project: Project, names: str, *, at: bool = True, **settings: Any) -> dict[str, Any]:
    """Return a step with a part for each letter, at the provider or on this machine."""
    step = {"operation": "part", "compute": {"max_duration": 60}} if at else {"operation": "part"}
    inputs = {"folder": str(project.shared)}
    return {**step, "inputs": inputs, "each": {"name": list(names)}, "replay_safe": True} | settings


JOINED = {"operation": "joined", "inputs": {"parts": "step://clean/result"}, "replay_safe": True}


def _mark(project: Project, kind: str, names: str, *, there: bool = True) -> None:
    for name in names:
        path = project.shared / f"{name}.{kind}"
        if there:
            path.touch()
        else:
            path.unlink()


def _causes(project: Project, run_id: str = "one") -> dict[str, list[tuple[str, str]]]:
    """Return the cause and the status of each attempt of the parts."""
    found: dict[str, list[tuple[str, str]]] = {}
    with closing(sqlite3.connect(project.workspace / "control.sqlite")) as db:
        for name, cause, status in db.execute(
            "SELECT step,cause,status FROM attempts WHERE run_id=? AND step LIKE '%:%' "
            "ORDER BY step,rowid",
            (run_id,),
        ):
            found.setdefault(name, []).append((cause, status))
    return found


def _payload(project: Project, part: str) -> Path:
    task = StateStore(project.workspace).task("one", part)
    assert task["kind"] != "local"
    folder: str = json.loads(task["outputs_json"])["result"]["path"]
    (path,) = (project.provider.root / "volume" / folder / "payload").iterdir()
    return path


def _kill_after(project: Project, count: int, *, at: bool = True) -> None:
    """Kill Forge while this many parts run."""
    with project.start(*project.command("one", remote=at)) as process:
        project.until_ran(count)
        process.kill()
        process.communicate()


OK = [("first", "succeeded")]


@pytest.mark.parametrize("concurrency", [1, 3])
def test_parts_at_the_provider_feed_steps_there_and_here(
    project: Project, forge: Forge, concurrency: int
) -> None:
    project.pipeline(
        concurrency=concurrency,
        clean=_clean(project, "aba"),
        there=remote("joined", inputs=JOINED["inputs"]),
        here=JOINED,
    )
    forge.run()
    assert [project.value(step) for step in ("there", "here")] == ["A,B,A"] * 2
    assert project.jobs() == 3
    assert _causes(project) == {"clean:0": OK, "clean:1": OK}
    # The step here has a copy of each part, and the one there reads the parts in place.
    assert len(list((project.workspace / "artifacts/copies").iterdir())) == 2
    assert not (project.provider.root / "volume/copies").exists()
    forge.resume()
    assert project.jobs() == 3


def test_each_part_runs_on_several_nodes(project: Project, forge: Forge) -> None:
    project.provider.gpus(*["A10"] * 4)
    compute = {"nodes": 2, "gpus": 4, "device_type": "a10", "max_duration": 60}
    project.pipeline(concurrency=2, clean=_clean(project, "aba", compute=compute), report=JOINED)
    forge.run()
    assert project.value("report") == "A,B,A"
    assert _causes(project) == {"clean:0": OK, "clean:1": OK}
    calls = [path.name for path in (project.provider.root / "jobs").iterdir()]
    assert [project.provider.containers(call) for call in calls] == [2, 2]


@pytest.mark.parametrize("at", [True, False])
def test_one_step_reads_parts_from_here_and_from_the_provider(
    project: Project, forge: Forge, at: bool
) -> None:
    both = {"first": "step://clean/result", "second": "step://more/result"}
    steps = project.root / "steps.py"
    steps.write_text(
        steps.read_text()
        + "\n\ndef both(first: list[str], second: list[str]) -> str:\n"
        + '    return ",".join(first + second)\n'
    )
    project.pipeline(
        clean=_clean(project, "ab", at=False),
        more=_clean(project, "ba"),
        last=remote("both", inputs=both) if at else {"operation": "both", "inputs": both},
    )
    forge.run()
    assert project.value("last") == "A,B,B,A"
    assert project.jobs() == (3 if at else 2)


def test_a_failed_part_lets_the_other_jobs_go_on(project: Project, forge: Forge) -> None:
    project.pipeline(concurrency=3, clean=_clean(project, "abc"), report=JOINED)
    _mark(project, "bad", "b")
    shown = forge.run(code=1)
    assert "1 of 3 parts of step clean failed." in shown and "b is bad" in shown
    assert shown.count("Step clean failed.") == 1 and "forge retry one clean" in shown
    assert _causes(project) == {"clean:0": OK, "clean:1": [("first", "failed")], "clean:2": OK}
    _mark(project, "bad", "b", there=False)
    forge.resume()
    assert project.value("report") == "A,B,C"
    assert project.jobs() == 4


def test_show_names_the_secrets_of_the_parts(project: Project, forge: Forge) -> None:
    def shown(run_id: str) -> list[list[str]]:
        """Return the names that each view of a run without open parts has below the step."""
        screen = StringIO()
        show_run(Terminal(screen), Workspace(project.workspace).run(run_id), workspace="runs")
        command = ("show", run_id, "--workspace", str(project.workspace))
        views = [screen.getvalue(), forge(*command), forge(*command, "--all")]
        return [re.findall("^    Modal Secrets  (.*)$", view, re.MULTILINE) for view in views]

    project.pipeline(clean=_clean(project, "ab", cache="reuse"))
    _mark(project, "bad", "ab")
    project.profile(secrets=["old"])
    forge.run(code=1)
    _mark(project, "bad", "ab", there=False)
    project.profile(secrets=["wandb", "huggingface"])
    forge.run("two")
    assert shown("two") == [["wandb, huggingface"]] * 3

    # The parts of the first run take the results of the second. Their failed attempts made none.
    jobs = project.jobs()
    forge.resume()
    assert project.jobs() == jobs == 4
    assert shown("one") == [[]] * 3


@pytest.mark.parametrize("resume", [True, False])
def test_jobs_of_a_killed_process_end_and_count(
    project: Project, forge: Forge, resume: bool
) -> None:
    project.pipeline(concurrency=3, clean=_clean(project, "abcd"), report=JOINED)
    _mark(project, "hold", "abc")
    _kill_after(project, 3)
    _mark(project, "bad", "b")
    _mark(project, "hold", "abc", there=False)
    options = ("--resume",) if resume else ()
    assert "1 of 4 parts of step clean failed." in forge.run("one", *options, code=1)
    # The failed part does not run twice in one command, and the last one ran.
    assert _causes(project) == {
        **{"clean:0": OK, "clean:1": [("first", "failed")]},
        **{"clean:2": OK, "clean:3": OK},
    }
    _mark(project, "bad", "b", there=False)
    forge.resume()
    assert project.value("report") == "A,B,C,D"
    assert project.jobs() == 5


def test_too_many_failures_stop_the_jobs_of_a_killed_process(
    project: Project, forge: Forge, monkeypatch: pytest.MonkeyPatch
) -> None:
    for module in (runner, part_steps):
        monkeypatch.setattr(module, "MAX_FAILED_PARTS", 1)
    project.pipeline(concurrency=3, clean=_clean(project, "abcd"), report=JOINED)
    _mark(project, "hold", "abc")
    _kill_after(project, 3)
    _mark(project, "bad", "b")
    _mark(project, "hold", "b", there=False)
    assert "stops a step after 1 different ones" in forge.resume(code=1)
    assert _causes(project) == {
        "clean:0": [("first", "cancelled")],
        "clean:1": [("first", "failed")],
        "clean:2": [("first", "cancelled")],
    }
    _mark(project, "bad", "b", there=False)
    _mark(project, "hold", "ac", there=False)
    forge.resume()
    assert project.value("report") == "A,B,C,D"


def test_parts_that_a_killed_process_left_here_run_again(project: Project, forge: Forge) -> None:
    project.pipeline(concurrency=3, clean=_clean(project, "abcd"), report=JOINED)
    _mark(project, "hold", "abc")
    _kill_after(project, 3, at=False)
    _mark(project, "hold", "abc", there=False)
    forge.run("one", remote=False)
    assert project.value("report") == "A,B,C,D"
    causes = _causes(project)
    # The processes of these three ended with Forge or at the next start.
    for part in ("clean:0", "clean:1", "clean:2"):
        assert [cause for cause, _ in causes[part]] == ["first", "resume"]
    assert causes["clean:3"] == OK


def test_ctrl_c_leaves_the_jobs_of_the_parts(project: Project, forge: Forge) -> None:
    project.pipeline(concurrency=2, clean=_clean(project, "ab"), report=JOINED)
    _mark(project, "hold", "ab")
    with project.start(*project.command("one")) as process:
        project.until_ran(2)
        process.send_signal(signal.SIGINT)
        _, err = process.communicate(timeout=60)
    assert process.returncode == 130
    assert "These steps go on without Forge and cost money: clean (2 parts)." in err
    step = Workspace(project.workspace).run("one").steps["clean"]
    assert step.parts is not None
    assert (step.status, step.parts.counts()) == ("running", {"running": 2})
    shown = StringIO()
    show_run(Terminal(shown), Workspace(project.workspace).run("one"), workspace="runs")
    assert "cost money for these steps: clean (2 parts)" in " ".join(shown.getvalue().split())
    _mark(project, "hold", "ab", there=False)
    forge.run()
    assert project.value("report") == "A,B"
    assert project.jobs() == 2


def test_infrastructure_failures_count_for_each_part(project: Project, forge: Forge) -> None:
    steps: dict[str, Any] = {"clean": _clean(project, "ab"), "report": JOINED}
    project.pipeline(**steps)
    project.provider.change(clock_offset=5000)  # Every worker starts too late.
    project.die(CALL_KIND)
    project.pipeline(concurrency=2, **steps)
    assert "2 of 2 parts of step clean failed." in forge.run(code=1)
    failed = [("first", "failed"), ("automatic", "failed"), ("automatic", "failed")]
    assert _causes(project) == {"clean:0": failed, "clean:1": failed}


def test_a_cancel_after_an_infrastructure_failure_is_no_failed_part(
    project: Project, forge: Forge, monkeypatch: pytest.MonkeyPatch
) -> None:
    project.pipeline(clean=_clean(project, "a"), report=JOINED)
    project.provider.change(clock_offset=5000)

    def cancel(*_: object) -> None:
        raise runner.PipelineCancelled("The caller stopped the run")

    with monkeypatch.context() as patch:
        patch.setattr(runner.LocalRunner, "_allow_retry", cancel)
        forge.run(code=3)
    assert project.status() == "cancelled"
    project.provider.change(clock_offset=0)
    forge.resume()
    assert project.value("report") == "A"


def test_a_damaged_part_there_runs_again_alone(project: Project, forge: Forge) -> None:
    gated = {"parts": "step://clean/result", "folder": str(project.shared)}
    project.pipeline(
        clean=_clean(project, "abca"),
        report=remote("gated", inputs=gated, replay_safe=True),
    )
    assert "The gate is closed" in forge.run(code=1)
    (project.shared / "ready").touch()
    _payload(project, "clean:0").write_text('"X"')
    jobs = project.jobs()
    assert "comes from step clean:0 (and 1 equal part)" in forge.resume(code=1)
    assert project.jobs() == jobs + 1  # Only the worker could see it.
    forge.resume()
    assert project.value("report") == "A,B,C,A"
    assert project.jobs() == jobs + 3
    assert _causes(project) == {
        "clean:0": [*OK, ("resume", "succeeded")],
        "clean:1": OK,
        "clean:2": OK,
    }


@pytest.fixture
def damaged(project: Project, forge: Forge, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Return the damaged input of 12 parts, after a run in which the first part failed."""
    inputs = {"folder": str(project.shared), "settings": "step://cfg/result"}
    clean = _clean(project, "abcdefghijkl", operation="part_with", inputs=inputs)
    project.pipeline(cfg=remote("settings", replay_safe=True), clean=clean)
    _mark(project, "bad", "a")
    with monkeypatch.context() as patch:
        for module in (runner, part_steps):
            patch.setattr(module, "MAX_FAILED_PARTS", 1)
        forge.run(code=1)
    _mark(project, "bad", "a", there=False)
    payload = project.payload("cfg")
    payload.write_text("x" * payload.stat().st_size)
    return payload


FOUND = "Step clean failed. Input settings comes from step cfg."


@pytest.mark.parametrize("concurrency", [1, 4])
def test_a_damaged_input_of_all_parts_stops_the_run(
    project: Project, forge: Forge, damaged: Path, concurrency: int
) -> None:
    pipeline = project.root / "x.yaml"
    pipeline.write_text(pipeline.read_text().replace("rency: 1", f"rency: {concurrency}"))
    jobs = project.jobs()
    shown = forge.resume(code=1)
    assert FOUND in shown and "forge show one" in shown
    assert "parts of step clean failed" not in shown and "No such file" not in shown
    assert jobs < project.jobs() <= jobs + concurrency
    forge.resume()
    assert project.status() == "succeeded" and len(_causes(project)) == 12


def test_a_job_of_a_killed_process_finds_a_damaged_input(
    project: Project, forge: Forge, damaged: Path
) -> None:
    with project.start(*project.command("one", "--resume"), die=CALL_KIND) as process:
        process.communicate(timeout=60)
    jobs = project.jobs()
    assert FOUND in forge.resume(code=1)
    assert project.jobs() == jobs  # No other part started with the same input.


def test_a_refusal_of_the_list_leaves_the_other_job(
    project: Project, forge: Forge, monkeypatch: pytest.MonkeyPatch
) -> None:
    project.pipeline(
        concurrency=2,
        names=remote("letters", inputs={"folder": str(project.shared)}),
        fit=remote("wait", inputs={"folder": str(project.shared)}),
        clean=_clean(project, "", each={"name": "step://names/result"}),
    )
    download = FakeFiles.download
    refused: list[str] = []

    def refuse(files: FakeFiles, path: str, target: Path) -> None:
        if refused or project.causes("names") != [("first", "succeeded")]:
            return download(files, path, target)
        refused.append(path)
        Timer(1, project.go).start()  # The refusal comes while the other job runs.
        raise ProviderRefused("The fake provider refuses the list")

    monkeypatch.setattr(FakeFiles, "download", refuse)
    assert "refuses the list" in forge.run(code=1)
    assert refused and project.causes("fit") == [("first", "succeeded")]
    assert project.jobs() == 2
    forge.resume()
    assert _causes(project) == {"clean:0": OK, "clean:1": OK}


def test_a_damaged_copy_of_a_part_is_written_again(project: Project, forge: Forge) -> None:
    gated = {"parts": "step://clean/result", "folder": str(project.shared)}
    project.pipeline(
        clean=_clean(project, "ab", at=False),
        report=remote("gated", inputs=gated, replay_safe=True),
    )
    forge.run(code=1)
    (project.shared / "ready").touch()
    copies = list((project.provider.root / "volume/copies").glob("*/payload/*"))
    assert len(copies) == 2
    copies[0].write_text('"X"')
    forge.resume(code=1)
    forge.resume()
    assert project.value("report") == "A,B"
    assert _causes(project) == {"clean:0": OK, "clean:1": OK}


def _second(project: Project, *, at: bool) -> dict[str, Any]:
    """Return a step that reads the result of one part of ``clean`` in each of its own parts."""
    chained = {"each": {"name": "step://clean/result"}}
    return _clean(project, "", at=at, operation="again", **chained)


@pytest.mark.parametrize(("first", "then"), [(True, True), (True, False), (False, True)])
def test_a_chain_at_the_provider_and_here(
    project: Project, forge: Forge, first: bool, then: bool
) -> None:
    project.pipeline(
        concurrency=2,
        clean=_clean(project, "aba", at=first),
        second=_second(project, at=then),
        report={**JOINED, "inputs": {"parts": "step://second/result"}},
    )
    forge.run()
    assert project.value("report") == "A-AGAIN,B-AGAIN,A-AGAIN"
    assert project.jobs() == 2 * (first + then)
    assert _causes(project) == dict.fromkeys(["clean:0", "clean:1", "second:0", "second:1"], OK)
    # Forge moves a result only if the next step runs somewhere else. The report runs here.
    here = project.workspace / "artifacts/copies"
    assert len(list(here.iterdir())) == 2
    there = project.provider.root / "volume/copies"
    assert (len(list(there.iterdir())) if there.exists() else 0) == (0 if first else 2)
    forge.resume()
    assert project.jobs() == 2 * (first + then)


def test_a_chained_part_finds_a_damaged_result_there(project: Project, forge: Forge) -> None:
    project.pipeline(clean=_clean(project, "abc"), second=_second(project, at=True))
    bad = project.shared / "B-again.bad"
    bad.touch()
    assert "1 of 3 parts of step second failed" in forge.run(code=1)
    bad.unlink()
    _payload(project, "clean:1").write_text('"X"')
    shown = forge.resume(code=1)  # Only the worker could see it.
    assert "Step second failed. Input name comes from step clean:1." in shown
    forge.resume()
    assert project.status() == "succeeded"
    failed = [("first", "failed"), ("resume", "failed"), ("resume", "succeeded")]
    assert _causes(project) == {
        "clean:0": OK,
        "clean:1": [*OK, ("resume", "succeeded")],
        "clean:2": OK,
        "second:0": OK,
        "second:1": failed,
        "second:2": OK,
    }


def test_a_killed_process_leaves_the_jobs_of_a_chain(project: Project, forge: Forge) -> None:
    project.pipeline(concurrency=2, clean=_clean(project, "ab"), second=_second(project, at=True))
    held = [project.shared / f"{name}-again.hold" for name in "AB"]
    for path in held:
        path.touch()
    _kill_after(project, 4)
    for path in held:
        path.unlink()
    forge.resume()
    assert project.status() == "succeeded" and project.jobs() == 4
    assert _causes(project) == dict.fromkeys(["clean:0", "clean:1", "second:0", "second:1"], OK)


def test_a_retry_repeats_only_the_parts_without_a_result(project: Project, forge: Forge) -> None:
    project.pipeline(concurrency=2, clean=_clean(project, "abcd"), report=JOINED)
    project.provider.change(delays={"receipt.json": None})
    _mark(project, "hold", "cd")
    with project.start(*project.command("one")) as process:
        until(lambda: len(project.events("unknown")) == 2)
        _, err = process.communicate(timeout=60)
    assert process.returncode == 1 and "forge retry one clean --part " in err
    unknown = [("first", "unknown")]
    assert _causes(project) == {"clean:0": unknown, "clean:1": unknown}
    _mark(project, "hold", "cd", there=False)
    # Forge names the part that it settles first.
    assert re.search("forge retry one clean --part [01] --workspace", forge.resume(code=1))
    assert "Choose step clean with --part 0" in forge.retry(step="clean:0", code=1)
    shown = forge.retry(step="clean", code=1)
    assert "Step clean:0 ended" in shown and "Step clean:1 ended" in shown and "--yes" in shown
    project.provider.change(delays={})
    # The receipts are there now, so only the parts that never started need a job.
    jobs = project.jobs()
    forge.retry(step="clean")
    assert project.value("report") == "A,B,C,D"
    assert project.jobs() == jobs + 2 == 4
    assert "already has a result" in forge.retry(step="clean", code=1)


def test_a_confirmed_retry_approves_each_open_part(project: Project, forge: Forge) -> None:
    project.pipeline(clean=_clean(project, "ab"), report=JOINED)

    def lose(job: RemoteJob, save_id: SaveId, note: Note) -> None:
        save_id(APP_KIND, "ap-lost")
        raise ProviderUnavailable("No answer")

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(project.provider, "submit", lose)
        forge.run(code=1)
    assert _causes(project) == {"clean:0": [("first", "unresolved")]}
    assert "forge retry one clean --part 0 --workspace" in forge.retry(step="report", code=1)
    assert project.jobs() == 0
    forge.retry("--yes", step="clean")
    assert project.value("report") == "A,B"
    assert _causes(project) == {
        "clean:0": [("first", "failed"), ("approved", "succeeded")],
        "clean:1": OK,
    }


@pytest.mark.parametrize("concurrency", [1, 2])
def test_a_retry_approves_one_part(project: Project, forge: Forge, concurrency: int) -> None:
    project.pipeline(concurrency=concurrency, clean=_clean(project, "abcd"), report=JOINED)

    def lose(job: RemoteJob, save_id: SaveId, note: Note) -> None:
        save_id(APP_KIND, "ap-lost")
        raise ProviderUnavailable("No answer")

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(project.provider, "submit", lose)
        forge.run(code=1)
        # A run without a provider that answers loses one job for each worker.
        lost = _causes(project)
        assert lost == {f"clean:{index}": [("first", "unresolved")] for index in range(concurrency)}
    question = forge.retry("--part", "0", code=1, step="clean")
    assert "Step clean:0" in question and "clean:1" not in question and "--yes" in question
    assert _causes(project) == lost and project.jobs() == 0

    done = {"clean:0": [("first", "failed"), ("approved", "succeeded")]}
    if concurrency == 1:
        forge.retry("--part", "0", "--yes", step="clean")
        assert _causes(project) == done | {f"clean:{index}": OK for index in (1, 2, 3)}
    else:
        # The other lost job needs its own approval. It stops the run only after the chosen part.
        shown = forge.retry("--part", "0", "--yes", step="clean", code=1)
        assert "Step clean:1" in shown and "forge retry one clean --part 1 --workspace" in shown
        assert _causes(project) == done | {"clean:1": [("first", "unresolved")]}
        shown = forge.retry("--part", "0", "--yes", step="clean", code=1)
        assert "Step clean:0 already has a result" in shown
        forge.retry("--part", "1", "--yes", step="clean")
        assert _causes(project)["clean:1"] == [("first", "failed"), ("approved", "succeeded")]
    assert project.value("report") == "A,B,C,D" and project.jobs() == 4


class _Answer(StringIO):
    def isatty(self) -> bool:
        return True


@pytest.mark.parametrize("how", ["refused", "--yes", "question"])
def test_a_retry_names_an_equal_part_once(
    project: Project, forge: Forge, monkeypatch: pytest.MonkeyPatch, how: str
) -> None:
    project.pipeline(clean=_clean(project, "aba"), report=JOINED)

    def lose(job: RemoteJob, save_id: SaveId, note: Note) -> None:
        save_id(APP_KIND, "ap-lost")
        raise ProviderUnavailable("No answer")

    with monkeypatch.context() as patch:
        patch.setattr(project.provider, "submit", lose)
        forge.run(code=1)
    if how == "question":
        monkeypatch.delenv("CI", raising=False)
        monkeypatch.setattr(sys, "stdin", _Answer("y\n"))
        monkeypatch.setattr(sys.stderr, "isatty", lambda: True, raising=False)
    options = ["--part", "2", *(["--yes"] if how == "--yes" else [])]
    shown = forge.retry(*options, step="clean", code=how == "refused")
    note = "Position 2 has the same value as position 0, so part 0 stands for both."
    assert shown.count(note) == 1
    assert ("Run the step again?" in shown) == (how == "question")
    if how == "refused":
        file = project.root / "x.yaml"
        file.write_text(file.read_text().replace("- b\n", "- c\n"))
        for changed in (options, [*options, "--yes"]):
            shown = forge.retry(*changed, step="clean", code=1)
            assert "The pipeline changed since run one started" in shown and note not in shown


def test_a_part_that_fails_again_after_its_approval(project: Project, forge: Forge) -> None:
    project.pipeline(clean=_clean(project, "abc"), report=JOINED)
    _mark(project, "bad", "ab")
    # Two parts need another attempt, so the command is for the whole step.
    assert "forge retry one clean --workspace" in forge.run(code=1)
    _mark(project, "bad", "a", there=False)
    shown = forge.retry("--part", "1", step="clean", code=1)
    assert "1 of 3 parts of step clean failed" in shown
    assert "forge retry one clean --part 1 --workspace" in shown
    # The run opens the list once, so the count of the parts never goes back.
    assert len(project.events("parts")) == 2 and shown.count("running   3 parts") == 1
    assert re.findall(r"(\d) of 3 parts done", shown) == ["1", "2"]
    failed = ("first", "failed")
    causes = _causes(project)
    assert causes["clean:1"] == [failed, ("approved", "failed")]
    assert causes["clean:0"] == [failed, ("resume", "succeeded")] and causes["clean:2"] == OK


def test_a_retry_finds_damage_that_only_a_download_shows(project: Project, forge: Forge) -> None:
    project.pipeline(clean=_clean(project, "ab"), report=JOINED)
    forge.run()
    _payload(project, "clean:1").write_text('"X"')
    forge.retry(step="clean")
    assert project.value("report") == "A,B"
    assert _causes(project) == {"clean:0": OK, "clean:1": [*OK, ("approved", "succeeded")]}


def test_a_retry_of_parts_takes_no_checkpoint(project: Project, forge: Forge) -> None:
    project.pipeline(clean=_clean(project, "ab"), report=JOINED)
    _mark(project, "bad", "a")
    forge.run(code=1)
    checkpoint = "attempts/x/gen-1/checkpoints/one"
    shown = forge.retry("--checkpoint", checkpoint, step="clean", code=1)
    assert "one checkpoint cannot serve its parts" in shown


@pytest.mark.parametrize("at", [True, False], ids=["provider", "local"])
def test_a_retry_of_one_part_takes_a_checkpoint(project: Project, forge: Forge, at: bool) -> None:
    store = project.provider.root / "volume" if at else project.workspace / "artifacts"
    settings: dict[str, Any] = {"operation": "saving", "inputs": {"store": str(store)}}
    project.pipeline(clean=_clean(project, "ab", **settings), report=JOINED)
    forge.run(remote=at, code=1)

    def early(part: str) -> str:
        attempt = StateStore(project.workspace).task("one", part)["attempt_id"]
        (path,) = store.glob(f"attempts/{attempt}/gen-*/checkpoints/early")
        return path.relative_to(store).as_posix()

    own, other = early("clean:0"), early("clean:1")
    # The checkpoint of another part is refused, like that of another step.
    shown = forge.retry("--part", "0", "--checkpoint", other, step="clean", code=1)
    assert "It belongs to step clean:1 of run one" in shown
    if not at:
        # Only a part with a result loses its checkpoints. The other one can still need them.
        items = Workspace(project.workspace).preview_prune(["one"]).items
        assert {item.step for item in items if item.kind == "checkpoints"} == {"clean:1"}
    forge.retry("--part", "0", "--checkpoint", own, step="clean")
    # The other part went on from its own newest checkpoint.
    assert project.value("report") == "a early,b late"


@pytest.mark.parametrize("concurrency", [1, 2])
def test_a_run_with_parts_acts_on_the_cancel_of_another_run(
    project: Project, forge: Forge, concurrency: int
) -> None:
    project.pipeline("other", fit=remote("wait", inputs={"folder": str(project.shared)}))
    with project.start(*project.command("two", name="other"), die=CALL_KIND) as process:
        process.communicate(timeout=60)
    project.until_ran()
    project.pipeline(concurrency=concurrency, clean=_clean(project, "ab"))
    _mark(project, "hold", "ab")
    with project.start(*project.command("one")) as process:
        until(lambda: (project.shared / "a.ran").exists())
        forge.cancel("two")
        assert project.status("two") == "cancelled" and project.status() == "running"
        _mark(project, "hold", "ab", there=False)
        _, err = process.communicate(timeout=60)
    assert process.returncode == 0, err


def test_cancel_ends_the_jobs_of_the_parts(project: Project, forge: Forge) -> None:
    project.pipeline(concurrency=2, clean=_clean(project, "abc"), report=JOINED)
    _mark(project, "hold", "abc")
    with project.start(*project.command("one")) as process:
        until(lambda: (project.shared / "b.ran").exists())
        forge.cancel()
        process.communicate(timeout=60)
    assert project.status() == "cancelled"
    cancelled = [("first", "cancelled")]
    assert _causes(project) == {"clean:0": cancelled, "clean:1": cancelled}
    _mark(project, "hold", "abc", there=False)
    forge.resume()
    assert project.value("report") == "A,B,C"


REASON = "The other image has the same packages"
OTHER_IMAGE = IMAGE.replace("a" * 64, "b" * 64)


def _carry(forge: Forge, run_id: str = "two", step: str = "clean") -> tuple[str, list[str]]:
    """Preview a carry from run ``one``. Return its text and the options that confirm it."""
    carry = ("--carry", f"{step}=one")
    shown = forge.run(run_id, *carry, code=1)
    found = re.search("--confirm ([0-9a-f]+)", shown)
    assert found is not None, shown
    return shown, [*carry, "--confirm", found[1], "--reason", REASON]


def test_a_carried_part_starts_no_job(project: Project, forge: Forge) -> None:
    project.pipeline(clean=_clean(project, "abc"), report=JOINED)
    _mark(project, "bad", "b")
    forge.run(code=1)
    _mark(project, "bad", "b", there=False)
    assert project.jobs() == 3
    project.profile(image=OTHER_IMAGE)
    project.pipeline(clean=_clean(project, "cadb"), report=JOINED)
    shown, confirmed = _carry(forge)
    assert "2 of 4 values take a result, and 2 run" in shown
    assert "Files: at a provider, unchecked" in shown and "may still run" not in shown
    planned = forge(
        *("plan", str(project.root / "x.yaml"), "--workspace", str(project.workspace)),
        *("--profile", str(project.root / "profile.yaml"), "--carry", "clean=one"),
    )
    assert "clean runs for 2 parts. The others take a carried result" in planned
    assert '"reason": "carried_parts"' in planned
    done = forge.run("two", *confirmed)
    assert "clean   carried   2 of 4 parts from run one" in done
    assert project.jobs() == 5
    assert project.value("report", "two") == "C,A,D,B"
    assert _causes(project, "two") == {"clean:2": OK, "clean:3": OK}
    # A resume takes the choice from the saved plan.
    forge.resume("two")
    assert project.jobs() == 5


def test_no_job_starts_before_every_carried_part_is_checked(project: Project, forge: Forge) -> None:
    project.pipeline(clean=_clean(project, "ab"))
    forge.run()
    project.profile(image=OTHER_IMAGE)
    project.pipeline(clean=_clean(project, "nab"))  # The new part comes first.
    _, confirmed = _carry(forge)
    _payload(project, "clean:1").write_text('"longer"')
    shown = forge.run("two", *confirmed, code=1)
    assert "cannot use 1 of the 2 results of step clean carried from run one" in shown
    assert 'Part 2, "b".' in shown
    assert project.jobs() == 2 and not _causes(project, "two")


def test_the_reader_finds_a_change_of_a_carried_part_there(project: Project, forge: Forge) -> None:
    """A file with the same size passes the first check, as for any result at a provider."""
    project.pipeline(clean=_clean(project, "ab"))
    forge.run()
    project.profile(image=OTHER_IMAGE)
    project.pipeline(clean=_clean(project, "ab"), report=JOINED)
    _, confirmed = _carry(forge)
    _payload(project, "clean:1").write_text('"X"')
    assert "clean:1" in forge.run("two", *confirmed, code=1)
    assert project.jobs() == 2
    assert "carried from run one" in forge.run("two", "--resume", code=1)
    assert project.jobs() == 2


def test_a_preview_names_parts_that_can_still_run(project: Project, forge: Forge) -> None:
    project.pipeline(concurrency=2, clean=_clean(project, "ab"))
    _mark(project, "hold", "b")
    with project.start(*project.command("one")) as process:
        project.until_ran(2)
        until(lambda: _causes(project) == {"clean:0": OK, "clean:1": [("first", "running")]})
        process.kill()
        process.communicate()
    project.profile(image=OTHER_IMAGE)
    shown, _ = _carry(forge)
    assert "1 of 2 values take a result, and 1 run" in shown
    assert (
        "  These values may still run at the provider in run one, and this run would start the "
        'same work again:\n    "b"\n'
        f"  Run forge cancel one --workspace {project.workspace} first\n"
    ) in shown
    # The new run does not repeat the work of a value that its list does not have.
    project.pipeline(clean=_clean(project, "ac"))
    shown, _ = _carry(forge)
    assert "may still run" not in shown and "forge cancel" not in shown
    project.pipeline(clean=_clean(project, "ab"))
    _mark(project, "hold", "b", there=False)
    forge.cancel()
    shown, _ = _carry(forge)
    assert "may still run" not in shown


def test_a_step_whose_parts_are_all_carried_is_done_once(project: Project, forge: Forge) -> None:
    project.pipeline(clean=_clean(project, "ab"), report=JOINED)
    forge.run()
    project.profile(image=OTHER_IMAGE)
    shown, confirmed = _carry(forge)
    assert "These steps will not run." in shown
    done = forge.run("two", *confirmed)
    assert [line.split()[3:] for line in done.splitlines() if "✓ clean" in line] == [
        "clean carried 2 of 2 parts from run one".split()
    ]
    assert "Run two succeeded" in done and ", 1 step carried and 1 done" in done
    assert project.jobs() == 2
