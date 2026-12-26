"""New attempts of a step, started by Forge itself or approved with ``forge retry``."""

from __future__ import annotations

import io
import json
import os
import pty
import signal
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
import yaml
from forge_state_fixture import Numbers, number
from forge_state_fixture import numbers as numbers_spec
from test_compute_steps import Project

from mivern_forge import Compute, Pipeline, ReplayRefused, Step, UnsettledStep, Workspace
from mivern_forge.cli import main
from mivern_forge.compute.records import AttemptIdentity
from mivern_forge.compute.recovery import Recovery
from mivern_forge.compute.steps import AttemptEnd, LocalCompute, read_end, recover_attempt
from mivern_forge.pipeline import runner
from mivern_forge.pipeline.identity_environment import SourceInventory
from mivern_forge.pipeline.state import StateStore
from mivern_forge.pipeline.storage import FileArtifactStore
from mivern_forge.pipeline.verification import StepCompletion
from mivern_forge.workspace import AttemptRecord

_STEPS = """
import os
import signal
import time
from pathlib import Path


def numbers() -> list[int]:
    return [1, 2]


def total(values: list[int], folder: str, name: str = "x") -> int:
    with Path(folder, f"{name}.calls").open("a") as calls:
        calls.write("call ")
    if not Path(folder, f"{name}.ready").exists():
        raise ValueError(f"{name} is not ready")
    return sum(values)


def crash(values: list[int], folder: str, times: int) -> int:
    calls = Path(folder, "crash.calls")
    count = len(calls.read_text()) if calls.exists() else 0
    calls.write_text("x" * (count + 1))
    if count < times:
        os.kill(os.getppid(), signal.SIGKILL)  # The process that reports how the step ended.
        time.sleep(60)
    return sum(values)


def wait(values: list[int], folder: str) -> int:
    Path(folder, f"{os.getpid()}.ready").touch()
    while not Path(folder, "go").exists():
        time.sleep(0.02)
    return sum(values)
"""


@pytest.fixture
def project(tmp_path: Path) -> Project:
    project = Project(tmp_path)
    project.write("steps.py", _STEPS)
    return project


def _pipeline(project: Project, operation: str = "total", **step: Any) -> None:
    inputs = {"values": "step://numbers/result", "folder": str(project.shared)}
    inputs |= step.pop("inputs", {})
    project.pipeline(
        {
            "numbers": {"operation": "numbers"},
            "fit": {"operation": operation, "inputs": inputs} | step,
        }
    )


def _retry(project: Project, step: str = "fit", *options: str, code: int = 0) -> str:
    command = ("-m", "mivern_forge", "retry", "one", step, "--workspace", str(project.workspace))
    return project.python(*command, *options, code=code)[1]


def _attempts(workspace: Path, step: str = "fit") -> tuple[AttemptRecord, ...]:
    return Workspace(workspace).run("one").steps[step].attempts


def _causes(workspace: Path, step: str = "fit") -> list[tuple[str | None, str]]:
    return [(attempt.cause, attempt.status) for attempt in _attempts(workspace, step)]


@pytest.mark.parametrize(
    ("crashes", "replay_safe", "causes"),
    [
        (1, True, [("first", "failed"), ("automatic", "succeeded")]),
        (9, True, [("first", "failed"), ("automatic", "failed"), ("automatic", "failed")]),
        (1, False, [("first", "failed")]),
    ],
)
def test_g8_replay_rules(
    project: Project, crashes: int, replay_safe: bool, causes: list[tuple[str, str]]
) -> None:
    _pipeline(
        project, "crash", inputs={"times": crashes}, compute={"cpu": 1}, replay_safe=replay_safe
    )
    succeeds = causes[-1][1] == "succeeded"
    error = project.run("one", code=0 if succeeds else 1)
    assert _causes(project.workspace) == causes
    assert _attempts(project.workspace)[0].outcome_class == "infrastructure-failure"
    assert _causes(project.workspace, "numbers") == [("first", "succeeded")]
    events = [event.event for event in Workspace(project.workspace).logs("one")]
    assert events.count("retrying") == len(causes) - 1
    lines = [
        fields[4]
        for line in error.splitlines()
        if len(fields := line.split()) >= 5
        and fields[0] == "forge:"
        and fields[2] in {"·", "!", "✗", "✓", "-", "x", "ok"}
        and fields[3] == "fit"
    ]
    assert lines == [
        status
        for index, (_, ending) in enumerate(causes)
        for status in (
            *(("retrying",) if index else ()),
            "started",
            "done" if ending == "succeeded" else ending,
        )
    ]
    if succeeds:
        assert project.value("one", "fit") == 3
        return
    heading = "forge: Step fit failed. The local group leader exited without a status"
    assert error.count(heading) == 1
    # The limit holds for the whole run, so a resume starts one attempt.
    if replay_safe:
        project.run("one", "--resume", code=1)
        assert _causes(project.workspace) == [*causes, ("resume", "failed")]
    else:
        _retry(project)
        assert _causes(project.workspace) == [*causes, ("approved", "succeeded")]


@pytest.mark.parametrize("compute", [{"compute": {"cpu": 1}}, {}])
def test_failure_of_the_step_itself_needs_an_approval(
    project: Project, compute: dict[str, Any]
) -> None:
    _pipeline(project, replay_safe=False, **compute)
    assert "x is not ready" in project.run("one", code=1)
    (project.shared / "x.ready").touch()
    error = project.run("one", "--resume", code=1)
    command = f"forge retry one fit --workspace {project.workspace}"
    assert "does not permit replay" in error and command in error
    _retry(project)
    assert project.record("one").status == "succeeded"
    assert _causes(project.workspace) == [("first", "failed"), ("approved", "succeeded")]
    assert _causes(project.workspace, "numbers") == [("first", "succeeded")]
    assert "already has a result in run one" in _retry(project, code=1)
    assert len(_attempts(project.workspace)) == 2


def test_failure_of_a_replay_safe_step_itself_gets_no_automatic_attempt(project: Project) -> None:
    _pipeline(project, replay_safe=True, compute={"cpu": 1})
    project.run("one", code=1)
    assert _causes(project.workspace) == [("first", "failed")]


def test_retry_refuses_a_step_that_it_cannot_help(project: Project) -> None:
    _pipeline(project)
    document = yaml.safe_load((project.root / "pipeline.yaml").read_text())
    document["steps"]["last"] = {"operation": {"python": "./steps.py:numbers"}, "needs": ["fit"]}
    project.write("pipeline.yaml", yaml.safe_dump(document))
    assert "No local pipeline state exists" in _retry(project, code=1)
    project.run("one", code=1)
    assert "Run one has no step other" in _retry(project, "other", code=1)
    # The step that the named one needs is blocked, so Forge names that one.
    assert "forge retry one fit" in _retry(project, "last", code=1)
    assert len(_attempts(project.workspace)) == 1


def test_two_blocked_steps_do_not_stop_each_other(tmp_path: Path) -> None:
    def blocked(name: str) -> Step:
        return Step(name, _ready_value, inputs={"folder": str(tmp_path), "name": name})

    pipeline = Pipeline("x", [blocked("a"), blocked("b")], concurrency=2)
    runs = tmp_path / "runs"
    with pytest.raises(ValueError, match="is not ready"):
        pipeline.run(runs, run_id="one")
    for name in ("a", "b"):
        (tmp_path / name).touch()
    with pytest.raises(ReplayRefused, match="Step a"):
        pipeline.retry("b", runs, run_id="one")
    assert _causes(runs, "b")[-1] == ("approved", "succeeded")
    assert pipeline.retry("a", runs, run_id="one").status == "succeeded"
    assert [len(_attempts(runs, name)) for name in ("a", "b")] == [2, 2]


def _ready_value(folder: str, name: str) -> str:
    if not Path(folder, name).exists():
        # Both steps start before one of them fails.
        Path(folder, f"{name}.started").touch()
        while len(list(Path(folder).glob("*.started"))) < 2:
            pass
        raise ValueError(f"{name} is not ready")
    return name


def test_retry_finds_the_pipeline(project: Project) -> None:
    _pipeline(project)
    project.run("one", code=1)
    (project.shared / "x.ready").touch()
    file = project.root / "pipeline.yaml"
    original = file.read_text()
    file.write_text(original.replace("numbers:", "numbers:\n    cache: reuse"))
    assert "The pipeline changed since run one started" in _retry(project, code=1)
    file.write_text(original)
    moved = file.rename(project.root / "moved.yaml")
    assert "does not exist. Pass its new path with --pipeline" in _retry(project, code=1)
    assert len(_attempts(project.workspace)) == 1
    _retry(project, "fit", "--pipeline", str(moved))
    assert project.record("one").status == "succeeded"


def numbers() -> list[int]:
    return [1, 2]


def total(values: list[int], file: str) -> int:
    if not Path(file).exists():
        raise ValueError("The file is not there")
    return sum(values)


def _python_pipeline(file: Path, **step: Any) -> Pipeline:
    data = Step("numbers", numbers)
    inputs = {"values": data.output, "file": str(file)}
    return Pipeline("x", [data, Step("fit", total, inputs=inputs, **step)])


def test_python_pipeline_retries_a_step(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    file, runs = tmp_path / "file", tmp_path / "runs"
    pipeline = _python_pipeline(file)
    with pytest.raises(ValueError, match="The file is not there"):
        pipeline.run(runs, run_id="one")
    file.touch()
    assert main(["retry", "one", "fit", "--workspace", str(runs)]) == 1
    assert "call Pipeline.retry" in capsys.readouterr().err
    result = pipeline.retry("fit", runs, concurrency=2, run_id="one")
    assert result["fit"].value == 3 and result["numbers"].value == [1, 2]


def test_infrastructure_failure_before_the_step_starts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run, failures = LocalCompute.run, [OSError("No process is left"), TimeoutError("Too slow")]

    def fail_first(self: LocalCompute, *args: Any, **kwargs: Any) -> None:
        if failures:
            raise failures.pop(0)
        run(self, *args, **kwargs)

    monkeypatch.setattr(LocalCompute, "run", fail_first)
    (tmp_path / "file").touch()
    pipeline = _python_pipeline(tmp_path / "file", compute=Compute(), replay_safe=True)
    assert pipeline.run(tmp_path / "runs", run_id="one").status == "succeeded"
    assert [cause for cause, _ in _causes(tmp_path / "runs")] == ["first", "automatic", "automatic"]


def test_error_of_the_caller_is_no_infrastructure_failure(tmp_path: Path) -> None:
    (tmp_path / "file").touch()
    pipeline = _python_pipeline(tmp_path / "file", compute=Compute(), replay_safe=True)
    spec, registry = pipeline._compile(SourceInventory(pipeline.base_dir))
    local = runner.LocalRunner(tmp_path / "runs", registry)

    def check() -> None:
        if StateStore(tmp_path / "runs").task("one", "fit")["task_key"]:
            raise OSError("The caller lost its connection")

    with pytest.raises(OSError, match="lost its connection"):
        local.run_spec(spec, base_dir=pipeline.base_dir, run_id="one", check_cancelled=check)
    (attempt,) = _attempts(tmp_path / "runs")
    assert (attempt.status, attempt.cancel_reason) == ("cancelled", "run-failed")
    assert Workspace(tmp_path / "runs").run("one").status == "failed"


def test_cancel_stops_the_automatic_attempts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run, calls = LocalCompute.run, []

    def fail_first(self: LocalCompute, *args: Any, **kwargs: Any) -> None:
        calls.append(1)
        if len(calls) == 1:
            StateStore(tmp_path / "runs").cancel("one")
            raise OSError("No process is left")
        run(self, *args, **kwargs)

    monkeypatch.setattr(LocalCompute, "run", fail_first)
    pipeline = _python_pipeline(tmp_path / "file", compute=Compute(), replay_safe=True)
    assert pipeline.run(tmp_path / "runs", run_id="one").status == "cancelled"
    assert _causes(tmp_path / "runs") == [("first", "failed")]


def test_crash_after_the_approval_gives_no_second_attempt(project: Project) -> None:
    _pipeline(project, "wait", compute={"cpu": 1})
    command = ("-m", "mivern_forge", "retry", "one", "fit", "--workspace", str(project.workspace))
    for arguments in (project.command("one"), command):
        with project.start(*arguments) as forge:
            project.ready()
            forge.send_signal(signal.SIGKILL)
            forge.communicate()
        for ready in project.shared.glob("*.ready"):
            ready.unlink()
    (project.shared / "go").touch()
    assert "does not permit replay" in project.run("one", code=1)
    assert _causes(project.workspace) == [("first", "failed"), ("approved", "failed")]
    _retry(project)
    assert project.value("one", "fit") == 3


def test_retry_waits_for_a_process_of_the_old_attempt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def interrupt(*_: Any, **__: Any) -> None:
        raise KeyboardInterrupt

    file, runs = tmp_path / "file", tmp_path / "runs"
    file.touch()
    pipeline = _python_pipeline(file, compute=Compute())
    with monkeypatch.context() as patch, pytest.raises(KeyboardInterrupt):
        patch.setattr(LocalCompute, "run", interrupt)
        pipeline.run(runs, run_id="one")
    unknown = Recovery("unknown", (12,), "Cannot verify process identity or environment")
    with monkeypatch.context() as patch, pytest.raises(ValueError, match="Process IDs: 12"):
        patch.setattr(runner, "recover_attempt", lambda *_: unknown)
        pipeline.retry("fit", runs, run_id="one", confirmed=True)
    assert len(_attempts(runs)) == 1
    assert pipeline.retry("fit", runs, run_id="one").status == "succeeded"


class _Answer(io.StringIO):
    """A terminal whose user does something before the answer."""

    def __init__(self, text: str, before: Callable[[], object] = lambda: None) -> None:
        super().__init__(text)
        self._before = before

    def isatty(self) -> bool:
        return True

    def readline(self, size: int = -1, /) -> str:  # type: ignore[override]  # as in StringIO
        self._before()
        return super().readline(size)


def _lose_the_output(project: Project) -> tuple[Path, Path]:
    """Kill Forge after a step finished, and move the output file of the step away."""
    (project.shared / "x.ready").touch()
    _pipeline(project, compute={"cpu": 1})
    project.write(
        "driver.py",
        "import os, signal, sys\n"
        "from mivern_forge.cli import main\n"
        "from mivern_forge.pipeline import runner\n"
        "runner.read_end = lambda *_, **__: os.kill(os.getpid(), signal.SIGKILL)\n"
        "main(sys.argv[1:])\n",
    )
    project.python("driver.py", *project.command("one")[2:], code=-signal.SIGKILL)
    folder = (
        project.workspace / "artifacts" / "attempts" / _attempts(project.workspace)[0].attempt_id
    )
    (payload,) = folder.glob("gen-*/outputs/*/payload/*")
    return payload, payload.rename(project.shared / "away")


def test_step_that_finished_without_its_files_needs_a_confirmation(project: Project) -> None:
    payload, away = _lose_the_output(project)
    error = _retry(project, code=1)
    assert "Step fit ended, but Forge cannot use its files" in error and "Add --yes" in error
    command = f"forge retry one fit --workspace {project.workspace}"
    assert command in project.run("one", code=1)
    _retry(project, "fit", "--yes")
    causes = [("first", "failed"), ("approved", "succeeded")]
    assert _causes(project.workspace) == causes
    # The old attempt is settled, so its files do not count any more.
    away.rename(payload)
    accepted = project.record("one").steps["fit"].result
    project.run("one")
    assert project.record("one").steps["fit"].result == accepted
    assert _causes(project.workspace) == causes


def test_retry_without_interactive_input_never_prompts(project: Project) -> None:
    _lose_the_output(project)
    base_args = ["retry", "one", "fit", "--workspace", str(project.workspace)]
    terminal, slave = pty.openpty()
    settings = [
        ([], slave, True, ""),
        ([], subprocess.DEVNULL, False, ""),
        (["--no-input", *base_args], slave, False, ""),
        ([*base_args, "--no-input"], slave, False, ""),
        ([], slave, False, "1"),
    ]
    try:
        for options, stdin, redirect, ci in settings:
            log = project.root / "retry.stderr"
            # Use one PTY end for both streams when the prompt would otherwise be allowed.
            with log.open("w+b") as stderr:
                process = subprocess.run(
                    [sys.executable, "-m", "mivern_forge", *(options or base_args)],
                    stdin=stdin,
                    stderr=stderr if redirect else slave,
                    stdout=subprocess.PIPE,
                    env=dict(os.environ, CI=ci),
                    cwd=project.root,
                    timeout=15,
                    check=False,
                )
                if redirect:
                    stderr.seek(0)
                    output = stderr.read()
                else:
                    os.set_blocking(terminal, False)
                    output = os.read(terminal, 4096)
            assert process.returncode == 1, output
            assert process.stdout == b""
            assert b"Add --yes to confirm it" in output
            assert b"Run the step again?" not in output
        assert len(_attempts(project.workspace)) == 1
    finally:
        os.close(terminal)
        os.close(slave)


@pytest.mark.parametrize(
    ("answer", "restore", "code", "attempts"),
    [("n\n", False, 1, 1), ("", False, 1, 1), ("y\n", False, 0, 2), ("y\n", True, 0, 1)],
)
def test_forge_retry_asks_and_then_checks_again(
    project: Project,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    answer: str,
    restore: bool,
    code: int,
    attempts: int,
) -> None:
    payload, away = _lose_the_output(project)
    before = (lambda: away.rename(payload)) if restore else (lambda: None)
    monkeypatch.setattr(sys, "stdin", _Answer(answer, before))
    monkeypatch.setattr(sys.stderr, "isatty", lambda: True)
    monkeypatch.delenv("CI", raising=False)
    monkeypatch.chdir(project.root)
    assert main(["retry", "one", "fit", "--workspace", str(project.workspace)]) == code
    out, err = capsys.readouterr()
    assert "Run the step again? [y/N]" in err
    assert len(_attempts(project.workspace)) == attempts
    if code:
        assert "Nothing was started" in err
    else:
        assert json.loads(out)["status"] == "succeeded"


@pytest.mark.parametrize("compute", [{"compute": Compute()}, {}])
def test_changed_output_of_a_finished_step_needs_an_approval(
    tmp_path: Path, compute: dict[str, Any]
) -> None:
    file, runs = tmp_path / "file", tmp_path / "runs"
    file.touch()
    pipeline = _python_pipeline(file, **compute)
    path = pipeline.run(runs, run_id="one")["fit"].path
    (payload,) = path.iterdir()
    payload.chmod(0o644)
    payload.write_text(payload.read_text().replace("3", "4"))
    with pytest.raises(ReplayRefused):
        pipeline.run(runs, run_id="one")
    assert pipeline.retry("fit", runs, run_id="one")["fit"].value == 3
    assert _causes(runs) == [("first", "succeeded"), ("approved", "succeeded")]


def test_retry_needs_the_store_of_the_earlier_work(tmp_path: Path) -> None:
    file, runs, disk = tmp_path / "file", tmp_path / "runs", tmp_path / "disk"
    file.touch()
    pipeline = _python_pipeline(file)
    spec, registry = pipeline._compile(SourceInventory(pipeline.base_dir))
    runner.LocalRunner(runs, registry, FileArtifactStore(disk, registry.contracts)).run_spec(
        spec, base_dir=pipeline.base_dir, run_id="one"
    )
    away = disk.rename(tmp_path / "away")
    # The first step is on the same disk, so it needs an approval before the second one can.
    with pytest.raises(ValueError, match="Step numbers: Forge cannot read the artifact store"):
        pipeline.retry("numbers", runs, run_id="one")
    away.rename(disk)
    assert pipeline.run(runs, run_id="one", resume=True).status == "succeeded"
    assert len(_attempts(runs, "numbers")) == 1


@pytest.mark.parametrize("parent", [None, 3, 4, 5])
def test_unreadable_files_need_no_new_attempt(project: Project, parent: int | None) -> None:
    payload, away = _lose_the_output(project)
    away.rename(payload)
    # The receipt, or the folder of the start, of the attempt or of all attempts.
    path = payload.parents[3] / "receipt.json" if parent is None else payload.parents[parent]
    mode = path.stat().st_mode
    path.chmod(0)
    try:
        for command in (["fit", "--yes"], ["fit"]):
            assert f"Forge cannot read {path}" in _retry(project, *command, code=1)
        assert _attempts(project.workspace)[0].status == "unknown"
        project.run("one", code=1)
    finally:
        path.chmod(mode)
    _retry(project)
    assert _causes(project.workspace) == [("first", "succeeded")]


class _Closed(io.StringIO):
    def write(self, text: str, /) -> int:
        raise BrokenPipeError("Nobody reads the output")


def hello() -> int:
    print("hello")
    return 3


def test_step_keeps_its_result_when_nobody_reads_its_output(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pipeline = Pipeline("x", [Step("fit", hello, compute=Compute(), replay_safe=True)])
    monkeypatch.setattr(sys, "stdout", _Closed())
    assert pipeline.run(tmp_path, run_id="one")["fit"].value == 3
    (attempt,) = _attempts(tmp_path)
    assert attempt.log_path is not None and "hello" in Path(attempt.log_path).read_text()


def test_receipt_counts_when_forge_failed_after_the_step(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run = LocalCompute.run

    def fail_last(self: LocalCompute, *args: Any, **kwargs: Any) -> None:
        run(self, *args, **kwargs)
        raise OSError("Too many open files")

    monkeypatch.setattr(LocalCompute, "run", fail_last)
    pipeline = Pipeline("x", [Step("fit", hello, compute=Compute(), replay_safe=True)])
    assert pipeline.run(tmp_path, run_id="one")["fit"].value == 3
    assert _causes(tmp_path) == [("first", "succeeded")]


def _changing(file: str) -> str:
    return Path(file).read_text()


def _change(file: Path, output: Path, text: str) -> None:
    file.write_text(text)
    (payload,) = output.iterdir()
    payload.unlink()


def test_new_input_does_not_approve_a_step_that_failed(tmp_path: Path) -> None:
    file, runs = tmp_path / "value", tmp_path / "runs"
    file.write_text("a")
    data = Step("data", _changing, inputs={"file": str(file)})
    fit = Step("fit", _ready_value, inputs={"folder": str(tmp_path), "name": data.output})
    pipeline = Pipeline("x", [data, fit])
    for name in ("one.started", "two.started"):
        (tmp_path / name).touch()
    with pytest.raises(ValueError, match="a is not ready"):
        pipeline.run(runs, run_id="one")
    for name in ("a", "b", "c"):
        (tmp_path / name).touch()
    result = Workspace(runs).run("one").steps["data"].result
    assert result is not None
    _change(file, runs / "artifacts" / result.outputs["result"].path / "payload", "b")
    with pytest.raises(ReplayRefused, match="Step fit"):
        pipeline.retry("data", runs, run_id="one")
    finished = pipeline.retry("fit", runs, run_id="one")
    assert finished["fit"].value == "b"
    # A step that finished runs again for its new input, as before.
    _change(file, finished["data"].path, "c")
    assert pipeline.retry("data", runs, run_id="one")["fit"].value == "c"


@pytest.mark.parametrize("concurrency", [1, 2])
def test_retry_of_a_step_that_took_an_equal_result(tmp_path: Path, concurrency: int) -> None:
    operations = Numbers()
    local = runner.LocalRunner(tmp_path, operations.registry, concurrency=concurrency)
    spec = numbers_spec(a=number(1, once=True), b=number(1, once=True))
    local.run_spec(spec, base_dir=tmp_path, run_id="one")
    result = Workspace(tmp_path).run("one").steps["b"].result
    assert result is not None and _attempts(tmp_path, "b") == ()
    (tmp_path / "artifacts" / result.outputs["number"].path / "payload/number.json").unlink()
    retry = runner.StepRetry("b")
    assert local.run_spec(spec, base_dir=tmp_path, run_id="one", retry=retry)["status"] == (
        "succeeded"
    )
    assert operations.calls == {1: 2}
    assert _causes(tmp_path, "b") == [("approved", "succeeded")]


def _unsettled(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, step: Step, store: Path | None = None
) -> tuple[Callable[..., Any], Path]:
    """Stop Forge after the step finished, and take a file of its output away."""
    pipeline = Pipeline("x", [step])
    spec, registry = pipeline._compile(SourceInventory(pipeline.base_dir))
    artifacts = FileArtifactStore(store, registry.contracts) if store else None

    def run(run_id: str = "one", **options: Any) -> Any:
        local = runner.LocalRunner(tmp_path / "runs", registry, artifacts)
        return local.run_spec(spec, base_dir=pipeline.base_dir, run_id=run_id, **options)

    def interrupt(*_: Any, **__: Any) -> None:
        raise KeyboardInterrupt

    with monkeypatch.context() as patch, pytest.raises(KeyboardInterrupt):
        patch.setattr(runner, "read_end", interrupt)
        run()
    root = store or tmp_path / "runs/artifacts"
    (payload,) = root.glob("attempts/*/gen-*/outputs/*/payload/*")
    return run, payload


def test_result_of_another_run_settles_the_old_attempt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    step = Step("fit", hello, compute=Compute(), cache="reuse")
    run, payload = _unsettled(tmp_path, monkeypatch, step)
    away = payload.rename(tmp_path / "away")
    assert run("two")["status"] == "succeeded"
    retry = runner.StepRetry("fit", confirmed=True)
    assert run(retry=retry)["status"] == "succeeded"
    before = Workspace(tmp_path / "runs").run("one").steps["fit"].result
    away.rename(payload)
    assert run()["status"] == "succeeded"
    assert Workspace(tmp_path / "runs").run("one").steps["fit"].result == before
    assert _causes(tmp_path / "runs") == [("first", "failed")]


def test_empty_folder_of_a_missing_disk_is_no_proof(project: Project) -> None:
    """The mount point of a disk stays when the disk is away."""
    payload, away = _lose_the_output(project)
    away.rename(payload)
    store = project.workspace / "artifacts"
    disk = store.rename(project.shared / "disk")
    store.mkdir()
    assert "of the attempt is missing" in _retry(project, code=1)
    store.rmdir()
    disk.rename(store)
    _retry(project, "numbers")  # Its result is marked as missing, as for any lost file.
    assert _causes(project.workspace) == [("first", "succeeded")]


def test_finished_step_waits_for_its_store(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    disk = tmp_path / "disk"
    step = Step("fit", hello, compute=Compute(), replay_safe=True)
    run, _ = _unsettled(tmp_path, monkeypatch, step, disk)
    away = disk.rename(tmp_path / "away")
    with pytest.raises(UnsettledStep, match="The folder .* of the attempt is missing"):
        run()
    with pytest.raises(ValueError, match="Forge cannot read the artifact store"):
        run(retry=runner.StepRetry("fit", confirmed=True))
    away.rename(disk)
    assert run(resume=True)["status"] == "succeeded"
    assert _causes(tmp_path / "runs") == [("first", "succeeded")]


def test_retry_repeats_no_other_step_that_forge_cannot_settle(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    file = tmp_path / "file"
    other = Step("other", numbers, compute=Compute(), replay_safe=True)
    fit = Step("fit", total, inputs={"values": [1], "file": str(file)})
    pipeline = Pipeline("x", [fit, other])
    runs = tmp_path / "runs"
    with pytest.raises(ValueError, match="The file is not there"):
        pipeline.run(runs, run_id="one")
    file.touch()
    unknown = AttemptEnd(None, "unknown", "The record needs a newer Forge version")
    with monkeypatch.context() as patch, pytest.raises(ValueError, match="newer Forge"):
        patch.setattr(runner, "read_end", lambda *_, **__: unknown)
        pipeline.retry("fit", runs, run_id="one")
    monkeypatch.setattr(runner, "recovered_end", lambda *_: unknown)
    monkeypatch.setattr(runner, "accepted_receipt", lambda *_, **__: None)
    result = Workspace(runs).run("one").steps["fit"].result
    assert result is not None
    (runs / "artifacts" / result.outputs["result"].path / "payload/value.json").unlink()
    with pytest.raises(UnsettledStep, match="Step other ended") as caught:
        pipeline.retry("fit", runs, run_id="one")
    assert (caught.value.run_id, caught.value.step) == ("one", "other")
    assert _causes(runs, "fit")[-1] == ("approved", "succeeded")
    assert [status for _, status in _causes(runs, "other")] == ["unknown"]


def named(name: str, folder: str) -> str:
    if not Path(folder, f"{name}.ready").exists():
        raise ValueError(f"{name} is not ready")
    return name


def _unknown_end(monkeypatch: pytest.MonkeyPatch, step: str) -> None:
    """Let Forge fail to tell how a step on this machine ended."""

    def read(store: Path, attempt: AttemptIdentity, *arguments: Any, **options: Any) -> AttemptEnd:
        if attempt.step == step:
            return AttemptEnd(None, "unknown", "The files are gone")
        return read_end(store, attempt, *arguments, **options)

    monkeypatch.setattr(runner, "read_end", read)


def _remove_the_output(runs: Path, step: str) -> None:
    attempt = StateStore(runs).task("one", step)["attempt_id"]
    (payload,) = (runs / "artifacts/attempts" / attempt).glob("**/payload/*")
    payload.unlink()


@pytest.mark.parametrize("concurrency", [1, 2])
def test_retry_of_a_part_starts_no_part_beside_an_unsettled_one(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, concurrency: int
) -> None:
    clean = Step(
        "clean",
        named,
        inputs={"folder": str(tmp_path)},
        each={"name": ["a", "b", "c"]},
        compute=Compute(),
        replay_safe=True,
    )
    pipeline, runs = Pipeline("x", [clean]), tmp_path / "runs"
    (tmp_path / "c.ready").touch()
    _unknown_end(monkeypatch, "clean:2")
    with pytest.raises(ValueError, match="The files are gone"):
        pipeline.run(runs, run_id="one")
    _remove_the_output(runs, "clean:2")
    for name in "ab":
        (tmp_path / f"{name}.ready").touch()
    with pytest.raises(UnsettledStep, match="Step clean:2 ended") as caught:
        pipeline.retry("clean", runs, run_id="one", part=0, concurrency=concurrency)
    assert (caught.value.step, caught.value.part) == ("clean", 2)
    parts = Workspace(runs).run("one").steps["clean"].parts
    assert parts is not None
    causes = {
        name: [(attempt.cause, attempt.status) for attempt in part.attempts]
        for name, part in parts.records.items()
    }
    assert causes == {
        "clean:0": [("first", "failed"), ("approved", "succeeded")],
        "clean:1": [("first", "failed")],
        "clean:2": [("first", "unknown")],
    }


@pytest.mark.parametrize("concurrency", [1, 2])
def test_retry_starts_no_other_step_beside_an_unsettled_one(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, concurrency: int
) -> None:
    steps = [
        Step("a", numbers, replay_safe=True),
        Step("b", numbers, replay_safe=True),
        Step("c", numbers, compute=Compute(), replay_safe=True),
    ]
    pipeline, runs = Pipeline("x", steps), tmp_path / "runs"
    _unknown_end(monkeypatch, "c")
    with pytest.raises(ValueError, match="The files are gone"):
        pipeline.run(runs, run_id="one")
    for name in "abc":
        _remove_the_output(runs, name)
    with pytest.raises(UnsettledStep, match="Step c ended"):
        pipeline.retry("a", runs, run_id="one", concurrency=concurrency)
    assert _causes(runs, "a") == [("first", "succeeded"), ("approved", "succeeded")]
    assert _causes(runs, "b") == [("first", "succeeded")]


def test_changed_pipeline_is_refused_before_the_question(project: Project) -> None:
    _lose_the_output(project)
    file = project.root / "pipeline.yaml"
    file.write_text(file.read_text().replace("numbers:", "numbers:\n    cache: reuse"))
    assert "The pipeline changed since run one started" in _retry(project, code=1)


def test_retry_names_a_step_that_waited_for_an_equal_one(tmp_path: Path) -> None:
    def fail(value: int, context: object) -> None:
        if not (tmp_path / "ready").exists():
            raise ValueError("Not ready")

    operations = Numbers(fail)
    local = runner.LocalRunner(tmp_path / "runs", operations.registry)
    spec = numbers_spec(a=number(1, once=True), b=number(1, once=True))
    with pytest.raises(ValueError, match="Not ready"):
        local.run_spec(spec, base_dir=tmp_path, run_id="one")
    (tmp_path / "ready").touch()
    # Step b never started, but it is the same work as step a.
    retry = runner.StepRetry("b")
    status = local.run_spec(spec, base_dir=tmp_path, run_id="one", retry=retry)["status"]
    assert status == "succeeded" and operations.calls == {1: 2}


@pytest.mark.parametrize("concurrency", [1, 2])
def test_run_is_not_complete_with_a_result_for_an_old_input(
    tmp_path: Path, concurrency: int
) -> None:
    file, runs = tmp_path / "value", tmp_path / "runs"
    data = Step("data", _changing, inputs={"file": str(file)})
    fit = Step("fit", _changing_again, inputs={"value": data.output})
    last = Step("last", _changing_again, inputs={"value": fit.output})
    pipeline = Pipeline("x", [data, fit, last])
    spec, registry = pipeline._compile(SourceInventory(pipeline.base_dir))
    local = runner.LocalRunner(runs, registry, concurrency=concurrency)

    def run(**options: Any) -> str:
        status = local.run_spec(spec, base_dir=pipeline.base_dir, run_id="one", **options)
        return str(status["status"])

    def cancel(completion: StepCompletion) -> None:
        if completion.step == cancelled_after:
            local.state.cancel("one")

    file.write_text("a")
    assert run() == "succeeded"
    for value, cancelled_after in (("b", "data"), ("c", "fit"), ("c", "last")):
        file.write_text(value)
        steps = Workspace(runs).run("one").steps
        result = steps["data"].result
        assert result is not None
        _change(file, runs / "artifacts" / result.outputs["result"].path / "payload", value)
        retry = runner.StepRetry("data")
        status = run(retry=retry, on_step_completed=cancel)
        assert status == ("succeeded" if cancelled_after == "last" else "cancelled")
        assert run(resume=True) == "succeeded"
        assert pipeline.run(runs, run_id="one")["last"].value == value * 4


def _changing_again(value: str) -> str:
    return value * 2


@pytest.mark.parametrize("approved", [True, False])
def test_cancel_during_the_start_of_a_resume_counts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, approved: bool
) -> None:
    def interrupt(*_: Any, **__: Any) -> None:
        raise KeyboardInterrupt

    runs = tmp_path / "runs"
    pipeline = Pipeline("x", [Step("fit", hello, compute=Compute(), replay_safe=True)])
    state = StateStore(runs)

    def resume() -> str:
        if approved:
            return pipeline.retry("fit", runs, run_id="one").status
        return pipeline.run(runs, run_id="one", resume=True).status

    def cancel(*args: Any) -> Recovery:
        state.cancel("one")
        return recover_attempt(*args)

    with monkeypatch.context() as patch, pytest.raises(KeyboardInterrupt):
        patch.setattr(LocalCompute, "run", interrupt)
        pipeline.run(runs, run_id="one")
    with monkeypatch.context() as patch:
        patch.setattr(runner, "recover_attempt", cancel)
        assert resume() == "cancelled"
    assert _causes(runs) == [("first", "failed")]
    # The request is an old one now.
    assert resume() == "succeeded"


def test_pipeline_that_changes_during_the_question_is_refused(
    project: Project, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _lose_the_output(project)
    file = project.root / "pipeline.yaml"
    changed = file.read_text().replace("numbers:", "numbers:\n    cache: reuse")
    monkeypatch.setattr(sys, "stdin", _Answer("y\n", lambda: file.write_text(changed)))
    monkeypatch.setattr(sys.stderr, "isatty", lambda: True)
    monkeypatch.delenv("CI", raising=False)
    monkeypatch.chdir(project.root)
    assert main(["retry", "one", "fit", "--workspace", str(project.workspace)]) == 1
    assert "The pipeline changed since run one started" in capsys.readouterr().err
    assert len(_attempts(project.workspace)) == 1
