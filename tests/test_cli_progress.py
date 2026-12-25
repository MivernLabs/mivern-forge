"""Progress from the real CLI and its committed state."""

from __future__ import annotations

import errno
import json
import os
import re
import sqlite3
import subprocess
import sys
import time
from contextlib import closing, suppress
from io import StringIO
from pathlib import Path
from threading import Thread

import pytest
from terminal_program import forge

from mivern_forge.cli_progress import RunProgress
from mivern_forge.pipeline.state import RunEvent, StateStore
from mivern_forge.terminal import Terminal

_PIPELINE = """\
apiVersion: mivern.forge/v1
kind: Pipeline
name: progress
steps:
  first:
    operation: {python: ./steps.py:first}
    replay_safe: true
    cache: reuse
  last:
    operation: {python: ./steps.py:last}
    inputs: {value: step://first/result}
    replay_safe: true
    cache: reuse
"""
_STEPS = """\
from pathlib import Path


def first() -> int:
    print("step output\\x1b[2K")
    if Path(__file__).with_name("fail").exists():
        raise ValueError("Bad\\x1b[2K\\rmessage")
    return 2


def last(value: int) -> int:
    return value * 3
"""
# Pipes get UTC, which the Z says.
_CLOCK = rb"forge: \d\d:\d\d:\d\dZ? "
_ANSI = re.compile(rb"\x1b\[[0-9;]+m")


@pytest.fixture
def project(tmp_path: Path) -> tuple[Path, Path]:
    path = tmp_path / "pipeline.yaml"
    path.write_text(_PIPELINE)
    (tmp_path / "steps.py").write_text(_STEPS)
    return path, tmp_path / "runs"


def test_cli_summary_and_json_agree(project: tuple[Path, Path]) -> None:
    pipeline, workspace = project
    command = ("run", str(pipeline), "--run-id", "test")
    interactive = forge(workspace, *command, tty="stdout")
    assert interactive.code == 0
    assert b"step output\x1b[2K\n" in interactive.err
    assert re.search(_CLOCK + "· first  started".encode(), interactive.err)
    assert re.search(_CLOCK + "✓ first  done".encode(), interactive.err)
    assert b"Run test succeeded" in interactive.err
    at_terminal = forge(workspace, *command, "--json", tty="stdout")
    piped = forge(workspace, *command)
    assert at_terminal.code == piped.code == 0
    assert at_terminal.out == piped.out
    result = json.loads(piped.out)
    assert piped.out == (json.dumps(result, sort_keys=True) + "\n").encode()
    path = workspace / "artifacts" / result["outputs"]["last"]["result"]["path"]
    assert interactive.out.splitlines()[1] == b"Results of the last steps"
    assert f"  last  result  {path}".encode() in interactive.out
    assert b"  first  result" not in interactive.out
    assert f"forge show test --workspace {workspace}".encode() in interactive.out
    assert b"step output" not in piped.err
    assert b"2 steps reused\n" in piped.err
    assert re.search(rb"(?m)^forge: \d\d:\d\d:\d\dZ Run test of pipeline", piped.err)
    assert b"\x1b" not in piped.err


def test_cli_step_failure_skip_and_retry(project: tuple[Path, Path]) -> None:
    pipeline, workspace = project
    flag = pipeline.with_name("fail")
    flag.touch()
    failed = forge(workspace, "run", str(pipeline), "--run-id", "test", tty="stderr")
    assert failed.code == 1 and failed.out == b""
    lines = _ANSI.sub(b"", failed.err).splitlines()
    assert b"step output\x1b[2K" in lines
    assert sum(bool(re.match(_CLOCK + "✗ first  failed".encode(), line)) for line in lines) == 1
    assert any(re.match(_CLOCK + "· last   skipped".encode(), line) for line in lines)
    assert lines.index(b"forge: Step first failed. ValueError: Bad message") < lines.index(
        b"  1 step did not start: last"
    )
    assert lines[-3].endswith(f"forge show test --workspace {workspace}".encode())
    assert lines[-2].endswith(f"forge retry test first --workspace {workspace}".encode())
    assert lines[-1] == b"  Changed the code? Start a new run instead"
    assert forge(workspace, "run", str(pipeline), "--run-id", "other").code == 1
    flag.unlink()
    retried = forge(workspace, "retry", "test", "first", "--json", tty="stdout")
    assert retried.code == 0
    assert b"first  retrying  One more attempt approved" in retried.err
    assert json.loads(retried.out)["status"] == "succeeded"
    explained = forge(workspace, "explain", "test", "last")
    assert b"A saved result failed verification" not in explained.out
    summary = forge(workspace, "retry", "other", "first", tty="stdout")
    assert summary.code == 0
    assert summary.out.startswith(b"\nResults of the last steps\n")


@pytest.mark.parametrize("reader", ["closed", "full"])
def test_stderr_pipe_does_not_change_the_run_or_hold_the_database(
    project: tuple[Path, Path], reader: str
) -> None:
    pipeline, workspace = project
    steps = pipeline.with_name("steps.py")
    steps.write_text("\n".join(line for line in _STEPS.splitlines() if "print(" not in line))
    read_fd, write_fd = os.pipe()
    with os.fdopen(read_fd, "rb", buffering=0) as error_input:
        buffered = 0
        if reader == "full":
            os.set_blocking(write_fd, False)
            while True:
                try:
                    buffered += os.write(write_fd, b"@" * 4096)
                except BlockingIOError:
                    break
            # Fill any remainder that is too small for an atomic 4096-byte write.
            while True:
                try:
                    buffered += os.write(write_fd, b"@")
                except BlockingIOError:
                    break
            os.set_blocking(write_fd, True)
        else:
            error_input.close()
        with os.fdopen(write_fd, "wb", buffering=0) as error_output:
            command = [
                sys.executable,
                "-m",
                "mivern_forge",
                "run",
                str(pipeline),
                "--run-id",
                "test",
                "--workspace",
                str(workspace),
            ]
            with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=error_output) as process:
                try:
                    if reader == "full":
                        state = StateStore(workspace)
                        deadline = time.monotonic() + 15
                        while True:
                            try:
                                if any(
                                    item["event"] == "run-started" for item in state.logs("test")
                                ):
                                    break
                            except (ValueError, sqlite3.Error):
                                pass
                            assert time.monotonic() < deadline, "the first event never committed"
                            time.sleep(0.01)
                        # stderr still has no room. Another writer must be able to commit.
                        state.cancel("test")
                        while buffered:
                            chunk = error_input.read(buffered)
                            assert chunk and not chunk.strip(b"@")
                            buffered -= len(chunk)
                    stdout, _ = process.communicate(timeout=15)
                finally:
                    if process.poll() is None:
                        process.kill()
                        process.communicate(timeout=15)
    assert process.returncode == (3 if reader == "full" else 0)
    assert json.loads(stdout)["status"] == ("cancelled" if reader == "full" else "succeeded")


def test_observer_sees_commits_and_ignores_rollback(tmp_path: Path) -> None:
    events: list[tuple[str, ...]] = []

    def observe(event: RunEvent) -> None:
        events.append(tuple(item["event"] for item in state.logs(event.run_id)))
        raise OSError(errno.EPIPE, "Closed stderr")

    state = StateStore(tmp_path, on_event=observe)
    state.event_run = "test"
    state.initialize()
    state.register("test", "key", {}, ["step"], pipeline="progress")
    state.begin_run("test")
    assert events == [("run-started",)]
    assert state.status("test")["status"] == "running"
    with closing(sqlite3.connect(state.path)) as db:
        # finish_run records the skipped step before it tries to append the terminal event.
        db.execute(
            "CREATE TRIGGER deny_failed BEFORE INSERT ON events WHEN NEW.event = 'failed' "
            "BEGIN SELECT RAISE(ABORT, 'test rollback'); END"
        )
    with pytest.raises(sqlite3.IntegrityError, match="test rollback"):
        state.finish_run("test", error="test rollback")
    assert events == [("run-started",)]
    assert state.status("test")["status"] == "running"


@pytest.mark.parametrize(
    ("terminal_mode", "columns", "folded"),
    [(True, 80, True), (True, 120, False), (False, 50, False)],
)
def test_modal_log_command_folds_at_a_terminal(
    terminal_mode: bool, columns: int, folded: bool
) -> None:
    stream = StringIO()
    terminal = Terminal(stream, color=False)
    terminal.interactive = terminal_mode
    terminal.columns = columns
    progress = RunProgress(terminal)
    app, call = "ap-" + "a" * 22, "fc-" + "b" * 26
    progress.event(
        RunEvent(
            "test",
            "step",
            "sent",
            "",
            "2000-01-02T03:04:05+00:00",
            adapter="modal",
            provider_ids={"modal-app": app, "modal-call": call},
        )
    )
    lines = [line.strip() for line in stream.getvalue().splitlines()[1:]]
    command = "forge logs test --step step --output --follow"
    if folded:
        assert lines == [command + " " + chr(92), "--profile FILE --allow-modal"]
    else:
        assert lines == [f"{command} --profile FILE --allow-modal"]


@pytest.mark.parametrize("state", ["failed", "unresolved"])
@pytest.mark.parametrize("call", [False, True])
def test_a_job_that_did_not_start_shows_the_log_of_its_app(state: str, call: bool) -> None:
    stream = StringIO()
    ids = {"modal-app": "ap-1"} | ({"modal-call": "fc-1"} if call else {})
    RunProgress(Terminal(stream, color=False)).event(
        RunEvent(
            "test",
            "step",
            state,
            "",
            "2000-01-02T03:04:05+00:00",
            adapter="modal",
            provider_ids=ids,
        )
    )
    # With a call, the line above this one already showed the command.
    assert ("modal app logs" in stream.getvalue()) != call


def _full_pipe() -> tuple[int, int]:
    read_fd, write_fd = os.pipe()
    os.set_blocking(write_fd, False)
    with suppress(BlockingIOError):
        while True:
            os.write(write_fd, b"@")
    os.set_blocking(write_fd, True)
    return read_fd, write_fd


def test_close_does_not_wait_for_a_step_that_a_full_pipe_holds_up() -> None:
    read_fd, write_fd = _full_pipe()
    with os.fdopen(write_fd, "w", encoding="utf-8") as stream:
        progress = RunProgress(Terminal(stream, color=False))
        worker = Thread(target=progress.message, args=("from a step",), daemon=True)
        worker.start()
        deadline = time.monotonic() + 10
        while not progress._lock.locked():
            assert time.monotonic() < deadline, "the step never wrote"
            time.sleep(0.001)
        closing_thread = Thread(target=progress.close, daemon=True)
        closing_thread.start()
        closing_thread.join(10)
        closed = not closing_thread.is_alive()
        os.close(read_fd)  # The write of the worker now fails, and both threads end.
        worker.join(10)
    assert closed and not worker.is_alive()


def test_a_run_without_a_start_has_no_counts() -> None:
    stream = StringIO()
    progress = RunProgress(Terminal(stream, color=False))
    progress.event(RunEvent("test", None, "failed", "", "2000-01-02T03:04:05+00:00"))
    progress.close()
    progress.message("too late")
    assert stream.getvalue().endswith("Run test failed\n") and stream.getvalue().count("\n") == 1


def test_times_are_local_only_at_a_terminal(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TZ", "Asia/Kolkata")
    time.tzset()
    try:
        terminal = Terminal(StringIO(), color=False)
        assert terminal.clock("2000-01-02T03:04:05+00:00") == "03:04:05Z"
        terminal.interactive = True
        assert terminal.clock("2000-01-02T03:04:05+00:00") == "08:34:05"
    finally:
        monkeypatch.undo()
        time.tzset()


def test_python_run_and_retry_keep_step_output_only(project: tuple[Path, Path]) -> None:
    pipeline, workspace = project
    pipeline.with_name("fail").touch()
    program = """
import sys
from pathlib import Path
from mivern_forge.config import load_pipeline

path, workspace = sys.argv[1:]
pipeline = load_pipeline(path)
try:
    pipeline.run(workspace, run_id="test")
except ValueError as error:
    assert "message" in str(error)
else:
    raise AssertionError("The first attempt should fail")
Path(path).with_name("fail").unlink()
assert pipeline.retry("first", workspace, run_id="test")["last"].value == 6
"""
    result = subprocess.run(
        [sys.executable, "-c", program, str(pipeline), str(workspace)],
        capture_output=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout == b"step output\x1b[2K\n" * 2
    assert result.stderr == b""


def test_progress_color_preserves_text_and_each_write_has_one_line() -> None:
    class RecordingStream(StringIO):
        def __init__(self) -> None:
            super().__init__()
            self.writes: list[str] = []

        def write(self, text: str, /) -> int:
            self.writes.append(text)
            return super().write(text)

    streams = [RecordingStream(), RecordingStream()]
    for color, stream in enumerate(streams):
        progress = RunProgress(Terminal(stream, color=bool(color)))
        progress.event(
            RunEvent("test", "step\x1b[2K\rnext", "succeeded", "", "2000-01-02T03:04:05+00:00")
        )
        assert stream.writes == [stream.getvalue()]
        assert stream.getvalue().count("\n") == 1
    plain, colored = (stream.getvalue().encode() for stream in streams)
    assert b"\x1b[32m" in colored and _ANSI.sub(b"", colored) == plain
    assert plain.startswith(b"forge: 03:04:05Z ")
    assert b"step next  done" in plain
