"""Exercise the event view and step output through the Forge command line."""

from __future__ import annotations

import os
import signal
import subprocess
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from select import select
from typing import IO

import pytest
from forge_state_fixture import version_1_workspace
from terminal_program import forge

from mivern_forge.cli import main
from mivern_forge.pipeline.state import Location, StateStore, controller_lock
from mivern_forge.suggestions import UnknownStep
from mivern_forge.workspace import Workspace

_TIMEOUT = 30


@contextmanager
def _start(workspace: Path, *words: str) -> Iterator[subprocess.Popen[bytes]]:
    with subprocess.Popen(
        [sys.executable, "-m", "mivern_forge", *words, "--workspace", str(workspace)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    ) as child:
        try:
            yield child
        finally:
            if child.poll() is None:
                child.kill()
            child.communicate(timeout=_TIMEOUT)


def _read_until(stream: IO[bytes], marker: bytes) -> bytes:
    output = bytearray()
    # Read from the descriptor so subsequent readiness checks see every buffered line.
    while marker not in output:
        ready, _, _ = select([stream], [], [], _TIMEOUT)
        assert ready, f"Waiting for {marker!r}. Read {output!r}"
        chunk = os.read(stream.fileno(), 4096)
        assert chunk, f"Output ended before {marker!r}. Read {output!r}"
        output += chunk
    return bytes(output)


def _pipeline(tmp_path: Path, operation: str) -> Path:
    source = tmp_path / "step.py"
    source.write_text(operation)
    path = tmp_path / "pipeline.yaml"
    path.write_text(
        "apiVersion: mivern.forge/v1\nkind: Pipeline\nname: watched\n"
        "steps:\n  train:\n    operation: {python: ./step.py:train}\n"
        "    compute: {cpu: 1}\n    replay_safe: true\n    cache: reuse\n"
    )
    return path


@pytest.mark.parametrize("interrupt", [False, True])
def test_follow_local_worker(tmp_path: Path, interrupt: bool) -> None:
    gate = tmp_path / "finish"
    os.mkfifo(gate)
    pipeline = _pipeline(
        tmp_path,
        f"def train() -> int:\n"
        "    print('first line', flush=True)\n"
        f"    with open({str(gate)!r}) as release:\n"
        "        release.read()\n"
        "    print('last line', flush=True)\n"
        "    return 1\n",
    )
    workspace = tmp_path / "runs"
    with _start(workspace, "run", str(pipeline), "--run-id", "slow") as runner:
        assert runner.stderr is not None
        progress = _read_until(runner.stderr, b"first line\n")
        # The output of a local step is on this terminal already.
        assert b"forge logs" not in progress
        shown = forge(workspace, "show", "slow", tty="stdout")
        assert b"forge logs slow --step train --output --follow" in shown.out
        with _start(workspace, "logs", "slow", "--step", "train", "--output", "--follow") as reader:
            assert reader.stdout is not None
            _read_until(reader.stdout, b"first line\n")
            if interrupt:
                reader.send_signal(signal.SIGINT)
                _, err = reader.communicate(timeout=_TIMEOUT)
                assert reader.returncode == 130
                assert "The step goes on. → forge cancel slow".encode() in err
                assert Workspace(workspace).run("slow").status == "running"
            # The worker already opened this FIFO for reading after printing the first line.
            with gate.open("wb"):
                pass
            if not interrupt:
                out, err = reader.communicate(timeout=_TIMEOUT)
                assert reader.returncode == 0, err
                assert b"last line\n" in out
        _, err = runner.communicate(timeout=_TIMEOUT)
        assert runner.returncode == 0, err


def test_event_follow_shows_every_matching_event_and_finishes_after_failure(tmp_path: Path) -> None:
    state = StateStore(tmp_path)
    state.initialize()
    state.register("run", "key", {}, ["train", "other"], pipeline="test")
    with controller_lock(tmp_path, run_id="run"):
        state.begin_run("run")
        state.event("run", "train", "old", "before cursor")
        cursor = Workspace(tmp_path).logs("run")[-1].sequence
        state.event("run", "other", "ignored", "other saved")
        state.event("run", "train", "saved", "visible")
        state.event("run", "train", "saved", "saved later")
        with _start(
            tmp_path,
            "logs",
            "run",
            "--step",
            "train",
            "--after",
            str(cursor),
            "--follow",
        ) as viewer:
            assert viewer.stdout is not None
            initial = _read_until(viewer.stdout, b"saved later\n")
            assert [line.split(b"\t")[-1] for line in initial.splitlines()] == [
                b"visible",
                b"saved later",
            ]
            state.event("run", "other", "ignored", "other new")
            state.event("run", "train", "running", "new")
            state.event("run", "train", "failed", "last")
            assert state.finish_run("run", error="step failed") == "failed"
            out, err = viewer.communicate(timeout=_TIMEOUT)
        assert viewer.returncode == 0, err
        details = [line.split(b"\t")[-1] for line in out.splitlines()]
        assert details[:2] == [b"new", b"last"]
        assert not {b"visible", b"saved later", b"other new", b"before cursor"} & set(details)


def test_follow_exits_when_controller_is_gone(tmp_path: Path) -> None:
    state = StateStore(tmp_path)
    state.initialize()
    state.register("run", "key", {}, ["train"], pipeline="test")
    with controller_lock(tmp_path, run_id="run"):
        state.begin_run("run")
    result = forge(tmp_path, "logs", "run", "--follow")
    assert result.code == 0
    assert result.err == b"forge: No Forge process follows this run.\n"
    ended = forge(tmp_path, "logs", "run", "--step", "train", "--output")
    assert ended.code == 1
    assert ended.err == b"forge: Step 'train' did not start in run 'run'\n"
    with controller_lock(tmp_path, run_id="run"):
        state.begin_run("run")
        waiting = forge(tmp_path, "logs", "run", "--step", "train", "--output")
    assert waiting.code == 1
    assert waiting.err.startswith(b"forge: Step 'train' has not started. ")


def test_attempt_selection_retry_reuse_and_missing_log(tmp_path: Path) -> None:
    flag = tmp_path / "success"
    pipeline = _pipeline(
        tmp_path,
        "from pathlib import Path\n"
        "def train() -> int:\n"
        f"    if not Path({str(flag)!r}).exists():\n"
        "        print('failed attempt', flush=True)\n"
        "        raise ValueError('failed on purpose')\n"
        "    print('newest attempt', flush=True)\n"
        "    return 1\n",
    )
    workspace = tmp_path / "runs"
    failed = forge(workspace, "run", str(pipeline), "--run-id", "original")
    assert failed.code == 1
    output_options = ("--step", "train", "--output")
    saved = forge(workspace, "logs", "original", *output_options, "--follow")
    assert saved.code == 0
    assert b"failed attempt\n" in saved.out
    shown = forge(workspace, "show", "original", tty="stdout")
    assert b"forge logs original --step train --output" in shown.out
    flag.touch()
    retried = forge(workspace, "retry", "original", "train", "--yes")
    assert retried.code == 0, retried.err
    saved = forge(workspace, "logs", "original", *output_options)
    assert saved.code == 0
    assert b"newest attempt\n" in saved.out and b"failed attempt\n" not in saved.out
    shown = forge(workspace, "show", "original", tty="stdout")
    assert b"forge logs" not in shown.out

    reused = forge(workspace, "run", str(pipeline), "--run-id", "reused")
    assert reused.code == 0, reused.err
    reused_log = forge(workspace, "logs", "reused", *output_options)
    assert reused_log.code == 0
    assert reused_log.out == saved.out
    assert b"in run 'original'" in reused_log.err
    step = Workspace(workspace).run("original").steps["train"]
    assert len(step.attempts) == 2 and step.attempts[-1].log_path
    Path(step.attempts[-1].log_path).unlink()
    gone = forge(workspace, "logs", "reused", *output_options)
    assert gone.code == 1 and not gone.out
    assert b"saved log.txt is gone" in gone.err


def test_terminal_keeps_text_across_split_sequences_and_pipe_keeps_bytes(tmp_path: Path) -> None:
    state = StateStore(tmp_path)
    state.initialize()
    state.register("test", "key", {}, ["train"], pipeline="test")
    state.start_attempt(
        "test",
        "train",
        "task",
        "attempt",
        inputs={},
        store=Location("local", '{"path":"artifacts"}'),
        adapter="local",
    )
    state.fail_attempt("test", "train", "attempt", "failed")
    workspace = tmp_path
    log = workspace / "artifacts/attempts/attempt/gen-first/log.txt"
    log.parent.mkdir(parents=True)
    width = 64 * 1024
    # Split both a control sequence and the bytes of a character across file reads.
    raw = b"a" * (width - 2) + b"\x1b[" + b"31m" + b"b" * (width - 4) + "✓".encode()
    raw += b"\x1b]0;hidden\x1b\\\x1bPignored\x1b\\\xff\r\t\n"
    log.write_bytes(raw)
    words = ("logs", "test", "--step", "train", "--output")
    assert forge(workspace, *words).out == raw
    at_terminal = forge(workspace, *words, tty="stdout")
    assert at_terminal.code == 0, at_terminal.err
    assert at_terminal.out == b"a" * (width - 2) + b"b" * (width - 4) + "✓�\r\t\n".encode()
    with _start(workspace, *words, "--follow") as viewer:
        assert viewer.stdout is not None
        assert viewer.stdout.read(1) == b"a"
        viewer.stdout.close()
        viewer.stdout = None
        viewer.wait(timeout=_TIMEOUT)
        assert viewer.returncode == 0

    # One stray or unfinished sequence must not hide what follows it.
    log.write_bytes(
        "say \u009dhi\n\x1b]0;title\x07plain\n\x1b]0;open title\nnext\n\x1b]0;title\x1b\x07after\n"
        "\x1b]0;title\x1b[31mred\n\x1b\nend 100%".encode()
    )
    at_terminal = forge(workspace, *words, "--follow", tty="stdout")
    assert at_terminal.code == 0
    assert at_terminal.out == b"say hi\nplain\n\nnext\nafter\nred\n\nend 100%\n"
    assert at_terminal.err == b"forge: This attempt of step train ended: failed.\n"


def test_version_one_logs_stay_read_only(tmp_path: Path) -> None:
    tmp_path = version_1_workspace(tmp_path / "old")
    workspace = Workspace(tmp_path)
    run = workspace.runs()[0]
    step = next(iter(workspace.run(run.run_id).steps))
    path = tmp_path / "control.sqlite"
    original = path.read_bytes()
    words = ("logs", run.run_id)
    assert forge(tmp_path, *words).out == forge(tmp_path, *words, "--follow").out
    output = forge(tmp_path, *words, "--step", step, "--output")
    assert output.code == 1
    assert b"terminal of the run" in output.err
    assert path.read_bytes() == original
    assert not (tmp_path / "control.v1.sqlite").exists()


def test_workspace_logs_rejects_an_unknown_step(tmp_path: Path) -> None:
    pipeline = _pipeline(tmp_path, "def train() -> int:\n    return 1\n")
    workspace = tmp_path / "runs"
    assert forge(workspace, "run", str(pipeline), "--run-id", "test").code == 0
    reader = Workspace(workspace)
    assert reader.logs("test", step="train")
    with pytest.raises(UnknownStep, match="Unknown pipeline step: trian.*Valid steps: train"):
        reader.logs("test", step="trian")


@pytest.mark.parametrize(
    "options",
    [
        ("--output",),
        ("--step", "train", "--output", "--json"),
        ("--follow", "--json"),
        ("--step", "train", "--output", "--after=0"),
        ("--step", "train", "--output", "--limit=100"),
        ("--follow", "--limit=1"),
        ("--step", "train", "--profile", "modal.yaml", "--allow-modal"),
        ("--step", "train", "--output", "--profile", "modal.yaml"),
        ("--step", "train", "--output", "--allow-modal"),
    ],
)
def test_incompatible_logs_options_exit_two(options: tuple[str, ...]) -> None:
    with pytest.raises(SystemExit) as stopped:
        main(["logs", "run", *options])
    assert stopped.value.code == 2


def test_output_uses_the_run_that_owns_the_followed_attempt(tmp_path: Path) -> None:
    state = StateStore(tmp_path)
    state.initialize()
    state.register("owner", "key", {}, ["train"], pipeline="test")
    state.register("follower", "key", {}, ["train"], pipeline="test")
    state.start_attempt(
        "owner",
        "train",
        "task",
        "owned",
        inputs={},
        store=Location("local", '{"path":"artifacts"}'),
        adapter="local",
    )
    with state.connection(write=True) as db:
        db.execute("UPDATE tasks SET attempt_id='owned' WHERE run_id='follower'")
    log = tmp_path / "artifacts/attempts/owned/gen-first/log.txt"
    log.parent.mkdir(parents=True)
    log.write_bytes(b"from the owner\n")
    state.fail_attempt("owner", "train", "owned", "failed")
    result = forge(tmp_path, "logs", "follower", "--step", "train", "--output", "--follow")
    assert result.code == 0
    assert result.out == b"from the owner\n"
    assert b"in run 'owner'" in result.err
