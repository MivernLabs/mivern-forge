"""Exercise saved-output views through the installed Forge entry point."""

from __future__ import annotations

import errno
import fcntl
import json
import os
import pty
import re
import shlex
import sqlite3
import string
import struct
import subprocess
import sys
import termios
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

import pytest

from mivern_forge import Workspace
from mivern_forge.pipeline.state import StateStore

_SOURCE = """
from mivern_forge import Evaluation, FileExport, Metric, Score
from mivern_forge.adapters.base import current_task_context

def rows() -> FileExport:
    path = current_task_context().workdir / "rows"
    path.write_text("shared benchmark")
    return FileExport(path)

def evaluate(data: FileExport, accuracy: float) -> Evaluation:
    scores = [Score(Metric("accuracy", "1", True), accuracy, evaluated=4, expected=4)]
    if accuracy == 1.0:
        scores.append(Score(Metric("extra", "1", True), 1, evaluated=4, expected=4))
    return Evaluation(benchmark="data", settings={}, scores=scores)
"""
_PIPELINE = """
apiVersion: mivern.forge/v1
kind: Pipeline
name: 結果é
steps:
  a_score:
    operation: {python: "./steps.py:evaluate"}
    inputs: {data: "step://z_rows/result", accuracy: VALUE}
  z_rows:
    operation: {python: "./steps.py:rows"}
"""
_BASE_ID = "first"
_CANDIDATE_ID = "candidate"
_PUBLISH_ID = "b" * 32
_SAVED_ERROR = "before\r\x1b[2Jafter\x00\x7f"
_SECRET = "hf" + "_" + string.ascii_letters[:34]
_ANSI = re.compile(rb"\x1b\[[0-9;]*m")
_OSC = "\x1b]0;screen title\x07"
_EXPLANATION = "This is a saved error with several words that need two lines at this width."


@dataclass(frozen=True)
class Result:
    code: int
    out: bytes
    err: bytes


def _drain(master: int) -> bytes:
    chunks = []
    while True:
        try:
            chunk = os.read(master, 8192)
        except OSError as error:
            if error.errno == errno.EIO:  # Linux ends a PTY with EIO.
                break
            raise
        if not chunk:
            break
        chunks.append(chunk)
    return b"".join(chunks)


def _forge(
    workspace: Path,
    *arguments: str,
    columns: int = 80,
    tty: Literal["stdout", "stderr"] | None = None,
    environment: dict[str, str] | None = None,
) -> Result:
    env = os.environ.copy()
    for name in ("NO_COLOR", "FORCE_COLOR", "FORGE_DEBUG", "HF_TOKEN", "HUGGING_FACE_HUB_TOKEN"):
        env.pop(name, None)
    env.update(
        TERM="xterm",
        TZ="EST5",
        PYTHONIOENCODING="utf-8:backslashreplace",
        MODAL_CONFIG_PATH=os.devnull,
        HF_HUB_DISABLE_IMPLICIT_TOKEN="1",
    )
    env.update(environment or {})
    env.pop("PYTHONPATH", None)
    command = [sys.executable, "-m", "mivern_forge", *arguments, "--workspace", str(workspace)]
    if tty is None:
        result = subprocess.run(command, env=env, capture_output=True, timeout=30)
        return Result(result.returncode, result.stdout, result.stderr)

    master, slave = pty.openpty()
    try:
        fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", 24, columns, 0, 0))
        settings = termios.tcgetattr(slave)
        settings[1] &= ~termios.OPOST
        termios.tcsetattr(slave, termios.TCSANOW, settings)
        with subprocess.Popen(
            command,
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=slave if tty == "stdout" else subprocess.PIPE,
            stderr=slave if tty == "stderr" else subprocess.PIPE,
        ) as process:
            os.close(slave)
            slave = -1
            with ThreadPoolExecutor(max_workers=1) as reader:
                output = reader.submit(_drain, master)
                try:
                    stdout, stderr = process.communicate(timeout=30)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.communicate(timeout=5)
                    raise
                captured = output.result(timeout=5)
            return Result(
                process.returncode,
                captured if tty == "stdout" else stdout,
                captured if tty == "stderr" else stderr,
            )
    finally:
        if slave >= 0:
            os.close(slave)
        os.close(master)


@pytest.fixture(scope="module")
def saved(tmp_path_factory: pytest.TempPathFactory) -> Path:
    root = tmp_path_factory.mktemp("readable output")
    workspace = root / "runs with spaces"
    (root / "steps.py").write_text(_SOURCE)
    for run, accuracy in [(_BASE_ID, "0.75"), (_CANDIDATE_ID, "1.0")]:
        pipeline = root / f"{run}.yaml"
        pipeline.write_text(_PIPELINE.replace("VALUE", accuracy), encoding="utf-8")
        result = _forge(workspace, "run", str(pipeline), "--run-id", run)
        assert result.code == 0, result
    card = root / "card.md"
    card.write_text("---\nlicense: mit\n---\n# Benchmark\n")
    result = _forge(workspace, "release", _BASE_ID, "--dataset", "z_rows", "--card", str(card))
    assert result.code == 0, result
    (bundle,) = Workspace(workspace).releases()
    # Save a stopped publish using the catalog's native payload without contacting a Hub.
    state = StateStore(workspace)
    state.prepare_publishes()
    endpoint = "https://example.invalid"
    state.add_publish(
        _PUBLISH_ID,
        release_id=bundle.id,
        endpoint=endpoint,
        repo_type="dataset",
        repo_id="acme/benchmark",
        plan_json=json.dumps(
            {
                "preview": {
                    "release_id": bundle.id,
                    "readme_sha256": "a" * 64,
                    "selection": "all",
                    "repo_type": "dataset",
                    "endpoint": endpoint,
                    "repo_id": "acme/benchmark",
                    "url": endpoint + "/datasets/acme/benchmark",
                    "new": True,
                    "visibility": "private",
                    "base_revision": None,
                    "added": ["README.md"],
                    "replaced": [],
                    "deleted": [],
                    "unchanged": 0,
                    "upload_bytes": 123,
                    "findings": [],
                    "overrides": [],
                },
                "marker": "saved-test-publish",
                "base_revision": None,
                "files": [],
            }
        ),
    )
    state.save_publish(_PUBLISH_ID, "stopped", error=f"Stopped while reading {_SECRET}")
    with closing(sqlite3.connect(workspace / "control.sqlite")) as db, db:
        db.execute(
            "UPDATE runs SET created_at='2000-01-02T03:04:05+00:00', "
            "updated_at='2000-01-02T05:06:07+00:00'"
        )
        db.execute(
            "UPDATE attempts SET created_at='2000-01-02T03:04:05+00:00', "
            "ended_at='2000-01-02T03:04:05.010000+00:00'"
        )
    return workspace


@pytest.mark.parametrize("columns", [50, 80, 120])
def test_tables_fit_and_keep_saved_ids(saved: Path, columns: int) -> None:
    recent = _forge(saved, "runs", tty="stdout", columns=columns, environment={"NO_COLOR": "1"})
    assert recent.code == 0 and recent.err == b""
    run = Workspace(saved).run(_BASE_ID)
    attempt = run.steps["a_score"].attempts[0].attempt_id.encode()
    result = _forge(saved, "show", _BASE_ID, "--no-color", tty="stdout", columns=columns)
    assert result.code == 0, result
    assert result.out.index(b"z_rows") < result.out.index(b"a_score")
    if columns == 50:
        assert b"RUN ID  candidate\n" in recent.out
        assert b"STEP  z_rows\n" in result.out
    else:
        assert recent.out.splitlines()[0].startswith(b"RUN ID  ")
        assert b"  STEP  " in result.out
    assert (b"STARTED" in recent.out) == (columns == 120)
    assert (b"LAST ATTEMPT" in result.out) == (columns == 120)
    assert (attempt in result.out) == (columns == 120)
    assert (b"0.01s" in result.out) == (columns >= 80)

    details = _forge(saved, "show", _BASE_ID, "--all", "--no-color", tty="stdout", columns=columns)
    assert details.code == 0
    assert details.out.index(b"z_rows") < details.out.index(b"a_score")
    assert attempt in details.out and run.plan_key.encode() in details.out
    assert run.steps["a_score"].result is not None
    assert run.steps["a_score"].result.outputs["result"].path.encode() in details.out
    command = shlex.join(["forge", "show", _BASE_ID, "--all", "--workspace", str(saved)])
    assert command.encode() in result.out

    status = _forge(saved, "status", _BASE_ID, tty="stdout", columns=columns)
    assert status.code == 0
    assert status.out.index(b"z_rows") < status.out.index(b"a_score")
    assert b"TIME" not in status.out and b"WHERE" not in status.out


def test_overflow_keeps_long_run_id(saved: Path, tmp_path: Path) -> None:
    run_id = "run-" + "a" * 90
    workspace = tmp_path / "runs"
    created = _forge(workspace, "run", str(saved.parent / "first.yaml"), "--run-id", run_id)
    assert created.code == 0, created
    result = _forge(workspace, "runs", "--no-color", tty="stdout", columns=80)
    assert result.code == 0
    assert f"RUN ID  {run_id}\n".encode() in result.out
    assert b"STATUS  " in result.out


def test_local_time_and_wide_names_align(saved: Path) -> None:
    result = _forge(saved, "runs", "--no-color", tty="stdout", columns=120)
    assert result.code == 0
    table = result.out.decode().splitlines()
    assert "2000-01-01 22:04" in table[1]
    assert "2000-01-02 00:06" in table[1]
    # Two double-width characters plus a letter with a combining accent occupy five cells.
    assert table[1].split("結果é", 1)[1].startswith(" " * 5 + "✓ succeeded")
    assert b"2000-01-02T05:06:07+00:00" in _forge(saved, "runs").out


def test_comparison_verdict_and_reasons(saved: Path) -> None:
    result = _forge(saved, "compare", _BASE_ID, _CANDIDATE_ID, tty="stdout")
    assert result.code == 0
    assert b"METRIC" in result.out and b"DIFFERENCE" in result.out
    assert b"+0.25" in result.out
    assert "✓ candidate is better".encode() in result.out
    assert b"! no verdict" in result.out and b"Score missing in run A" in result.out


def test_releases_keep_publish_facts_and_redact_before_output(saved: Path) -> None:
    result = _forge(saved, "releases", tty="stdout", columns=120)
    assert result.code == 0, result
    (bundle,) = Workspace(saved).releases()
    assert bundle.id.encode() in result.out
    assert _PUBLISH_ID.encode() in result.out and b"stopped" in result.out
    assert b"dataset acme/benchmark, private. Stopped while reading" in result.out
    assert _SECRET.encode() not in result.out


def _copy_catalog(saved: Path, tmp_path: Path) -> Path:
    workspace = tmp_path / "runs"
    workspace.mkdir()
    with closing(sqlite3.connect(saved / "control.sqlite")) as source:
        with closing(sqlite3.connect(workspace / "control.sqlite")) as dest:
            source.backup(dest)
    return workspace


def test_saved_errors_cannot_rewrite_a_line(saved: Path, tmp_path: Path) -> None:
    workspace = _copy_catalog(saved, tmp_path)
    with closing(sqlite3.connect(workspace / "control.sqlite")) as db, db:
        db.execute("UPDATE runs SET status='failed' WHERE run_id=?", (_BASE_ID,))
        db.execute("UPDATE tasks SET status='failed' WHERE name='a_score'")
        db.execute(
            "UPDATE attempts SET status='failed', error=?, provider_ids_json=? "
            "WHERE step='a_score'",
            (
                _SAVED_ERROR + _OSC + " " + _EXPLANATION,
                json.dumps([{"kind": "process-group", "id": "95307"}]),
            ),
        )
    result = _forge(workspace, "show", _BASE_ID, tty="stdout")
    assert result.code == 0, result
    assert b"before after" in result.out and b"screen title" not in result.out
    assert all(ch >= 32 or ch == 10 for ch in _ANSI.sub(b"", result.out))
    assert b"\x7f" not in result.out
    assert b"process-group" not in result.out
    folded = _forge(workspace, "show", _BASE_ID, "--no-color", tty="stdout", columns=50)
    paragraph = folded.out.split(b"    before after ", 1)[1].split(b"\n\n", 1)[0]
    first, *continuations = paragraph.splitlines()
    assert len(first) <= 33 and continuations
    assert all(line.startswith(b"    ") and len(line) <= 50 for line in continuations)
    assert b" ".join(line.strip() for line in (first, *continuations)).decode() == _EXPLANATION
    assert _SAVED_ERROR.encode() in _forge(workspace, "show", _BASE_ID).out


def test_show_names_a_provider_job_without_a_controller(saved: Path, tmp_path: Path) -> None:
    workspace = _copy_catalog(saved, tmp_path)
    call_id = "fc-" + "c" * 60
    location = {"id": "vo-fixture", "root": "/", "volume": "forge-fixture"}
    with closing(sqlite3.connect(workspace / "control.sqlite")) as db, db:
        db.execute(
            "INSERT INTO locations(location_id, kind, identity_json) VALUES (99, ?, ?)",
            ("modal-volume", json.dumps(location)),
        )
        db.execute("UPDATE runs SET status='running' WHERE run_id=?", (_BASE_ID,))
        db.execute(
            "UPDATE tasks SET status='running', result_id=NULL WHERE run_id=? AND name='a_score'",
            (_BASE_ID,),
        )
        db.execute(
            "UPDATE attempts SET status='running', ended_at=NULL, adapter='modal', "
            "location_id=99, request_json=?, provider_ids_json=?, observed_json=? "
            "WHERE run_id=? AND step='a_score'",
            (
                json.dumps({"gpus_per_node": 1, "device_type": "t4"}),
                json.dumps([{"kind": "modal-call", "id": call_id}]),
                json.dumps({"status": "running", "time": "2000-01-02T05:06:07+00:00"}),
                _BASE_ID,
            ),
        )
    result = _forge(workspace, "show", _BASE_ID, "--no-color", tty="stdout")
    assert result.code == 0, result
    assert result.out.count(b"Modal Volume forge-fixture") == 1
    assert b"Modal, 1 t4 GPU" in result.out
    assert b"last seen 2000-01-02 00:06" in result.out
    assert f"modal-call  {call_id}".encode() in result.out
    assert b"Provider jobs can go on and cost money" in result.out


@pytest.mark.parametrize(
    ("tty", "environment", "before", "after", "colored"),
    [
        ("stdout", {}, (), (), True),
        ("stdout", {"TERM": "dumb"}, (), (), False),
        ("stdout", {"NO_COLOR": "1", "FORCE_COLOR": "1"}, (), (), False),
        ("stdout", {"NO_COLOR": "", "FORCE_COLOR": ""}, (), (), True),
        ("stdout", {"FORCE_COLOR": "0"}, (), (), False),
        ("stdout", {"FORCE_COLOR": "false"}, (), (), False),
        ("stdout", {"NO_COLOR": "1"}, ("--no-color",), ("--color",), True),
        ("stdout", {"FORCE_COLOR": "1"}, ("--color",), ("--no-color",), False),
        ("stdout", {}, (), ("--color", "--no-color"), False),
        ("stdout", {}, (), ("--no-color", "--color"), True),
        ("stdout", {"NO_COLOR": "1"}, ("--color",), (), True),
        ("stdout", {"FORCE_COLOR": "1"}, ("--no-color",), (), False),
    ],
)
def test_color_precedence(
    saved: Path,
    tty: Literal["stdout"],
    environment: dict[str, str],
    before: tuple[str, ...],
    after: tuple[str, ...],
    colored: bool,
) -> None:
    plain = _forge(saved, "runs", "--no-color", tty=tty)
    result = _forge(saved, *before, "runs", *after, tty=tty, environment=environment)
    assert result.code == 0 and result.err == b""
    assert (b"\x1b[1m" in result.out) == colored
    if colored:
        assert "\x1b[32m✓ succeeded\x1b[0m".encode() in result.out
        assert set(_ANSI.findall(result.out)) <= {
            b"\x1b[0m",
            b"\x1b[1m",
            b"\x1b[2m",
            b"\x1b[32m",
        }
    assert _ANSI.sub(b"", result.out) == plain.out


@pytest.mark.parametrize(
    ("tty", "environment", "flags", "colored"),
    [
        (None, {}, (), False),
        (None, {"FORCE_COLOR": ""}, (), False),
        (None, {"FORCE_COLOR": "1"}, (), True),
        (None, {"NO_COLOR": "1", "FORCE_COLOR": "1"}, (), False),
        (None, {}, ("--color",), True),
        ("stdout", {}, (), False),
        ("stderr", {}, (), True),
        ("stderr", {"TERM": "dumb"}, (), False),
    ],
)
def test_error_uses_stderr_color_only(
    saved: Path,
    tty: Literal["stdout", "stderr"] | None,
    environment: dict[str, str],
    flags: tuple[str, ...],
    colored: bool,
) -> None:
    result = _forge(saved, "show", "missing", *flags, tty=tty, environment=environment)
    prefix = b"\x1b[31mforge:\x1b[0m" if colored else b"forge:"
    assert result == Result(1, b"", prefix + b" Unknown pipeline run: missing\n")


def test_plain_symbols_when_output_is_not_utf8(saved: Path) -> None:
    environment = {"PYTHONIOENCODING": "latin-1:backslashreplace"}
    for args, expected in [
        (("status", _BASE_ID), b"ok succeeded"),
        (("show", _BASE_ID), b"-> forge show"),
    ]:
        result = _forge(saved, *args, "--no-color", tty="stdout", environment=environment)
        assert result.code == 0 and expected in result.out


@pytest.mark.parametrize(
    "args",
    [
        ("runs",),
        ("status", _BASE_ID),
        ("show", _BASE_ID),
        ("compare", _BASE_ID, _CANDIDATE_ID),
        ("releases",),
    ],
)
def test_pipe_keeps_legacy_format_and_json(saved: Path, args: tuple[str, ...]) -> None:
    result = _forge(saved, *args)
    assert result.code == 0 and result.err == b""
    assert b"\x1b" not in result.out
    expected = {
        "runs": b"RUN ID\tPIPELINE\tSTATUS\tUPDATED\n",
        "status": b"first  succeeded\n  a_score  succeeded\n  z_rows  succeeded\n",
        "show": "first  結果é  succeeded\nPlan key  ".encode(),
        "compare": b"A = first, B = candidate\na_score\n  accuracy [all]  A 0.75  B 1.0\n",
        "releases": b"RELEASE ID\tTYPE\tRUN ID\tSTEP\tFINDINGS\n",
    }
    assert result.out.startswith(expected[args[0]])
    assert _forge(saved, *args, "--color") == result
    json_pipe = _forge(saved, *args, "--json")
    assert json_pipe.code == 0 and json_pipe.err == b""
    assert _forge(saved, *args, "--json", "--color", tty="stdout") == json_pipe


def test_parser_keeps_usage_plain(saved: Path) -> None:
    result = _forge(saved, "runs", "--bad-option", tty="stderr", environment={"FORCE_COLOR": "1"})
    assert result.code == 2 and result.out == b""
    assert b"usage: forge" in result.err and b"unrecognized arguments" in result.err
    assert b"\x1b" not in result.err
