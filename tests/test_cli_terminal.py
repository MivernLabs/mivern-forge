"""Exercise saved-output views through the installed Forge entry point."""

from __future__ import annotations

import io
import json
import os
import re
import shlex
import sqlite3
import string
import subprocess
import sys
from contextlib import closing
from datetime import datetime
from pathlib import Path
from textwrap import indent
from typing import Literal

import pytest
from terminal_program import Result
from terminal_program import forge as _forge

from mivern_forge import Workspace
from mivern_forge.cli_output import release_text
from mivern_forge.pipeline.state import StateStore
from mivern_forge.terminal import Terminal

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
_EXPLANATION = "Cannot read /Users/me/My  Runs/data.parquet, which is longer than this line"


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
    narrow = _forge(workspace, "show", _BASE_ID, "--no-color", tty="stdout", columns=50)
    assert f"    before after {_EXPLANATION}\n".encode() in narrow.out
    assert _SAVED_ERROR.encode() in _forge(workspace, "show", _BASE_ID).out


@pytest.mark.parametrize(
    ("run_status", "attempt_status"),
    [("running", "running"), ("running", "cancelling"), ("failed", "unresolved")],
)
def test_show_names_a_provider_job_without_a_controller(
    saved: Path, tmp_path: Path, run_status: str, attempt_status: str
) -> None:
    workspace = _copy_catalog(saved, tmp_path)
    call_id = "fc-" + "c" * 60
    location = {"id": "vo-fixture", "root": "/", "volume": "forge-fixture"}
    with closing(sqlite3.connect(workspace / "control.sqlite")) as db, db:
        db.execute(
            "INSERT INTO locations(location_id, kind, identity_json) VALUES (99, ?, ?)",
            ("modal-volume", json.dumps(location)),
        )
        db.execute("UPDATE runs SET status=? WHERE run_id=?", (run_status, _BASE_ID))
        db.execute(
            "UPDATE tasks SET status=?, result_id=NULL WHERE run_id=? AND name='a_score'",
            (attempt_status, _BASE_ID),
        )
        db.execute(
            "UPDATE attempts SET status=?, ended_at=NULL, adapter='modal', "
            "location_id=99, request_json=?, provider_ids_json=?, observed_json=? "
            "WHERE run_id=? AND step='a_score'",
            (
                attempt_status,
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
    seen = "" if attempt_status == "running" else " running"
    assert f"last seen{seen} 2000-01-02 00:06".encode() in result.out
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


def _piped_text(saved: Path, command: str) -> str:
    """The text that Forge printed before it had a view for terminals."""
    catalog = Workspace(saved)
    name = catalog.run(_BASE_ID).pipeline
    if command == "runs":
        rows = "".join(
            f"{run}\t{name}\tsucceeded\t2000-01-02T05:06:07+00:00\n"
            for run in (_CANDIDATE_ID, _BASE_ID)
        )
        return "RUN ID\tPIPELINE\tSTATUS\tUPDATED\n" + rows
    if command == "status":
        return "first  succeeded\n  a_score  succeeded\n  z_rows  succeeded\n"
    if command == "compare":
        return (
            "A = first, B = candidate\na_score\n"
            "  accuracy [all]  A 0.75  B 1.0\n    Run B is better by 0.25\n"
            "  extra [all]  A missing  B 1.0\n    Score missing in run A\n"
        )
    if command == "releases":
        (bundle,) = catalog.releases()
        return (
            "RELEASE ID\tTYPE\tRUN ID\tSTEP\tFINDINGS\n"
            f"{bundle.id[:12]}\tdataset\tfirst\tz_rows\t{len(bundle.body.findings)}\n"
            f"  publish {_PUBLISH_ID[:12]}  stopped  dataset acme/benchmark, private. "
            "Stopped while reading [secret]\n"
        )
    run = catalog.run(_BASE_ID)
    assert run.source is not None and run.details is not None
    lines = [
        f"first  {name}  succeeded",
        f"Plan key  {run.plan_key}",
        "Updated   2000-01-02T05:06:07+00:00",
        f"Pipeline  {run.source['pipeline']}",
        f"Python    {run.details['python_version']}",
        "Not recorded  git: not_a_git_repository",
    ]
    for step in (run.steps["a_score"], run.steps["z_rows"]):
        assert step.result is not None
        lines += [
            f"  {step.name}  succeeded",
            f"    result  {step.result.outputs['result'].path}",
            f"    {step.attempts[0].attempt_id}  succeeded",
        ]
    return "\n".join(lines) + "\n"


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
    assert result.out.decode() == _piped_text(saved, args[0])
    assert _forge(saved, *args, "--color") == result
    json_pipe = _forge(saved, *args, "--json")
    assert json_pipe.code == 0 and json_pipe.err == b""
    assert _forge(saved, *args, "--json", "--color", tty="stdout") == json_pipe


@pytest.mark.parametrize("closed", [">&-", "2>&-"])
def test_run_works_with_a_closed_stream(saved: Path, tmp_path: Path, closed: str) -> None:
    pipeline = str(saved.parent / "first.yaml")
    command = [sys.executable, "-m", "mivern_forge", "run", pipeline, "--run-id", "quiet"]
    environment = {**os.environ, "MODAL_CONFIG_PATH": os.devnull}
    result = subprocess.run(
        ["/bin/sh", "-c", f'exec "$@" {closed}', "sh", *command, "--workspace", str(tmp_path)],
        env=environment,
        capture_output=True,
        timeout=30,
    )
    assert result.returncode == 0, result
    assert Workspace(tmp_path).run("quiet").status == "succeeded"
    assert (b'"status": "succeeded"' in result.stdout) == (closed == "2>&-")


def _without_reader(workspace: Path, *args: str, merge: bool = False) -> int:
    command = [sys.executable, "-m", "mivern_forge", *args, "--workspace", str(workspace)]
    if merge:
        result = subprocess.run(
            ["/bin/bash", "-o", "pipefail", "-c", '"$@" 2>&1 | head -n 1', "bash", *command],
            capture_output=True,
            timeout=30,
            check=False,
        )
        assert b"Broken pipe" not in result.stderr, result.stderr
        return result.returncode

    reader, writer = os.pipe()
    os.close(reader)
    with os.fdopen(writer, "wb") as output:
        result = subprocess.run(
            command,
            stdout=output,
            stderr=subprocess.PIPE,
            timeout=30,
            check=False,
        )
    assert b"Broken pipe" not in result.stderr, result.stderr
    return result.returncode


@pytest.mark.parametrize("command, merge", [("plan", False), ("run", False), ("run", True)])
@pytest.mark.parametrize("size", [7, 256 * 1024])
def test_closed_output_pipe_keeps_plan_and_run_success(
    tmp_path: Path, command: str, merge: bool, size: int
) -> None:
    pipeline = tmp_path / "pipeline.yaml"
    pipeline.write_text(
        "apiVersion: mivern.forge/v1\nkind: Pipeline\nname: pipe\n"
        "steps:\n  source:\n    operation: {python: ./steps.py:source}\n"
        f"    inputs: {{message: '{'x' * size}'}}\n"
    )
    (tmp_path / "steps.py").write_text(
        "def source(message: str) -> int:\n"
        "    import sys\n"
        "    print(message)\n"
        "    print(message, file=sys.stderr, flush=True)\n"
        "    return 1\n"
    )
    workspace = tmp_path / "runs"
    options = ["--run-id", "test"] if command == "run" else []
    assert _without_reader(workspace, command, str(pipeline), *options, merge=merge) == 0
    if command == "run":
        assert Workspace(workspace).run("test").status == "succeeded"


def _run_with_step(folder: Path, body: str, *, merge: bool) -> int:
    pipeline = folder / "pipeline.yaml"
    pipeline.write_text(
        "apiVersion: mivern.forge/v1\nkind: Pipeline\nname: pipe\n"
        "steps:\n  wait:\n    operation: {python: ./steps.py:wait}\n"
        "  source:\n    operation: {python: ./steps.py:source}\n    needs: [wait]\n"
    )
    (folder / "steps.py").write_text(
        "import copy, subprocess, sys, time\n\n"
        "def wait() -> int:\n    time.sleep(0.5)\n    return 1\n\n"
        f"def source() -> int:\n{indent(body, '    ')}\n"
        "    return 1\n"
    )
    return _without_reader(folder / "runs", "run", str(pipeline), "--run-id", "one", merge=merge)


@pytest.mark.parametrize(
    "body",
    [
        "sys.stdout.buffer.write(b'x' * 100_000)\nsys.stdout.buffer.flush()",
        "print('x', file=sys.__stderr__, flush=True)",
        "subprocess.run(['/bin/sh', '-c', 'echo x >&2'], check=True)",
        "subprocess.run(['/bin/echo', 'x'], check=True)",
    ],
)
def test_step_can_write_below_the_console_stream_after_the_reader_left(
    tmp_path: Path, body: str
) -> None:
    # The line about the first step already meets the closed pipe.
    assert _run_with_step(tmp_path, body, merge=True) == 0


def test_step_can_copy_the_console(tmp_path: Path) -> None:
    assert _run_with_step(tmp_path, "assert copy.copy(sys.stderr) is sys.stderr", merge=False) == 0


@pytest.mark.parametrize("library", ["cloudpickle", "dill"])
def test_step_can_send_the_console_to_another_process(tmp_path: Path, library: str) -> None:
    pytest.importorskip(library)
    body = (
        f"import {library} as library\n"
        "stream = sys.stderr\n"
        "assert library.loads(library.dumps(lambda: stream))() is sys.stderr"
    )
    assert _run_with_step(tmp_path, body, merge=False) == 0


def test_step_owned_pipe_still_fails_with_closed_console(tmp_path: Path) -> None:
    pipeline = tmp_path / "pipeline.yaml"
    pipeline.write_text(
        "apiVersion: mivern.forge/v1\nkind: Pipeline\nname: pipe\n"
        "steps:\n  source:\n    operation: {python: ./steps.py:source}\n"
    )
    (tmp_path / "steps.py").write_text(
        "def source() -> int:\n"
        "    import os\n"
        "    print('first, write to the console')\n"
        "    reader, writer = os.pipe()\n"
        "    os.close(reader)\n"
        "    with os.fdopen(writer, 'w') as pipe:\n"
        "        print('write to the step pipe', file=pipe, flush=True)\n"
        "    return 1\n"
    )
    workspace = tmp_path / "runs"
    assert _without_reader(workspace, "run", str(pipeline), "--run-id", "failed", merge=True) == 1
    run = Workspace(workspace).run("failed")
    assert run.status == "failed"
    assert "BrokenPipeError" in str(run.steps["source"].attempts[-1].error)


def test_retry_and_cancel_save_status_with_a_closed_output_pipe(tmp_path: Path) -> None:
    ready = tmp_path / "ready"
    pipeline = tmp_path / "pipeline.yaml"
    pipeline.write_text(
        "apiVersion: mivern.forge/v1\nkind: Pipeline\nname: pipe\n"
        "steps:\n  source:\n    operation: {python: ./steps.py:source}\n"
        f"    inputs: {{ready: '{ready}'}}\n"
    )
    (tmp_path / "steps.py").write_text(
        "from pathlib import Path\n\n"
        "def source(ready: str) -> int:\n"
        "    if not Path(ready).exists():\n"
        "        raise ValueError('Wait for the ready file')\n"
        "    return 1\n"
    )
    workspace = tmp_path / "runs"
    assert _forge(workspace, "run", str(pipeline), "--run-id", "retry").code == 1
    ready.touch()
    assert _without_reader(workspace, "retry", "retry", "source", "--yes") == 0
    assert Workspace(workspace).run("retry").status == "succeeded"

    state = StateStore(workspace)
    state.register("cancel", "key", {}, ["source"], pipeline="pipe")
    assert _without_reader(workspace, "cancel", "cancel") == 0
    assert Workspace(workspace).run("cancel").status == "cancelled"


def test_show_says_that_the_code_had_uncommitted_changes(saved: Path, tmp_path: Path) -> None:
    workspace = _copy_catalog(saved, tmp_path)
    commit = "c" * 40
    details = {"version": 1, "git": {"commit": commit, "branch": "main", "dirty": True}}
    with closing(sqlite3.connect(workspace / "control.sqlite")) as db, db:
        db.execute("UPDATE run_details SET details_json=?", (json.dumps(details),))
    result = _forge(workspace, "show", _BASE_ID, "--no-color", tty="stdout", columns=50)
    assert f"Git       main {commit}\n          with uncommitted changes\n".encode() in result.out


@pytest.mark.parametrize(
    ("run", "task", "attempt", "expected"),
    [
        # A result of another run took the place of the failed attempt.
        ("succeeded", "succeeded", "failed", "✗ failed after 0.01s"),
        # Forge stopped, and its local step stopped with it.
        ("running", "running", "running", "! interrupted"),
        # State version 1 saved no end time.
        ("failed", "failed", "failed", "✗ failed"),
    ],
)
def test_show_agrees_with_the_saved_attempt(
    saved: Path, tmp_path: Path, run: str, task: str, attempt: str, expected: str
) -> None:
    workspace = _copy_catalog(saved, tmp_path)
    with closing(sqlite3.connect(workspace / "control.sqlite")) as db, db:
        db.execute("UPDATE runs SET status=? WHERE run_id=?", (run, _BASE_ID))
        db.execute("UPDATE tasks SET status=? WHERE name='a_score'", (task,))
        db.execute("UPDATE attempts SET status=? WHERE step='a_score'", (attempt,))
        if run != "succeeded":
            db.execute("UPDATE attempts SET ended_at=NULL WHERE step='a_score'")
    result = _forge(workspace, "show", _BASE_ID, "--no-color", tty="stdout")
    assert f"\n    {expected}\n" in result.out.decode()
    assert b"cost money" not in result.out
    (row,) = (line for line in result.out.decode().splitlines() if line.startswith("  a_score"))
    assert "0.01s" not in row


def test_saved_text_cannot_fake_a_line_of_a_log_or_an_error(tmp_path: Path) -> None:
    (tmp_path / "steps.py").write_text(
        "def fail() -> int:\n"
        '    raise RuntimeError("bad\\r\\x1b[2J\\x1b[32mthing\\nforge: Published")\n'
    )
    pipeline = tmp_path / "bad.yaml"
    pipeline.write_text(
        "apiVersion: mivern.forge/v1\nkind: Pipeline\nname: bad\n"
        'steps:\n  boom:\n    operation: {python: "./steps.py:fail"}\n'
    )
    workspace = tmp_path / "runs"
    failed = _forge(workspace, "run", str(pipeline), "--run-id", "bad", tty="stderr")
    assert failed.code == 1
    assert b"Step boom failed. bad thing\n  forge: Published\n" in failed.err
    logs = _forge(workspace, "logs", "bad", tty="stdout")
    assert b"bad thing forge: Published" in logs.out
    assert b"\x1b" not in logs.out and b"\r" not in logs.out
    assert b"\x1b[2J" in _forge(workspace, "logs", "bad").out


@pytest.mark.parametrize("split", ["\x00", "\r\n", "\u200b", "\x1b[0m"])
def test_releases_hide_a_split_secret(split: str) -> None:
    broken = f"Stopped at {_SECRET[:12]}{split}{_SECRET[12:]}"
    shown = release_text(broken)
    assert shown == "Stopped at [secret]"
    assert release_text("two\nlines") == "two lines"


def test_a_tie_has_no_difference(saved: Path) -> None:
    result = _forge(saved, "compare", _BASE_ID, _BASE_ID, "--no-color", tty="stdout")
    assert result.code == 0, result
    assert re.search(rb"accuracy  all    0\.75   0\.75   0           tie\n", result.out)


def test_times_of_the_same_day_say_today() -> None:
    terminal = Terminal(io.StringIO())
    terminal.today = datetime(2000, 1, 2, 12).astimezone().date()
    assert terminal.stamp(datetime(2000, 1, 2, 9, 5).astimezone().isoformat()) == "today 09:05"
    assert terminal.stamp(datetime(2000, 1, 1, 9, 5).astimezone().isoformat()) == "2000-01-01 09:05"


def test_parser_keeps_usage_plain(saved: Path) -> None:
    result = _forge(saved, "runs", "--bad-option", tty="stderr", environment={"FORCE_COLOR": "1"})
    assert result.code == 2 and result.out == b""
    assert b"Usage  forge" in result.err and b"unrecognized arguments" in result.err
    assert b"\x1b" not in result.err
