from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
from collections.abc import Iterator
from contextlib import closing, contextmanager
from pathlib import Path
from select import select

import pytest
from forge_number_fixture import FIXTURES, Baseline
from forge_state_fixture import VERSION_1_RUNS, version_1_workspace
from pydantic import ValidationError

from mivern_forge import Pipeline, Step, Workspace
from mivern_forge.pipeline.state import StateStore
from mivern_forge.pipeline.state_schema import prepare_state

_PROJECT = Path(__file__).resolve().parents[1]


def _historical_state(path: Path) -> Baseline:
    with closing(sqlite3.connect(path / "control.sqlite")) as db:
        db.executescript((FIXTURES / "control.sql").read_text())
    return Baseline.model_validate_json((FIXTURES / "baseline.json").read_bytes())


@contextmanager
def _paused_process(script: str, *args: str) -> Iterator[subprocess.Popen[str]]:
    with subprocess.Popen(
        [sys.executable, "-c", script, *args],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    ) as process:
        try:
            assert process.stdout is not None
            ready, _, _ = select([process.stdout], [], [], 20)
            assert ready, "Child did not signal readiness"
            if process.stdout.readline() != "ready\n":
                _, stderr = process.communicate(timeout=5)
                pytest.fail(f"Child exited before signaling readiness: {stderr}")
            yield process
        finally:
            if process.poll() is None:
                process.kill()
            process.communicate(timeout=5)


_HOT_JOURNAL = """
import sqlite3
import sys
from pathlib import Path
from mivern_forge.pipeline.state import controller_lock

path = Path(sys.argv[1])
with controller_lock(path):
    db = sqlite3.connect(path / "control.sqlite")
    db.execute("PRAGMA cache_size=2")
    db.execute("BEGIN IMMEDIATE")
    db.execute("UPDATE runs SET status='running', plan_json=?", ("x" * 100_000,))
    print("ready", flush=True)
    sys.stdin.read(1)
"""

_HOLD_CONTROLLER = """
import sys
from pathlib import Path
from mivern_forge.pipeline.state import controller_lock

with controller_lock(Path(sys.argv[1])):
    print("ready", flush=True)
    sys.stdin.read(1)
"""


@pytest.mark.parametrize("version", [1, 2])
def test_read_interface_versions(tmp_path: Path, version: int) -> None:
    baseline = _historical_state(tmp_path)
    control = tmp_path / "control.sqlite"
    if version == 2:
        prepare_state(control)
        (tmp_path / "control.v1.sqlite").unlink()
        # A rollback does not restore the content of unused pages. Leave none.
        with closing(sqlite3.connect(control)) as db:
            db.execute("VACUUM")
    original = control.read_bytes()
    workspace = Workspace(tmp_path)
    (summary,) = workspace.runs()
    assert (summary.run_id, summary.pipeline, summary.status) == (
        baseline.run_id,
        None,
        "succeeded",
    )
    assert summary.identity_version == (None if version == 1 else 1)
    with pytest.raises(ValidationError, match="frozen"):
        summary.__setattr__("status", "failed")

    run = workspace.run(baseline.run_id)
    assert run.plan["apiVersion"] == "mivern.pipeline/v1"
    assert run.plan_key == baseline.plan_key
    assert run.source is None
    assert run.details is None
    step = run.steps["number"]
    assert step.status == "succeeded"
    (attempt,) = step.attempts
    assert attempt.attempt_id == step.attempt_id
    assert attempt.request is None
    assert step.result is not None
    assert step.result.result_id == (None if version == 1 else 1)
    reused = workspace.reusable(baseline.task_key)
    assert reused is not None
    assert reused.outputs == step.result.outputs
    assert workspace.reusable("missing") is None

    (start,) = workspace.logs(run.run_id, limit=1)
    assert start.event == "started"
    (done,) = workspace.logs(run.run_id, step="number", after=start.sequence)
    assert done.event == "succeeded"
    assert done.attempt_id is None
    assert workspace.runs(before=run.run_id) == ()
    assert list(tmp_path.iterdir()) == [control]
    assert control.read_bytes() == original

    with _paused_process(_HOT_JOURNAL, str(tmp_path)) as process:
        process.kill()
    journal = tmp_path / "control.sqlite-journal"
    assert journal.exists()
    with closing(sqlite3.connect(f"{control.as_uri()}?mode=ro", uri=True)) as db:
        with pytest.raises(sqlite3.OperationalError) as caught:
            db.execute("SELECT status FROM runs").fetchone()
        assert caught.value.sqlite_errorcode == sqlite3.SQLITE_READONLY_ROLLBACK

    with _paused_process(_HOLD_CONTROLLER, str(tmp_path)):
        with pytest.raises(ValueError, match="recovery is pending"):
            workspace.runs()
        assert journal.exists()

    lock = tmp_path / "controller.lock"
    lock.unlink()
    before = control.read_bytes()
    for path, read_only in ((tmp_path, 0o555), (control, 0o444)):
        mode = path.stat().st_mode
        path.chmod(read_only)
        try:
            if not os.access(path, os.W_OK):
                with pytest.raises(ValueError, match="needs write access"):
                    workspace.runs()
        finally:
            path.chmod(mode)
        assert control.read_bytes() == before
        assert journal.exists() and not lock.exists()

    assert workspace.runs() == (summary,)
    assert Workspace(tmp_path).run(run.run_id) == run
    assert not journal.exists()
    assert control.read_bytes() == original


def _finish(process: subprocess.Popen[str]) -> None:
    assert process.stdin is not None
    process.stdin.write("x")
    process.stdin.flush()
    _, stderr = process.communicate(timeout=20)
    assert process.returncode == 0, stderr


_RUN_PIPELINE = """
import sys
from mivern_forge import Pipeline, Step
from operation import pause

Pipeline("example", [Step("pause", pause)], base_dir=sys.argv[3]).run(
    sys.argv[1], run_id=sys.argv[2]
)
"""

# Use the original v1 position-based writes against the new schema. Keep this
# contract test independent of Git history, which CI checks out at depth one.
_OLD_CONTROLLER = """
import fcntl
import sqlite3
import sys
from pathlib import Path

path = Path(sys.argv[1])
with (path / "controller.lock").open("a+") as lock:
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    db = sqlite3.connect(path / "control.sqlite")
    assert db.execute("PRAGMA user_version").fetchone() == (1,)
    with db:
        db.execute("INSERT INTO runs VALUES (?, ?, ?, ?, 0, ?)",
                   ("legacy", "legacy-plan", "{}", "running", "now"))
        db.execute("INSERT INTO tasks VALUES (?, ?, ?, ?, ?, ?)",
                   ("legacy", "pause", "key", "running", "attempt", None))
        db.execute("INSERT INTO attempts VALUES (?,?,?,?,?,?,?,?)",
                   ("attempt", "legacy", "pause", "key", "running", None, "now", "now"))
    print("ready", flush=True)
    sys.stdin.read(1)
    with db:
        db.execute("UPDATE runs SET status='succeeded' WHERE run_id='legacy'")
"""


def test_interrupted_run_is_visible(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (tmp_path / "operation.py").write_text(
        "import sys\n\n"
        "def pause() -> int:\n"
        "    print('ready', flush=True)\n"
        "    sys.stdin.read(1)\n"
        "    return 42\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))
    path = tmp_path / "workspace"
    args = (str(path),)
    with _paused_process(_RUN_PIPELINE, *args, "stopped", str(tmp_path)) as process:
        workspace = Workspace(path)
        run = workspace.run("stopped")
        assert run.status == run.steps["pause"].status == "running"
        assert run.source == {} and run.details is not None
        process.kill()

    assert (path / "active-run").read_text() == "stopped"
    stopped = workspace.run("stopped")
    assert stopped.status == stopped.steps["pause"].status == "interrupted"
    assert stopped.steps["pause"].attempts[0].status == "running"
    assert stopped.steps["pause"].result is None

    with _paused_process(_RUN_PIPELINE, *args, "live", str(tmp_path)) as process:
        assert (path / "active-run").read_text() == "live"
        assert workspace.run("stopped").status == "interrupted"
        assert workspace.run("live").status == "running"
        assert [record.run_id for record in workspace.runs(status="interrupted")] == ["stopped"]
        assert [record.run_id for record in workspace.runs(status="running")] == ["live"]
        _finish(process)
    assert workspace.run("live").status == "succeeded"
    assert [run.run_id for run in workspace.runs(limit=1, pipeline="example")] == ["live"]
    assert [run.run_id for run in workspace.runs(before="live")] == ["stopped"]

    path = version_1_workspace(tmp_path / "version-1")
    (path / "active-run").write_text("interrupted")
    workspace = Workspace(path)
    with _paused_process(_OLD_CONTROLLER, str(path)) as process:
        assert workspace.run("legacy").status == "running"
        assert workspace.run("legacy").steps["pause"].status == "running"
        assert workspace.run("interrupted").status == "interrupted"
        _finish(process)
    assert workspace.run("legacy").status == "succeeded"


def _value() -> int:
    return 17


def test_active_run_marker_rejects_a_symlink(tmp_path: Path) -> None:
    target = tmp_path / "keep.txt"
    target.write_text("keep", encoding="utf-8")
    (tmp_path / "active-run").symlink_to(target)
    with pytest.raises(OSError):
        Pipeline("example", [Step("value", _value)], base_dir=_PROJECT).run(tmp_path)
    assert target.read_text(encoding="utf-8") == "keep"


def test_version_1_accepts_new_tables(tmp_path: Path) -> None:
    path = version_1_workspace(tmp_path / "version-1")
    before = Workspace(path).run("executed")
    with _paused_process(_OLD_CONTROLLER, str(path)) as process:
        _finish(process)
    workspace = Workspace(path)
    assert workspace.run("executed") == before
    assert [run.run_id for run in workspace.runs()] == ["legacy", *reversed(VERSION_1_RUNS)]
    assert workspace.run("executed").pipeline == "numbers"
    assert workspace.run("legacy").pipeline is None

    prepare_state(path / "control.sqlite")
    refused = subprocess.run(
        [sys.executable, "-c", _OLD_CONTROLLER, str(path)], capture_output=True, text=True
    )
    assert refused.returncode == 1
    assert refused.stderr.endswith("AssertionError\n")


def test_run_details_and_filters(tmp_path: Path) -> None:
    Pipeline("registered", [Step("value", _value)], base_dir=_PROJECT).run(tmp_path, run_id="new")
    workspace = Workspace(tmp_path)
    state = StateStore(tmp_path)
    state.register(
        "details",
        "plan",
        {},
        [],
        pipeline="registered",
        source={"pipeline": "/project/pipeline.yaml", "profile": "/project/profile.yaml"},
        details={"executor": {"type": "local"}},
    )
    record = workspace.run("details")
    assert record.source == {
        "pipeline": "/project/pipeline.yaml",
        "profile": "/project/profile.yaml",
    }
    assert record.details == {"executor": {"type": "local"}}
    shown = _forge(tmp_path, "show", "details", "--workspace", ".").stdout
    assert "Details   not readable by this Forge version." in shown
    assert "  value  " in _forge(tmp_path, "show", "new", "--workspace", ".").stdout

    assert [run.run_id for run in workspace.runs(pipeline="registered")] == ["details", "new"]
    assert [run.run_id for run in workspace.runs(limit=1)] == ["details"]
    with closing(sqlite3.connect(tmp_path / "control.sqlite")) as db, db:
        db.execute("UPDATE runs SET status='cancelling' WHERE run_id='details'")
    assert workspace.run("details").status == "interrupted"
    for limit in (1.5, True):
        with pytest.raises(ValueError, match="positive SQLite integer"):
            workspace.runs(limit=limit)  # type: ignore[arg-type]  # A caller's mistake.


def _forge(path: Path, *args: str, exit_code: int = 0) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(
        [sys.executable, "-m", "mivern_forge", *args],
        cwd=path,
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert result.returncode == exit_code, (result.stdout, result.stderr)
    return result


def test_catalog_cli(tmp_path: Path) -> None:
    (tmp_path / "operation.py").write_text(
        "from mivern_forge.adapters.base import current_task_context\n\n"
        "def produce() -> int:\n"
        "    current_task_context().log('produced a value')\n"
        "    return 7\n",
        encoding="utf-8",
    )
    path = tmp_path / "pipeline.yaml"
    path.write_text(
        "apiVersion: mivern.forge/v1\nkind: Pipeline\nname: sample\n"
        "steps:\n  source:\n    operation: {python: './operation.py:produce'}\n",
        encoding="utf-8",
    )
    _forge(tmp_path, "run", path.name, "--run-id", "first")
    _forge(tmp_path, "run", path.name, "--run-id", "second")
    path.write_text(path.read_text().replace("name: sample", "name: other"), encoding="utf-8")
    _forge(tmp_path, "run", path.name, "--run-id", "third")
    for command in ("runs", "show", "status", "logs"):
        arguments = () if command == "runs" else ("first",)
        assert _forge(tmp_path, command, *arguments).stdout.strip()
        result = _forge(tmp_path, command, *arguments, "--json", "--workspace", ".forge")
        assert result.stderr == ""
        assert result.stdout == json.dumps(json.loads(result.stdout), sort_keys=True) + "\n"

    show = json.loads(_forge(tmp_path, "show", "first", "--json").stdout)
    assert show["pipeline"] == "sample"
    assert show["source"] == {"pipeline": str(path)}
    assert show["steps"]["source"]["result"]["outputs"]["result"]["path"]
    status = json.loads(_forge(tmp_path, "status", "first", "--json").stdout)
    assert status == {"run_id": "first", "status": "succeeded", "steps": {"source": "succeeded"}}
    for options, expected in (
        ((), ["third", "second", "first"]),
        (("--before", "second"), ["first"]),
        (("--pipeline", "sample"), ["second", "first"]),
        (("--status", "failed"), []),
        (("--limit", "1"), ["third"]),
    ):
        page = _forge(tmp_path, "runs", *options, "--json")
        assert [row["run_id"] for row in json.loads(page.stdout)] == expected
    logs = _forge(
        tmp_path, "logs", "first", "--step", "source", "--after", "2", "--limit", "1", "--json"
    )
    unknown = _forge(tmp_path, "logs", "first", "--step", "other", "--json", exit_code=1)
    assert unknown.stdout == "" and "Valid steps: source" in unknown.stderr
    (event,) = json.loads(logs.stdout)
    assert event["detail"] == "produced a value"
    assert event["sequence"] == 3


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (("runs", "--workspace", "absent"), "No local pipeline state exists in this workspace"),
        (("show", "unknown"), "Unknown pipeline run: unknown"),
        (("status", "unknown"), "Unknown pipeline run: unknown"),
        (("logs", "unknown"), "Unknown pipeline run: unknown"),
        (("logs", "first", "--after", "-1"), "Log cursor must be a nonnegative SQLite integer"),
        (("runs", "--limit", "0"), "Run limit must be a positive SQLite integer"),
    ],
)
def test_catalog_cli_errors(tmp_path: Path, args: tuple[str, ...], message: str) -> None:
    (tmp_path / ".forge").mkdir()
    _historical_state(tmp_path / ".forge")
    result = _forge(tmp_path, *args, exit_code=1)
    assert result.stdout == ""
    assert result.stderr == f"forge: {message}\n"
    assert not (tmp_path / "absent").exists()


def test_catalog_cli_accepts_a_reader_that_closes_early(tmp_path: Path) -> None:
    (tmp_path / ".forge").mkdir()
    _historical_state(tmp_path / ".forge")
    reader, writer = os.pipe()
    os.close(reader)
    try:
        result = subprocess.run(
            [sys.executable, "-m", "mivern_forge", "runs"],
            cwd=tmp_path,
            stdout=writer,
            stderr=subprocess.PIPE,
            timeout=20,
        )
    finally:
        os.close(writer)
    assert (result.returncode, result.stderr) == (0, b"")
