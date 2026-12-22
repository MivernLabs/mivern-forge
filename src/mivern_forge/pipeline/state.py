from __future__ import annotations

import fcntl
import json
import os
import sqlite3
import stat
from collections.abc import Iterator, Mapping
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, TextIO
from urllib.parse import quote

from pydantic import JsonValue


def now() -> str:
    return datetime.now(UTC).isoformat()


class ControllerBusy(ValueError):
    pass


@contextmanager
def _active_marker(workspace: Path, *, write: bool = False) -> Iterator[TextIO]:
    mode = os.O_WRONLY | os.O_CREAT if write else os.O_RDONLY
    descriptor = os.open(workspace / "active-run", mode | os.O_NOFOLLOW | os.O_NONBLOCK, 0o666)
    with os.fdopen(descriptor, "w" if write else "r", encoding="utf-8") as stream:
        if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
            raise ValueError("Workspace active-run marker must be an ordinary file")
        yield stream


@contextmanager
def controller_lock(workspace: Path, *, run_id: str | None = None) -> Iterator[None]:
    workspace.mkdir(parents=True, exist_ok=True)
    # Keep the inode after unlock; unlinking it permits a second independent lock.
    with (workspace / "controller.lock").open("a+") as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise ControllerBusy("Another local controller owns this workspace") from error
        if run_id is None:
            yield
            return
        # The workspace lock owns updates to the name. Readers ignore the name
        # until the exclusive lock is held, and never modify or unlink the file.
        with _active_marker(workspace, write=True) as active:
            active.write(run_id)
            active.flush()
            active.truncate()
            fcntl.flock(active, fcntl.LOCK_EX)
            yield


def active_run_id(workspace: Path) -> str | None:
    try:
        with _active_marker(workspace) as active:
            try:
                fcntl.flock(active, fcntl.LOCK_SH | fcntl.LOCK_NB)
            except BlockingIOError:
                return active.read() or None
    except FileNotFoundError:
        return None
    return None


def cached_outputs(db: sqlite3.Connection, task_key: str) -> str | None:
    row = db.execute("SELECT outputs_json FROM cache WHERE task_key=?", (task_key,)).fetchone()
    return str(row[0]) if row else None


class StateStore:
    def __init__(self, workspace: str | Path) -> None:
        self.workspace = Path(workspace).resolve()
        self.path = self.workspace / "control.sqlite"

    @contextmanager
    def connection(
        self, *, write: bool = False, snapshot: bool = False
    ) -> Iterator[sqlite3.Connection]:
        if not self.path.is_file():
            raise ValueError("No local pipeline state exists in this workspace")
        uri = f"file:{quote(str(self.path))}?mode={'rw' if write else 'ro'}"
        db = sqlite3.connect(uri, uri=True, timeout=5)
        db.row_factory = sqlite3.Row
        try:
            if snapshot:
                db.execute("BEGIN")
            if db.execute("PRAGMA user_version").fetchone()[0] != 1:
                raise ValueError("Unsupported pipeline state version")
            with db:
                yield db
        finally:
            db.close()

    def initialize(self) -> None:
        self.workspace.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self.path)) as db:
            version = db.execute("PRAGMA user_version").fetchone()[0]
            if version not in {0, 1}:
                raise ValueError("Unsupported pipeline state version")
            if (
                version == 0
                and db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchone()
            ):
                raise ValueError("Refusing an unrelated SQLite database")
            db.executescript("""
                CREATE TABLE IF NOT EXISTS runs (
                    run_id TEXT PRIMARY KEY, plan_key TEXT NOT NULL, plan_json TEXT NOT NULL,
                    status TEXT NOT NULL, cancel_requested INTEGER NOT NULL DEFAULT 0,
                    updated_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS tasks (
                    run_id TEXT NOT NULL, name TEXT NOT NULL, task_key TEXT,
                    status TEXT NOT NULL, attempt_id TEXT, outputs_json TEXT,
                    PRIMARY KEY (run_id, name)
                );
                CREATE TABLE IF NOT EXISTS attempts (
                    attempt_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, step TEXT NOT NULL,
                    task_key TEXT NOT NULL, status TEXT NOT NULL, error TEXT,
                    created_at TEXT NOT NULL, updated_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS cache (
                    task_key TEXT PRIMARY KEY, outputs_json TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS events (
                    sequence INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL,
                    step TEXT, event TEXT NOT NULL, detail TEXT NOT NULL, created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS run_details (
                    run_id TEXT PRIMARY KEY, pipeline TEXT NOT NULL,
                    source_json TEXT NOT NULL, details_json TEXT NOT NULL,
                    FOREIGN KEY (run_id) REFERENCES runs (run_id)
                );
                PRAGMA user_version=1;
            """)

    def register(
        self,
        run_id: str,
        plan_key: str,
        plan: dict[str, Any],
        steps: list[str],
        *,
        pipeline: str,
        source: Mapping[str, str] | None = None,
        details: Mapping[str, JsonValue] | None = None,
    ) -> None:
        with self.connection(write=True) as db:
            old = db.execute("SELECT plan_key FROM runs WHERE run_id=?", (run_id,)).fetchone()
            if old is not None and old[0] != plan_key:
                raise ValueError(
                    "Run ID already belongs to a different semantic plan; use a new run ID"
                )
            db.execute(
                "INSERT OR IGNORE INTO runs VALUES (?, ?, ?, 'pending', 0, ?)",
                (run_id, plan_key, json.dumps(plan, sort_keys=True), now()),
            )
            db.execute(
                "INSERT OR IGNORE INTO run_details (run_id,pipeline,source_json,details_json) "
                "VALUES (?,?,?,?)",
                (
                    run_id,
                    pipeline,
                    json.dumps(dict(source or {}), sort_keys=True),
                    json.dumps(dict(details or {}), sort_keys=True, allow_nan=False),
                ),
            )
            db.executemany(
                "INSERT OR IGNORE INTO tasks (run_id,name,status) VALUES (?,?,'pending')",
                [(run_id, name) for name in steps],
            )

    def has_run(self, run_id: str) -> bool:
        with self.connection() as db:
            row = db.execute("SELECT 1 FROM runs WHERE run_id=?", (run_id,)).fetchone()
        return row is not None

    def status(self, run_id: str) -> dict[str, Any]:
        with self.connection() as db:
            run = db.execute("SELECT * FROM runs WHERE run_id=?", (run_id,)).fetchone()
            if run is None:
                raise ValueError(f"Unknown pipeline run: {run_id}")
            tasks = [
                dict(row)
                for row in db.execute("SELECT * FROM tasks WHERE run_id=? ORDER BY name", (run_id,))
            ]
        for row in tasks:
            row["outputs"] = json.loads(row.pop("outputs_json") or "{}")
        return {key: run[key] for key in ("run_id", "plan_key", "status", "cancel_requested")} | {
            "tasks": tasks
        }

    def task(self, run_id: str, name: str) -> dict[str, Any]:
        with self.connection() as db:
            row = db.execute(
                "SELECT * FROM tasks WHERE run_id=? AND name=?", (run_id, name)
            ).fetchone()
            if row is None:
                raise ValueError(f"Unknown pipeline task: {name}")
            return dict(row)

    def set_run_status(self, run_id: str, status: str, *, clear_cancel: bool = False) -> None:
        with self.connection(write=True) as db:
            db.execute(
                "UPDATE runs SET status=?, updated_at=?, cancel_requested="
                "CASE WHEN ? THEN 0 ELSE cancel_requested END WHERE run_id=?",
                (status, now(), clear_cancel, run_id),
            )

    def event(self, run_id: str, step: str | None, event: str, detail: str = "") -> None:
        with self.connection(write=True) as db:
            db.execute(
                "INSERT INTO events(run_id,step,event,detail,created_at) VALUES (?,?,?,?,?)",
                (run_id, step, event, detail, now()),
            )

    def logs(self, run_id: str, limit: int = 100) -> list[dict[str, Any]]:
        self.status(run_id)
        if not 1 <= limit <= 10000:
            raise ValueError("Log limit must be between 1 and 10000")
        with self.connection() as db:
            rows = list(
                db.execute(
                    "SELECT * FROM events WHERE run_id=? ORDER BY sequence DESC LIMIT ?",
                    (run_id, limit),
                )
            )
        return [dict(row) for row in reversed(rows)]

    def cancel(self, run_id: str) -> dict[str, Any]:
        self.status(run_id)
        with self.connection(write=True) as db:
            db.execute(
                "UPDATE runs SET cancel_requested=1, status="
                "CASE WHEN status='running' THEN 'cancelling' ELSE 'cancelled' END, updated_at=? "
                "WHERE run_id=? AND status!='succeeded'",
                (now(), run_id),
            )
        self.event(run_id, None, "cancel-requested")
        return self.status(run_id)

    def cancelled(self, run_id: str) -> bool:
        with self.connection() as db:
            return bool(
                db.execute(
                    "SELECT cancel_requested FROM runs WHERE run_id=?", (run_id,)
                ).fetchone()[0]
            )

    def cached(self, task_key: str) -> dict[str, Any] | None:
        with self.connection() as db:
            outputs = cached_outputs(db, task_key)
            return json.loads(outputs) if outputs is not None else None

    def invalidate(self, task_key: str) -> None:
        with self.connection(write=True) as db:
            db.execute("DELETE FROM cache WHERE task_key=?", (task_key,))

    def start_attempt(self, run_id: str, name: str, task_key: str, attempt_id: str) -> None:
        with self.connection(write=True) as db:
            db.execute(
                "INSERT INTO attempts VALUES (?,?,?,?,'running',NULL,?,?)",
                (attempt_id, run_id, name, task_key, now(), now()),
            )
            db.execute(
                "UPDATE tasks SET task_key=?,status='running',attempt_id=?,outputs_json=NULL "
                "WHERE run_id=? AND name=?",
                (task_key, attempt_id, run_id, name),
            )

    def finish_task(
        self,
        run_id: str,
        name: str,
        task_key: str,
        outputs: dict[str, Any],
        *,
        cache: bool,
        attempt_id: str | None = None,
    ) -> None:
        encoded = json.dumps(outputs, sort_keys=True)
        with self.connection(write=True) as db:
            db.execute(
                "UPDATE tasks SET task_key=?,status='succeeded',outputs_json=?,attempt_id=? "
                "WHERE run_id=? AND name=?",
                (task_key, encoded, attempt_id, run_id, name),
            )
            if attempt_id:
                db.execute(
                    "UPDATE attempts SET status='succeeded',updated_at=? WHERE attempt_id=?",
                    (now(), attempt_id),
                )
            if cache:
                db.execute("INSERT OR REPLACE INTO cache VALUES (?,?)", (task_key, encoded))

    def fail_task(self, run_id: str, name: str, error: str, *, cancelled: bool = False) -> None:
        status = "cancelled" if cancelled else "failed"
        with self.connection(write=True) as db:
            row = db.execute(
                "SELECT attempt_id FROM tasks WHERE run_id=? AND name=?", (run_id, name)
            ).fetchone()
            db.execute(
                "UPDATE tasks SET status=? WHERE run_id=? AND name=?", (status, run_id, name)
            )
            if row and row[0]:
                db.execute(
                    "UPDATE attempts SET status=?,error=?,updated_at=? WHERE attempt_id=?",
                    (status, error, now(), row[0]),
                )
