from __future__ import annotations

import fcntl
import json
import os
import sqlite3
import stat
from collections.abc import Collection, Iterator, Mapping, Sequence
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal, TextIO
from urllib.parse import quote

from pydantic import JsonValue

from mivern_forge.pipeline.state_schema import (
    STATE_VERSION,
    forge_version,
    has_callable_steps,
    prepare_state,
)

# The identity scheme that makes the plan key and the result keys of a new run.
IDENTITY_VERSION = 2

# The adapter of an attempt that ran in the Forge process itself.
IN_PROCESS = "in-process"
# Why an attempt that is not the first one or a resume exists.
AttemptCause = Literal["automatic", "approved"]

FINAL_STATUSES = ("succeeded", "failed", "cancelled")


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


def state_version(db: sqlite3.Connection) -> int:
    return int(db.execute("PRAGMA user_version").fetchone()[0])


def reusable_rows(db: sqlite3.Connection, task_key: str) -> Iterator[sqlite3.Row]:
    """Read the results that a run may take from other runs, newest first."""
    yield from db.execute(
        "SELECT results.*, identity_json FROM results JOIN locations USING (location_id) "
        "WHERE task_key=? AND reusable=1 AND invalid_at IS NULL ORDER BY result_id DESC",
        (task_key,),
    )


def cached_outputs(db: sqlite3.Connection, task_key: str) -> str | None:
    if state_version(db) == 1:
        row = db.execute("SELECT outputs_json FROM cache WHERE task_key=?", (task_key,)).fetchone()
    else:
        row = next(reusable_rows(db, task_key), None)
    return str(row["outputs_json"]) if row else None


def _task_rows(
    db: sqlite3.Connection, run_id: str, step: str | None = None
) -> list[dict[str, Any]]:
    """Read the steps of a run, or one. A result with an invalid mark reads as no result."""
    if state_version(db) == 1:
        query = """
            SELECT run_id, name, task_key, status, attempt_id, outputs_json,
                   NULL AS result_id, NULL AS location_id, NULL AS identity_json
            FROM tasks WHERE run_id=:run AND (:step IS NULL OR name=:step) ORDER BY name
        """
    else:
        query = """
            SELECT tasks.run_id, name, tasks.task_key, status, tasks.attempt_id, outputs_json,
                   results.result_id, location_id, identity_json
            FROM tasks
            LEFT JOIN results ON results.result_id = tasks.result_id AND invalid_at IS NULL
            LEFT JOIN locations USING (location_id)
            WHERE tasks.run_id=:run AND (:step IS NULL OR name=:step) ORDER BY name
        """
    return [dict(row) for row in db.execute(query, {"run": run_id, "step": step})]


@dataclass(frozen=True)
class SavedResult:
    """A result without an invalid mark. ``identity`` is empty if its store is not known."""

    result_id: int
    origin_id: int | None
    step: str | None
    migrated: bool
    identity: str | None
    outputs: dict[str, Any]


def _saved_result(row: sqlite3.Row) -> SavedResult:
    return SavedResult(
        result_id=row["result_id"],
        origin_id=row["origin_id"],
        step=row["step"],
        migrated=bool(row["migrated"]),
        identity=row["identity_json"],
        outputs=json.loads(row["outputs_json"]),
    )


def _version_1_result(outputs: str) -> SavedResult:
    return SavedResult(
        result_id=0,
        origin_id=None,
        step=None,
        migrated=True,
        identity=None,
        outputs=json.loads(outputs),
    )


@dataclass(frozen=True)
class SavedAttempt:
    attempt_id: str
    step: str
    in_process: bool
    identity: str | None
    has_result: bool
    # Why Forge cannot tell how the attempt ended, if it cannot.
    problem: str | None


@dataclass(frozen=True)
class OpenAttempt:
    """An attempt in its own processes that no Forge process has ended yet."""

    attempt_id: str
    run_id: str
    step: str
    identity: str | None
    # The process group, if Forge saved one. Without it no step code ran.
    group: int | None
    error: str | None
    task_key: str
    # The operation of the step as the plan of the run describes it.
    operation: dict[str, Any]
    request_json: str
    # Whether other runs may take the result.
    reusable: bool
    # The unavailable results of the run that the result replaces, each with its problem.
    replaced: dict[int, str]
    cancel_reason: Literal["user", "run-failed"] | None
    # No process is alive, but Forge cannot tell whether the outputs are whole.
    ended: bool


@dataclass(frozen=True)
class FailedAttempt:
    """The failure of a step in a run that a stopped Forge process did not end."""

    attempt_id: str
    run_id: str
    identity: str | None
    error: str


@dataclass(frozen=True)
class OwnWork:
    """What a run already did for a step. ``started`` stays true after its results turn invalid."""

    results: list[SavedResult]
    attempts: list[SavedAttempt]
    started: bool


@dataclass(frozen=True)
class SavedInput:
    """Where an input comes from. An external input has no result and no location of its own."""

    artifact: dict[str, Any]
    location_id: int | None
    result_id: int | None


class PlanChanged(ValueError):
    """The plan of a run differs from the plan that it started with."""


def _add_event(
    db: sqlite3.Connection,
    run_id: str,
    step: str | None,
    event: str,
    detail: str = "",
    attempt_id: str | None = None,
) -> None:
    db.execute(
        "INSERT INTO events (run_id,step,event,detail,created_at,attempt_id) VALUES (?,?,?,?,?,?)",
        (run_id, step, event, detail, now(), attempt_id),
    )


def _end_attempts(db: sqlite3.Connection, run_id: str, status: str) -> None:
    """End what a stopped Forge process left running. Its steps ended with that process."""
    db.execute(
        "UPDATE attempts SET status=:status, updated_at=:now, ended_at=:now, "
        "error=COALESCE(error, 'The Forge process stopped before the step finished') "
        "WHERE run_id=:run AND status='running'",
        {"status": status, "now": now(), "run": run_id},
    )
    db.execute(
        "UPDATE tasks SET status=? WHERE run_id=? AND status='running'",
        (status, run_id),
    )


def _replace_results(
    db: sqlite3.Connection, run_id: str, step: str, replaced: Mapping[int, str]
) -> None:
    """Mark results whose store is not available, to make room for the one that is accepted.

    ``replaced`` has the problem of each result. The rows of other runs stay valid.
    """
    for result_id, problem in replaced.items():
        db.execute(
            "UPDATE results SET invalid_at=?, invalid_reason='missing' WHERE result_id=?",
            (now(), result_id),
        )
        _add_event(db, run_id, step, "invalidated", problem)


def _complete_task(db: sqlite3.Connection, run_id: str, step: str, result_id: int) -> None:
    """Point the step at its result. The attempt is empty if another step or run made it."""
    before = db.execute(
        "SELECT result_id FROM tasks WHERE run_id=? AND name=?", (run_id, step)
    ).fetchone()[0]
    if before != result_id:
        _detach_consumers(db, run_id, step)
    db.execute(
        """
        UPDATE tasks SET status='succeeded', result_id=:result,
            task_key=(SELECT task_key FROM results WHERE result_id=:result),
            attempt_id=(SELECT attempts.attempt_id FROM results JOIN attempts USING (attempt_id)
                        WHERE result_id=:result AND attempts.run_id=:run AND attempts.step=:step)
        WHERE run_id=:run AND name=:step
        """,
        {"result": result_id, "run": run_id, "step": step},
    )
    made_by = db.execute(
        "SELECT attempt_id FROM results WHERE result_id=?", (result_id,)
    ).fetchone()[0]
    _succeed_attempt(db, made_by)
    _settle_unknown(db, run_id, step)


def _detach_consumers(db: sqlite3.Connection, run_id: str, producer: str) -> None:
    """Take the results away from the steps that read a step whose result changed.

    A run is only complete with results for its current inputs. The rows stay valid, and the
    runner gives a step its result back if its input is still the same.
    """
    plan = json.loads(
        db.execute("SELECT plan_json FROM runs WHERE run_id=?", (run_id,)).fetchone()[0]
    )
    for name, step in plan["steps"].items():
        if any(str(value).startswith(f"step://{producer}/") for value in step["inputs"].values()):
            db.execute(
                "UPDATE tasks SET status='pending',result_id=NULL "
                "WHERE run_id=? AND name=? AND result_id IS NOT NULL",
                (run_id, name),
            )


def _settle_unknown(db: sqlite3.Connection, run_id: str, step: str) -> None:
    """Close the ended attempts of a step that Forge could not settle.

    The step has a newer attempt or a result, so a late receipt has no effect any more.
    """
    db.execute(
        "UPDATE attempts SET status='failed',updated_at=? WHERE run_id=? AND step=? "
        "AND status='unknown' AND ended_at IS NOT NULL",
        (now(), run_id, step),
    )


def _succeed_attempt(db: sqlite3.Connection, attempt_id: str | None) -> None:
    db.execute(
        "UPDATE attempts SET status='succeeded', updated_at=:now, error=NULL, outcome_class=NULL, "
        "ended_at=COALESCE(ended_at, :now) WHERE attempt_id=:attempt AND status!='succeeded'",
        {"now": now(), "attempt": attempt_id},
    )


class StateStore:
    def __init__(self, workspace: str | Path) -> None:
        self.workspace = Path(workspace).resolve()
        self.path = self.workspace / "control.sqlite"

    def _open(self, mode: str) -> sqlite3.Connection:
        if not self.path.is_file():
            raise ValueError("No local pipeline state exists in this workspace")
        uri = f"file:{quote(str(self.path))}?mode={mode}"
        # Without an isolation level, only the statements of this class start a transaction.
        db = sqlite3.connect(uri, uri=True, timeout=5, isolation_level=None)
        db.row_factory = sqlite3.Row
        return db

    @contextmanager
    def connection(
        self, *, write: bool = False, snapshot: bool = False
    ) -> Iterator[sqlite3.Connection]:
        """Read version 1 or 2, or change version 2 in one transaction."""
        with closing(self._open("rw" if write else "ro")) as db:
            if write:
                db.execute("PRAGMA foreign_keys=ON")
                # Take the write lock before the first read. A cancel request can then not
                # arrive between a read and the change that depends on it.
                db.execute("BEGIN IMMEDIATE")
            elif snapshot:
                db.execute("BEGIN")
            version = state_version(db)
            if version not in {1, STATE_VERSION}:
                raise ValueError("Unsupported pipeline state version")
            if write and version == 1:
                # A process that holds the workspace lock converts the state before it writes.
                raise ValueError(
                    "An older Forge is running in this workspace, and this version cannot cancel "
                    "its runs. Stop the older Forge with Ctrl-C or wait until it ends, then try "
                    "again"
                )
            with db:
                yield db

    def recover_journal(self) -> None:
        """Let SQLite roll back what a killed process left. The caller holds the workspace lock."""
        with closing(self._open("rw")) as db:
            db.execute("SELECT 1 FROM runs LIMIT 1").fetchone()

    def initialize(self) -> None:
        """Create the state or convert it from version 1. The caller holds the workspace lock."""
        self.workspace.mkdir(parents=True, exist_ok=True)
        prepare_state(self.path)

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
        """Save a new run. A run that exists keeps what its first start saved."""
        self.check_plan(run_id, plan_key)
        if self.has_run(run_id):
            return
        with self.connection(write=True) as db:
            created_at = now()
            db.execute(
                "INSERT INTO runs (run_id,plan_key,plan_json,status,updated_at,"
                "created_at,identity_version) VALUES (?,?,?,'pending',?,?,?)",
                (
                    run_id,
                    plan_key,
                    json.dumps(plan, sort_keys=True),
                    created_at,
                    created_at,
                    IDENTITY_VERSION,
                ),
            )
            db.execute(
                "INSERT INTO run_details (run_id,pipeline,source_json,details_json) "
                "VALUES (?,?,?,?)",
                (
                    run_id,
                    pipeline,
                    json.dumps(dict(source or {}), sort_keys=True),
                    json.dumps(dict(details or {}), sort_keys=True, allow_nan=False),
                ),
            )
            db.executemany(
                "INSERT INTO tasks (run_id,name,status) VALUES (?,?,'pending')",
                [(run_id, name) for name in steps],
            )

    def check_plan(self, run_id: str, plan_key: str) -> None:
        """Refuse another plan than the run started with. A new run accepts any plan."""
        with self.connection() as db:
            old = db.execute(
                "SELECT plan_key, identity_version, status, plan_json, details_json "
                "FROM runs LEFT JOIN run_details USING (run_id) WHERE run_id=?",
                (run_id,),
            ).fetchone()
        if old is None or old["plan_key"] == plan_key:
            return
        if old["identity_version"] < IDENTITY_VERSION:
            if has_callable_steps(json.loads(old["plan_json"])):
                raise ValueError(self._older_keys(run_id, old))
        raise PlanChanged("Run ID already belongs to a different semantic plan; use a new run ID")

    def _older_keys(self, run_id: str, run: sqlite3.Row) -> str:
        """Say why a run with version 1 keys cannot go on, and what the user can do instead."""
        made_by = forge_version(json.loads(run["details_json"] or "{}"))
        maker = f"Forge {made_by}" if made_by else "An older Forge"
        message = (
            f"{maker} made run {run_id} with older step keys, so this Forge cannot continue it. "
            "Use a new run ID. Each Python function or adapter step then runs once more, and "
            "registered operations keep their results"
        )
        copy = self.path.with_name("control.v1.sqlite")
        if run["status"] != "succeeded" and copy.exists():
            message += f". Or finish the run with that Forge on the copy of the old state in {copy}"
        return message

    def has_run(self, run_id: str) -> bool:
        with self.connection() as db:
            row = db.execute("SELECT 1 FROM runs WHERE run_id=?", (run_id,)).fetchone()
        return row is not None

    def status(self, run_id: str) -> dict[str, Any]:
        with self.connection(snapshot=True) as db:
            run = db.execute("SELECT * FROM runs WHERE run_id=?", (run_id,)).fetchone()
            if run is None:
                raise ValueError(f"Unknown pipeline run: {run_id}")
            rows = _task_rows(db, run_id)
        tasks = [
            {key: row[key] for key in ("run_id", "name", "task_key", "status", "attempt_id")}
            | {"outputs": json.loads(row["outputs_json"] or "{}"), "store": row["identity_json"]}
            for row in rows
        ]
        return {key: run[key] for key in ("run_id", "plan_key", "status", "cancel_requested")} | {
            "tasks": tasks
        }

    def task(self, run_id: str, name: str) -> dict[str, Any]:
        with self.connection(snapshot=True) as db:
            rows = _task_rows(db, run_id, name)
        if not rows:
            raise ValueError(f"Unknown pipeline task: {name}")
        return rows[0]

    def begin_run(self, run_id: str) -> None:
        """Start or continue a run. A request that arrived after its last end has no effect."""
        with self.connection(write=True) as db:
            db.execute(
                "UPDATE tasks SET status='pending' WHERE run_id=? "
                "AND status IN ('failed','cancelled')",
                (run_id,),
            )
            _end_attempts(db, run_id, "failed")
            db.execute(
                "UPDATE runs SET status='running', updated_at=?, cancel_requested="
                f"CASE WHEN status IN {FINAL_STATUSES} THEN 0 ELSE cancel_requested END "
                "WHERE run_id=?",
                (now(), run_id),
            )

    def mark_cancelling(self, run_id: str) -> None:
        with self.connection(write=True) as db:
            db.execute(
                "UPDATE runs SET status='cancelling', updated_at=? "
                "WHERE run_id=? AND status='running'",
                (now(), run_id),
            )

    def finish_run(
        self,
        run_id: str,
        *,
        cancelled: bool = False,
        error: str | None = None,
        unchecked: Collection[int] = (),
    ) -> str:
        """Set and return the final status. ``unchecked`` names results that Forge could not check.

        An invalid result means that its step is not complete, even if the run already used it. The
        run keeps its status while a process of a step can still be alive.
        """
        with self.connection(write=True) as db:
            results = db.execute(
                "SELECT results.result_id FROM tasks LEFT JOIN results "
                "ON results.result_id = tasks.result_id AND invalid_at IS NULL "
                "WHERE tasks.run_id=?",
                (run_id,),
            ).fetchall()
            complete = all(row[0] is not None and row[0] not in unchecked for row in results)
            current, requested = db.execute(
                "SELECT status, cancel_requested FROM runs WHERE run_id=?", (run_id,)
            ).fetchone()
            live = db.execute(
                "SELECT 1 FROM attempts WHERE run_id=? AND status='unknown' AND ended_at IS NULL",
                (run_id,),
            ).fetchone()
            if live is not None:
                return str(current)
            if complete and error is None:
                status = "succeeded"
                db.execute("UPDATE tasks SET status='succeeded' WHERE run_id=?", (run_id,))
            elif not complete and (cancelled or requested):
                status = "cancelled"
            else:
                status = "failed"
            _end_attempts(db, run_id, "cancelled" if status == "cancelled" else "failed")
            db.execute(
                "UPDATE runs SET status=?, updated_at=? WHERE run_id=?", (status, now(), run_id)
            )
            _add_event(db, run_id, None, status, error or "")
            return status

    def event(
        self,
        run_id: str,
        step: str | None,
        event: str,
        detail: str = "",
        *,
        attempt_id: str | None = None,
    ) -> None:
        with self.connection(write=True) as db:
            _add_event(db, run_id, step, event, detail, attempt_id)

    def logs(self, run_id: str, limit: int = 100) -> list[dict[str, Any]]:
        self.status(run_id)
        if not 1 <= limit <= 10000:
            raise ValueError("Log limit must be between 1 and 10000")
        with self.connection() as db:
            rows = list(
                db.execute(
                    "SELECT sequence, run_id, step, event, detail, created_at FROM events "
                    "WHERE run_id=? ORDER BY sequence DESC LIMIT ?",
                    (run_id, limit),
                )
            )
        return [dict(row) for row in reversed(rows)]

    def cancel(self, run_id: str) -> None:
        """Request a cancel. The process that holds the workspace lock acts on it."""
        self.status(run_id)
        with self.connection(write=True) as db:
            requested = db.execute(
                "UPDATE runs SET cancel_requested=1, updated_at=? WHERE run_id=? "
                f"AND cancel_requested=0 AND status NOT IN {FINAL_STATUSES}",
                (now(), run_id),
            )
            if requested.rowcount:
                _add_event(db, run_id, None, "cancel-requested")

    def cancelled(self, run_id: str) -> bool:
        with self.connection() as db:
            return bool(
                db.execute(
                    "SELECT cancel_requested FROM runs WHERE run_id=?", (run_id,)
                ).fetchone()[0]
            )

    def pending_cancels(self) -> list[str]:
        """List the unfinished runs with a cancel request."""
        with self.connection() as db:
            rows = db.execute(
                "SELECT run_id FROM runs WHERE cancel_requested=1 "
                f"AND status NOT IN {FINAL_STATUSES} ORDER BY rowid"
            )
            return [row[0] for row in rows]

    def cached(self, task_key: str) -> dict[str, Any] | None:
        with self.connection() as db:
            outputs = cached_outputs(db, task_key)
            return json.loads(outputs) if outputs is not None else None

    def reusable_results(self, task_key: str) -> list[SavedResult]:
        with self.connection(snapshot=True) as db:
            if state_version(db) == 1:
                # Planning reads a workspace before the next run converts it.
                outputs = cached_outputs(db, task_key)
                return [] if outputs is None else [_version_1_result(outputs)]
            return [_saved_result(row) for row in reusable_rows(db, task_key)]

    def held_results(self, run_id: str) -> list[SavedResult]:
        """Read each valid result that a step of the run points at."""
        with self.connection() as db:
            rows = db.execute(
                "SELECT results.*, identity_json FROM results JOIN locations USING (location_id) "
                "WHERE invalid_at IS NULL "
                "AND result_id IN (SELECT result_id FROM tasks WHERE run_id=?) ORDER BY result_id",
                (run_id,),
            )
            return [_saved_result(row) for row in rows]

    def own_work(self, run_id: str, step: str, task_key: str) -> OwnWork:
        """Read the valid results of a run that may complete a step, and its current attempts.

        The result that the step points at comes first. A migrated row that came from another run
        completes only its own step. The attempts are those of each step of the run with this
        result key. A step has also started if its last attempt had another key, because an input
        changed since, and left no result.
        """
        with self.connection(snapshot=True) as db:
            results = db.execute(
                """
                SELECT results.*, identity_json,
                       result_id IS (SELECT result_id FROM tasks WHERE run_id=:run AND name=:step)
                           AS held
                FROM results JOIN locations USING (location_id)
                WHERE task_key=:key AND (held OR (
                    run_id=:run AND (migrated=0 OR origin_id IS NULL OR step=:step)))
                ORDER BY held DESC, result_id DESC
                """,
                {"run": run_id, "step": step, "key": task_key},
            ).fetchall()
            attempts = db.execute(
                "SELECT attempt_id, step, adapter, identity_json, status, error, EXISTS (SELECT 1 FROM results "
                "WHERE results.attempt_id = attempts.attempt_id) AS has_result "
                "FROM attempts JOIN locations USING (location_id) WHERE attempts.task_key=? "
                "AND attempt_id IN (SELECT attempt_id FROM tasks WHERE run_id=?) "
                "ORDER BY attempts.rowid DESC",
                (task_key, run_id),
            ).fetchall()
            unfinished = db.execute(
                "SELECT 1 FROM tasks JOIN attempts USING (attempt_id) "
                "WHERE tasks.run_id=? AND name=? AND attempts.status!='succeeded'",
                (run_id, step),
            ).fetchone()
        return OwnWork(
            results=[_saved_result(row) for row in results if row["invalid_at"] is None],
            attempts=[
                SavedAttempt(
                    row["attempt_id"],
                    row["step"],
                    row["adapter"] == IN_PROCESS,
                    row["identity_json"],
                    bool(row["has_result"]),
                    row["error"] if row["status"] == "unknown" else None,
                )
                for row in attempts
            ],
            started=bool(results or attempts or unfinished),
        )

    def automatic_attempts(self, run_id: str, step: str) -> int:
        with self.connection() as db:
            row = db.execute(
                "SELECT COUNT(*) FROM attempts WHERE run_id=? AND step=? AND cause='automatic'",
                (run_id, step),
            ).fetchone()
        return int(row[0])

    def start_attempt(
        self,
        run_id: str,
        step: str,
        task_key: str,
        attempt_id: str,
        *,
        inputs: Mapping[str, SavedInput],
        store_identity: str,
        adapter: str = IN_PROCESS,
        request: Mapping[str, JsonValue] | None = None,
        cause: AttemptCause | None = None,
    ) -> None:
        """Save a new attempt. Without a cause it is the first one, or a resume."""
        with self.connection(write=True) as db:
            _settle_unknown(db, run_id, step)
            db.execute(
                "INSERT OR IGNORE INTO locations (kind,identity_json) VALUES ('local',?)",
                (store_identity,),
            )
            location_id = db.execute(
                "SELECT location_id FROM locations WHERE kind='local' AND identity_json=?",
                (store_identity,),
            ).fetchone()[0]
            saved_inputs = {
                name: {
                    "artifact": item.artifact,
                    "location_id": item.location_id or location_id,
                    "result_id": item.result_id,
                }
                for name, item in inputs.items()
            }
            started_at = now()
            db.execute(
                "INSERT INTO attempts (attempt_id,run_id,step,task_key,status,created_at,"
                "updated_at,cause,inputs_json,adapter,location_id,request_json) "
                "VALUES (:attempt,:run,:step,:key,'running',:now,:now,"
                "COALESCE(:cause, CASE WHEN EXISTS "
                "(SELECT 1 FROM attempts WHERE run_id=:run AND step=:step) "
                "THEN 'resume' ELSE 'first' END),:inputs,:adapter,:location,:request)",
                {
                    "attempt": attempt_id,
                    "run": run_id,
                    "step": step,
                    "key": task_key,
                    "now": started_at,
                    "cause": cause,
                    "inputs": json.dumps(saved_inputs, sort_keys=True),
                    "location": location_id,
                    "adapter": adapter,
                    "request": None if request is None else json.dumps(request, sort_keys=True),
                },
            )
            db.execute(
                "UPDATE tasks SET task_key=?,status='running',attempt_id=?,result_id=NULL "
                "WHERE run_id=? AND name=?",
                (task_key, attempt_id, run_id, step),
            )
            _add_event(db, run_id, step, "started", attempt_id, attempt_id)

    def accept_attempt(
        self,
        run_id: str,
        step: str,
        attempt_id: str,
        outputs: Mapping[str, Any],
        *,
        reusable: bool,
        event: tuple[str, str],
        replaced: Mapping[int, str],
        receipt: Mapping[str, JsonValue] | None = None,
    ) -> dict[str, Any]:
        """Accept what an attempt made, or return the result that the run already has.

        Migrated rows do not count here. The runner checks them before it starts an attempt.
        """
        with self.connection(write=True) as db:
            attempt = db.execute(
                "SELECT * FROM attempts WHERE attempt_id=?", (attempt_id,)
            ).fetchone()
            _replace_results(db, run_id, step, replaced)
            existing = db.execute(
                "SELECT result_id FROM results WHERE run_id=? AND task_key=? "
                "AND invalid_at IS NULL AND migrated=0",
                (run_id, attempt["task_key"]),
            ).fetchone()
            if existing is not None:
                result_id = existing[0]
            else:
                result_id = db.execute(
                    "INSERT INTO results (run_id,step,task_key,attempt_id,location_id,"
                    "outputs_json,reusable,accepted_at,receipt_json) "
                    "VALUES (?,?,?,?,?,?,?,?,?)",
                    (
                        run_id,
                        attempt["step"],
                        attempt["task_key"],
                        attempt_id,
                        attempt["location_id"],
                        json.dumps(outputs, sort_keys=True),
                        reusable,
                        now(),
                        None if receipt is None else json.dumps(receipt, sort_keys=True),
                    ),
                ).lastrowid
            _succeed_attempt(db, attempt_id)
            _complete_task(db, run_id, step, result_id)
            _add_event(db, run_id, step, *event, attempt_id)
            row = db.execute(
                "SELECT outputs_json FROM results WHERE result_id=?", (result_id,)
            ).fetchone()
            return dict(json.loads(row[0]))

    def accept_held(self, run_id: str, step: str, result_id: int, detail: str) -> None:
        """Complete a step with a result that this run already has."""
        with self.connection(write=True) as db:
            _complete_task(db, run_id, step, result_id)
            _add_event(db, run_id, step, "reused", detail)

    def accept_reused(
        self,
        run_id: str,
        step: str,
        origin_id: int,
        detail: str,
        *,
        replaced: Mapping[int, str],
    ) -> None:
        """Complete a step with an executed result of another run."""
        with self.connection(write=True) as db:
            _replace_results(db, run_id, step, replaced)
            result = db.execute(
                "INSERT INTO results (run_id,step,task_key,origin_id,location_id,outputs_json,"
                "accepted_at) SELECT ?,?,task_key,result_id,location_id,outputs_json,? "
                "FROM results WHERE result_id=?",
                (run_id, step, now(), origin_id),
            )
            assert result.lastrowid is not None
            _complete_task(db, run_id, step, result.lastrowid)
            _add_event(db, run_id, step, "reused", detail)

    def mark_invalid(
        self,
        result_id: int,
        reason: str,
        *,
        run_id: str,
        step: str | None,
        detail: str,
    ) -> None:
        """Mark a result, the executed result it came from, and all that reuse that one."""
        with self.connection(write=True) as db:
            db.execute(
                """
                WITH executed AS (
                    SELECT COALESCE(origin_id, result_id) AS id FROM results WHERE result_id=:result
                )
                UPDATE results SET invalid_at=:now, invalid_reason=:reason
                WHERE invalid_at IS NULL AND (
                    result_id IN (SELECT id FROM executed)
                    OR origin_id IN (SELECT id FROM executed))
                """,
                {"result": result_id, "now": now(), "reason": reason},
            )
            _add_event(db, run_id, step, "invalidated", detail)

    def save_process(self, attempt_id: str, entries: Sequence[Mapping[str, JsonValue]]) -> None:
        """Save what a later Forge process needs to find the attempt. It never changes."""
        with self.connection(write=True) as db:
            db.execute(
                "UPDATE attempts SET provider_ids_json=? "
                "WHERE attempt_id=? AND provider_ids_json IS NULL",
                (json.dumps(entries, sort_keys=True), attempt_id),
            )

    def save_cancel_reason(self, attempt_id: str, reason: str) -> None:
        with self.connection(write=True) as db:
            db.execute(
                "UPDATE attempts SET cancel_reason=? WHERE attempt_id=?", (reason, attempt_id)
            )

    def open_attempts(self, adapter: str) -> list[OpenAttempt]:
        """List the attempts of an adapter that have no known end, in every run."""
        with self.connection() as db:
            rows = db.execute(
                "SELECT attempts.*, identity_json, plan_json FROM attempts "
                "JOIN locations USING (location_id) JOIN runs USING (run_id) WHERE adapter=? "
                "AND attempts.status IN ('running','unknown') ORDER BY attempts.rowid",
                (adapter,),
            ).fetchall()
        attempts = []
        for row in rows:
            entries = json.loads(row["provider_ids_json"] or "[]")
            request = json.loads(row["request_json"])
            group = next((item["id"] for item in entries if item["kind"] == "process-group"), None)
            attempts.append(
                OpenAttempt(
                    row["attempt_id"],
                    row["run_id"],
                    row["step"],
                    row["identity_json"],
                    group,
                    row["error"],
                    row["task_key"],
                    json.loads(row["plan_json"])["steps"][row["step"]]["operation"],
                    row["request_json"],
                    request["reusable"],
                    {int(name): problem for name, problem in request["replaced"].items()},
                    row["cancel_reason"],
                    row["ended_at"] is not None,
                )
            )
        return attempts

    def failed_attempts(self, adapter: str) -> list[FailedAttempt]:
        """List the steps that failed for their own reason in runs that are still open."""
        with self.connection() as db:
            rows = db.execute(
                "SELECT attempts.*, identity_json FROM tasks JOIN attempts USING (attempt_id) "
                "JOIN locations USING (location_id) JOIN runs ON runs.run_id = tasks.run_id "
                "WHERE adapter=? AND runs.status IN ('running','cancelling') AND ("
                "(tasks.status='failed' AND outcome_class!='infrastructure-failure') OR "
                "(tasks.status='cancelled' AND cancel_reason='run-failed')) "
                "ORDER BY tasks.status='cancelled', attempts.rowid",
                (adapter,),
            ).fetchall()
        return [
            FailedAttempt(row["attempt_id"], row["run_id"], row["identity_json"], row["error"])
            for row in rows
        ]

    def mark_unknown(
        self, run_id: str, step: str, attempt_id: str, problem: str, *, ended: bool = False
    ) -> None:
        """Keep an attempt open, because Forge cannot tell how it ended.

        ``ended`` says that no process of the attempt is alive.
        """
        with self.connection(write=True) as db:
            changed = db.execute(
                "UPDATE attempts SET status='unknown',error=:problem,updated_at=:now,"
                "ended_at=CASE WHEN :ended THEN COALESCE(ended_at, :now) END "
                "WHERE attempt_id=:attempt AND (status!='unknown' OR error IS NOT :problem)",
                {"problem": problem, "now": now(), "attempt": attempt_id, "ended": ended},
            )
            if changed.rowcount:
                _add_event(db, run_id, step, "unknown", problem, attempt_id)

    def fail_attempt(
        self,
        run_id: str,
        step: str,
        attempt_id: str,
        error: str,
        *,
        cancelled: bool = False,
        outcome_class: str | None = None,
        outcome: Mapping[str, JsonValue] | None = None,
    ) -> None:
        """End an attempt without a result. It changes nothing if its result was accepted."""
        status = "cancelled" if cancelled else "failed"
        with self.connection(write=True) as db:
            ended_at = now()
            ended = db.execute(
                "UPDATE attempts SET status=?,error=?,updated_at=?,ended_at=?,"
                "outcome_class=?,outcome_json=? "
                "WHERE attempt_id=? AND status IN ('running','unknown')",
                (
                    status,
                    error,
                    ended_at,
                    ended_at,
                    outcome_class,
                    None if outcome is None else json.dumps(outcome, sort_keys=True),
                    attempt_id,
                ),
            )
            if ended.rowcount and not cancelled:
                # The run can end for another reason, and its last event then has another text.
                _add_event(db, run_id, step, "failed", error, attempt_id)
            db.execute(
                "UPDATE tasks SET status=? WHERE run_id=? AND name=? AND attempt_id=? "
                "AND result_id IS NULL",
                (status, run_id, step, attempt_id),
            )
