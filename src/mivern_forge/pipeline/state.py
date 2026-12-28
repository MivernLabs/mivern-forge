from __future__ import annotations

import fcntl
import json
import os
import sqlite3
import stat
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from contextlib import closing, contextmanager, suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal, TextIO, TypeVar
from urllib.parse import quote

from pydantic import JsonValue

from mivern_forge.pipeline.artifacts import Producer
from mivern_forge.pipeline.parts import (
    PartList,
    is_part,
    linked_inputs,
    owning_step,
    part_position,
    part_reference,
)
from mivern_forge.pipeline.state_schema import (
    PARTS_SCHEMA,
    PUBLISH_SCHEMA,
    STATE_VERSION,
    forge_version,
    has_callable_steps,
    prepare_state,
)
from mivern_forge.suggestions import UnknownRun
from mivern_forge.workspace_paths import CONTROL_DB

# The identity scheme that makes the plan key and the result keys of a new run.
IDENTITY_VERSION = 2
_T = TypeVar("_T")

# The adapter of an attempt that ran in the Forge process itself.
IN_PROCESS = "in-process"
# Why an attempt that is not the first one or a resume exists.
AttemptCause = Literal["automatic", "approved"]
CancelReason = Literal["user", "deadline", "run-failed"]
# How often one run starts a replay-safe step again by itself after an infrastructure failure. The
# rules of a compute provider can have another number.
MAX_INFRASTRUCTURE_RETRIES = 2

FINAL_STATUSES = ("succeeded", "failed", "cancelled")

PublishStatus = Literal["confirmed", "staged", "promoting", "published", "stopped"]

# An attempt that can still have a process on this machine or a job at a provider.
_LIVE = """
    ended_at IS NULL AND (status IN ('unknown', 'unresolved') OR (status = 'running'
    AND location_id IN (SELECT location_id FROM locations WHERE kind != 'local')))
"""

# The rows of ``tasks`` that are steps of the user, and not parts of a step.
_NO_PART = "instr(name, ':') = 0"

# A failed part whose failure is not its own, and that has not used up its automatic retries.
_CAN_START_AGAIN = """
    outcome_class IS 'input-corrupt' OR (outcome_class IS 'infrastructure-failure' AND (
        SELECT COUNT(*) FROM attempts AS made WHERE made.run_id = tasks.run_id
        AND made.step = tasks.name AND made.cause = 'automatic') < :retries)
"""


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
        "SELECT results.*, kind, identity_json FROM results JOIN locations USING (location_id) "
        "WHERE task_key=? AND reusable=1 AND invalid_at IS NULL ORDER BY result_id DESC",
        (task_key,),
    )


def _same_work(entry: Mapping[str, Any]) -> dict[str, Any]:
    return {name: entry.get(name) for name in ("operation", "params", "compute")}


def cached_outputs(db: sqlite3.Connection, task_key: str) -> str | None:
    if state_version(db) == 1:
        row = db.execute("SELECT outputs_json FROM cache WHERE task_key=?", (task_key,)).fetchone()
    else:
        row = next(reusable_rows(db, task_key), None)
    return str(row["outputs_json"]) if row else None


def _has_table(db: sqlite3.Connection, name: str) -> bool:
    query = "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?"
    return db.execute(query, (name,)).fetchone() is not None


def part_lists(db: sqlite3.Connection, run_id: str) -> dict[str, PartList]:
    """Read the saved list of each step of a run that has one."""
    if not _has_table(db, "part_lists"):
        return {}
    rows = db.execute(
        "SELECT step, values_json, first_json FROM part_lists WHERE run_id=? ORDER BY step",
        (run_id,),
    )
    return {row["step"]: PartList.load(row["values_json"], row["first_json"]) for row in rows}


def publish_rows(db: sqlite3.Connection) -> list[sqlite3.Row]:
    """Read every publish, oldest first. A workspace that never published has none."""
    if not _has_table(db, "publishes"):
        return []
    return db.execute("SELECT * FROM publishes ORDER BY rowid").fetchall()


def publish_overrides(
    db: sqlite3.Connection, *, endpoint: str, repo_type: str, repo_id: str, visibility: str
) -> dict[str, str]:
    """Return the reason of each finding that is overridden for one repository and visibility."""
    if not _has_table(db, "publishes"):
        return {}
    rows = db.execute(
        "SELECT finding_id, reason FROM publish_overrides "
        "WHERE endpoint=? AND repo_type=? AND repo_id=? AND visibility=?",
        (endpoint, repo_type, repo_id, visibility),
    )
    return {row["finding_id"]: row["reason"] for row in rows}


@dataclass(frozen=True)
class Location:
    """Where files are. ``identity`` is JSON, and empty for a store that version 1 did not name."""

    kind: str
    identity: str | None

    @property
    def remote(self) -> bool:
        return self.kind != "local"

    @property
    def fields(self) -> dict[str, JsonValue]:
        return dict(json.loads(self.identity or "{}"))

    def __str__(self) -> str:
        details = (f"{name} {value}" for name, value in self.fields.items() if value)
        return f"{self.kind} ({', '.join(details)})"


def _task_rows(
    db: sqlite3.Connection, run_id: str, step: str | None = None
) -> list[dict[str, Any]]:
    """Read the steps of a run, or one. A result with an invalid mark reads as no result."""
    if state_version(db) == 1:
        query = """
            SELECT run_id, name, task_key, status, attempt_id, outputs_json,
                   NULL AS result_id, NULL AS location_id, 'local' AS kind,
                   NULL AS identity_json
            FROM tasks WHERE run_id=:run
        """
    else:
        query = """
            SELECT tasks.run_id, name, tasks.task_key, status, tasks.attempt_id, outputs_json,
                   results.result_id, location_id, kind, identity_json
            FROM tasks
            LEFT JOIN results ON results.result_id = tasks.result_id AND invalid_at IS NULL
            LEFT JOIN locations USING (location_id) WHERE tasks.run_id=:run
        """
    # The primary key finds one step. A run can have thousands of them.
    query += " ORDER BY name" if step is None else " AND name=:step"
    return [dict(row) for row in db.execute(query, {"run": run_id, "step": step})]


@dataclass(frozen=True)
class SavedResult:
    """A result without an invalid mark."""

    result_id: int
    origin_id: int | None
    step: str | None
    migrated: bool
    location: Location
    outputs: dict[str, Any]


def _saved_result(row: sqlite3.Row) -> SavedResult:
    return SavedResult(
        result_id=row["result_id"],
        origin_id=row["origin_id"],
        step=row["step"],
        migrated=bool(row["migrated"]),
        location=Location(row["kind"], row["identity_json"]),
        outputs=json.loads(row["outputs_json"]),
    )


def _version_1_result(outputs: str) -> SavedResult:
    return SavedResult(
        result_id=0,
        origin_id=None,
        step=None,
        migrated=True,
        location=Location("local", None),
        outputs=json.loads(outputs),
    )


@dataclass(frozen=True)
class MadeResult:
    """An executed result with what made it. ``entry`` is the step in the plan of its run."""

    result: SavedResult
    run_id: str
    step: str
    attempt_id: str
    task_key: str
    accepted_at: str | None
    entry: dict[str, Any]
    # Files that the step loaded and that its key does not cover.
    untraced_files: tuple[str, ...]
    valid: bool

    @property
    def producer(self) -> Producer:
        operation = self.entry["operation"]
        return Producer(
            operation=operation["operation"],
            code_sha256=operation["code_sha256"],
            environment_sha256=operation["environment_sha256"],
            task_key=self.task_key,
        )


@dataclass(frozen=True)
class SavedAttempt:
    attempt_id: str
    step: str
    in_process: bool
    location: Location
    has_result: bool
    # Why Forge cannot tell how the attempt ended, if it cannot.
    problem: str | None


@dataclass(frozen=True)
class OpenAttempt:
    """An attempt in its own processes or at a provider that no Forge process has ended yet."""

    attempt_id: str
    run_id: str
    step: str
    location: Location
    # The process group, if Forge saved one. Without it no step code ran on this machine.
    group: int | None
    error: str | None
    task_key: str
    # The operation of the step as the plan of the run describes it.
    operation: dict[str, Any]
    # What each input refers to in that plan, such as step://<step>/<output>.
    references: dict[str, object]
    request_json: str
    # Whether other runs may take the result.
    reusable: bool
    # The unavailable results of the run that the result replaces, each with its problem.
    replaced: dict[int, str]
    cancel_reason: CancelReason | None
    # When Forge saw that no process is alive, if it cannot tell whether the outputs are whole.
    ended_at: datetime | None
    created_at: datetime
    # For a remote attempt.
    adapter: str
    start_by: datetime | None
    deadline: datetime | None
    provider_ids: dict[str, str]
    settle_seconds: float | None
    inputs: dict[str, SavedInput]

    @property
    def ended(self) -> bool:
        return self.ended_at is not None


@dataclass(frozen=True)
class FailedAttempt:
    """The failure of a step in a run that a stopped Forge process did not end."""

    attempt_id: str
    run_id: str
    step: str | None
    location: Location | None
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


def _older_run(run_id: str | None) -> str:
    made_by = "An older Forge" if run_id is None else f"An older Forge made run {run_id}, and it"
    return f"{made_by} saved its results with other step keys, so they cannot be carried"


_OPEN_ATTEMPTS = (
    "SELECT attempts.*, kind, identity_json FROM attempts JOIN locations USING (location_id) "
)


def _open_attempts(db: sqlite3.Connection, rows: Sequence[sqlite3.Row]) -> list[OpenAttempt]:
    """Read attempts with the entry that each step has in the plan of its run."""
    plans = {
        run_id: json.loads(
            db.execute("SELECT plan_json FROM runs WHERE run_id=?", (run_id,)).fetchone()[0]
        )
        for run_id in {row["run_id"] for row in rows}
    }
    return [_open_attempt(row, plans[row["run_id"]]["steps"]) for row in rows]


def _open_attempt(row: sqlite3.Row, steps: Mapping[str, Any]) -> OpenAttempt:
    name = owning_step(row["step"])
    step = steps[name]
    references = dict(step["inputs"])
    if is_part(row["step"]):
        position = part_position(row["step"])
        for parameter, value in linked_inputs(steps, name).items():
            references[parameter] = part_reference(value, position)
    entries = json.loads(row["provider_ids_json"] or "[]")
    request = json.loads(row["request_json"])
    ended_at, start_by, deadline = row["ended_at"], row["start_by"], row["deadline"]
    return OpenAttempt(
        attempt_id=row["attempt_id"],
        run_id=row["run_id"],
        step=row["step"],
        location=Location(row["kind"], row["identity_json"]),
        group=next((item["id"] for item in entries if item["kind"] == "process-group"), None),
        error=row["error"],
        task_key=row["task_key"],
        operation=step["operation"],
        references=references,
        request_json=row["request_json"],
        reusable=request["reusable"],
        replaced={int(name): problem for name, problem in request["replaced"].items()},
        cancel_reason=row["cancel_reason"],
        ended_at=None if ended_at is None else datetime.fromisoformat(ended_at),
        created_at=datetime.fromisoformat(row["created_at"]),
        adapter=row["adapter"],
        start_by=None if start_by is None else datetime.fromisoformat(start_by),
        deadline=None if deadline is None else datetime.fromisoformat(deadline),
        provider_ids={item["kind"]: str(item["id"]) for item in entries},
        settle_seconds=request.get("settle_seconds"),
        inputs={
            name: SavedInput(item["artifact"], item["location_id"], item["result_id"])
            for name, item in json.loads(row["inputs_json"]).items()
        },
    )


@dataclass(frozen=True)
class RunEvent:
    """An event and the facts its transaction saved."""

    run_id: str
    step: str | None
    event: str
    detail: str
    time: str
    pipeline: str = ""
    steps: tuple[str, ...] = ()
    adapter: str = ""
    started_at: str = ""
    request: Mapping[str, JsonValue] | None = None
    provider_ids: Mapping[str, str] | None = None
    origin: str | None = None
    # For each value of a step with ``each``, the position of the part that runs it. For a
    # ``carried`` event of such a step, the position of each part that took a result.
    parts: tuple[int, ...] = ()


class _StateConnection(sqlite3.Connection):
    events: list[RunEvent] | None = None
    event_run: str | None = None


def _add_event(
    db: sqlite3.Connection,
    run_id: str,
    step: str | None,
    event: str,
    detail: str = "",
    attempt_id: str | None = None,
    parts: tuple[int, ...] = (),
) -> None:
    time = now()
    db.execute(
        "INSERT INTO events (run_id,step,event,detail,created_at,attempt_id) VALUES (?,?,?,?,?,?)",
        (run_id, step, event, detail, time, attempt_id),
    )
    if not isinstance(db, _StateConnection) or db.events is None or db.event_run != run_id:
        return
    if event == "run-started":
        pipeline = db.execute(
            "SELECT pipeline FROM run_details WHERE run_id=?", (run_id,)
        ).fetchone()
        steps = db.execute(
            f"SELECT name FROM tasks WHERE run_id=? AND {_NO_PART} ORDER BY name", (run_id,)
        )
        db.events.append(
            RunEvent(
                run_id,
                step,
                event,
                detail,
                time,
                pipeline[0] if pipeline else "",
                tuple(row[0] for row in steps),
            )
        )
        return
    if event == "parts":
        assert step is not None
        first = part_lists(db, run_id)[step].first
        db.events.append(RunEvent(run_id, step, event, detail, time, parts=first))
        return
    if event in {"reused", "carried"}:
        origin = db.execute(
            "SELECT COALESCE(origin.run_id, result.run_id) FROM tasks "
            "JOIN results AS result ON result.result_id=tasks.result_id "
            "LEFT JOIN results AS origin ON origin.result_id=result.origin_id "
            "WHERE tasks.run_id=? AND tasks.name=?",
            (run_id, step),
        ).fetchone()
        db.events.append(
            RunEvent(
                run_id,
                step,
                event,
                detail,
                time,
                origin=origin[0] if origin else None,
                parts=parts,
            )
        )
        return
    if attempt_id is not None and event in {
        "started",
        "sent",
        "following",
        "running",
        "queued",
        "succeeded",
        "failed",
        "cancelled",
        "unknown",
        "unresolved",
    }:
        row = db.execute(
            "SELECT adapter, created_at, request_json, provider_ids_json FROM attempts "
            "WHERE attempt_id=?",
            (attempt_id,),
        ).fetchone()
        if row is not None:
            ids = {
                item["kind"]: item["id"] for item in json.loads(row["provider_ids_json"] or "[]")
            }
            db.events.append(
                RunEvent(
                    run_id,
                    step,
                    event,
                    detail,
                    time,
                    adapter=row["adapter"],
                    started_at=row["created_at"],
                    request=json.loads(row["request_json"] or "{}"),
                    provider_ids=ids,
                )
            )
            return
    db.events.append(RunEvent(run_id, step, event, detail, time))


def _end_attempts(db: sqlite3.Connection, run_id: str, status: str) -> None:
    """End what a stopped Forge process left running. Its steps ended with that process.

    A job at a provider goes on without Forge.
    """
    db.execute(
        "UPDATE attempts SET status=:status, updated_at=:now, ended_at=:now, "
        "error=COALESCE(error, 'The Forge process stopped before the step finished') "
        f"WHERE run_id=:run AND status='running' AND NOT ({_LIVE})",
        {"status": status, "now": now(), "run": run_id},
    )
    db.execute(
        "UPDATE tasks SET status=:status WHERE run_id=:run AND status='running' "
        f"AND (attempt_id IS NULL OR attempt_id NOT IN (SELECT attempt_id FROM attempts "
        f"WHERE run_id=:run AND ({_LIVE})))",
        {"status": status, "run": run_id},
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


def _add_reused(db: sqlite3.Connection, run_id: str, step: str, origin_id: int) -> int:
    """Add a row for an executed result of another run. It keeps the key of that result."""
    result = db.execute(
        "INSERT INTO results (run_id,step,task_key,origin_id,location_id,outputs_json,"
        "accepted_at) SELECT ?,?,task_key,result_id,location_id,outputs_json,? "
        "FROM results WHERE result_id=?",
        (run_id, step, now(), origin_id),
    )
    assert result.lastrowid is not None
    return result.lastrowid


def _all_valid(db: sqlite3.Connection, result_ids: Sequence[int]) -> bool:
    (valid,) = db.execute(
        "SELECT COUNT(*) FROM json_each(?) AS wanted JOIN results ON result_id=wanted.value "
        "WHERE invalid_at IS NULL",
        (json.dumps(result_ids),),
    ).fetchone()
    return bool(valid == len(result_ids))


def _take_carried(db: sqlite3.Connection, run_id: str, step: str, origin_id: int) -> int:
    """Point a step at a carried result, and return its row in the run.

    The run can have that row from an earlier start, or from another step that carries the same
    result.
    """
    held = db.execute(
        "SELECT result_id, origin_id FROM results WHERE run_id=? AND invalid_at IS NULL "
        "AND task_key=(SELECT task_key FROM results WHERE result_id=?)",
        (run_id, origin_id),
    ).fetchone()
    if held is not None and held["origin_id"] != origin_id:
        raise ValueError(
            f"Step {step}: Run {run_id} already has another result with the key of the carried one"
        )
    result_id = _add_reused(db, run_id, step, origin_id) if held is None else int(held["result_id"])
    _complete_task(db, run_id, step, result_id)
    return result_id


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
    _settle_unknown(db, run_id, step, unresolved=True)


def _detach_consumers(db: sqlite3.Connection, run_id: str, producer: str) -> None:
    """Take the results away from the steps that read a step whose result changed.

    A run is only complete with results for its current inputs. The rows stay valid, and the
    runner gives a step its result back if its input is still the same. A step with ``each`` takes
    its readers along, because they read the results of its parts. Its parts lose their results only
    if they read the producer. A new list with the same values leaves them as they are.
    """
    if is_part(producer):
        step = owning_step(producer)
        # The readers have no result without the step. A long list would read the plan too often.
        if _detach(db, run_id, step):
            _detach_consumers(db, run_id, step)
        return
    plan = json.loads(
        db.execute("SELECT plan_json FROM runs WHERE run_id=?", (run_id,)).fetchone()[0]
    )

    def reads(references: Mapping[str, object]) -> bool:
        return any(str(value).startswith(f"step://{producer}/") for value in references.values())

    for name, entry in plan["steps"].items():
        each = entry.get("each", {})
        # A part of a linked step reads a part of the producer.
        if each and reads({**entry["inputs"], **linked_inputs(plan["steps"], name)}):
            db.execute(
                "UPDATE tasks SET status='pending',result_id=NULL "
                "WHERE run_id=? AND name>? AND name<? AND result_id IS NOT NULL",
                (run_id, f"{name}:", f"{name};"),  # The semicolon follows the colon in ASCII.
            )
        if reads({**entry["inputs"], **each}) and _detach(db, run_id, name) and each:
            _detach_consumers(db, run_id, name)


def _detach(db: sqlite3.Connection, run_id: str, step: str) -> bool:
    """Take the result of a step away. Return whether it had one."""
    changed = db.execute(
        "UPDATE tasks SET status='pending',result_id=NULL "
        "WHERE run_id=? AND name=? AND result_id IS NOT NULL",
        (run_id, step),
    )
    return changed.rowcount > 0


def _settle_unknown(
    db: sqlite3.Connection, run_id: str, step: str, *, unresolved: bool = False
) -> None:
    """Close the ended attempts of a step that Forge could not settle.

    The step has a newer attempt or a result, so a late receipt has no effect any more. A result or
    an approved attempt also closes an ``unresolved`` one, whose job nobody found.
    """
    db.execute(
        "UPDATE attempts SET status='failed',updated_at=:now,ended_at=COALESCE(ended_at, :now) "
        "WHERE run_id=:run AND step=:step AND ((status='unknown' AND ended_at IS NOT NULL) "
        "OR (status='unresolved' AND :unresolved))",
        {"now": now(), "run": run_id, "step": step, "unresolved": unresolved},
    )


def _failed_parts(
    db: sqlite3.Connection, run_id: str, *, retries: int | None = None, step: str | None = None
) -> dict[str, str]:
    """Return the error of each failed part in list order.

    With ``retries``, leave out a part that can start again by itself. Its input was corrupt, or it
    had fewer automatic retries after an infrastructure failure.
    """
    rows = db.execute(
        "SELECT name, COALESCE(attempts.error, '') FROM tasks JOIN attempts USING (attempt_id) "
        f"WHERE tasks.run_id=:run AND tasks.status='failed' AND NOT {_NO_PART}"
        + (f" AND NOT ({_CAN_START_AGAIN})" if retries is not None else ""),
        {"run": run_id, "retries": retries},
    )
    found = {name: error for name, error in rows if step in (None, owning_step(name))}
    return dict(sorted(found.items(), key=lambda item: part_position(item[0])))


def _location_id(db: sqlite3.Connection, location: Location) -> int:
    values = (location.kind, location.identity)
    db.execute("INSERT OR IGNORE INTO locations (kind,identity_json) VALUES (?,?)", values)
    row = db.execute(
        "SELECT location_id FROM locations WHERE kind=? AND identity_json=?", values
    ).fetchone()
    return int(row[0])


def _succeed_attempt(db: sqlite3.Connection, attempt_id: str | None) -> None:
    db.execute(
        "UPDATE attempts SET status='succeeded', updated_at=:now, error=NULL, outcome_class=NULL, "
        "ended_at=COALESCE(ended_at, :now) WHERE attempt_id=:attempt AND status!='succeeded'",
        {"now": now(), "attempt": attempt_id},
    )


class StateStore:
    def __init__(
        self, workspace: str | Path, *, on_event: Callable[[RunEvent], None] | None = None
    ) -> None:
        self.on_event = on_event
        self.event_run: str | None = None
        self.workspace = Path(workspace).resolve()
        self.path = self.workspace / CONTROL_DB

    def _open(self, mode: str) -> _StateConnection:
        if not self.path.is_file():
            raise ValueError("No local pipeline state exists in this workspace")
        uri = f"file:{quote(str(self.path))}?mode={mode}"
        # Without an isolation level, only the statements of this class start a transaction.
        db = sqlite3.connect(
            uri, uri=True, timeout=5, isolation_level=None, factory=_StateConnection
        )
        db.row_factory = sqlite3.Row
        return db

    @contextmanager
    def connection(
        self, *, write: bool = False, snapshot: bool = False
    ) -> Iterator[sqlite3.Connection]:
        """Read version 1 or 2, or change version 2 in one transaction."""
        with closing(self._open("rw" if write else "ro")) as db:
            if write:
                if self.on_event is not None:
                    db.events = []
                    db.event_run = self.event_run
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
        # Let the transaction commit and the connection close before calling any observer.
        if self.on_event is not None and db.events:
            for event in db.events:
                with suppress(Exception):
                    self.on_event(event)

    def read_snapshot(self, query: Callable[[sqlite3.Connection], _T]) -> _T:
        """Read state, recovering an interrupted journal if SQLite requires it."""

        def read() -> _T:
            with self.connection(snapshot=True) as db:
                return query(db)

        try:
            return read()
        except sqlite3.OperationalError as error:
            if error.sqlite_errorcode != sqlite3.SQLITE_READONLY_ROLLBACK:
                raise

        # Without this check SQLite could change the database and fail to delete the journal.
        if not all(os.access(path, os.W_OK) for path in (self.workspace, self.path)):
            raise ValueError("Workspace journal recovery needs write access")
        with suppress(ControllerBusy), controller_lock(self.workspace):
            self.recover_journal()
        try:
            return read()
        except sqlite3.OperationalError as error:
            if error.sqlite_errorcode in {sqlite3.SQLITE_READONLY_ROLLBACK, sqlite3.SQLITE_BUSY}:
                raise ValueError("Workspace journal recovery is pending. Try again.") from error
            raise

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

    def saved_plan(self, run_id: str) -> dict[str, Any]:
        with self.connection() as db:
            row = db.execute("SELECT plan_json FROM runs WHERE run_id=?", (run_id,)).fetchone()
        return dict(json.loads(row[0]))

    def run_details(self, run_id: str) -> dict[str, JsonValue] | None:
        """Read a run's recorded details when they are available."""
        with self.connection() as db:
            row = db.execute(
                "SELECT details_json FROM run_details WHERE run_id=?", (run_id,)
            ).fetchone()
        return None if row is None or row[0] is None else dict(json.loads(row[0]))

    def has_run(self, run_id: str) -> bool:
        with self.connection() as db:
            row = db.execute("SELECT 1 FROM runs WHERE run_id=?", (run_id,)).fetchone()
        return row is not None

    def status(self, run_id: str) -> dict[str, Any]:
        """Read a run and its steps.

        ``parts`` is there only if a step has a saved list. It has the row of the part at each
        position of the list, so equal values have the same row.
        """
        with self.connection(snapshot=True) as db:
            run = db.execute("SELECT * FROM runs WHERE run_id=?", (run_id,)).fetchone()
            if run is None:
                raise UnknownRun(run_id)
            rows = _task_rows(db, run_id)
            lists = part_lists(db, run_id)
        tasks = {
            row["name"]: {
                key: row[key] for key in ("run_id", "name", "task_key", "status", "attempt_id")
            }
            | {
                "outputs": json.loads(row["outputs_json"] or "{}"),
                "result_id": row["result_id"],
                "location_kind": row["kind"],
                "store": row["identity_json"],
            }
            for row in rows
        }
        status = {key: run[key] for key in ("run_id", "plan_key", "status", "cancel_requested")}
        status["tasks"] = [task for name, task in tasks.items() if not is_part(name)]
        if lists:
            status["parts"] = {
                step: [tasks[name] for name in saved.names(step)] for step, saved in lists.items()
            }
        return status

    def task(self, run_id: str, name: str) -> dict[str, Any]:
        with self.connection(snapshot=True) as db:
            rows = _task_rows(db, run_id, name)
        if not rows:
            raise ValueError(f"Unknown pipeline task: {name}")
        return rows[0]

    def tasks(self, run_id: str, names: Collection[str]) -> dict[str, dict[str, Any]]:
        """Read these steps and parts of a run together."""
        with self.connection(snapshot=True) as db:
            return {name: _task_rows(db, run_id, name)[0] for name in names}

    def begin_run(
        self, run_id: str, *, resume: bool = True, retries: int = MAX_INFRASTRUCTURE_RETRIES
    ) -> None:
        """Start or continue a run. A request that arrived after its last end has no effect.

        Without ``resume``, a part stays failed if it failed for its own reason or used up its
        automatic ``retries``. Such a failure does not end the run at once, so a stopped Forge
        process can leave one in an open run.
        """
        with self.connection(write=True) as db:
            kept = [] if resume else list(_failed_parts(db, run_id, retries=retries))
            db.execute(
                "UPDATE tasks SET status='pending' WHERE run_id=? "
                "AND status IN ('failed','cancelled')",
                (run_id,),
            )
            _end_attempts(db, run_id, "failed")
            db.execute(
                "UPDATE tasks SET status='pending' WHERE run_id=? AND status='failed' "
                f"AND NOT {_NO_PART}",
                (run_id,),
            )
            db.executemany(
                "UPDATE tasks SET status='failed' WHERE run_id=? AND name=?",
                [(run_id, name) for name in kept],
            )
            db.execute(
                "UPDATE runs SET status='running', updated_at=?, cancel_requested="
                f"CASE WHEN status IN {FINAL_STATUSES} THEN 0 ELSE cancel_requested END "
                "WHERE run_id=?",
                (now(), run_id),
            )
            _add_event(db, run_id, None, "run-started")

    def open_parts(
        self,
        run_id: str,
        step: str,
        parts: PartList,
        keys: Mapping[str, str],
        *,
        source: Mapping[str, JsonValue] | None,
    ) -> None:
        """Save the list of a step and a row for each part, before the first part starts.

        A run that already has the list keeps it. Its results stand for exactly those values, so
        another list needs another run. ``keys`` has the result key of each part, and ``source``
        names the artifact that has the list. Another artifact can have the same values.
        """
        source_json = None if source is None else json.dumps(source, sort_keys=True)
        with self.connection(write=True) as db:
            db.execute(PARTS_SCHEMA)
            saved = part_lists(db, run_id).get(step)
            if saved is None:
                db.execute(
                    "INSERT INTO part_lists (run_id,step,source_json,values_json,first_json,"
                    "created_at) VALUES (?,?,?,?,?,?)",
                    (
                        run_id,
                        step,
                        source_json,
                        parts.encoded,
                        json.dumps(parts.first),
                        now(),
                    ),
                )
                db.executemany(
                    "INSERT INTO tasks (run_id,name,task_key,status) VALUES (?,?,?,'pending')",
                    [(run_id, name, key) for name, key in keys.items()],
                )
            elif saved.encoded != parts.encoded:
                raise PlanChanged(
                    f"Run {run_id} started step {step} with another list of {len(saved.values)} "
                    f"values, and the list now has {len(parts.values)}. The list of a run does not "
                    'change. Use a new run ID. With cache="reuse", it takes the result of every '
                    "part that this run already made, but it takes a carried result only if you "
                    "carry the step again"
                )
            db.execute(
                "UPDATE part_lists SET source_json=:source "
                "WHERE run_id=:run AND step=:step AND source_json IS NOT :source",
                {"source": source_json, "run": run_id, "step": step},
            )
            db.execute(
                "UPDATE tasks SET status='running' WHERE run_id=? AND name=? AND result_id IS NULL",
                (run_id, step),
            )
            _add_event(db, run_id, step, "parts", f"{len(parts.values)} parts")

    def step_label(self, run_id: str, name: str) -> str:
        """Name a step for a message. A part also says how many others have the same result."""
        if not is_part(name):
            return name
        with self.connection() as db:
            equal = part_lists(db, run_id)[owning_step(name)].names(owning_step(name)).count(name)
        others = equal - 1
        return name + (f" (and {others} equal part{'s' if others > 1 else ''})" if others else "")

    def part_at(self, run_id: str, step: str, position: int) -> str:
        """Return the part whose result is at a position of the list of a step."""
        with self.connection() as db:
            return part_lists(db, run_id)[step].names(step)[position]

    def failed_parts(self, run_id: str, step: str) -> dict[str, str]:
        """Return the error of each part of a step that failed, in the order of the list."""
        with self.connection() as db:
            return _failed_parts(db, run_id, step=step)

    def fail_step(self, run_id: str, step: str, error: str) -> None:
        """Save the failure of a step that has parts and no attempt of its own."""
        with self.connection(write=True) as db:
            db.execute(
                "UPDATE tasks SET status='failed',result_id=NULL WHERE run_id=? AND name=?",
                (run_id, step),
            )
            _detach_consumers(db, run_id, step)
            _add_event(db, run_id, step, "failed", error)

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
        refused: str | None = None,
    ) -> str:
        """Set and return the final status. ``unchecked`` names results that Forge could not check.

        ``refused`` names the step that waits for an approval. It then gets no ``not-started`` event.

        An invalid result means that its step is not complete, even if the run already used it. The
        run keeps its status while a process or a job of a step can still be alive.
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
                f"SELECT 1 FROM attempts WHERE run_id=? AND ({_LIVE})", (run_id,)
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
            if status != "succeeded":
                for (step,) in db.execute(
                    "SELECT name FROM tasks WHERE run_id=? AND status='pending' "
                    f"AND name IS NOT ? AND {_NO_PART} ORDER BY name",
                    (run_id, refused),
                ):
                    _add_event(db, run_id, step, "not-started", "Forge did not start the step")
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

    def waiting_for_images(self, run_id: str) -> tuple[str, ...]:
        if active_run_id(self.workspace) != run_id:
            return ()
        with self.connection() as db:
            rows = db.execute(
                """SELECT step, event FROM events WHERE run_id=? AND step IS NOT NULL
                   AND event IN ('image-building', 'image-waiting', 'image-wait-ended') AND sequence > (
                       SELECT MAX(sequence) FROM events WHERE run_id=? AND event='run-started'
                   ) ORDER BY sequence""",
                (run_id, run_id),
            )
            waiting = dict(rows)
        return tuple(sorted(step for step, event in waiting.items() if event != "image-wait-ended"))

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

    def cached_keys(self, task_keys: Iterable[str]) -> set[str]:
        """Return the keys that have a result which another run can take."""
        with self.connection() as db:
            return {key for key in task_keys if cached_outputs(db, key) is not None}

    def has_result_of(self, entry: Mapping[str, Any]) -> bool:
        """Say whether a run has a reusable result of a step with this plan entry.

        The inputs from other steps and the values of ``each`` can differ.
        """
        with self.connection() as db:
            if state_version(db) == 1:
                return False  # Its steps ran without a compute request.
            done: dict[str, set[str]] = {}
            for run_id, name in db.execute(
                "SELECT DISTINCT run_id, step FROM results WHERE reusable=1 "
                "AND invalid_at IS NULL AND run_id IS NOT NULL AND step IS NOT NULL"
            ):
                done.setdefault(run_id, set()).add(owning_step(name))
            wanted = json.loads(json.dumps(_same_work(entry)))
            for run_id, names in done.items():
                (plan,) = db.execute(
                    "SELECT plan_json FROM runs WHERE run_id=?", (run_id,)
                ).fetchone()
                steps = json.loads(plan)["steps"]
                if any(_same_work(steps[name]) == wanted for name in names):
                    return True
            return False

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
                "SELECT results.*, kind, identity_json "
                "FROM results JOIN locations USING (location_id) WHERE invalid_at IS NULL "
                "AND result_id IN (SELECT result_id FROM tasks WHERE run_id=?) ORDER BY result_id",
                (run_id,),
            )
            return [_saved_result(row) for row in rows]

    def saved_list(
        self, run_id: str, step: str
    ) -> tuple[PartList | None, dict[str, JsonValue] | None]:
        """Read the list of a step with ``each``, and what names the artifact that had it."""
        with self.connection(snapshot=True) as db:
            parts = part_lists(db, run_id).get(step)
            if parts is None:
                return None, None
            (source,) = db.execute(
                "SELECT source_json FROM part_lists WHERE run_id=? AND step=?", (run_id, step)
            ).fetchone()
        return parts, None if source is None else json.loads(source)

    def origin_attempts(self, run_id: str, step: str) -> dict[str, str]:
        """Return the attempt that made each valid result of a step and of its parts.

        Another run can have made it.
        """
        with self.connection() as db:
            if state_version(db) == 1:
                raise ValueError(_older_run(run_id))
            rows = db.execute(
                "SELECT tasks.name, made.attempt_id FROM tasks JOIN results USING (result_id) "
                "JOIN results AS made "
                "ON made.result_id = COALESCE(results.origin_id, results.result_id) "
                "WHERE tasks.run_id=:run AND (tasks.name=:step OR tasks.name>:step || ':' "
                "AND tasks.name<:step || ';') AND results.invalid_at IS NULL "
                "AND made.invalid_at IS NULL",
                {"run": run_id, "step": step},
            ).fetchall()
        return {row["name"]: row["attempt_id"] for row in rows}

    def made_result(self, attempt_id: str) -> MadeResult:
        """Read the result that an attempt made, with an invalid mark or without one."""
        return self.made_results([attempt_id])[attempt_id]

    def made_results(self, attempt_ids: Collection[str]) -> dict[str, MadeResult]:
        """Read the result of each attempt. Results of one run share the plan of that run."""
        with self.connection(snapshot=True) as db:
            rows = {
                row["attempt_id"]: row
                for row in db.execute(
                    "SELECT results.*, kind, identity_json FROM json_each(?) AS wanted "
                    "JOIN results ON results.attempt_id=wanted.value "
                    "JOIN locations USING (location_id)",
                    (json.dumps(list(attempt_ids)),),
                )
            }
            plans: dict[str, dict[str, Any]] = {}
            for run_id in {row["run_id"] for row in rows.values()}:
                saved = db.execute(
                    "SELECT plan_json, identity_version FROM runs WHERE run_id=?", (run_id,)
                ).fetchone()
                if saved is None or saved["identity_version"] < IDENTITY_VERSION:
                    raise ValueError(_older_run(run_id))
                plans[run_id] = json.loads(saved["plan_json"])["steps"]
        found = {}
        for attempt_id in attempt_ids:
            if attempt_id not in rows:
                raise ValueError(f"The workspace has no result of attempt {attempt_id}")
            row = rows[attempt_id]
            receipt = json.loads(row["receipt_json"] or "{}")
            found[attempt_id] = MadeResult(
                result=_saved_result(row),
                run_id=row["run_id"],
                step=row["step"],
                attempt_id=attempt_id,
                task_key=row["task_key"],
                accepted_at=row["accepted_at"],
                entry=plans[row["run_id"]][owning_step(row["step"])],
                untraced_files=tuple(receipt.get("untraced_files", ())),
                valid=row["invalid_at"] is None,
            )
        return found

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
                SELECT results.*, kind, identity_json,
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
                "SELECT attempt_id, step, adapter, kind, identity_json, status, error, "
                "EXISTS (SELECT 1 FROM results "
                "WHERE results.attempt_id = attempts.attempt_id) AS has_result "
                "FROM attempts JOIN locations USING (location_id) WHERE attempts.task_key=? "
                "AND EXISTS (SELECT 1 FROM tasks WHERE tasks.run_id=? "
                "AND tasks.name=attempts.step AND tasks.attempt_id=attempts.attempt_id) "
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
                    Location(row["kind"], row["identity_json"]),
                    bool(row["has_result"]),
                    row["error"] if row["status"] in ("unknown", "unresolved") else None,
                )
                for row in attempts
            ],
            started=bool(results or attempts or unfinished),
        )

    def compute_attempts(self, run_id: str, step: str, task_key: str) -> list[tuple[str, Location]]:
        """Return each attempt of a step that could save checkpoints, with its file location."""
        with self.connection() as db:
            rows = db.execute(
                "SELECT attempt_id, kind, identity_json "
                "FROM attempts JOIN locations USING (location_id) "
                "WHERE run_id=? AND step=? AND task_key=? AND adapter!=? ORDER BY attempts.rowid",
                (run_id, step, task_key, IN_PROCESS),
            )
            return [
                (row["attempt_id"], Location(row["kind"], row["identity_json"])) for row in rows
            ]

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
        store: Location,
        location: Location | None = None,
        adapter: str = IN_PROCESS,
        request: Mapping[str, JsonValue] | None = None,
        start_by: datetime | None = None,
        deadline: datetime | None = None,
        cause: AttemptCause | None = None,
    ) -> None:
        """Save a new attempt. Without a cause it is the first one, or a resume.

        ``store`` holds the external inputs. The outputs go there too without a ``location``.
        """
        with self.connection(write=True) as db:
            _settle_unknown(db, run_id, step, unresolved=cause == "approved")
            location_id = _location_id(db, location or store)
            saved_inputs = {
                name: {
                    "artifact": item.artifact,
                    "location_id": item.location_id or _location_id(db, store),
                    "result_id": item.result_id,
                }
                for name, item in inputs.items()
            }
            started_at = now()
            db.execute(
                "INSERT INTO attempts (attempt_id,run_id,step,task_key,status,created_at,"
                "updated_at,cause,inputs_json,adapter,location_id,request_json,start_by,deadline) "
                "VALUES (:attempt,:run,:step,:key,'running',:now,:now,"
                "COALESCE(:cause, CASE WHEN EXISTS "
                "(SELECT 1 FROM attempts WHERE run_id=:run AND step=:step) "
                "THEN 'resume' ELSE 'first' END),:inputs,:adapter,:location,:request,"
                ":start_by,:deadline)",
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
                    "start_by": None if start_by is None else start_by.isoformat(),
                    "deadline": None if deadline is None else deadline.isoformat(),
                },
            )
            db.execute(
                "UPDATE tasks SET task_key=?,status='running',attempt_id=?,result_id=NULL "
                "WHERE run_id=? AND name=?",
                (task_key, attempt_id, run_id, step),
            )
            if cause == "approved":
                _add_event(db, run_id, step, "retrying", "One more attempt approved", attempt_id)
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
            _complete_task(db, run_id, step, _add_reused(db, run_id, step, origin_id))
            _add_event(db, run_id, step, "reused", detail)

    def accept_carried(self, run_id: str, step: str, origin_id: int, detail: str) -> int | None:
        """Complete a step with the executed result that the user chose, and return its row.

        Change nothing and return None if the result has an invalid mark.
        """
        with self.connection(write=True) as db:
            if not _all_valid(db, [origin_id]):
                return None
            result_id = _take_carried(db, run_id, step, origin_id)
            _add_event(db, run_id, step, "carried", detail)
            return result_id

    def accept_carried_parts(
        self, run_id: str, step: str, origins: Mapping[str, int], detail: str
    ) -> dict[str, int] | None:
        """Complete parts of a step like ``accept_carried``, all of them or none.

        The step gets one event for all of them.
        """
        with self.connection(write=True) as db:
            if not _all_valid(db, list(origins.values())):
                return None
            taken = {
                part: _take_carried(db, run_id, part, origin_id)
                for part, origin_id in origins.items()
            }
            positions = tuple(map(part_position, origins))
            _add_event(db, run_id, step, "carried", detail, parts=positions)
            return taken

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

    def save_provider_id(
        self, attempt_id: str, kind: str, value: str, *, sent: bool = False
    ) -> None:
        """Add an ID of a provider to an attempt. An entry never changes once it is saved."""
        with self.connection(write=True) as db:
            row = db.execute(
                "SELECT provider_ids_json, run_id, step FROM attempts WHERE attempt_id=?",
                (attempt_id,),
            ).fetchone()
            entries = json.loads(row[0] or "[]")
            if any(entry["kind"] == kind for entry in entries):
                return
            entries.append({"kind": kind, "id": value, "time": now()})
            db.execute(
                "UPDATE attempts SET provider_ids_json=? WHERE attempt_id=?",
                (json.dumps(entries, sort_keys=True), attempt_id),
            )
            if sent:
                _add_event(db, row["run_id"], row["step"], "sent", attempt_id, attempt_id)

    def save_observed(self, attempt_id: str, status: str, *, announce: bool = False) -> None:
        """Save what the provider said last. An attempt that it knows again runs again."""
        with self.connection(write=True) as db:
            db.execute(
                "UPDATE attempts SET observed_json=? WHERE attempt_id=?",
                (json.dumps({"status": status, "time": now()}, sort_keys=True), attempt_id),
            )
            if status == "unknown":
                return
            found = db.execute(
                "UPDATE attempts SET status='running',error=NULL,updated_at=? WHERE attempt_id=? "
                "AND status IN ('unknown','unresolved') AND ended_at IS NULL",
                (now(), attempt_id),
            )
            if found.rowcount:
                db.execute("UPDATE tasks SET status='running' WHERE attempt_id=?", (attempt_id,))
            if announce:
                row = db.execute(
                    "SELECT run_id, step FROM attempts WHERE attempt_id=?", (attempt_id,)
                ).fetchone()
                _add_event(db, row["run_id"], row["step"], status, attempt_id, attempt_id)

    def save_cancel_reason(self, attempt_id: str, reason: CancelReason) -> None:
        with self.connection(write=True) as db:
            db.execute(
                "UPDATE attempts SET cancel_reason=? WHERE attempt_id=?", (reason, attempt_id)
            )

    def location(self, location_id: int) -> Location:
        with self.connection() as db:
            row = db.execute(
                "SELECT kind, identity_json FROM locations WHERE location_id=?", (location_id,)
            ).fetchone()
        return Location(row["kind"], row["identity_json"])

    def receipt(self, result_id: int) -> str:
        """Read the JSON receipt of a result. A reused result has that of the executed one."""
        with self.connection() as db:
            row = db.execute(
                "SELECT COALESCE(results.receipt_json, origin.receipt_json) FROM results "
                "LEFT JOIN results AS origin ON origin.result_id = results.origin_id "
                "WHERE results.result_id=?",
                (result_id,),
            ).fetchone()
        return str(row[0])

    def open_attempts(self, kind: Literal["local", "remote"] | None = None) -> list[OpenAttempt]:
        """List the attempts with a compute request that have no known end, in every run.

        A ``local`` one has processes on this machine, and a ``remote`` one a job at a provider.
        Without a kind the list has both.
        """
        with self.connection(snapshot=True) as db:
            rows = db.execute(
                f"{_OPEN_ATTEMPTS} WHERE adapter!=? AND COALESCE((kind='local')=?, 1) "
                "AND attempts.status IN ('running','unknown','unresolved') "
                "ORDER BY attempts.rowid",
                (IN_PROCESS, None if kind is None else kind == "local"),
            ).fetchall()
            return _open_attempts(db, rows)

    def open_attempt(self, attempt_id: str) -> OpenAttempt:
        """Read one attempt with a compute request that has no known end."""
        with self.connection(snapshot=True) as db:
            rows = db.execute(f"{_OPEN_ATTEMPTS} WHERE attempt_id=?", (attempt_id,)).fetchall()
            (attempt,) = _open_attempts(db, rows)
            return attempt

    def attempt_ended(self, attempt_id: str) -> bool | None:
        """Say whether an attempt has a known end, or None if this workspace does not have it."""
        with self.connection() as db:
            row = db.execute(
                "SELECT ended_at FROM attempts WHERE attempt_id=?", (attempt_id,)
            ).fetchone()
            return None if row is None else row["ended_at"] is not None

    def failed_attempts(self) -> list[FailedAttempt]:
        """List what ended a run that is still open, with a step that failed before one it stopped.

        A part that failed for its own reason ends nothing, because the other parts go on.

        A step in the Forge process counts only if a compute step was stopped for it. Without one,
        the run goes on as after an interrupt.
        """
        with self.connection() as db:
            rows = db.execute(
                "SELECT attempts.*, kind, identity_json FROM tasks JOIN attempts USING (attempt_id) "
                "JOIN locations USING (location_id) JOIN runs ON runs.run_id = tasks.run_id "
                "WHERE runs.status IN ('running','cancelling') AND attempts.error IS NOT NULL AND ("
                "(tasks.status='failed' AND outcome_class IS NOT 'infrastructure-failure' "
                f"AND {_NO_PART}) OR "
                "(tasks.status='cancelled' AND cancel_reason='run-failed')) "
                "ORDER BY attempts.status='cancelled', attempts.rowid"
            ).fetchall()
        ended = {row["run_id"] for row in rows if row["adapter"] != IN_PROCESS}
        return [
            FailedAttempt(
                row["attempt_id"],
                row["run_id"],
                row["step"] if row["status"] == "failed" else None,
                Location(row["kind"], row["identity_json"])
                if row["adapter"] != IN_PROCESS and row["status"] == "failed"
                else None,
                row["error"],
            )
            for row in rows
            if row["run_id"] in ended
        ]

    def mark_unknown(
        self,
        run_id: str,
        step: str,
        attempt_id: str,
        problem: str,
        *,
        ended: bool = False,
        status: Literal["unknown", "unresolved"] = "unknown",
    ) -> None:
        """Keep an attempt open, because Forge cannot tell how it ended.

        ``ended`` says that no process of the attempt is alive. ``unresolved`` means that Forge
        cannot tell whether the provider has a job for it.
        """
        with self.connection(write=True) as db:
            changed = db.execute(
                "UPDATE attempts SET status=:status,error=:problem,updated_at=:now,"
                "ended_at=CASE WHEN :ended THEN COALESCE(ended_at, :now) END "
                "WHERE attempt_id=:attempt AND (status!=:status OR error IS NOT :problem "
                "OR (ended_at IS NOT NULL)!=:ended)",
                {
                    "status": status,
                    "problem": problem,
                    "now": now(),
                    "attempt": attempt_id,
                    "ended": ended,
                },
            )
            if changed.rowcount:
                _add_event(db, run_id, step, status, problem, attempt_id)
            # A local step ends with the Forge process, so the reader shows it as interrupted.
            db.execute(
                "UPDATE tasks SET status=? WHERE attempt_id=? AND result_id IS NULL AND EXISTS ("
                "SELECT 1 FROM attempts JOIN locations USING (location_id) "
                "WHERE attempts.attempt_id=tasks.attempt_id AND kind!='local')",
                (status, attempt_id),
            )

    def fail_attempt(
        self,
        run_id: str,
        step: str,
        attempt_id: str,
        error: str,
        *,
        cancelled: bool = False,
        event_detail: str | None = None,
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
                "WHERE attempt_id=? AND status IN ('running','unknown','unresolved')",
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
            if ended.rowcount:
                # The run can end for another reason, and its last event then has another text.
                _add_event(
                    db,
                    run_id,
                    step,
                    status,
                    error if event_detail is None else event_detail,
                    attempt_id,
                )
            db.execute(
                "UPDATE tasks SET status=? WHERE run_id=? AND name=? AND attempt_id=? "
                "AND result_id IS NULL",
                (status, run_id, step, attempt_id),
            )

    def prepare_publishes(self) -> None:
        """Add the tables for publishes if they are missing. The caller holds the workspace lock."""
        self.initialize()
        with self.connection(write=True) as db:
            for statement in PUBLISH_SCHEMA:
                db.execute(statement)

    def save_override(
        self,
        finding_id: str,
        reason: str,
        *,
        endpoint: str,
        repo_type: str,
        repo_id: str,
        visibility: str,
    ) -> None:
        with self.connection(write=True) as db:
            db.execute(
                "INSERT OR REPLACE INTO publish_overrides "
                "(finding_id, endpoint, repo_type, repo_id, visibility, reason, created_at) "
                "VALUES (?,?,?,?,?,?,?)",
                (finding_id, endpoint, repo_type, repo_id, visibility, reason, now()),
            )

    def add_publish(
        self,
        publish_id: str,
        *,
        release_id: str,
        endpoint: str,
        repo_type: str,
        repo_id: str,
        plan_json: str,
    ) -> None:
        time = now()
        with self.connection(write=True) as db:
            db.execute(
                "INSERT INTO publishes (publish_id, release_sha256, endpoint, repo_type, repo_id, "
                "status, plan_json, created_at, updated_at) VALUES (?,?,?,?,?,'confirmed',?,?,?)",
                (publish_id, release_id, endpoint, repo_type, repo_id, plan_json, time, time),
            )

    def save_publish(
        self,
        publish_id: str,
        status: PublishStatus,
        *,
        plan_json: str | None = None,
        staged_revision: str | None = None,
        revision: str | None = None,
        receipt_json: str | None = None,
        error: str | None = None,
    ) -> None:
        """Save the status of a publish, and each other value that is given."""
        with self.connection(write=True) as db:
            db.execute(
                "UPDATE publishes SET status=?, plan_json=COALESCE(?, plan_json), "
                "staged_revision=COALESCE(?, staged_revision), revision=COALESCE(?, revision), "
                "receipt_json=COALESCE(?, receipt_json), error=COALESCE(?, error), updated_at=? "
                "WHERE publish_id=?",
                (
                    status,
                    plan_json,
                    staged_revision,
                    revision,
                    receipt_json,
                    error,
                    now(),
                    publish_id,
                ),
            )
