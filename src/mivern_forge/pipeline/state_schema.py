"""Create state version 2, and convert a version 1 workspace to it."""

from __future__ import annotations

import json
import os
import re
import shutil
import sqlite3
import sys
from collections.abc import Mapping
from contextlib import closing
from pathlib import Path
from typing import Any

STATE_VERSION = 2

# A valid result is one without an invalid mark. The first index allows one of them for each run
# and result key. It leaves out migrated rows, because version 1 could accept the same key twice.
_SCHEMA = (
    """
    CREATE TABLE runs (
        run_id TEXT PRIMARY KEY, plan_key TEXT NOT NULL, plan_json TEXT NOT NULL,
        status TEXT NOT NULL, cancel_requested INTEGER NOT NULL DEFAULT 0,
        updated_at TEXT NOT NULL, created_at TEXT, identity_version INTEGER NOT NULL
    )
    """,
    """
    CREATE TABLE locations (
        location_id INTEGER PRIMARY KEY, kind TEXT NOT NULL, identity_json TEXT,
        UNIQUE (kind, identity_json)
    )
    """,
    """
    CREATE TABLE attempts (
        attempt_id TEXT PRIMARY KEY, run_id TEXT NOT NULL REFERENCES runs, step TEXT NOT NULL,
        task_key TEXT NOT NULL, status TEXT NOT NULL, error TEXT,
        created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
        cause TEXT, inputs_json TEXT, adapter TEXT NOT NULL,
        location_id INTEGER NOT NULL REFERENCES locations,
        request_json TEXT, start_by TEXT, deadline TEXT, provider_ids_json TEXT,
        observed_json TEXT, outcome_class TEXT, outcome_json TEXT, cancel_reason TEXT,
        ended_at TEXT
    )
    """,
    """
    CREATE TABLE results (
        result_id INTEGER PRIMARY KEY, run_id TEXT REFERENCES runs, step TEXT,
        task_key TEXT NOT NULL, attempt_id TEXT, origin_id INTEGER REFERENCES results,
        location_id INTEGER NOT NULL REFERENCES locations, outputs_json TEXT NOT NULL,
        receipt_json TEXT, reusable INTEGER NOT NULL DEFAULT 0, accepted_at TEXT,
        invalid_at TEXT, invalid_reason TEXT, migrated INTEGER NOT NULL DEFAULT 0,
        CHECK ((attempt_id IS NULL) != (origin_id IS NULL)),
        CHECK (reusable = 0 OR origin_id IS NULL),
        CHECK ((invalid_at IS NULL) = (invalid_reason IS NULL))
    )
    """,
    """
    CREATE UNIQUE INDEX one_valid_result ON results (run_id, task_key)
    WHERE invalid_at IS NULL AND migrated = 0
    """,
    "CREATE INDEX results_by_key ON results (task_key, result_id)",
    "CREATE INDEX results_by_attempt ON results (attempt_id)",
    "CREATE INDEX results_by_origin ON results (origin_id)",
    """
    CREATE TABLE tasks (
        run_id TEXT NOT NULL REFERENCES runs, name TEXT NOT NULL, task_key TEXT,
        status TEXT NOT NULL, attempt_id TEXT REFERENCES attempts,
        result_id INTEGER REFERENCES results, PRIMARY KEY (run_id, name)
    )
    """,
    """
    CREATE TABLE events (
        sequence INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL, step TEXT,
        event TEXT NOT NULL, detail TEXT NOT NULL, created_at TEXT NOT NULL, attempt_id TEXT
    )
    """,
    """
    CREATE TABLE run_details (
        run_id TEXT PRIMARY KEY REFERENCES runs, pipeline TEXT NOT NULL,
        source_json TEXT NOT NULL, details_json TEXT NOT NULL
    )
    """,
)

# Each step looks for its own attempts several times. Forge adds these to a workspace that an older
# version 2 made, and an older Forge ignores them, so they need no new version.
_ATTEMPT_INDEXES = (
    "CREATE INDEX IF NOT EXISTS attempts_by_step ON attempts (run_id, step)",
    "CREATE INDEX IF NOT EXISTS attempts_by_key ON attempts (task_key)",
)

# The first override or publish adds these tables to version 2. An older Forge ignores them, so they
# need no new version. The index allows one unfinished publish for each repository.
PUBLISH_SCHEMA = (
    """
    CREATE TABLE IF NOT EXISTS publishes (
        publish_id TEXT PRIMARY KEY, release_sha256 TEXT NOT NULL, endpoint TEXT NOT NULL,
        repo_type TEXT NOT NULL, repo_id TEXT NOT NULL, status TEXT NOT NULL,
        plan_json TEXT NOT NULL, staged_revision TEXT, revision TEXT, receipt_json TEXT,
        error TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL
    )
    """,
    """
    CREATE UNIQUE INDEX IF NOT EXISTS one_open_publish ON publishes (endpoint, repo_type, repo_id)
    WHERE status NOT IN ('published', 'stopped')
    """,
    """
    CREATE TABLE IF NOT EXISTS publish_overrides (
        finding_id TEXT NOT NULL, endpoint TEXT NOT NULL, repo_type TEXT NOT NULL,
        repo_id TEXT NOT NULL, visibility TEXT NOT NULL, reason TEXT NOT NULL,
        created_at TEXT NOT NULL,
        PRIMARY KEY (finding_id, endpoint, repo_type, repo_id, visibility)
    )
    """,
)

# The first step with ``each`` adds this table to version 2. ``first_json`` has the first position
# with an equal value for every position. The part there is a row of ``tasks`` with the name
# <step>:<position>. An older Forge ignores the table and shows the parts as steps.
PARTS_SCHEMA = """
    CREATE TABLE IF NOT EXISTS part_lists (
        run_id TEXT NOT NULL REFERENCES runs, step TEXT NOT NULL, source_json TEXT,
        values_json TEXT NOT NULL, first_json TEXT NOT NULL, created_at TEXT NOT NULL,
        PRIMARY KEY (run_id, step)
    )
"""

# The tables that reference others come first, so that they can also be dropped in this order.
_VERSION_1_TABLES = ("run_details", "events", "cache", "tasks", "attempts", "runs")

_CONVERT = (
    """
    INSERT INTO runs (rowid, run_id, plan_key, plan_json, status, cancel_requested, updated_at,
                      identity_version)
    SELECT rowid, run_id, plan_key, plan_json, status, cancel_requested, updated_at, 1
    FROM v1_runs ORDER BY rowid
    """,
    # Version 1 did not save which store it used, so this location has no identity.
    "INSERT INTO locations (location_id, kind) VALUES (1, 'local')",
    """
    INSERT INTO attempts (rowid, attempt_id, run_id, step, task_key, status, error, created_at,
                          updated_at, adapter, location_id)
    SELECT rowid, attempt_id, run_id, step, task_key, status, error, created_at, updated_at,
           'in-process', 1
    FROM v1_attempts ORDER BY rowid
    """,
    # One executed result for each attempt that a task or the cache still names. The task or the
    # attempt itself can be gone. MAX makes SQLite take the other columns from the same row.
    """
    INSERT INTO results (run_id, step, task_key, attempt_id, location_id, outputs_json, reusable,
                         migrated)
    SELECT attempts.run_id, attempts.step, saved.task_key, saved.made_by, 1, saved.outputs_json,
           saved.reusable, 1
    FROM (
        SELECT task_key, outputs_json, made_by(outputs_json) AS made_by, MAX(cached) AS reusable
        FROM (
            SELECT task_key, outputs_json, 0 AS cached FROM v1_tasks
            WHERE outputs_json IS NOT NULL
            UNION ALL SELECT task_key, outputs_json, 1 FROM v1_cache
        ) GROUP BY made_by
    ) AS saved LEFT JOIN attempts ON attempts.attempt_id = saved.made_by
    ORDER BY attempts.rowid
    """,
    # A task whose files name another attempt was a cache hit.
    """
    INSERT INTO results (run_id, step, task_key, origin_id, location_id, outputs_json, migrated)
    SELECT task.run_id, task.name, task.task_key, origin.result_id, 1, task.outputs_json, 1
    FROM v1_tasks AS task JOIN results AS origin
        ON origin.attempt_id = made_by(task.outputs_json)
    WHERE task.outputs_json IS NOT NULL AND task.attempt_id IS NOT made_by(task.outputs_json)
    ORDER BY task.rowid
    """,
    """
    INSERT INTO tasks (run_id, name, task_key, status, attempt_id, result_id)
    SELECT task.run_id, task.name, task.task_key, task.status, task.attempt_id,
           COALESCE(reused.result_id, own.result_id)
    FROM v1_tasks AS task
    LEFT JOIN results AS reused ON reused.run_id = task.run_id AND reused.step = task.name
        AND reused.origin_id IS NOT NULL
    LEFT JOIN results AS own ON own.attempt_id = task.attempt_id
        AND task.outputs_json IS NOT NULL
    ORDER BY task.rowid
    """,
    """
    INSERT INTO events (sequence, run_id, step, event, detail, created_at)
    SELECT sequence, run_id, step, event, detail, created_at FROM v1_events ORDER BY sequence
    """,
)
_CONVERT_DETAILS = """
    INSERT INTO run_details (run_id, pipeline, source_json, details_json)
    SELECT run_id, pipeline, source_json, details_json FROM v1_run_details ORDER BY rowid
"""

# The names that Forge gives to the operations of Python function and adapter steps.
_CALLABLE = re.compile(r"python\.[0-9a-f]{24}@1")


def has_callable_steps(plan: Mapping[str, Any]) -> bool:
    """Say whether a saved plan has Python function or adapter steps."""
    return any(
        _CALLABLE.fullmatch(step["operation"]["operation"])
        for step in plan.get("steps", {}).values()
    )


def forge_version(details: Mapping[str, Any]) -> str | None:
    """Return the Forge version in the details of a run."""
    packages = details.get("distributions") or ()
    return next((item["version"] for item in packages if item["name"] == "mivern-forge"), None)


def _made_by(outputs_json: str | None) -> str | None:
    """Return the attempt that the paths of version 1 outputs name."""
    if outputs_json is None:
        return None
    attempts = {ref["path"].split("/")[1] for ref in json.loads(outputs_json).values()}
    (attempt,) = attempts
    return str(attempt)


def prepare_state(path: Path) -> None:
    """Create the state file, or convert it from version 1. The caller holds the workspace lock."""
    # Without an isolation level, only the statements below start and end a transaction.
    with closing(sqlite3.connect(path, isolation_level=None)) as db:
        version = db.execute("PRAGMA user_version").fetchone()[0]
        if version == STATE_VERSION:
            _add_indexes(db)
            return
        if version not in {0, 1}:
            raise ValueError("Unsupported pipeline state version")
        if version == 0 and db.execute("SELECT 1 FROM sqlite_master WHERE type='table'").fetchone():
            raise ValueError("Refusing an unrelated SQLite database")
        # An older Forge can write a cancel request without the workspace lock. The write lock
        # keeps such a request out until the copy and the conversion have the same content.
        # A failure closes the connection, and SQLite then drops the open transaction.
        db.execute("BEGIN IMMEDIATE")
        copy = None
        if version == 0:
            _create(db)
        else:
            copy = _copy_version_1(path)
            _convert(db)
        db.execute(f"PRAGMA user_version={STATE_VERSION}")
        db.execute("COMMIT")
        if copy is not None:
            print(_migration_notice(db, copy), file=sys.stderr)


def _copy_version_1(path: Path) -> Path:
    copy = path.with_name("control.v1.sqlite")
    temporary = path.with_name("control.v1.sqlite.tmp")
    temporary.unlink(missing_ok=True)
    # SQLite does not back up a connection that is in a write transaction, so read with another.
    with closing(sqlite3.connect(path)) as source, closing(sqlite3.connect(temporary)) as target:
        # The rename makes the copy whole. A journal would only be one more file to clean up.
        target.execute("PRAGMA journal_mode=OFF")
        source.backup(target)
    shutil.copymode(path, temporary)
    _flush(temporary)
    os.replace(temporary, copy)
    _flush(path.parent)
    return copy


def _flush(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _create(db: sqlite3.Connection) -> None:
    for statement in _SCHEMA:
        db.execute(statement)
    _add_indexes(db)


def _add_indexes(db: sqlite3.Connection) -> None:
    for statement in _ATTEMPT_INDEXES:
        db.execute(statement)


def _convert(db: sqlite3.Connection) -> None:
    db.create_function("made_by", 1, _made_by, deterministic=True)
    present = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    old = [table for table in _VERSION_1_TABLES if table in present]
    for table in old:
        db.execute(f"ALTER TABLE {table} RENAME TO v1_{table}")
    _create(db)
    for statement in _CONVERT:
        db.execute(statement)
    if "run_details" in old:
        db.execute(_CONVERT_DETAILS)
    for table in old:
        db.execute(f"DROP TABLE v1_{table}")


def _migration_notice(db: sqlite3.Connection, copy: Path) -> str:
    """Name the copy, and the unfinished runs whose Python or adapter steps have new keys."""
    blocked = []
    for run_id, plan_json, details_json in db.execute(
        "SELECT run_id, plan_json, details_json FROM runs LEFT JOIN run_details USING (run_id) "
        "WHERE status != 'succeeded' ORDER BY runs.rowid"
    ):
        if has_callable_steps(json.loads(plan_json)):
            made_by = forge_version(json.loads(details_json or "{}"))
            blocked.append(f"{run_id} (Forge {made_by})" if made_by else run_id)
    notice = f"forge: Converted the workspace state to version 2. The old state is in {copy}."
    if blocked:
        notice += (
            " These unfinished runs have Python function or adapter steps and cannot go on in this"
            f" version of Forge: {', '.join(blocked)}."
        )
    return notice
