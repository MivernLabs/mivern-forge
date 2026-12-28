"""Inspect and compare saved runs without loading pipelines."""

from __future__ import annotations

import json
import sqlite3
from collections import Counter, defaultdict
from collections.abc import Callable, Mapping, Sequence
from graphlib import CycleError, TopologicalSorter
from pathlib import Path
from typing import TYPE_CHECKING, TypeVar

from pydantic import Field, JsonValue, TypeAdapter

from mivern_forge.comparison import RunComparison, compare_runs
from mivern_forge.compute.profile import ComputeProfile, load_profile
from mivern_forge.compute.provider_rules import named_storage, require_provider_rules
from mivern_forge.pipeline.artifacts import ArtifactRef, Record
from mivern_forge.pipeline.parts import (
    choose_part,
    is_part,
    owning_step,
    part_position,
    refuse_part_name,
)
from mivern_forge.pipeline.planning import CarriedParts, CarriedResult
from mivern_forge.pipeline.state import (
    IN_PROCESS,
    StateStore,
    active_run_id,
    cached_outputs,
    part_lists,
    reusable_rows,
    state_version,
)
from mivern_forge.pipeline.state_schema import _made_by
from mivern_forge.ranking import RunRanking, rank_runs
from mivern_forge.suggestions import UnknownRun, UnknownStep

if TYPE_CHECKING:
    from mivern_forge.pipeline.authoring import ArtifactValue
    from mivern_forge.pruning import PrunePreview
    from mivern_forge.pruning_delete import PruneReport
    from mivern_forge.publishing import (
        PublishOverride,
        PublishPreview,
        PublishReceipt,
        PublishRecord,
    )
    from mivern_forge.release import ReleaseBundle

_T = TypeVar("_T")
_JSON: TypeAdapter[JsonValue] = TypeAdapter(JsonValue)
_CARRIED_PARTS = TypeAdapter(list[CarriedParts])
_JSON_OBJECT = TypeAdapter(dict[str, JsonValue])
_SOURCE = TypeAdapter(dict[str, str])
_OUTPUTS = TypeAdapter(dict[str, ArtifactRef])
_SQLITE_MAX_INT = 2**63 - 1


class RunSummary(Record):
    run_id: str
    pipeline: str | None
    plan_key: str
    status: str
    cancel_requested: bool
    updated_at: str
    created_at: str | None = None
    identity_version: int | None = None


class ResultRecord(Record):
    task_key: str
    outputs: dict[str, ArtifactRef]
    run_id: str | None = None
    step: str | None = None
    attempt_id: str | None = None
    result_id: int | None = None
    origin_id: int | None = None
    location_id: int | None = None
    # The folder that the output paths start from, if it is not the workspace's `artifacts`.
    store: str | None = None
    # The storage at a provider that the output paths start from.
    location: dict[str, JsonValue] | None = None
    receipt: dict[str, JsonValue] | None = None
    reusable: bool | None = None
    accepted_at: str | None = None
    invalid_at: str | None = None
    invalid_reason: str | None = None
    migrated: bool | None = None


class AttemptRecord(Record):
    attempt_id: str
    run_id: str
    step: str
    task_key: str
    status: str
    error: str | None
    created_at: str
    updated_at: str
    cause: str | None = None
    inputs: dict[str, JsonValue] | None = None
    adapter: str | None = None
    location_id: int | None = None
    request: dict[str, JsonValue] | None = None
    start_by: str | None = None
    deadline: str | None = None
    provider_ids: tuple[dict[str, JsonValue], ...] | None = None
    observed: dict[str, JsonValue] | None = None
    outcome_class: str | None = None
    outcome: dict[str, JsonValue] | None = None
    cancel_reason: str | None = None
    ended_at: str | None = None
    log_path: str | None = None
    # The storage at a provider that the attempt writes to.
    location: dict[str, JsonValue] | None = None


class StepRecord(Record):
    name: str
    status: str
    task_key: str | None
    attempt_id: str | None
    result: ResultRecord | None
    attempts: tuple[AttemptRecord, ...]
    # Only a step with ``each`` whose list is known has parts.
    parts: PartsRecord | None = Field(default=None, exclude_if=lambda value: value is None)


class PartsRecord(Record):
    """The parts of a step with ``each``.

    ``first`` has the position of the first equal value for each value. Equal values share one
    part. ``records`` has each part under its name, such as ``clean:17``.
    """

    values: tuple[JsonValue, ...]
    first: tuple[int, ...]
    records: dict[str, StepRecord]

    def counts(self) -> dict[str, int]:
        """Count the values by the status of their part."""
        return dict(sorted(Counter(part.status for part in self.at_positions()).items()))

    def at_positions(self) -> tuple[StepRecord, ...]:
        """Return the part of every value. A part can be there more than once."""
        by_position = {part_position(name): part for name, part in self.records.items()}
        return tuple(by_position[position] for position in self.first)

    def value(self, name: str) -> JsonValue:
        return self.values[part_position(name)]

    def unfinished(self) -> tuple[StepRecord, ...]:
        """Return the parts that started and have no valid result, in the order of the list."""
        return tuple(
            part for part in self.records.values() if part.attempts and part.status != "succeeded"
        )


class CarriedPartsRecord(Record):
    """How many values of a step with ``each`` have a result that the user carried."""

    # The run that the user named.
    run_id: str
    reason: str
    taken: int
    values: int


class RunRecord(RunSummary):
    plan: dict[str, JsonValue]
    source: dict[str, str] | None
    details: dict[str, JsonValue] | None
    steps: dict[str, StepRecord]

    def known_step(self, name: str) -> StepRecord:
        """Return a step, or raise an error that names a close one."""
        refuse_part_name(name)
        if name not in self.steps:
            raise UnknownStep(
                f"Unknown pipeline step: {name} in run {self.run_id}", name, self.steps
            )
        return self.steps[name]

    def part(self, step: str, position: int) -> StepRecord:
        """Return the part of a step with ``each`` at a position of its list.

        Equal values share the part at the first position, so its name can have another number.
        """
        parts = self.known_step(step).parts
        name = choose_part(
            step,
            position,
            None if parts is None else [part.name for part in parts.at_positions()],
            run_id=self.run_id,
            has_each="each" in (self.plan_entry(step) or {}),
        )
        assert parts is not None  # A step without a known list was refused.
        return parts.records[name]

    def plan_entry(self, step: str) -> dict[str, JsonValue] | None:
        """Read what the saved plan says about a step."""
        steps = self.plan.get("steps")
        entry = steps.get(step) if isinstance(steps, dict) else None
        return entry if isinstance(entry, dict) else None

    def carry_choice(self, step: str) -> CarriedResult | None:
        """Read the result that the user chose for a step instead of a run of the step.

        ``step`` can also name a part. Its choice has the run that the user named.
        """
        if is_part(step):
            result = self.part(owning_step(step), part_position(step)).result
            for item in self._parts_choice(owning_step(step)):
                if result is not None and result.task_key in item.results:
                    return CarriedResult(
                        run_id=item.run_id,
                        step=step,
                        attempt_id=item.results[result.task_key],
                        task_key=result.task_key,
                        reason=item.reason,
                    )
            return None
        choice = (self.plan_entry(step) or {}).get("carried")
        return None if choice is None else CarriedResult.model_validate(choice)

    def _parts_choice(self, step: str) -> list[CarriedParts]:
        choice = (self.plan_entry(step) or {}).get("carried_parts")
        return _CARRIED_PARTS.validate_python(choice or [])

    def carried_parts(self, step: str) -> CarriedPartsRecord | None:
        """Count the parts with a carried result, or return None if no part has one."""
        choice = self._parts_choice(step)
        parts = self.steps[step].parts
        chosen = {key for item in choice for key in item.results}
        results = [part.result for part in parts.at_positions()] if parts is not None else []
        taken = sum(result is not None and result.task_key in chosen for result in results)
        if not taken:
            return None
        return CarriedPartsRecord(
            run_id=choice[0].run_id,
            reason=choice[0].reason,
            taken=taken,
            values=len(results),
        )

    def carried(self, step: str) -> CarriedResult | None:
        """Read which carried result a step has, with the run that made it, or None."""
        return None if self.steps[step].result is None else self.carry_choice(step)

    def steps_in_plan_order(self) -> tuple[StepRecord, ...]:
        """Recover the compiler's sorted dependency layers from the saved plan."""
        saved = self.plan.get("steps")
        if not isinstance(saved, dict):
            return tuple(self.steps.values())

        graph: TopologicalSorter[str] = TopologicalSorter()
        for name in self.steps:
            entry = saved.get(name)
            needs = entry.get("needs") if isinstance(entry, dict) else None
            dependencies = (
                [item for item in needs if isinstance(item, str) and item in self.steps]
                if isinstance(needs, list)
                else []
            )
            graph.add(name, *dependencies)
        try:
            graph.prepare()
        except CycleError:
            return tuple(self.steps.values())

        ordered: list[StepRecord] = []
        while graph.is_active():
            ready = sorted(graph.get_ready())
            ordered.extend(self.steps[name] for name in ready)
            graph.done(*ready)
        return tuple(ordered)


class LogRecord(Record):
    sequence: int
    run_id: str
    step: str | None
    event: str
    detail: str
    created_at: str
    attempt_id: str | None = None


def _has_details(db: sqlite3.Connection) -> bool:
    return (
        db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='run_details'"
        ).fetchone()
        is not None
    )


def _run_projection(version: int, has_details: bool) -> str:
    details = (
        "run_details"
        if has_details
        else "(SELECT NULL AS run_id, NULL AS pipeline, NULL AS source_json, NULL AS details_json)"
    )
    if version == 1:
        # Without details the run came from an older Forge, which can still drive it.
        columns = "NULL AS created_at, NULL AS identity_version"
        driven_by_marker = "details.run_id IS NOT NULL"
        invalid = "0"
    else:
        columns = "created_at, identity_version"
        driven_by_marker = "1"
        invalid = """
            status = 'succeeded' AND EXISTS (
                SELECT 1 FROM tasks JOIN results USING (result_id)
                WHERE tasks.run_id = runs.run_id AND invalid_at IS NOT NULL)
        """
    return f"""
        SELECT runs.rowid AS position, runs.run_id, plan_key, plan_json, cancel_requested,
               updated_at, {columns}, pipeline, source_json, details_json,
               CASE WHEN {driven_by_marker} AND runs.run_id IS NOT ?
                         AND status IN ('running', 'cancelling') THEN 'interrupted'
                    WHEN {invalid} THEN 'invalid' ELSE status END AS status
        FROM runs LEFT JOIN {details} AS details USING (run_id)
    """


def _run_summary(row: sqlite3.Row) -> RunSummary:
    return RunSummary(
        run_id=row["run_id"],
        pipeline=row["pipeline"],
        plan_key=row["plan_key"],
        status=row["status"],
        cancel_requested=bool(row["cancel_requested"]),
        updated_at=row["updated_at"],
        created_at=row["created_at"],
        identity_version=row["identity_version"],
    )


def _json(row: sqlite3.Row, column: str) -> JsonValue:
    return None if row[column] is None else _JSON.validate_json(row[column])


def _remote_location(kind: str, identity: str | None) -> dict[str, JsonValue] | None:
    if kind == "local":
        return None
    return {"kind": kind, **_JSON_OBJECT.validate_json(identity or "{}")}


def _result(row: sqlite3.Row) -> ResultRecord:
    columns = dict(row)
    columns["location"] = _remote_location(row["kind"], row["identity_json"])
    # Files that state version 1 saved have a location without an identity.
    path = json.loads(columns["identity_json"] or "{}").get("path", "artifacts")
    columns["store"] = None if path == "artifacts" else path
    return ResultRecord.model_validate(
        {name: columns[name] for name in ResultRecord.model_fields if name in columns}
        | {"outputs": _json(row, "outputs_json"), "receipt": _json(row, "receipt_json")}
    )


def _attempt(row: sqlite3.Row) -> AttemptRecord:
    # Version 2 keeps the structured fields as JSON, in columns with this ending.
    return AttemptRecord.model_validate(
        {
            name.removesuffix("_json"): _json(row, name) if name.endswith("_json") else row[name]
            for name in row.keys()
        }
    )


def _log_path(folder: Path, attempt: AttemptRecord, stores: Mapping[int | None, str]) -> str | None:
    """Find what the last start of a step printed. A step in the Forge process has no file."""
    store_identity = stores.get(attempt.location_id)
    if attempt.adapter in (None, IN_PROCESS) or store_identity is None:
        return None
    store = folder / json.loads(store_identity)["path"]
    logs = (store / "attempts" / attempt.attempt_id).glob("gen-*/log.txt")
    try:
        return str(max(logs, key=lambda path: path.stat().st_mtime_ns, default="")) or None
    except OSError:
        # The log is no proof of anything, so the rest of the run stays readable without it.
        return None


def _steps(
    db: sqlite3.Connection, run_id: str, folder: Path, *, interrupted: bool
) -> dict[str, StepRecord]:
    """Read the steps of a run, each with its parts."""
    rows = _task_records(db, run_id, folder, interrupted=interrupted)
    steps = {name: row for name, row in rows.items() if not is_part(name)}
    for step, saved in part_lists(db, run_id).items():
        records = {name: rows[name] for name in dict.fromkeys(saved.names(step))}
        parts = PartsRecord(values=saved.values, first=saved.first, records=records)
        steps[step] = steps[step].model_copy(
            update={"parts": parts, "status": _status_with_parts(steps[step], parts)}
        )
    return steps


def _status_with_parts(step: StepRecord, parts: PartsRecord) -> str:
    """A step is not interrupted while jobs of its parts go on at a provider."""
    going_on = any(part.status in {"running", "cancelling"} for part in parts.records.values())
    return "running" if step.status == "interrupted" and going_on else step.status


def _task_records(
    db: sqlite3.Connection, run_id: str, folder: Path, *, interrupted: bool
) -> dict[str, StepRecord]:
    version = state_version(db)
    stores: dict[int | None, str] = {}
    remote: dict[int | None, dict[str, JsonValue]] = {}
    if version != 1:
        for number, kind, identity in db.execute(
            "SELECT location_id, kind, identity_json FROM locations WHERE identity_json IS NOT NULL"
        ):
            if location := _remote_location(kind, identity):
                remote[number] = location
            else:
                stores[number] = identity
    attempts: dict[str, list[AttemptRecord]] = defaultdict(list)
    for row in db.execute("SELECT * FROM attempts WHERE run_id=? ORDER BY rowid", (run_id,)):
        attempt = _attempt(row)
        found = {
            "log_path": _log_path(folder, attempt, stores),
            "location": remote.get(attempt.location_id),
        }
        attempts[row["step"]].append(attempt.model_copy(update=found))

    results = {}
    if version != 1:
        for row in db.execute(
            "SELECT results.*, kind, identity_json FROM results JOIN locations USING (location_id) "
            "WHERE result_id IN (SELECT result_id FROM tasks WHERE run_id=?)",
            (run_id,),
        ):
            results[row["result_id"]] = _result(row)

    steps = {}
    for row in db.execute("SELECT * FROM tasks WHERE run_id=? ORDER BY name", (run_id,)):
        name, status = row["name"], row["status"]
        result = None
        if version != 1:
            result = results.get(row["result_id"])
        elif row["outputs_json"] is not None:
            result = ResultRecord(
                task_key=row["task_key"],
                outputs=_OUTPUTS.validate_json(row["outputs_json"]),
                run_id=run_id,
                step=name,
                attempt_id=row["attempt_id"],
            )
        if result is not None and result.invalid_at is not None:
            status = "invalid"
        elif (
            interrupted
            and status in {"running", "cancelling"}
            # A job at a provider goes on without Forge.
            and not any(a.attempt_id == row["attempt_id"] and a.location for a in attempts[name])
        ):
            status = "interrupted"
        steps[name] = StepRecord(
            name=name,
            status=status,
            task_key=row["task_key"],
            attempt_id=row["attempt_id"],
            result=result,
            attempts=tuple(attempts[name]),
        )
    return steps


def _run_record(
    db: sqlite3.Connection, projection: str, active: str | None, folder: Path, run_id: str
) -> RunRecord:
    row = db.execute(f"SELECT * FROM ({projection}) WHERE run_id=?", (active, run_id)).fetchone()
    if row is None:
        raise UnknownRun(run_id)
    summary = _run_summary(row)
    return RunRecord(
        **summary.model_dump(),
        plan=_JSON_OBJECT.validate_json(row["plan_json"]),
        source=_SOURCE.validate_json(row["source_json"]) if row["source_json"] else None,
        details=_JSON_OBJECT.validate_json(row["details_json"]) if row["details_json"] else None,
        steps=_steps(db, run_id, folder, interrupted=summary.status == "interrupted"),
    )


def _validate_log_page(after: int, limit: int) -> None:
    if type(after) is not int or not 0 <= after <= _SQLITE_MAX_INT:
        raise ValueError("Log cursor must be a nonnegative SQLite integer")
    if type(limit) is not int or not 1 <= limit <= _SQLITE_MAX_INT:
        raise ValueError("Log limit must be a positive SQLite integer")


def _log_events(
    db: sqlite3.Connection, run_id: str, step: str | None, after: int, limit: int
) -> tuple[LogRecord, ...]:
    rows = db.execute(
        "SELECT * FROM events WHERE run_id=? AND sequence>? "
        "AND (? IS NULL OR step=?) ORDER BY sequence LIMIT ?",
        (run_id, after, step, step, limit),
    )
    return tuple(LogRecord.model_validate(dict(row)) for row in rows)


def _log_run(
    db: sqlite3.Connection, projection: str, active: str | None, run_id: str
) -> RunSummary:
    row = db.execute(f"SELECT * FROM ({projection}) WHERE run_id=?", (active, run_id)).fetchone()
    if row is None:
        raise UnknownRun(run_id)
    return _run_summary(row)


def _output_of_a_part(step: str, *, empty: bool) -> str:
    message = f"Step {step!r} runs once for each value of a list, and each part has its own output"
    if empty:
        return f"{message}. The list was empty"
    return f"{message}. Choose one with --part, such as --part 0. forge show RUN names those that failed"


def _check_log_step(db: sqlite3.Connection, run_id: str, step: str) -> None:
    names = [
        row[0]
        for row in db.execute("SELECT name FROM tasks WHERE run_id=? ORDER BY name", (run_id,))
    ]
    if step not in names:
        steps = tuple(name for name in names if not is_part(name))
        raise UnknownStep(
            f"Unknown pipeline step: {step} in run {run_id}. Valid steps: {', '.join(steps) or 'none'}",
            step,
            steps,
        )


def allowed_profile(
    path: str | Path | None, action: str, *, allow_modal: bool, allow_vast: bool
) -> ComputeProfile | None:
    """Load the profile of a call that uses saved files, if the user allowed its provider."""
    allowed = {"modal": allow_modal, "vast": allow_vast}
    profile = None if path is None else load_profile(path)
    if profile is None:
        provider = next((name for name, allows in allowed.items() if allows), None)
        if provider is None:
            return None
    elif allowed.get(profile.provider):
        return profile
    else:
        provider = profile.provider
    rules = require_provider_rules(provider)
    raise ValueError(
        f"{action} on {rules.label} needs both a profile and {rules.approval_parameter}. "
        f"On the command line, add --profile FILE {rules.approval_flag}"
    )


class Workspace:
    """Work with saved runs and releases in an existing local workspace."""

    def __init__(self, path: str | Path) -> None:
        self._state = StateStore(path)
        self._state.read_snapshot(lambda db: db.execute("SELECT 1 FROM runs LIMIT 1").fetchone())

    def _read_runs(self, query: Callable[[sqlite3.Connection, str, str | None], _T]) -> _T:
        def read(db: sqlite3.Connection, *, recheck: bool) -> tuple[_T, bool]:
            has_details = _has_details(db)
            active = active_run_id(self._state.workspace) if has_details else None
            result = query(db, _run_projection(state_version(db), has_details), active)
            # Another run's row can be old. Its controller may have finished in between.
            stale = (
                recheck
                and has_details
                and db.execute(
                    "SELECT 1 FROM runs WHERE status IN ('running', 'cancelling') "
                    "AND run_id IS NOT ? LIMIT 1",
                    (active,),
                ).fetchone()
            )
            return result, bool(stale)

        result, recheck = self._state.read_snapshot(lambda db: read(db, recheck=True))
        if recheck:
            # The writer may have committed a terminal status since the previous snapshot.
            result, _ = self._state.read_snapshot(lambda db: read(db, recheck=False))
        return result

    def runs(
        self,
        limit: int = 50,
        before: str | None = None,
        pipeline: str | None = None,
        status: str | None = None,
    ) -> tuple[RunSummary, ...]:
        """List runs in reverse registration order, using a run ID as the page cursor."""
        if type(limit) is not int or not 1 <= limit <= _SQLITE_MAX_INT:
            raise ValueError("Run limit must be a positive SQLite integer")

        def query(
            db: sqlite3.Connection, projection: str, active: str | None
        ) -> tuple[RunSummary, ...]:
            position = None
            if before is not None:
                row = db.execute("SELECT rowid FROM runs WHERE run_id=?", (before,)).fetchone()
                if row is None:
                    raise UnknownRun(before)
                position = row[0]
            rows = db.execute(
                f"""
                WITH catalog AS ({projection})
                SELECT run_id, pipeline, plan_key, status, cancel_requested, updated_at,
                       created_at, identity_version
                FROM catalog WHERE (? IS NULL OR position < ?)
                   AND (? IS NULL OR pipeline = ?) AND (? IS NULL OR status = ?)
                ORDER BY position DESC LIMIT ?
                """,
                (active, position, position, pipeline, pipeline, status, status, limit),
            )
            return tuple(_run_summary(row) for row in rows)

        return self._read_runs(query)

    def run(self, run_id: str) -> RunRecord:
        """Read one run with its saved plan, details, steps and attempts."""

        return self._read_runs(
            lambda db, projection, active: _run_record(
                db, projection, active, self._state.workspace, run_id
            )
        )

    def result(
        self,
        run_id: str,
        step: str,
        *,
        output: str | None = None,
        part: int | None = None,
        profile: str | Path | None = None,
        allow_modal: bool = False,
        allow_vast: bool = False,
    ) -> ArtifactValue:
        """Verify and open one saved output without loading the pipeline."""
        from mivern_forge.saved_results import _open_result, _select_result

        selected = _select_result(self.run(run_id), step, output=output, part=part)
        return _open_result(
            self._state, selected, profile=profile, allow_modal=allow_modal, allow_vast=allow_vast
        )

    def compare(
        self,
        run_a: str,
        run_b: str,
        *,
        step: str | None = None,
        profile: str | Path | None = None,
        allow_modal: bool = False,
        allow_vast: bool = False,
    ) -> RunComparison:
        """Compare saved evaluations and verify their files."""
        loaded = allowed_profile(
            profile, "Reading an evaluation", allow_modal=allow_modal, allow_vast=allow_vast
        )
        folder = self._state.workspace

        def query(
            db: sqlite3.Connection, projection: str, active: str | None
        ) -> tuple[RunRecord, RunRecord]:
            return (
                _run_record(db, projection, active, folder, run_a),
                _run_record(db, projection, active, folder, run_b),
            )

        a, b = self._read_runs(query)
        return compare_runs(folder, a, b, step=step, profile=loaded)

    def rank(
        self,
        *run_ids: str,
        step: str | None = None,
        metric: str | None = None,
        scope: str | None = None,
        profile: str | Path | None = None,
        allow_modal: bool = False,
        allow_vast: bool = False,
    ) -> RunRanking:
        """Rank verified evaluations from several runs or the parts of one run."""
        if not run_ids:
            raise ValueError("Ranking needs at least one saved run ID")
        loaded = allowed_profile(
            profile, "Reading an evaluation", allow_modal=allow_modal, allow_vast=allow_vast
        )
        folder = self._state.workspace

        def query(
            db: sqlite3.Connection, projection: str, active: str | None
        ) -> tuple[RunRecord, ...]:
            return tuple(_run_record(db, projection, active, folder, run_id) for run_id in run_ids)

        runs = self._read_runs(query)
        return rank_runs(folder, runs, step=step, metric=metric, scope=scope, profile=loaded)

    def release(
        self,
        run_id: str,
        *,
        card: str | Path,
        model: str | None = None,
        dataset: str | None = None,
        evaluation: str | None = None,
        include: Sequence[str] = (),
        card_only: bool = False,
        profile: str | Path | None = None,
        allow_modal: bool = False,
        allow_vast: bool = False,
    ) -> ReleaseBundle:
        """Build and save a checked local bundle from a successful run."""
        from mivern_forge.release import build_release

        loaded = allowed_profile(
            profile, "Reading a release artifact", allow_modal=allow_modal, allow_vast=allow_vast
        )
        return build_release(
            self,
            self._state,
            run_id,
            model=model,
            dataset=dataset,
            evaluation=evaluation,
            card=Path(card),
            include=include,
            card_only=card_only,
            profile=loaded,
        )

    def open_release(self, release_id: str) -> ReleaseBundle:
        """Open a saved release and verify its record, card and artifact."""
        from mivern_forge.release import read_bundle, verify_bundle_payload

        bundle, _ = read_bundle(self._state.workspace, release_id)
        verify_bundle_payload(self, self._state, bundle)
        return bundle

    def releases(
        self,
        *,
        on_damage: Callable[[ValueError], None] | None = None,
    ) -> tuple[ReleaseBundle, ...]:
        """List the saved releases, newest first, after a check of their records and cards.

        Raise ValueError for a damaged release, or call ``on_damage`` with the error if it is given.
        """
        from mivern_forge.release import list_bundles

        return list_bundles(self._state.workspace, on_damage=on_damage)

    def override_finding(
        self, release_id: str, finding_id: str, *, to: str, reason: str, public: bool = False
    ) -> PublishOverride:
        """Accept one finding of a release for one Hub repository, with a reason."""
        from mivern_forge.publishing import override_finding

        override, _ = override_finding(
            self, self._state, release_id, finding_id, to=to, reason=reason, public=public
        )
        return override

    def preview_publish(self, release_id: str, *, to: str, public: bool = False) -> PublishPreview:
        """Show what a publish to a Hub repository would change, without a change on the Hub."""
        from mivern_forge.publishing import preview_release

        return preview_release(self, self._state, release_id, to=to, public=public)

    def publish(self, preview: PublishPreview) -> PublishReceipt:
        """Send exactly what the preview shows. Raise if a fact in it changed."""
        from mivern_forge.publishing import publish_release

        return publish_release(
            self,
            self._state,
            preview.release_id,
            to=preview.repo_id,
            public=preview.visibility == "public",
            confirm=preview.code,
        )

    def publishes(self, release_id: str | None = None) -> tuple[PublishRecord, ...]:
        """List the saved publishes of all releases or of one full release ID, oldest first."""
        from mivern_forge.publishing import list_publishes

        return list_publishes(self, release_id)

    def preview_prune(
        self,
        runs: Sequence[str] = (),
        *,
        profile: str | Path | None = None,
        allow_modal: bool = False,
        allow_vast: bool = False,
    ) -> PrunePreview:
        """List working copies, checkpoints and temporary files that nothing needs.

        Without ``runs`` the list covers every run. This changes nothing.
        """
        from mivern_forge.pruning_delete import preview_prune

        loaded = allowed_profile(
            profile, "Looking at files", allow_modal=allow_modal, allow_vast=allow_vast
        )
        storage = None if loaded is None else named_storage(loaded)
        return preview_prune(self._state, runs, storage)

    def prune(self, preview: PrunePreview) -> PruneReport:
        """Delete exactly what the preview lists. Raise ValueError if the list changed."""
        from mivern_forge.pruning_delete import prune

        return prune(self._state, preview.runs, preview.storage, confirm=preview.code)

    def reusable(self, result_key: str) -> ResultRecord | None:
        """Read the result that a new run would try to reuse, before it verifies the files."""

        def query(db: sqlite3.Connection) -> ResultRecord | None:
            if state_version(db) != 1:
                row = next(reusable_rows(db, result_key), None)
                return None if row is None else _result(row)
            outputs = cached_outputs(db, result_key)
            if outputs is None:
                return None
            return ResultRecord(
                task_key=result_key, outputs=_OUTPUTS.validate_json(outputs), reusable=True
            )

        return self._state.read_snapshot(query)

    def _made_in(self, result: ResultRecord) -> str | None:
        """Return the run that executed a result, which another run can reuse."""

        def query(db: sqlite3.Connection) -> str | None:
            row = db.execute(
                "SELECT run_id FROM results WHERE result_id=?", (result.origin_id,)
            ).fetchone()
            return None if row is None else row[0]

        return result.run_id if result.origin_id is None else self._state.read_snapshot(query)

    def _step_output(
        self, run_id: str, step: str, *, attempt_id: str | None = None
    ) -> tuple[RunSummary, AttemptRecord, dict[str, JsonValue] | None]:
        """Find the attempt that printed the output of a step, or read a known one again."""

        def query(
            db: sqlite3.Connection, projection: str, active: str | None
        ) -> tuple[RunSummary, AttemptRecord, dict[str, JsonValue] | None, str | None]:
            run = _log_run(db, projection, active, run_id)
            version = state_version(db)
            selected = attempt_id
            if selected is None:
                task = db.execute(
                    "SELECT * FROM tasks WHERE run_id=? AND name=?", (run_id, step)
                ).fetchone()
                if task is None:
                    _check_log_step(db, run_id, step)
                    raise AssertionError("Step disappeared in a read snapshot")
                if (saved_list := part_lists(db, run_id).get(step)) is not None:
                    raise ValueError(_output_of_a_part(step, empty=not saved_list.values))
                selected = task["attempt_id"]
                if version == 1 and task["outputs_json"]:
                    selected = _made_by(task["outputs_json"])
                elif version != 1 and task["result_id"] is not None:
                    producer = db.execute(
                        "SELECT attempt_id FROM results WHERE result_id=("
                        "SELECT COALESCE(origin_id, result_id) FROM results WHERE result_id=?)",
                        (task["result_id"],),
                    ).fetchone()
                    selected = producer[0] if producer else None
                elif selected is None:
                    last = db.execute(
                        "SELECT attempt_id FROM attempts WHERE run_id=? AND step=? "
                        "ORDER BY rowid DESC LIMIT 1",
                        (run_id, step),
                    ).fetchone()
                    selected = last[0] if last else None
                    if selected is None and task["status"] == "pending":
                        if run.status in {"running", "cancelling"}:
                            raise ValueError(
                                f"Step {step!r} has not started. "
                                "forge logs RUN --follow shows when it starts"
                            )
                        raise ValueError(f"Step {step!r} did not start in run {run_id!r}")

            row = db.execute("SELECT * FROM attempts WHERE attempt_id=?", (selected,)).fetchone()
            if row is None:
                raise ValueError(
                    f"Forge did not record the attempt that printed output for step {step!r}"
                )
            attempt = _attempt(row)
            if attempt.run_id != run_id:
                run = _log_run(db, projection, active, attempt.run_id)
            if version == 1:
                return run, attempt.model_copy(update={"adapter": IN_PROCESS}), None, None

            location = db.execute(
                "SELECT kind, identity_json FROM locations WHERE location_id=?",
                (attempt.location_id,),
            ).fetchone()
            remote = _remote_location(*location)
            local = location["identity_json"] if remote is None else None
            attempt = attempt.model_copy(update={"location": remote})
            receipt = None
            if remote is not None:
                saved = db.execute(
                    "SELECT receipt_json FROM results WHERE attempt_id=? AND receipt_json IS NOT NULL "
                    "ORDER BY result_id DESC LIMIT 1",
                    (attempt.attempt_id,),
                ).fetchone()
                if saved is not None:
                    receipt = _JSON_OBJECT.validate_json(saved[0])
            return run, attempt, receipt, local

        run, attempt, receipt, local = self._read_runs(query)
        if local is not None:
            # File reads must not extend the SQLite snapshot.
            path = _log_path(self._state.workspace, attempt, {attempt.location_id: local})
            attempt = attempt.model_copy(update={"log_path": path})
        return run, attempt, receipt

    def _log_page(
        self, run_id: str, step: str | None, after: int, limit: int | None
    ) -> tuple[RunSummary, tuple[LogRecord, ...]]:
        """Read events together with the state of the run. A misspelled step is an error."""
        limit = _SQLITE_MAX_INT if limit is None else limit
        _validate_log_page(after, limit)

        def query(
            db: sqlite3.Connection, projection: str, active: str | None
        ) -> tuple[RunSummary, tuple[LogRecord, ...]]:
            run = _log_run(db, projection, active, run_id)
            if step is not None:
                _check_log_step(db, run_id, step)
            return run, _log_events(db, run_id, step, after, limit)

        return self._read_runs(query)

    def logs(
        self, run_id: str, step: str | None = None, after: int = 0, limit: int = 100
    ) -> tuple[LogRecord, ...]:
        """Read events in sequence order, starting after the supplied sequence number."""
        _validate_log_page(after, limit)

        def query(db: sqlite3.Connection) -> tuple[LogRecord, ...]:
            if db.execute("SELECT 1 FROM runs WHERE run_id=?", (run_id,)).fetchone() is None:
                raise UnknownRun(run_id)
            if step is not None:
                _check_log_step(db, run_id, step)
            return _log_events(db, run_id, step, after, limit)

        return self._state.read_snapshot(query)
