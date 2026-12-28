"""Rank verified scores from saved runs or from the parts of one run."""

from __future__ import annotations

import sqlite3
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from pydantic import Field, JsonValue

from mivern_forge.comparison import (
    _carried_steps,
    _compare_score,
    _evaluation_contracts,
    _read_step,
    _Saved,
    _scores,
    _shared_reasons,
)
from mivern_forge.compute.profile import ComputeProfile
from mivern_forge.compute.targets import Targets
from mivern_forge.evaluation import Score
from mivern_forge.pipeline.artifacts import Record, ordered_bytes
from mivern_forge.pipeline.evaluation import EVALUATION_PORT
from mivern_forge.pipeline.parts import first_list, part_position
from mivern_forge.suggestions import UnknownStep
from mivern_forge.tracked_files import TrackedFile, tracked_files

if TYPE_CHECKING:
    from mivern_forge.workspace import RunRecord, StepRecord


class RankedEntry(Record):
    run_id: str
    part: int | None
    rank: int | None
    inputs: dict[str, JsonValue]
    scores: tuple[Score, ...]
    reasons: tuple[str, ...]
    read_failed: bool
    code_sha256: str | None
    code_changed: bool
    tracked_files: dict[str, TrackedFile] = Field(
        default_factory=dict, exclude_if=lambda value: not value
    )


class RankingCarry(Record):
    run_id: str
    step: str
    source_run_id: str
    source_step: str
    # For a step with ``each``, how many of its values took a result.
    parts: int | None = Field(default=None, exclude_if=lambda value: value is None)
    values: int | None = Field(default=None, exclude_if=lambda value: value is None)


class RunRanking(Record):
    run_ids: tuple[str, ...]
    step: str | None
    metric: str | None
    scope: str | None
    reference_part: int | None
    entries: tuple[RankedEntry, ...]
    notices: tuple[str, ...]
    carried: tuple[RankingCarry, ...]


@dataclass(frozen=True)
class _Entry:
    run_id: str
    part: int | None
    record: StepRecord | None
    inputs: dict[str, JsonValue]
    tracked_files: dict[str, TrackedFile]
    has_each: bool = False


@dataclass(frozen=True)
class _Reading:
    saved: _Saved | None
    scores: dict[tuple[str, str], Score]
    reason: str | None = None
    failed: bool = False


def _evaluation_step(run: RunRecord, step: str, record: StepRecord) -> bool:
    operation = (run.plan_entry(step) or {}).get("operation")
    outputs = operation.get("outputs") if isinstance(operation, dict) else None
    if isinstance(outputs, dict) and any(
        isinstance(port, dict) and port.get("contract") == EVALUATION_PORT.contract
        for port in outputs.values()
    ):
        return True
    records = record.parts.records.values() if record.parts is not None else (record,)
    return any(
        item.result is not None
        and any(ref.contract == EVALUATION_PORT.contract for ref in item.result.outputs.values())
        for item in records
    )


def _select_step(runs: tuple[RunRecord, ...], requested: str | None) -> str | None:
    parts = len(runs) == 1
    evaluations = [
        {
            name: "each" in (run.plan_entry(name) or {}) or record.parts is not None
            for name, record in run.steps.items()
            if _evaluation_step(run, name, record)
        }
        for run in runs
    ]
    by_run = [{name for name, each in steps.items() if each == parts} for steps in evaluations]
    names: set[str] = set().union(*by_run)
    if requested is None:
        choices = sorted(by_run[0] or names)
        if len(choices) == 1:
            return choices[0]
        if choices:
            raise ValueError(
                f"Several evaluation steps are available. Choose --step from: {', '.join(choices)}"
            )
    elif requested in names:
        return requested

    if not parts:
        each_steps = {name for steps in evaluations for name, each in steps.items() if each}
        each_step = min(each_steps, default=None) if requested is None else requested
        if each_step in each_steps:
            raise ValueError(f"Step {each_step!r} uses each. Supply one run ID to rank its parts")
    if requested is not None and (names or not any(requested in run.steps for run in runs)):
        advice = (
            f"Choose --step from: {', '.join(sorted(names))}"
            if names
            else "Choose an evaluation step"
        )
        raise UnknownStep(
            f"No score matches step {requested!r}. {advice}", requested, sorted(names)
        )

    if parts:
        raise ValueError(
            "Ranking one run needs an evaluation step with each. "
            "Choose such a step or supply more run IDs"
        )
    return requested


def _plan_inputs(run: RunRecord) -> dict[str, JsonValue]:
    inputs: dict[str, JsonValue] = {}
    for step in run.steps:
        entry = run.plan_entry(step) or {}
        each = entry.get("each")
        if isinstance(each, dict):
            inputs.update(
                (f"{step}.{name}", value) for name, value in each.items() if isinstance(value, list)
            )
        params = entry.get("params")
        if not isinstance(params, dict):
            continue
        if "callable" in params:
            params = params.get("binding")
            if not isinstance(params, dict):
                continue
        upstream = entry.get("inputs")
        inputs.update(
            (f"{step}.{name}", value)
            for name, value in params.items()
            if not isinstance(upstream, dict) or name not in upstream
        )
    return inputs


def _tracked_inputs(run: RunRecord, step: str | None = None) -> dict[str, TrackedFile]:
    """Name each tracked file like the plan input that holds its digest."""
    inputs = _plan_inputs(run)
    return {
        f"{name}.source" if f"{name}.source" in inputs else f"{name}.sha256": file
        for name, file in tracked_files(run, step).items()
    }


def _entries(runs: tuple[RunRecord, ...], step: str | None) -> list[_Entry]:
    if len(runs) > 1:
        return [
            _Entry(
                run.run_id,
                None,
                run.steps.get(step) if step is not None else None,
                _plan_inputs(run),
                _tracked_inputs(run),
                has_each=step is not None and "each" in (run.plan_entry(step) or {}),
            )
            for run in runs
        ]
    (run,) = runs
    assert step is not None
    steps = run.plan["steps"]
    assert isinstance(steps, dict)
    listed_by, parameter, _ = first_list(steps, step)
    parts = run.steps[step].parts
    if parts is None:
        raise ValueError(f"The list of step {step!r} is not known yet. Run the step first")
    if not parts.records:
        raise ValueError(f"The list of step {step!r} is empty. Give each at least one value")
    files = _tracked_inputs(run, step)
    return [
        _Entry(
            run.run_id,
            part_position(part.name),
            part,
            {f"{listed_by}.{parameter}": parts.value(part.name)},
            files,
        )
        for part in sorted(parts.records.values(), key=lambda part: part_position(part.name))
    ]


def _read_entries(
    workspace: Path, entries: list[_Entry], *, profile: ComputeProfile | None
) -> list[_Reading]:
    targets = Targets()
    contracts = _evaluation_contracts()
    readings: list[_Reading] = []
    for entry in entries:
        record = entry.record
        if record is None:
            readings.append(_Reading(None, {}, "Run has no evaluation for this ranking"))
            continue
        if entry.has_each or (entry.part is None and record.parts is not None):
            message = f"Step {record.name!r} uses each. Supply one run ID to rank its parts"
            readings.append(_Reading(None, {}, message))
            continue
        try:
            saved = _read_step(
                workspace,
                entry.run_id,
                record.name,
                record,
                profile=profile,
                targets=targets,
                contracts=contracts,
                profile_advice=". One profile must match the evaluations without local copies",
            )
        except (OSError, ValueError, RuntimeError, sqlite3.Error) as error:
            failure = f"Could not verify the evaluation. {error}"
            readings.append(_Reading(None, {}, failure, failed=True))
            continue

        reason = None
        if saved is None:
            if record.status != "succeeded":
                label = "Part" if entry.part is not None else f"Step {record.name!r}"
                reason = f"{label} status is {record.status}. It has no saved evaluation"
            else:
                reason = f"Step {record.name!r} has no saved evaluation"
        readings.append(_Reading(saved, _scores(saved), reason))
    return readings


def _select_score(
    keys: set[tuple[str, str]], metric: str | None, scope: str | None, *, read_failed: bool
) -> tuple[str | None, str | None, tuple[str, ...]]:
    if not keys:
        return metric, scope, ("No verified scores are available",)
    matching = {
        (name, area)
        for name, area in keys
        if (metric is None or name == metric) and (scope is None or area == scope)
    }
    if not matching:
        pairs = ", ".join(f"{name!r} ({area!r})" for name, area in sorted(keys))
        message = f"No score matches the selection. Choose a metric and scope from: {pairs}"
        if read_failed:
            return metric, scope, (message,)
        raise ValueError(message)

    notices: list[str] = []
    metrics = sorted({name for name, _ in matching})
    scopes = sorted({area for _, area in matching})
    if metric is None:
        if len(metrics) == 1:
            (metric,) = metrics
        else:
            notices.append(f"Choose --metric from: {', '.join(map(repr, metrics))}")
    if scope is None:
        if len(scopes) == 1:
            (scope,) = scopes
        else:
            notices.append(f"Choose --scope from: {', '.join(map(repr, scopes))}")
    return metric, scope, tuple(notices)


def _rank_rows(
    entries: list[_Entry],
    readings: list[_Reading],
    reference: _Reading | None,
    key: tuple[str, str] | None,
) -> tuple[RankedEntry, ...]:
    values: dict[str, set[bytes]] = defaultdict(set)
    for entry in entries:
        for name, value in entry.inputs.items():
            values[name].add(ordered_bytes(value))
    differing = {
        name
        for name, seen in values.items()
        if len(seen) > 1 or any(name not in entry.inputs for entry in entries)
    }
    reference_saved = reference.saved if reference is not None else None
    reference_score = (
        reference.scores.get(key) if reference is not None and key is not None else None
    )

    rows: list[tuple[float | None, RankedEntry]] = []
    for entry, reading in zip(entries, readings, strict=True):
        reasons: tuple[str, ...] = (reading.reason,) if reading.reason is not None else ()
        code = reading.saved.code_sha256 if reading.saved is not None else None
        score = reading.scores.get(key) if key is not None else None
        order = None
        if key is not None and not reasons:
            if reference is None:
                comparison = _compare_score(key, score, score, (), labels=("entry", "entry"))
                reasons = (
                    *dict.fromkeys(comparison.reasons),
                    "No part has a measured score with full coverage",
                )
            else:
                reasons = _compare_score(
                    key,
                    reference_score,
                    score,
                    _shared_reasons(reference_saved, reading.saved),
                    labels=("reference", "entry"),
                ).reasons
            if not reasons and score is not None and score.value is not None:
                order = -score.value if score.metric.higher_is_better else score.value
        row = RankedEntry(
            run_id=entry.run_id,
            part=entry.part,
            rank=None,
            inputs={name: value for name, value in entry.inputs.items() if name in differing},
            scores=tuple(reading.scores[key] for key in sorted(reading.scores)),
            reasons=reasons,
            read_failed=reading.failed,
            code_sha256=code,
            code_changed=code is not None
            and reference_saved is not None
            and code != reference_saved.code_sha256,
            tracked_files={
                name: file
                for name, file in entry.tracked_files.items()
                if entry.part is not None or name in differing
            },
        )
        rows.append((order, row))

    rows.sort(key=lambda item: (item[0] is None, item[0] or 0))
    rank = None
    previous = None
    ranked: list[RankedEntry] = []
    for position, (order, row) in enumerate(rows, start=1):
        if order is not None:
            if previous != order:
                rank = position
            row = row.model_copy(update={"rank": rank})
        ranked.append(row)
        previous = order
    return tuple(ranked)


def rank_runs(
    workspace: Path,
    runs: tuple[RunRecord, ...],
    *,
    step: str | None,
    metric: str | None,
    scope: str | None,
    profile: ComputeProfile | None,
) -> RunRanking:
    step = _select_step(runs, step)
    entries = _entries(runs, step)
    readings = _read_entries(workspace, entries, profile=profile)
    keys = {key for reading in readings for key in reading.scores}
    metric, scope, notices = _select_score(
        keys, metric, scope, read_failed=any(reading.failed for reading in readings)
    )
    key = (metric, scope) if metric is not None and scope is not None and not notices else None
    reference_index: int | None = 0
    if len(runs) == 1:
        reference_index = next(
            (
                index
                for index, reading in enumerate(readings)
                if key is not None
                and (score := reading.scores.get(key)) is not None
                and score.value is not None
                and score.evaluated == score.expected
            ),
            None,
        )
    reference = readings[reference_index] if reference_index is not None else None
    ranked = _rank_rows(entries, readings, reference, key)
    carried = tuple(
        RankingCarry(
            run_id=run.run_id,
            step=carry.step,
            source_run_id=carry.run_id,
            source_step=carry.made_by_step,
            parts=carry.parts,
            values=carry.values,
        )
        for run in runs
        for carry in _carried_steps(run)
    )
    return RunRanking(
        run_ids=tuple(run.run_id for run in runs),
        step=step,
        metric=metric,
        scope=scope,
        reference_part=entries[reference_index].part if reference_index is not None else None,
        entries=ranked,
        notices=notices,
        carried=carried,
    )
