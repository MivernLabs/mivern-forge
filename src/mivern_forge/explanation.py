"""Explain a saved step from its plan, provenance and execution records."""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from typing import Literal

from pydantic import JsonValue

from mivern_forge.pipeline.artifacts import Record, canonical_bytes
from mivern_forge.pipeline.planning import step_reference
from mivern_forge.pipeline.provenance import ProvenanceDetails, read_provenance
from mivern_forge.workspace import LogRecord, RunRecord, StepRecord, Workspace


class DetailChange(Record):
    name: str
    before: JsonValue
    after: JsonValue


class StepExplanation(Record):
    run_id: str
    step: str
    status: str
    task_key: str | None
    against: str | None
    previous_task_key: str | None
    parts: dict[str, JsonValue]
    previous_parts: dict[str, JsonValue] | None
    changed_parts: tuple[str, ...]
    source_files: tuple[DetailChange, ...] | None
    packages: tuple[DetailChange, ...] | None
    python: DetailChange | None
    decision: Literal["ran", "reused", "unknown"]
    reason: str


def _saved_step(run: RunRecord, step: str) -> StepRecord:
    if step not in run.steps:
        raise ValueError(f"Unknown pipeline step: {step} in run {run.run_id}")
    return run.steps[step]


def _saved_parts(run: RunRecord, step: str) -> dict[str, JsonValue]:
    steps = run.plan.get("steps")
    entry = steps.get(step) if isinstance(steps, dict) else None
    if not isinstance(entry, dict):
        raise ValueError(f"Missing saved plan for step {step} in run {run.run_id}")

    parts = {name: value for name, value in entry.items() if name != "needs"}
    operation = parts.get("operation")
    if isinstance(operation, dict):
        parts["operation"] = {
            name: value
            for name, value in operation.items()
            if name not in {"code_sha256", "environment_sha256"}
        }
        for name in ("code_sha256", "environment_sha256"):
            if name in operation:
                parts[name] = operation[name]

    upstream_keys: dict[str, JsonValue] = {}
    upstream_artifacts: dict[str, JsonValue] = {}
    inputs = entry.get("inputs")
    if isinstance(inputs, dict):
        for name, value in inputs.items():
            if isinstance(value, str) and value.startswith("step://"):
                producer, port = step_reference(value)
                upstream = run.steps.get(producer)
                upstream_keys[producer] = upstream.task_key if upstream else None
                output = upstream.result.outputs.get(port) if upstream and upstream.result else None
                upstream_artifacts[name] = output.artifact_id if output is not None else None
    if upstream_keys:
        parts["upstream"] = upstream_keys
        parts["upstream_artifacts"] = upstream_artifacts
    return parts


def _differences(
    before: Mapping[str, JsonValue], after: Mapping[str, JsonValue]
) -> tuple[str, ...]:
    return tuple(
        name
        for name in sorted(before.keys() | after.keys())
        if name not in before
        or name not in after
        or canonical_bytes(before[name]) != canonical_bytes(after[name])
    )


def _files(details: ProvenanceDetails | None, step: str) -> dict[str, JsonValue] | None:
    if details and details.step_sources is not None:
        for source in details.step_sources:
            if source.step == step and source.files:
                return {file.path: file.sha256 for file in source.files}
    return None


def _packages(details: ProvenanceDetails | None) -> dict[str, JsonValue] | None:
    if details is None or details.distributions is None:
        return None
    versions: dict[str, set[str]] = {}
    for package in details.distributions:
        name = re.sub(r"[-_.]+", "-", package.name).lower()
        versions.setdefault(name, set()).add(package.version)
    return {name: list[JsonValue](sorted(values)) for name, values in versions.items()}


def _detail_changes(
    before: Mapping[str, JsonValue] | None, after: Mapping[str, JsonValue] | None
) -> tuple[DetailChange, ...] | None:
    if before is None or after is None:
        return None
    return tuple(
        DetailChange(name=name, before=before.get(name), after=after.get(name))
        for name in _differences(before, after)
    )


def _execution(
    step: StepRecord, cache: JsonValue, events: Iterable[LogRecord]
) -> tuple[Literal["ran", "reused", "unknown"], str]:
    invalidated = False
    failed_check = False
    started = False
    reused = False
    for event in events:
        if event.event == "invalidated":
            invalidated = True
            reused = False
        elif event.event == "started":
            started = step.attempt_id is not None and step.attempt_id in (
                event.detail,
                event.attempt_id,
            )
            failed_check = invalidated
            invalidated = False
            reused = False
        elif event.event == "reused":
            reused = True
            invalidated = False

    # A resumed run keeps the attempt that it made itself. Only a step without one took the
    # result of another run.
    if step.attempt_id is None:
        if reused and step.result is not None:
            return "reused", "Forge reused a verified saved result."
        return "unknown", "Forge did not record an execution decision for this step."
    if started and failed_check:
        return "ran", "A saved result failed verification."
    if cache == "never":
        return "ran", 'The step uses cache="never".'
    if started and cache == "reuse":
        return "ran", "No reusable saved result was available."
    return "ran", "Forge recorded an attempt without recording why it ran."


def compare_step(
    run: RunRecord,
    step: str,
    previous: RunRecord | None = None,
    *,
    events: Iterable[LogRecord] = (),
) -> StepExplanation:
    """Compare saved records without consulting current code, packages or files."""
    current = _saved_step(run, step)
    baseline = _saved_step(previous, step) if previous is not None else None
    parts = _saved_parts(run, step)
    previous_parts = _saved_parts(previous, step) if previous is not None else None
    changed = _differences(previous_parts, parts) if previous_parts is not None else ()
    files = packages = python = None
    if previous is not None and {"code_sha256", "environment_sha256"}.intersection(changed):
        before = read_provenance(previous.details)
        after = read_provenance(run.details)
        if "code_sha256" in changed:
            files = _detail_changes(_files(before, step), _files(after, step))
        if "environment_sha256" in changed:
            packages = _detail_changes(_packages(before), _packages(after))
            old = before.python_version if before else None
            new = after.python_version if after else None
            if old and new and old != new:
                python = DetailChange(name="Python", before=old, after=new)
    step_events = (event for event in events if (event.run_id, event.step) == (run.run_id, step))
    decision, reason = _execution(current, parts.get("cache"), step_events)
    return StepExplanation(
        run_id=run.run_id,
        step=step,
        status=current.status,
        task_key=current.task_key,
        against=previous.run_id if previous is not None else None,
        previous_task_key=baseline.task_key if baseline is not None else None,
        parts=parts,
        previous_parts=previous_parts,
        changed_parts=changed,
        source_files=files,
        packages=packages,
        python=python,
        decision=decision,
        reason=reason,
    )


def _previous_run(workspace: Workspace, run: RunRecord, step: str) -> RunRecord | None:
    if run.pipeline is None:
        return None
    before = run.run_id
    while page := workspace.runs(before=before, pipeline=run.pipeline):
        for summary in page:
            candidate = workspace.run(summary.run_id)
            if step in candidate.steps:
                return candidate
        before = page[-1].run_id
    return None


def _step_events(workspace: Workspace, run_id: str, step: str) -> Iterable[LogRecord]:
    after = 0
    while page := workspace.logs(run_id, step=step, after=after):
        yield from page
        after = page[-1].sequence


def explain_step(
    workspace: Workspace, run_id: str, step: str, *, against: str | None = None
) -> StepExplanation:
    run = workspace.run(run_id)
    _saved_step(run, step)
    previous = (
        workspace.run(against) if against is not None else _previous_run(workspace, run, step)
    )
    return compare_step(run, step, previous, events=_step_events(workspace, run_id, step))
