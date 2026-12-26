"""Explain a saved step from its plan, provenance and execution records."""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from typing import Literal

from pydantic import Field, JsonValue

from mivern_forge.pipeline.artifacts import Record, canonical_bytes
from mivern_forge.pipeline.parts import is_part, owning_step
from mivern_forge.pipeline.planning import (
    CarriedResult,
    NoReuse,
    step_reference,
    steps_without_reuse,
)
from mivern_forge.pipeline.provenance import ProvenanceDetails, read_provenance
from mivern_forge.suggestions import UnknownStep
from mivern_forge.workspace import LogRecord, PartsRecord, RunRecord, StepRecord, Workspace

Decision = Literal["ran", "reused", "carried", "unknown"]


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
    system: DetailChange | None
    decision: Decision
    reason: str
    # The result that the user chose for the step, with the run that made it and the user's reason.
    carried: CarriedResult | None = Field(default=None, exclude_if=lambda value: value is None)
    # The same for the step in the run ``against``. Its result key is then that of the result.
    previous_carried: CarriedResult | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    # Why Forge could not know the code of the step, and what it did not follow in it.
    problems: tuple[str, ...]
    warnings: tuple[str, ...]
    identity_version: int | None
    previous_identity_version: int | None


# The parts that say which artifacts a step read.
_INPUT_PARTS = {"inputs", "upstream", "upstream_artifacts"}
_NO_REUSE_REASONS: dict[NoReuse, str] = {
    "cache_never": 'The step uses cache="never".',
    "equal_cache_never": (
        'A step with the same operation and parameters uses cache="never", so Forge did not look '
        "for results of other runs."
    ),
    "code_uncertain": (
        "Forge cannot be sure which code this step runs, so it did not look for results of other "
        "runs. Other runs do not reuse this result either."
    ),
}


def _saved_step(run: RunRecord, step: str) -> StepRecord:
    if is_part(step) and run.find(step) is not None:
        raise ValueError(
            f"Forge explains a step with all its parts. Use {owning_step(step)} instead of {step}"
        )
    if step not in run.steps:
        raise UnknownStep(f"Unknown pipeline step: {step} in run {run.run_id}", step, run.steps)
    return run.steps[step]


def _saved_parts(run: RunRecord, step: str) -> dict[str, JsonValue]:
    entry = run.plan_entry(step)
    if entry is None:
        raise ValueError(f"Missing saved plan for step {step} in run {run.run_id}")

    parts = {name: value for name, value in entry.items() if name not in {"needs", "carried"}}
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
    for field in ("inputs", "each"):
        references = entry.get(field)
        for name, value in references.items() if isinstance(references, dict) else ():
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


def _files(
    details: ProvenanceDetails | None, step: str, *, code: bool
) -> dict[str, JsonValue] | None:
    """Return the digest of each file, or with ``code`` of the part of it that counts."""
    if details and details.step_sources is not None:
        for source in details.step_sources:
            if source.step == step and source.files:
                return {
                    file.path: file.code_sha256 if code else file.sha256 for file in source.files
                }
    return None


def _packages(details: ProvenanceDetails | None, *, origins: bool) -> dict[str, JsonValue] | None:
    if details is None or details.distributions is None:
        return None
    versions: dict[str, set[str]] = {}
    for package in details.distributions:
        name = re.sub(r"[-_.]+", "-", package.name).lower()
        origin = f" ({package.origin})" if origins and package.origin is not None else ""
        versions.setdefault(name, set()).add(package.version + origin)
    return {name: list[JsonValue](sorted(values)) for name, values in versions.items()}


def _python(details: ProvenanceDetails | None) -> str | None:
    if details is None or details.python_version is None:
        return None
    label = details.python_version
    if details.python_implementation not in {None, "cpython"}:
        label = f"{details.python_implementation} {label}"
    return f"{label} -{'O' * details.python_optimize}" if details.python_optimize else label


def _system(details: ProvenanceDetails | None) -> str | None:
    """Return the system and machine. The release between them is not part of a result key."""
    if details is None or details.platform is None:
        return None
    system, *_, machine = details.platform.split(" ")
    return f"{system} {machine}"


def _label_change(name: str, before: str | None, after: str | None) -> DetailChange | None:
    if before is None or after is None or before == after:
        return None
    return DetailChange(name=name, before=before, after=after)


def _detail_changes(
    before: Mapping[str, JsonValue] | None, after: Mapping[str, JsonValue] | None
) -> tuple[DetailChange, ...] | None:
    if before is None or after is None:
        return None
    return tuple(
        DetailChange(name=name, before=before.get(name), after=after.get(name))
        for name in _differences(before, after)
    )


def _no_reuse(run: RunRecord, step: StepRecord) -> NoReuse | None:
    """Say why the step did not look for results of other runs, with the rule of the planner."""
    steps = run.plan.get("steps")
    reason = steps_without_reuse(steps).get(step.name) if isinstance(steps, dict) else None
    if reason == "equal_cache_never" and not any(attempt.cause for attempt in step.attempts):
        return None  # State version 1 has no cause, and its runner did not have this rule.
    return reason


def _code_notes(events: Iterable[LogRecord]) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """Return the problems and warnings that belong to the last decision about the step."""
    problems: list[str] = []
    warnings: list[str] = []
    decided = False
    for event in events:
        if event.event in {"not-reusable", "warning"}:
            if decided:
                problems, warnings, decided = [], [], False
            (problems if event.event == "not-reusable" else warnings).append(event.detail)
        elif event.event in {"started", "reused"}:
            decided = True
    return tuple(problems), tuple(warnings)


def _carry_outcome(step: StepRecord, choice: CarriedResult) -> tuple[Decision, str]:
    # Another run can find that the result is invalid, and this run then has no event about it.
    # So only the saved result decides.
    made = f"run {choice.run_id}"
    if choice.step != step.name:
        made += f", where step {choice.step} made it"
    if step.result is None:
        return "unknown", (
            f"The user chose to carry the result from {made}. The step does not have it."
        )
    reason = f"The result was carried from {made}."
    if step.result.invalid_at is not None:
        reason += " Forge later found that the result is invalid."
    return "carried", reason


def _execution(
    step: StepRecord,
    cache: JsonValue,
    no_reuse: NoReuse | None,
    events: Iterable[LogRecord],
) -> tuple[Decision, str]:
    # A skipped result failed its check too, but its files can still be intact.
    rejected = False
    failed_check = False
    started = False
    reused = False
    for event in events:
        if event.event in {"invalidated", "skipped"}:
            rejected = True
            reused = False
        elif event.event == "started":
            started = step.attempt_id is not None and step.attempt_id in (
                event.detail,
                event.attempt_id,
            )
            failed_check = rejected
            rejected = False
            reused = False
        elif event.event in {"reused", "succeeded"}:
            reused = event.event == "reused"
            rejected = False

    # A resumed run keeps the attempt that it made itself. Only a step without one took the
    # result of another step or run.
    if step.attempt_id is None:
        if reused and step.result is not None:
            if step.result.step != step.name:
                return "reused", (
                    f"Step {step.result.step} of this run has the same result key, and Forge "
                    "shared its result."
                )
            return "reused", "Forge reused a verified saved result."
        return "unknown", "Forge did not record an execution decision for this step."
    if started and failed_check:
        return "ran", "A saved result failed verification."
    if no_reuse is not None:
        return "ran", _NO_REUSE_REASONS[no_reuse]
    if started and cache == "reuse":
        return "ran", "No reusable saved result was available."
    return "ran", "Forge recorded an attempt without recording why it ran."


def _part_that_ran(step: StepRecord) -> str | None:
    """Name a part with an attempt in this run. All parts of a step run the same code."""
    records = step.parts.records.values() if step.parts is not None else ()
    return next((part.name for part in records if part.attempts), None)


def _parts_execution(parts: PartsRecord, no_reuse: NoReuse | None) -> tuple[Decision, str]:
    """Say how many parts ran in this run, and how many took a saved result."""
    values = parts.at_positions()
    if not values:
        return "ran", "The list of the step is empty, so no part ran."
    ran = sum(bool(part.attempts) for part in values)
    reused = sum(not part.attempts and part.result is not None for part in values)
    count = "1 part" if len(values) == 1 else f"{len(values)} parts"
    if not ran:
        if reused == len(values):
            return "reused", f"The step has {count}. Forge reused a verified saved result for each."
        return "unknown", f"The step has {count}. None of them started in this run."
    counts = f"The step has {count}. {ran} ran in this run"
    counts += f" and {reused} reused a saved result." if reused else "."
    if no_reuse is not None:
        return "ran", f"{counts} {_NO_REUSE_REASONS[no_reuse]}"
    return "ran", counts


def compare_step(
    run: RunRecord,
    step: str,
    previous: RunRecord | None = None,
    *,
    events: Iterable[LogRecord] = (),
) -> StepExplanation:
    """Compare saved records without consulting current code, packages or files."""
    current = _saved_step(run, step)
    choice = run.carry_choice(step)
    made_it = choice is not None and previous is not None and previous.run_id == choice.run_id
    before_step = choice.step if choice is not None and made_it else step
    baseline = _saved_step(previous, before_step) if previous is not None else None
    parts = _saved_parts(run, step)
    previous_parts = _saved_parts(previous, before_step) if previous is not None else None
    changed = _differences(previous_parts, parts) if previous_parts is not None else ()
    if made_it:
        # Forge carries a result only to a step that reads the artifacts it was made from. An equal
        # step can have made it, and read them from steps with other names.
        changed = tuple(name for name in changed if name not in _INPUT_PARTS)
    files = packages = python = system = None
    if previous is not None and {"code_sha256", "environment_sha256"}.intersection(changed):
        before = read_provenance(previous.details)
        after = read_provenance(run.details)
        # Version 1 keys cover whole files and have no package origins.
        traced = 1 not in {previous.identity_version, run.identity_version}
        if "code_sha256" in changed:
            files = _detail_changes(
                _files(before, before_step, code=traced), _files(after, step, code=traced)
            )
        if "environment_sha256" in changed:
            packages = _detail_changes(
                _packages(before, origins=traced), _packages(after, origins=traced)
            )
            python = _label_change("Python", _python(before), _python(after))
            system = _label_change("System", _system(before), _system(after))
    step_events = [event for event in events if event.run_id == run.run_id]
    ran = _part_that_ran(current)
    problems, warnings = _code_notes(event for event in step_events if event.step == (ran or step))
    no_reuse = "code_uncertain" if problems else _no_reuse(run, current)
    if choice is not None:
        decision, reason = _carry_outcome(current, choice)
    elif current.parts is not None:
        decision, reason = _parts_execution(current.parts, no_reuse)
    else:
        own_events = [event for event in step_events if event.step == step]
        decision, reason = _execution(current, parts.get("cache"), no_reuse, own_events)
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
        system=system,
        decision=decision,
        reason=reason,
        carried=choice,
        previous_carried=previous.carried(before_step) if previous is not None else None,
        problems=problems,
        warnings=warnings,
        identity_version=run.identity_version,
        previous_identity_version=previous.identity_version if previous is not None else None,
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
    """Compare a step with the run ``against``.

    The default is the run that made a carried result, or else the run before this one.
    """
    run = workspace.run(run_id)
    ran = _part_that_ran(_saved_step(run, step))
    if against is None and (choice := run.carry_choice(step)) is not None:
        against = choice.run_id
    previous = (
        workspace.run(against) if against is not None else _previous_run(workspace, run, step)
    )
    events = _step_events(workspace, run_id, ran or step)
    return compare_step(run, step, previous, events=events)
