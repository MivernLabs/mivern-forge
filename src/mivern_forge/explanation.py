"""Explain a saved step from its plan, provenance and execution records."""

from __future__ import annotations

from collections.abc import Iterable
from pathlib import Path
from typing import Literal

from pydantic import Field, JsonValue

from mivern_forge.compute.locked_image import read_image_identity
from mivern_forge.pipeline.artifacts import Record, canonical_bytes, ordered_bytes
from mivern_forge.pipeline.entry_order import ORDER, keeps_order, reordered, without_order
from mivern_forge.pipeline.parts import linked_inputs, owning_step, part_position
from mivern_forge.pipeline.planning import (
    CarriedResult,
    NoReuse,
    step_reference,
    steps_without_reuse,
)
from mivern_forge.pipeline.provenance import read_provenance
from mivern_forge.pipeline.provenance_comparison import (
    DetailChange,
    ProvenanceChanges,
    changed_parts,
    compare_provenance,
)
from mivern_forge.text import counted
from mivern_forge.tracked_files import TrackedFile, tracked_files
from mivern_forge.workspace import (
    CarriedPartsRecord,
    LogRecord,
    PartsRecord,
    RunRecord,
    StepRecord,
    Workspace,
)

Decision = Literal["ran", "reused", "carried", "unknown"]


class ExplainedPart(Record):
    """The part of a step with ``each`` that an explanation is about."""

    # The position that the caller chose, and the first one with an equal value. The part at
    # ``first`` has the attempts and the result.
    position: int
    first: int
    value: JsonValue
    # The run that made the result, if the part has one and the records say it.
    made_in: str | None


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
    # The values in a changed part that have the same entries in another order.
    reordered: dict[str, tuple[str, ...]] = Field(
        default_factory=dict, exclude_if=lambda value: not value
    )
    source_files: tuple[DetailChange, ...] | None
    packages: tuple[DetailChange, ...] | None
    python: DetailChange | None
    system: DetailChange | None
    decision: Decision
    reason: str
    # The result that the user chose for the step, with the run that made it and the user's reason.
    carried: CarriedResult | None = Field(default=None, exclude_if=lambda value: value is None)
    # For a step with ``each`` whose parts took results that the user chose.
    carried_parts: CarriedPartsRecord | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    # The same as ``carried`` for the step in the run ``against``. Its result key is then that
    # of the result.
    previous_carried: CarriedResult | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    # Why Forge could not know the code of the step, and what it did not follow in it.
    problems: tuple[str, ...]
    warnings: tuple[str, ...]
    identity_version: int | None
    previous_identity_version: int | None
    # Only an explanation of one part has it. The other fields are then about that part.
    part: ExplainedPart | None = Field(default=None, exclude_if=lambda value: value is None)
    tracked_files: dict[str, TrackedFile] = Field(
        default_factory=dict, exclude_if=lambda value: not value
    )
    previous_tracked_files: dict[str, TrackedFile] = Field(
        default_factory=dict, exclude_if=lambda value: not value
    )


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


def _part_value(run: RunRecord, part: StepRecord) -> JsonValue:
    parts = run.steps[owning_step(part.name)].parts
    assert parts is not None  # The record of a part comes from them.
    return parts.value(part.name)


def _maker(run: RunRecord, choice: CarriedResult) -> StepRecord | None:
    """Find the step or part of a run that made a carried result."""
    for step in run.steps.values():
        for record in (step, *(step.parts.records.values() if step.parts is not None else ())):
            if any(attempt.attempt_id == choice.attempt_id for attempt in record.attempts):
                return record
    return None


def _equal_part(
    run: RunRecord, part: StepRecord, previous: RunRecord, before_step: str
) -> StepRecord | None:
    """Find the part of ``previous`` with an equal value, which can be at another position.

    Without the order of the entries, several parts can have one value. Then none is the equal one.
    """
    step = owning_step(part.name)
    entries = run.plan_entry(step), previous.plan_entry(before_step)
    ordered = all(keeps_order(entry or {}) for entry in entries)
    encode = ordered_bytes if ordered else canonical_bytes
    key = encode(_part_value(run, part))

    def equal_parts(record: RunRecord, name: str) -> list[StepRecord]:
        parts = record.known_step(name).parts
        found = parts.records.values() if parts is not None else ()
        return [item for item in found if encode(_part_value(record, item)) == key]

    found = equal_parts(previous, before_step)
    return found[0] if len(found) == len(equal_parts(run, step)) == 1 else None


def _artifact_id(step: StepRecord | None, port: str) -> str | None:
    output = step.result.outputs.get(port) if step is not None and step.result else None
    return output.artifact_id if output is not None else None


def _saved_parts(run: RunRecord, step: str, part: StepRecord | None = None) -> dict[str, JsonValue]:
    """Read what the result key of a step covers. A part has its value instead of the list."""
    entry = run.plan_entry(step)
    if entry is None:
        raise ValueError(f"Missing saved plan for step {step} in run {run.run_id}")

    left_out = {"needs", "carried", "carried_parts", ORDER}
    parts = {name: value for name, value in entry.items() if name not in left_out}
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
    fields: tuple[str, ...] = ("inputs", "each")
    each = entry.get("each")
    if part is not None and isinstance(each, dict):
        parts["each"] = dict.fromkeys(each, _part_value(run, part))
        fields = ("inputs",)  # The result of the step that made the list is not in the key.
    for field in fields:
        references = entry.get(field)
        for name, value in references.items() if isinstance(references, dict) else ():
            if isinstance(value, str) and value.startswith("step://"):
                producer, port = step_reference(value)
                upstream = run.steps.get(producer)
                upstream_keys[producer] = upstream.task_key if upstream else None
                upstream_artifacts[name] = _artifact_id(upstream, port)
    steps = run.plan.get("steps")
    if part is not None and isinstance(steps, dict):
        # The equal part of another run can have another position, so the name has none.
        for name, value in linked_inputs(steps, step).items():
            producer, port = step_reference(value)
            made = run.part(producer, part_position(part.name))
            upstream_keys.setdefault(producer, made.task_key)
            upstream_artifacts[name] = _artifact_id(made, port)
    if upstream_keys:
        parts["upstream"] = upstream_keys
        parts["upstream_artifacts"] = upstream_artifacts
    return parts


def _no_reuse(run: RunRecord, step: StepRecord) -> NoReuse | None:
    """Say why the step did not look for results of other runs, with the rule of the planner."""
    steps = run.plan.get("steps")
    reason = (
        steps_without_reuse(steps).get(owning_step(step.name)) if isinstance(steps, dict) else None
    )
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


def _parts_execution(
    parts: PartsRecord, no_reuse: NoReuse | None, carried: CarriedPartsRecord | None
) -> tuple[Decision, str]:
    """Say how many parts ran in this run, and how many took a carried or saved result."""
    values = parts.at_positions()
    if not values:
        return "ran", "The list of the step is empty, so no part ran."
    ran = sum(bool(part.attempts) for part in values)
    reused = sum(not part.attempts and part.result is not None for part in values)
    count = counted(len(values), "part")
    decision: Decision = "ran"
    if carried is not None:
        were = "was" if carried.taken == 1 else "were"
        done = [f"{carried.taken:,} {were} carried from run {carried.run_id}"]
        if ran:
            done.append(f"{ran:,} ran in this run")
        if reused := reused - carried.taken:
            done.append(f"{reused:,} reused a saved result")
        *others, last = done
        counts = f"The step has {count}. "
        counts += f"{', '.join(others)} and {last}." if others else f"{last}."
        decision = "ran" if ran else "carried"
    elif not ran:
        if reused == len(values):
            return "reused", f"The step has {count}. Forge reused a verified saved result for each."
        return "unknown", f"The step has {count}. None of them started in this run."
    else:
        counts = f"The step has {count}. {ran:,} ran in this run"
        counts += f" and {reused:,} reused a saved result." if reused else "."
    if ran and no_reuse is not None:
        counts += f" {_NO_REUSE_REASONS[no_reuse]}"
    return decision, counts


def compare_step(
    run: RunRecord,
    step: str,
    previous: RunRecord | None = None,
    *,
    events: Iterable[LogRecord] = (),
    part: int | None = None,
    workspace_path: Path | None = None,
) -> StepExplanation:
    """Compare saved records without consulting current code, packages or files.

    ``part`` is a position in the list of a step with ``each``. The explanation is then about that
    part, and compares it with the part of ``previous`` that has the same value.
    """
    current = run.known_step(step)
    chosen = None if part is None else run.part(step, part)
    choice = run.carry_choice(current.name if chosen is None else chosen.name)
    carried_parts = run.carried_parts(step) if chosen is None else None
    # The user can name a run that took the result of a part from an older one.
    maker = None if choice is None or previous is None else _maker(previous, choice)
    made_it = maker is not None or (
        choice is not None and previous is not None and previous.run_id == choice.run_id
    )
    before_step = step
    if choice is not None and made_it:
        before_step = owning_step(choice.step if maker is None else maker.name)
    baseline = previous.known_step(before_step) if previous is not None else None
    before_part = None
    if chosen is not None:
        current = chosen
        if previous is not None:
            before_part = maker or _equal_part(run, chosen, previous, before_step)
            baseline = before_part
    parts = _saved_parts(run, step, chosen)
    previous_parts = None
    if previous is not None and baseline is not None:
        previous_parts = _saved_parts(previous, before_step, before_part)
    changed: tuple[str, ...] = ()
    moved: dict[str, tuple[str, ...]] = {}
    if previous is not None and previous_parts is not None:
        entries = previous.plan_entry(before_step) or {}, run.plan_entry(step) or {}
        moved = reordered(*entries)
        if chosen is not None:
            moved.pop("each", None)  # The two parts have the same value, also in its order.
        fields = changed_parts(without_order(previous_parts), without_order(parts))
        changed = tuple(sorted({*fields, *moved}))
    if made_it:
        # Forge carries a result only to a step that reads the artifacts it was made from. An equal
        # step can have made it, and read them from steps with other names.
        changed = tuple(name for name in changed if name not in _INPUT_PARTS)
    provenance = ProvenanceChanges()
    if previous is not None and {"code_sha256", "environment_sha256"}.intersection(changed):
        images = (
            (None, None)
            if workspace_path is None
            else (
                read_image_identity(
                    workspace_path, str((previous_parts or {}).get("environment_sha256", ""))
                ),
                read_image_identity(workspace_path, str(parts.get("environment_sha256", ""))),
            )
        )
        # Version 1 keys cover whole files and have no package origins.
        provenance = compare_provenance(
            read_provenance(previous.details),
            read_provenance(run.details),
            before_step=before_step,
            step=step,
            changed=changed,
            traced=1 not in {previous.identity_version, run.identity_version},
            images=images,
        )
    step_events = [event for event in events if event.run_id == run.run_id]
    ran = _part_that_ran(current)
    problems, warnings = _code_notes(
        event for event in step_events if event.step == (ran or current.name)
    )
    no_reuse = "code_uncertain" if problems else _no_reuse(run, current)
    if choice is not None:
        decision, reason = _carry_outcome(current, choice)
    elif current.parts is not None:
        decision, reason = _parts_execution(current.parts, no_reuse, carried_parts)
    elif chosen is not None and current.attempt_id is None and current.result is None:
        decision, reason = "unknown", "This part did not start in this run."
    else:
        own_events = [event for event in step_events if event.step == current.name]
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
        reordered=moved,
        source_files=provenance.source_files,
        packages=provenance.packages,
        python=provenance.python,
        system=provenance.system,
        decision=decision,
        reason=reason,
        carried=choice,
        carried_parts=carried_parts,
        previous_carried=(
            previous.carry_choice(baseline.name)
            if previous is not None and baseline is not None and baseline.result is not None
            else None
        ),
        problems=problems,
        warnings=warnings,
        identity_version=run.identity_version,
        previous_identity_version=previous.identity_version if previous is not None else None,
        part=None if part is None or chosen is None else _explained_part(run, chosen, part),
        tracked_files=tracked_files(run, step),
        previous_tracked_files=(
            tracked_files(previous, before_step)
            if previous is not None and baseline is not None
            else {}
        ),
    )


def _explained_part(run: RunRecord, chosen: StepRecord, position: int) -> ExplainedPart:
    result = chosen.result
    return ExplainedPart(
        position=position,
        first=part_position(chosen.name),
        value=_part_value(run, chosen),
        # The records of one run do not say which run made a reused result.
        made_in=result.run_id if result is not None and result.origin_id is None else None,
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
    workspace: Workspace,
    run_id: str,
    step: str,
    *,
    against: str | None = None,
    part: int | None = None,
) -> StepExplanation:
    """Compare a step with the run ``against``.

    The default is the run that made a carried result, or else the run before this one. For a step
    whose parts were carried, it is the run that the user named, because several runs can have made
    them. ``part`` chooses one part of a step with ``each`` by its position in the list.
    """
    run = workspace.run(run_id)
    chosen = run.known_step(step) if part is None else run.part(step, part)
    ran = _part_that_ran(chosen)
    taken = run.carry_choice(chosen.name)
    choice = taken or run.carried_parts(step)
    made_in = None if chosen.result is None else workspace._made_in(chosen.result)
    if against is None and choice is not None:
        against = choice.run_id
        if part is not None and taken is not None and made_in is not None:
            against = made_in
    previous = (
        workspace.run(against) if against is not None else _previous_run(workspace, run, step)
    )
    events = _step_events(workspace, run_id, ran or chosen.name)
    explanation = compare_step(
        run, step, previous, events=events, part=part, workspace_path=workspace._state.workspace
    )
    if explanation.part is None or chosen.result is None:
        return explanation
    return explanation.model_copy(
        update={"part": explanation.part.model_copy(update={"made_in": made_in})}
    )
