"""Carry finished results into a new run although the code or packages of their steps changed.

The user names a step and an earlier run. Each step whose output the step read comes along, because
the lineage of its files names exactly those artifacts. The plan of the new run saves the choice.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, replace
from typing import Any, Literal

from pydantic import Field

from mivern_forge.pipeline.artifacts import ArtifactRef, Record, canonical_bytes, digest
from mivern_forge.pipeline.entry_order import reordered, without_order
from mivern_forge.pipeline.planning import (
    CarriedResult,
    CompiledPlan,
    PlannedStep,
    step_reference,
)
from mivern_forge.pipeline.provenance_comparison import short_value
from mivern_forge.pipeline.state import MadeResult, StateStore
from mivern_forge.pipeline.storage import FileArtifactStore
from mivern_forge.pipeline.verification import verify_task_outputs
from mivern_forge.suggestions import UnknownStep
from mivern_forge.text import clean_text, visible_text

_CODE_LENGTH = 12
# What the user judges, because it can change a result without a change of the settings.
_JUDGED = {"operation.code_sha256", "operation.environment_sha256"}
# Fields of a plan entry that say only when a step runs. They have no effect on its result.
_NO_EFFECT = {"needs", "cache", "replay_safe"}


@dataclass(frozen=True)
class CarryRequest:
    """The run that each named step comes from, with the user's confirmation and reason."""

    steps: Mapping[str, str]
    confirm: str | None = None
    reason: str | None = None


class CarriedStep(Record):
    """One result that a new run would take, and what made it that is different now."""

    step: str
    # The step that read the output. Empty if the user named this one.
    read_by: str | None
    # The run and step that executed. The run that the user named can have reused their result.
    run_id: str
    made_by_step: str
    attempt_id: str
    task_key: str
    accepted_at: str | None
    # The key that the step has in the new plan.
    planned_key: str
    changed: tuple[str, ...]
    untraced_files: tuple[str, ...]
    # A preview does not ask a provider for its files.
    files: Literal["not_checked", "verified", "unchecked_remote"]
    problems: tuple[str, ...] = ()
    warnings: tuple[str, ...] = ()
    change_details: dict[str, tuple[str, ...]] = Field(default_factory=dict)


class CarryPreview(Record):
    """What a new run would carry, in plan order. Its code stands for exactly these results."""

    steps: tuple[CarriedStep, ...]

    @property
    def code(self) -> str:
        facts = {item.step: [item.planned_key, item.attempt_id] for item in self.steps}
        return digest(facts)[:_CODE_LENGTH]

    def lines(self, *, stamp: Callable[[str], str] = str) -> Iterator[str]:
        """Describe each carry in plan order, using the caller's time format."""
        for item in self.steps:
            title = f"Carry {item.step} from run {item.run_id}"
            if item.made_by_step != item.step:
                title += f", where step {item.made_by_step} made it"
            if item.accepted_at is not None:
                title += f", made {stamp(item.accepted_at)}"
            if item.read_by is not None:
                title += f", because {item.read_by} read its output"
            yield clean_text(title)
            if item.changed:
                yield "  Changed since then:"
                for part in item.changed:
                    yield f"    {clean_text(part)}"
                    for detail in item.change_details.get(part, ()):
                        yield f"      {clean_text(detail)}"
            elif item.problems or item.warnings or item.untraced_files:
                yield "  Forge found no change in the code it can follow."
            else:
                yield "  Code and environment are unchanged."
            for problem in item.problems:
                yield f"  {clean_text(problem)}"
            for warning in item.warnings:
                yield f"  Warning: {clean_text(warning)}"
            for path in item.untraced_files:
                yield f"  Untraced file: {clean_text(path)}"
            files = {
                "verified": "verified",
                "unchecked_remote": "at a provider, unchecked",
                "not_checked": "unchecked",
            }[item.files]
            yield f"  Files: {files}"
        yield "These steps will not run."

    def __str__(self) -> str:
        return "\n".join((*self.lines(), f"Confirmation code: {self.code}"))


class CarryNotConfirmed(ValueError):
    """The user has not accepted what ``preview`` shows. Nothing was started."""

    def __init__(self, message: str, preview: CarryPreview) -> None:
        super().__init__(message)
        self.summary = message
        self.preview = preview

    def __str__(self) -> str:
        return f"{self.summary}\n{self.preview}"


class CarryReasonRequired(ValueError):
    """A matching code needs a reason before the run can start."""


@dataclass(frozen=True)
class _Source:
    made: MadeResult
    read_by: str | None
    changed: tuple[str, ...]


def preview_carry(
    plan: CompiledPlan,
    state: StateStore,
    steps: Mapping[str, str],
    *,
    open_store: Callable[[str | None], FileArtifactStore] | None = None,
) -> CarryPreview:
    """Find the results to carry and say what changed. Raise ValueError if one does not fit.

    With ``open_store``, also check every digest of the files in local stores. This changes no
    state and starts nothing.
    """
    sources = _find_sources(plan, state, steps)
    outputs = {name: _outputs(source.made) for name, source in sources.items()}
    planned = {
        step.name: (step, _resolve_inputs(step, outputs))
        for step in plan.steps
        if step.spec.each is None and _producers(step) <= sources.keys()
    }
    keys = {name: step.task_key(inputs) for name, (step, inputs) in planned.items()}
    _refuse_equal_steps(keys, sources)

    carried = []
    for step in plan.steps:
        if step.name not in sources:
            continue
        source = sources[step.name]
        made = source.made
        trace = step.operation.trace
        before = made.entry["operation"]
        after = plan.snapshot["steps"][step.name]["operation"]
        details: dict[str, tuple[str, ...]] = {
            part: (f"{short_value(before[part])} to {short_value(after[part])}",)
            for part in source.changed
        }
        files: Literal["not_checked", "verified", "unchecked_remote"] = "not_checked"
        if open_store is not None:
            files = "unchecked_remote"
            if not made.result.location.remote:
                store = open_store(made.result.location.identity)
                _verify_files(store, step, planned[step.name][1], made)
                files = "verified"
        carried.append(
            CarriedStep(
                step=step.name,
                read_by=source.read_by,
                run_id=made.run_id,
                made_by_step=made.step,
                attempt_id=made.attempt_id,
                task_key=made.task_key,
                accepted_at=made.accepted_at,
                planned_key=keys[step.name],
                changed=source.changed,
                untraced_files=made.untraced_files,
                files=files,
                problems=() if trace is None else trace.no_reuse,
                warnings=() if trace is None else trace.warnings,
                change_details=details,
            )
        )
    return CarryPreview(steps=tuple(carried))


def confirm_carry(
    plan: CompiledPlan,
    state: StateStore,
    request: CarryRequest,
    *,
    open_store: Callable[[str | None], FileArtifactStore],
) -> CompiledPlan:
    """Put the choice into the plan if the user confirmed exactly what a preview shows now."""
    if request.confirm is None:
        preview = preview_carry(plan, state, request.steps, open_store=open_store)
        raise CarryNotConfirmed(
            "Carrying a result needs a confirmation. Nothing was started.",
            preview,
        )
    # The run checks the files right before it takes them, so a confirmed start reads them once.
    preview = preview_carry(plan, state, request.steps)
    if request.confirm != preview.code:
        preview = preview_carry(plan, state, request.steps, open_store=open_store)
        raise CarryNotConfirmed(
            f"The code {clean_text(request.confirm)} does not stand for what the run would carry "
            "now. Nothing was started.",
            preview,
        )
    if request.reason is None or not visible_text(request.reason).strip():
        raise CarryReasonRequired("Say why the changes do not matter for the carried results")
    reason = request.reason.strip()
    return with_carried(
        plan,
        {
            item.step: CarriedResult(
                run_id=item.run_id,
                step=item.made_by_step,
                attempt_id=item.attempt_id,
                task_key=item.task_key,
                reason=reason,
            )
            for item in preview.steps
        },
    )


def with_carried(plan: CompiledPlan, carried: Mapping[str, CarriedResult]) -> CompiledPlan:
    """Return the plan with these choices. Its key and default run ID then cover them."""
    if not carried and not any(step.carried is not None for step in plan.steps):
        return plan
    entries = {
        name: {**entry, "carried": carried[name].model_dump(mode="json")}
        if name in carried
        else {key: value for key, value in entry.items() if key != "carried"}
        for name, entry in plan.snapshot["steps"].items()
    }
    return replace(
        plan,
        steps=tuple(replace(step, carried=carried.get(step.name)) for step in plan.steps),
        snapshot={**plan.snapshot, "steps": entries},
    )


def with_saved_choice(plan: CompiledPlan, saved: Mapping[str, Any]) -> CompiledPlan:
    """Return the plan with the choice that the saved plan of its run has."""
    return with_carried(
        plan,
        {
            name: CarriedResult.model_validate(entry["carried"])
            for name, entry in saved["steps"].items()
            if "carried" in entry
        },
    )


def carried_keys(plan: CompiledPlan, state: StateStore) -> dict[str, str]:
    """Return the carried step that owns each result key which no other step of a run may have.

    These are the planned key of each carried step and the key of the result that it takes.
    """
    owners: dict[str, str] = {}
    outputs: dict[str, dict[str, ArtifactRef]] = {}
    for step in plan.steps:
        if step.carried is None:
            continue
        # Every step that a carried step reads is carried too, and comes before it.
        outputs[step.name] = _outputs(state.made_result(step.carried.attempt_id))
        for key in (step.task_key(_resolve_inputs(step, outputs)), step.carried.task_key):
            owners.setdefault(key, step.name)
    return owners


def refuse_equal_step(name: str, key: str, owners: Mapping[str, str]) -> None:
    """Refuse a step that is not carried and has the result key of a carried one."""
    if key in owners:
        raise ValueError(
            f"Step {name} is equal to the carried step {owners[key]}, so they cannot have "
            f"different results. Carry both steps from the same run"
        )


def _outputs(made: MadeResult) -> dict[str, ArtifactRef]:
    return {name: ArtifactRef.model_validate(ref) for name, ref in made.result.outputs.items()}


def _producers(step: PlannedStep) -> set[str]:
    return {step_reference(v)[0] for v in step.spec.inputs.values() if isinstance(v, str)}


def _resolve_inputs(
    step: PlannedStep, outputs: Mapping[str, Mapping[str, ArtifactRef]]
) -> dict[str, ArtifactRef]:
    inputs = {}
    for name, value in step.spec.inputs.items():
        if isinstance(value, str):
            producer, port = step_reference(value)
            value = outputs[producer][port]
        inputs[name] = value
    return inputs


def _find_sources(
    plan: CompiledPlan, state: StateStore, steps: Mapping[str, str]
) -> dict[str, _Source]:
    """Find the result of each named step, and of each step that it read, in the same run."""
    if not steps:
        raise ValueError("Name at least one step to carry")
    planned = {step.name for step in plan.steps}
    for name in steps:
        if name not in planned:
            raise UnknownStep(f"The pipeline has no step {name}", name, planned)

    # The runs that a step has to come from, each with the step that read its output there.
    wanted: dict[str, dict[str, str | None]] = {name: {run: None} for name, run in steps.items()}
    sources: dict[str, _Source] = {}
    for step in reversed(plan.steps):  # A step comes after everything that it reads.
        if step.name not in wanted:
            continue
        sources[step.name] = _find_source(plan, state, step.name, wanted[step.name])
        for producer in _producers(step):
            for run_id in wanted[step.name]:
                wanted.setdefault(producer, {}).setdefault(run_id, step.name)
    return sources


def _find_source(
    plan: CompiledPlan, state: StateStore, step: str, runs: Mapping[str, str | None]
) -> _Source:
    if "each" in plan.snapshot["steps"][step]:
        reader = next(iter(runs.values()))
        needed = "" if reader is None else f" Step {reader} read its output, so it has to come too."
        raise ValueError(
            f"Step {step} cannot be carried, because it has each.{needed} Forge carries only steps "
            "with one result. Start the run without this carry"
        )
    attempts: dict[str, str] = {}
    for run_id, reader in runs.items():
        needed = "" if reader is None else f". Step {reader} read its output, so it has to come too"
        tasks = {task["name"] for task in state.status(run_id)["tasks"]}
        if step not in tasks:
            raise UnknownStep(f"Run {run_id} has no step {step}{needed}", step, tasks)
        attempt = state.origin_attempt(run_id, step)
        if attempt is None:
            raise ValueError(
                f"Step {step} has no valid result in run {run_id}, so Forge cannot carry it{needed}"
            )
        attempts.setdefault(attempt, run_id)
    if len(attempts) > 1:
        raise ValueError(
            f"Step {step} would come from different results, those of the runs "
            f"{', '.join(sorted(attempts.values()))}. Carry the steps that read it from one run"
        )

    ((attempt, run_id),) = attempts.items()
    made = state.made_result(attempt)
    planned = json.loads(canonical_bytes(plan.snapshot["steps"][step]))
    moved = reordered(made.entry, planned).get("params", ())
    before, entry = without_order(made.entry), without_order(planned)
    ignored = _NO_EFFECT | {"inputs"}
    changed = [name for name in _differences(before, entry) if name.split(".")[0] not in ignored]
    # An equal step can have made the result. It can read other steps, whose outputs are the same.
    named = [state.saved_plan(run)["steps"][step]["inputs"] for run in runs]
    inputs = {name for saved in named for name in _differences(saved, entry["inputs"], "inputs")}
    refused = [name for name in changed if name not in _JUDGED] + sorted(inputs)
    refused += [f"the order of the entries in params.{name}" for name in moved]
    if refused:
        reader = runs[run_id]
        needed = "" if reader is None else f" Step {reader} read its output, so it has to come too."
        raise ValueError(
            f"Step {step} cannot be carried from run {run_id}. Only its code and packages may "
            f"differ, and this differs too: {', '.join(refused)}.{needed} Undo the change, or run the step again"
        )
    if plan.profile is None and made.result.location.remote:
        raise ValueError(
            f"Step {step} cannot be carried from run {run_id} without a compute profile, because "
            "its files are at a provider. Give the compute profile"
        )
    read_by = None if None in runs.values() else next(iter(runs.values()))
    return _Source(made, read_by, tuple(name.removeprefix("operation.") for name in changed))


def _differences(before: object, after: object, path: str = "") -> Iterator[str]:
    """Name each field that differs, with the names of the fields around it."""
    if isinstance(before, dict) and isinstance(after, dict):
        for name in sorted(before.keys() | after.keys()):
            field = f"{path}.{name}" if path else name
            if name in before and name in after:
                yield from _differences(before[name], after[name], field)
            else:
                yield field
    elif canonical_bytes(before) != canonical_bytes(after):
        yield path


def _refuse_equal_steps(keys: Mapping[str, str], sources: Mapping[str, _Source]) -> None:
    """Refuse steps that share a result key and would get different results.

    ``keys`` has the planned key of each step whose inputs are known. Any other step gets the same
    check in the run, when its inputs are known.
    """
    owners: dict[str, tuple[str, str]] = {}
    for name, source in sources.items():
        for key in (keys[name], source.made.task_key):
            owner, attempt = owners.setdefault(key, (name, source.made.attempt_id))
            if attempt != source.made.attempt_id:
                raise ValueError(
                    f"The steps {owner} and {name} are equal, so they cannot have different "
                    "results. Carry both from the same run"
                )
    names = {key: owner for key, (owner, _) in owners.items()}
    for name, key in keys.items():
        if name not in sources:
            refuse_equal_step(name, key, names)


def _verify_files(
    store: FileArtifactStore,
    step: PlannedStep,
    inputs: Mapping[str, ArtifactRef],
    made: MadeResult,
) -> None:
    try:
        verify_task_outputs(
            store,
            step.operation,
            made.task_key,
            inputs,
            made.result.outputs,
            producer=made.producer,
        )
    except ValueError as error:
        raise ValueError(
            f"Step {step.name} cannot be carried from run {made.run_id}. {error}"
        ) from error
