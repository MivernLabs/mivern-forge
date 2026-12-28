"""Carry finished results into a new run although the code or packages of their steps changed.

The user names a step and an earlier run. Each step whose output the step read comes along, because
the lineage of its files names exactly those artifacts. The plan of the new run saves the choice.

A step with ``each`` carries the results of its parts one by one, also from a run that did not
finish. The list can be known only in the run, so the run finds the result of each value.
"""

from __future__ import annotations

import contextlib
import json
import shlex
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, Literal

from pydantic import Field, JsonValue

from mivern_forge.compute.locked_image import ImageIdentity, read_image_identity
from mivern_forge.pipeline.artifacts import (
    ArtifactRef,
    Record,
    canonical_bytes,
    digest,
    ordered_bytes,
)
from mivern_forge.pipeline.entry_order import keeps_order, reordered, without_order
from mivern_forge.pipeline.part_steps import (
    link_parts,
    list_identity,
    plan_parts,
    problem_lines,
    with_part_inputs,
)
from mivern_forge.pipeline.parts import (
    PartList,
    first_list,
    is_part,
    linked_inputs,
    owning_step,
    part_name,
    part_position,
    shown_value,
)
from mivern_forge.pipeline.planning import (
    CarriedParts,
    CarriedResult,
    CompiledPlan,
    EarlierResults,
    PlannedStep,
    step_reference,
)
from mivern_forge.pipeline.provenance_comparison import short_value
from mivern_forge.pipeline.state import MadeResult, StateStore
from mivern_forge.pipeline.storage import FileArtifactStore, failure_reason
from mivern_forge.pipeline.values import load_value
from mivern_forge.pipeline.verification import verify_task_outputs
from mivern_forge.suggestions import UnknownStep
from mivern_forge.text import clean_text, counted, visible_text

ImagePair = tuple[ImageIdentity | None, ImageIdentity | None]

_CODE_LENGTH = 12
# How many untraced files the preview names for a group of parts, and how many values that may
# still run.
_SHOWN_FILES = 10
_SHOWN_VALUES = 10
# What the user judges, because it can change a result without a change of the settings.
_JUDGED = {"operation.code_sha256", "operation.environment_sha256"}
# Fields of a plan entry that say only when a step runs. They have no effect on its result.
_NO_EFFECT = {"needs", "cache", "replay_safe", "carried_parts"}

FileCheck = Literal["not_checked", "verified", "unchecked_remote"]
_FILES: dict[FileCheck, str] = {
    "verified": "verified",
    "unchecked_remote": "at a provider, unchecked",
    "not_checked": "unchecked",
}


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
    files: FileCheck
    problems: tuple[str, ...] = ()
    warnings: tuple[str, ...] = ()
    change_details: dict[str, tuple[str, ...]] = Field(default_factory=dict)
    # The locked images of the result and of the new plan. The JSON leaves them out.
    images: ImagePair = Field(default=(None, None), exclude=True)


class CarriedGroup(Record):
    """Parts whose results the same code and packages made, in one run or in several."""

    # The run that made the newest of them.
    run_id: str
    runs: int
    parts: int
    first_accepted_at: str | None
    last_accepted_at: str | None
    changed: tuple[str, ...]
    untraced_files: tuple[str, ...]
    change_details: dict[str, tuple[str, ...]] = Field(default_factory=dict)
    # The locked images of the results and of the new plan. The JSON leaves them out.
    images: ImagePair = Field(default=(None, None), exclude=True)


class CarriedStepParts(Record):
    """The results that the parts of a step with ``each`` would take. Every other part runs."""

    step: str
    # The step that read the results. Empty if the user named this one.
    read_by: str | None
    # The run that the user named. It can have reused or carried results of older runs.
    run_id: str
    # The key of the step in the new plan, without its list.
    planned_key: str
    saved_parts: int
    # How many of ``values`` take a result, or how many of the saved parts can be taken if Forge
    # does not know the list yet. Then ``values`` and ``parts_to_run`` are empty.
    taken: int
    values: int | None
    # Equal values share one part, so this can be less than the number of values that run.
    parts_to_run: int | None
    # The step that makes the list, if a step does.
    list_from: str | None
    # The parts whose files failed a check of this preview, each with its value and the problem.
    damaged: tuple[str, ...]
    # How many parts of the run have an attempt at a provider that has not ended. If Forge knows
    # the new list, this counts only the values in it, because no other work can repeat.
    may_still_run: int
    groups: tuple[CarriedGroup, ...]
    files: FileCheck
    problems: tuple[str, ...] = ()
    warnings: tuple[str, ...] = ()
    # One entry for each group. The JSON leaves it out, because it names every result.
    results: tuple[EarlierResults, ...] = Field(exclude=True)
    # The value of each part that ``may_still_run`` counts. The JSON leaves it out too.
    running_values: tuple[JsonValue, ...] = Field(default=(), exclude=True)


class CarryPreview(Record):
    """What a new run would carry, in plan order. Its code stands for exactly these results."""

    steps: tuple[CarriedStep, ...]
    parts: tuple[CarriedStepParts, ...] = Field(default=(), exclude_if=lambda parts: not parts)

    @property
    def code(self) -> str:
        facts: dict[str, object] = {
            item.step: [item.planned_key, item.attempt_id] for item in self.steps
        }
        for item in self.parts:
            results = {key: made for group in item.results for key, made in group.results.items()}
            facts[item.step] = [item.planned_key, results]
        return digest(facts)[:_CODE_LENGTH]

    def lines(
        self, *, stamp: Callable[[str], str] = str, options: Sequence[str] = ()
    ) -> Iterator[str]:
        """Describe each carry, using the caller's time format.

        The steps with ``each`` come first, because another step comes along with its parts or
        reads them. ``options`` has the options that a command in the text needs.
        """
        for parts in self.parts:
            yield from _parts_lines(parts, stamp, options)
        for item in self.steps:
            title = f"Carry {item.step} from run {item.run_id}"
            if item.made_by_step != item.step:
                title += f", where step {item.made_by_step} made it"
            if item.accepted_at is not None:
                title += f", made {stamp(item.accepted_at)}"
            if item.read_by is not None:
                title += f", because {item.read_by} read its output"
            yield clean_text(title)
            yield from _change_lines(item, item)
            for problem in item.problems:
                yield f"  {clean_text(problem)}"
            for warning in item.warnings:
                yield f"  Warning: {clean_text(warning)}"
            for path in item.untraced_files:
                yield f"  Untraced file: {clean_text(path)}"
            yield f"  Files: {_FILES[item.files]}"
        done = [item.step for item in self.parts if item.parts_to_run == 0]
        done += [item.step for item in self.steps]
        if len(done) == len(self.parts) + len(self.steps):
            yield "These steps will not run."
        elif done:
            yield clean_text(f"These steps will not run: {', '.join(done)}")

    def __str__(self) -> str:
        return "\n".join((*self.lines(), f"Confirmation code: {self.code}"))


def _change_lines(
    made: CarriedStep | CarriedGroup, step: CarriedStep | CarriedStepParts
) -> Iterator[str]:
    """Say what changed since the results were made."""
    if made.changed:
        yield "  Changed since then:"
        for part in made.changed:
            yield f"    {clean_text(part)}"
            for detail in made.change_details.get(part, ()):
                yield f"      {clean_text(detail)}"
    elif step.problems or step.warnings or made.untraced_files:
        yield "  Forge found no change in the code it can follow."
    else:
        yield "  Code and environment are unchanged."


def _parts_lines(
    item: CarriedStepParts, stamp: Callable[[str], str], options: Sequence[str]
) -> Iterator[str]:
    title = f"Carry the parts of {item.step} from run {item.run_id}"
    if item.read_by is not None:
        title += f", because {item.read_by} read them"
    yield clean_text(title)
    if item.values == 0:
        yield "  The list is empty now, so no part runs"
        return
    if item.values is None or item.parts_to_run is None:
        line = (
            f"  {item.taken:,} of its {counted(item.saved_parts, 'part')} have a result that this"
        )
        line += " run can take"
        if others := item.saved_parts - item.taken:
            line += f". {others:,} failed, did not finish or need{'s' if others == 1 else ''} a"
            line += " damaged result"
        yield line
        yield clean_text(
            "  A value that has none of these results runs. Forge knows how many when "
            f"{item.list_from} is done"
        )
    else:
        run = item.values - item.taken
        yield f"  {item.taken:,} of {counted(item.values, 'value')} take a result, and {run:,} run"
    if item.damaged:
        yield "  These parts have a damaged result, so they do not take it:"
        for line in item.damaged:
            yield f"    {clean_text(line)}"
    if item.may_still_run:
        again = "this run would start the same work again"
        if item.values is None:
            again += " if its list has them"
        yield clean_text(
            f"  These values may still run at the provider in run {item.run_id}, and {again}:"
        )
        for value in item.running_values[:_SHOWN_VALUES]:
            yield clean_text(f"    {shown_value(value)}")
        if len(item.running_values) > _SHOWN_VALUES:
            yield f"    And {len(item.running_values) - _SHOWN_VALUES:,} more"
        command = shlex.join(["forge", "cancel", item.run_id, *options])
        yield clean_text(f"  Run {command} first")
    for group in item.groups:
        line = f"{counted(group.parts, 'part')} made in run {group.run_id}"
        if group.runs > 1:
            line += f" and {counted(group.runs - 1, 'earlier run')}"
        if group.first_accepted_at is not None and group.last_accepted_at is not None:
            first, last = stamp(group.first_accepted_at), stamp(group.last_accepted_at)
            line += f", {first}" if first == last else f", {first} to {last}"
        yield clean_text(f"  {line}")
        for line in _change_lines(group, item):
            yield f"  {line}"
        for path in group.untraced_files[:_SHOWN_FILES]:
            yield f"    Untraced file: {clean_text(path)}"
        if len(group.untraced_files) > _SHOWN_FILES:
            yield f"    And {len(group.untraced_files) - _SHOWN_FILES:,} more"
    for problem in item.problems:
        yield f"  {clean_text(problem)}"
    for warning in item.warnings:
        yield f"  Warning: {clean_text(warning)}"
    yield f"  Files: {_FILES[item.files]}"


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


@dataclass(frozen=True)
class _PartsSource:
    run_id: str
    read_by: str | None
    # The results of the parts in that run, whatever run made them.
    made: tuple[MadeResult, ...]
    # The list of the step in that run, and what names the artifact that had it.
    values: PartList
    list_source: dict[str, JsonValue] | None
    # A carried step that read all parts of a step, with the name of that step. All results have
    # to come then. In a chain it is a later step that was read.
    whole_for: tuple[str, str] | None


def preview_carry(
    plan: CompiledPlan,
    state: StateStore,
    steps: Mapping[str, str],
    *,
    open_store: Callable[[str | None], FileArtifactStore],
    check_files: bool = True,
) -> CarryPreview:
    """Find the results to carry and say what changed. Raise ValueError if one does not fit.

    With ``check_files``, also check every digest of the files in local stores. This changes no
    state and starts nothing.
    """
    sources, parts_sources = _find_sources(plan, state, steps)
    outputs = {name: _outputs(source.made) for name, source in sources.items()}
    lists: dict[str, PartList] = {}
    parts: dict[str, CarriedStepParts] = {}
    planned: dict[str, tuple[PlannedStep, dict[str, ArtifactRef]]] = {}
    for step in plan.steps:
        read = with_part_inputs(step, lists)
        if step.name in parts_sources:
            parts[step.name] = _choose_parts(
                plan,
                state,
                read,
                parts_sources[step.name],
                lists=lists,
                chosen=parts,
                outputs=outputs,
                made_by={name: item.made for name, item in sources.items()},
                open_store=open_store,
                check_files=check_files,
            )
        elif step.name in sources or (
            step.spec.each is None and _producers(step) <= sources.keys()
        ):
            planned[step.name] = (read, _resolve_inputs(read, outputs))
    keys = {name: step.task_key(inputs) for name, (step, inputs) in planned.items()}
    _refuse_equal_steps(keys, sources)

    carried = []
    for step in plan.steps:
        if step.name not in sources:
            continue
        source = sources[step.name]
        made = source.made
        trace = step.operation.trace
        files: FileCheck = "not_checked"
        if check_files:
            try:
                files = _check_files(open_store, *planned[step.name], made)
            except ValueError as error:
                raise ValueError(
                    f"Step {step.name} cannot be carried from run {made.run_id}. {error}"
                ) from error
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
                change_details=_change_details(plan, step.name, made, source.changed),
                images=_images(step, state.workspace, made),
            )
        )
    return CarryPreview(steps=tuple(carried), parts=tuple(parts.values()))


def _change_details(
    plan: CompiledPlan, step: str, made: MadeResult, changed: Iterable[str]
) -> dict[str, tuple[str, ...]]:
    before, after = made.entry["operation"], plan.snapshot["steps"][step]["operation"]
    return {
        part: (f"{short_value(before[part])} to {short_value(after[part])}",) for part in changed
    }


def _images(step: PlannedStep, workspace: Path, made: MadeResult) -> ImagePair:
    before = read_image_identity(workspace, made.entry["operation"]["environment_sha256"])
    locked = None if step.compute is None else step.compute.locked_image
    return before, None if locked is None else locked.identity


def match_parts(
    carried: Sequence[EarlierResults],
    steps: Mapping[str, PlannedStep],
    inputs: Mapping[str, Mapping[str, ArtifactRef]],
) -> dict[str, str]:
    """Return the attempt whose result each part takes. A part without one runs.

    A key covers the value, the parameters and the inputs, so a part cannot take the result of
    another value. ``inputs`` leaves out a part that reads something new.
    """
    found = {}
    for name, refs in inputs.items():
        for earlier in carried:
            attempt = earlier.results.get(steps[name].task_key(refs, earlier))
            if attempt is not None:
                found[name] = attempt
                break
    return found


def _known_values(
    step: PlannedStep,
    made_by: Mapping[str, MadeResult],
    open_store: Callable[[str | None], FileArtifactStore],
) -> object:
    """Return the list of a step with ``each`` if the pipeline or a carried result has it, or None.

    A list at a provider stays unknown, because nothing asks the provider before the run.
    """
    assert step.spec.each is not None
    (values,) = step.spec.each.values()
    if not isinstance(values, str):
        return values
    producer, port = step_reference(values)
    made = made_by.get(producer)
    if made is None or made.result.location.remote:
        return None
    path, _ = open_store(made.result.location.identity).read(_outputs(made)[port])
    return load_value(path, "json")


def _open_list(
    plan: CompiledPlan,
    step: PlannedStep,
    values: object,
    *,
    lists: Mapping[str, PartList],
    outputs: Mapping[str, Mapping[str, ArtifactRef]],
) -> tuple[PartList, dict[str, PlannedStep], dict[str, dict[str, ArtifactRef]]]:
    """Return the list of a step with ``each``, its parts, and what each part reads.

    A step that takes the results of another one has the list of that one, and not ``values``. A
    part that reads something new has no inputs here.
    """
    assert step.spec.each is not None
    (parameter,) = step.spec.each
    shared = _resolve_inputs(step, outputs)
    linked = linked_inputs(plan.snapshot["steps"], step.name)
    if not linked:
        parts, steps = plan_parts(step, values)
        return parts, steps, dict.fromkeys(steps, shared)
    producer, port = step_reference(linked[parameter])
    parts = lists[producer]
    steps = link_parts(step, parts)
    inputs = {
        name: {**shared, parameter: read[port]}
        for name in steps
        if (read := outputs.get(part_name(producer, part_position(name)))) is not None
    }
    return parts, steps, inputs


def _choose_parts(
    plan: CompiledPlan,
    state: StateStore,
    step: PlannedStep,
    source: _PartsSource,
    *,
    lists: dict[str, PartList],
    chosen: Mapping[str, CarriedStepParts],
    outputs: dict[str, dict[str, ArtifactRef]],
    made_by: Mapping[str, MadeResult],
    open_store: Callable[[str | None], FileArtifactStore],
    check_files: bool,
) -> CarriedStepParts:
    """Choose a result for each part, and add the list and the results to the given mappings.

    If the list is not known before the run, this chooses for the list of the source run.
    """
    assert step.spec.each is not None
    (reference,) = step.spec.each.values()
    producer, port = step_reference(reference) if isinstance(reference, str) else ("", "")
    listed = outputs.get(producer, {}).get(port)
    values: object = list(source.values.values)
    if linked_inputs(plan.snapshot["steps"], step.name):
        known = chosen[producer].values is not None
    elif listed is not None and list_identity(listed) == source.list_source:
        known = True
    else:
        try:
            found_values = _known_values(step, made_by, open_store)
        except ValueError as error:
            raise ValueError(
                f"Step {producer} cannot be carried from run {made_by[producer].run_id}. {error}"
            ) from error
        known = found_values is not None
        values = found_values if known else values
    parts, steps, inputs = _open_list(plan, step, values, lists=lists, outputs=outputs)

    results = {made.attempt_id: made for made in source.made}
    found = match_parts(_by_code(source.made), steps, inputs)
    files: FileCheck = "not_checked"
    damaged: dict[str, str] = {}
    if check_files:
        files = "verified"
        for name, attempt in found.items():
            made = results[attempt]
            try:
                checked = _check_files(open_store, steps[name], inputs[name], made)
            except ValueError as error:
                store = open_store(made.result.location.identity)
                # A store that is away for a moment must not make its parts run again.
                if failure_reason(error) == "unreadable" or not store.root.is_dir():
                    raise ValueError(
                        f"Forge cannot read the results of step {step.name} in {store.root}, so "
                        f"it cannot carry them. {error}"
                    ) from error
                damaged[name] = str(error)
            else:
                files = checked if checked == "unchecked_remote" else files
        found = {name: attempt for name, attempt in found.items() if name not in damaged}

    lists[step.name] = parts
    outputs.update({name: _outputs(results[attempt]) for name, attempt in found.items()})
    names = parts.names(step.name)
    taken = sum(name in found for name in names)
    if source.whole_for is not None:
        _refuse_part_of_list(source, parts, len(names) - taken)
    elif not found and (steps or not known):
        advice = "Start the run without this carry"
        if producer in chosen and chosen[producer].taken:
            advice = f"Carry step {producer} instead, and let {step.name} run"
        raise ValueError(
            f"Run {source.run_id} has no result that a part of step {step.name} can take. {advice}"
        )
    trace = step.operation.trace
    _, _, listed_by = first_list(plan.snapshot["steps"], step.name)
    positions = {
        part_position(attempt.step)
        for attempt in state.open_attempts("remote")
        if attempt.run_id == source.run_id
        and owning_step(attempt.step) == step.name
        and is_part(attempt.step)
        and attempt.ended_at is None
    }
    listed_now = {ordered_bytes(value) for value in parts.values}
    running = tuple(
        value
        for value in (source.values.values[position] for position in sorted(positions))
        if not known or ordered_bytes(value) in listed_now
    )
    by_code = _by_code([results[attempt] for attempt in found.values()])
    counts = Counter(found[name] for name in names if name in found)
    return CarriedStepParts(
        step=step.name,
        read_by=source.read_by,
        run_id=source.run_id,
        planned_key=step.task_key(_resolve_inputs(step, outputs)),
        saved_parts=len(source.values.values),
        taken=taken,
        values=len(names) if known else None,
        parts_to_run=len(steps) - len(found) if known else None,
        list_from=step_reference(listed_by)[0] if isinstance(listed_by, str) else None,
        damaged=tuple(line.strip() for line in problem_lines(step.name, parts, damaged)),
        may_still_run=len(running),
        groups=tuple(
            _describe_group(
                plan, step, [results[a] for a in item.results.values()], counts, state.workspace
            )
            for item in by_code
        ),
        files=files,
        problems=() if trace is None else trace.no_reuse,
        warnings=() if trace is None else trace.warnings,
        results=tuple(by_code),
        running_values=running,
    )


def _by_code(results: Iterable[MadeResult]) -> list[EarlierResults]:
    """Group results by the code and packages that made them."""
    groups: dict[tuple[str, str, bool], dict[str, str]] = {}
    for made in results:
        operation = made.entry["operation"]
        made_with = operation["code_sha256"], operation["environment_sha256"]
        group = groups.setdefault((*made_with, keeps_order(made.entry)), {})
        group[made.task_key] = made.attempt_id
    return [
        EarlierResults(
            code_sha256=code, environment_sha256=environment, keeps_order=order, results=results
        )
        for (code, environment, order), results in groups.items()
    ]


def _describe_group(
    plan: CompiledPlan,
    step: PlannedStep,
    made: Sequence[MadeResult],
    counts: Mapping[str, int],
    workspace: Path,
) -> CarriedGroup:
    newest = max(made, key=lambda item: item.accepted_at or "")
    times = sorted(item.accepted_at for item in made if item.accepted_at is not None)
    before, after = newest.entry["operation"], plan.snapshot["steps"][step.name]["operation"]
    judged = sorted(name.removeprefix("operation.") for name in _JUDGED)
    changed = tuple(name for name in judged if before[name] != after[name])
    return CarriedGroup(
        run_id=newest.run_id,
        runs=len({item.run_id for item in made}),
        parts=sum(counts[item.attempt_id] for item in made),
        first_accepted_at=times[0] if times else None,
        last_accepted_at=times[-1] if times else None,
        changed=changed,
        untraced_files=tuple(sorted({path for item in made for path in item.untraced_files})),
        change_details=_change_details(plan, step.name, newest, changed),
        images=_images(step, workspace, newest),
    )


def _refuse_part_of_list(source: _PartsSource, parts: PartList, missing: int) -> None:
    """Refuse the carry of a step that read a whole list, unless the whole list comes along."""
    if parts.encoded != source.values.encoded:
        problem = "its list is different now"
    elif missing:
        problem = f"{missing:,} of {len(parts.values):,} cannot"
    else:
        return
    assert source.whole_for is not None
    reader, read = source.whole_for
    raise ValueError(
        f"Step {reader} read the results of all parts of step {read} in run {source.run_id}, so "
        f"all of them have to come too, but {problem}. Carry step {read} instead, and let "
        f"{reader} run"
    )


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
    preview = preview_carry(plan, state, request.steps, open_store=open_store, check_files=False)
    if request.confirm != preview.code:
        # Only a look at the files shows the damaged parts, which the preview leaves out.
        preview = preview_carry(plan, state, request.steps, open_store=open_store)
    if request.confirm != preview.code:
        raise CarryNotConfirmed(
            f"The code {clean_text(request.confirm)} does not stand for what the run would carry "
            "now. Nothing was started.",
            preview,
        )
    if request.reason is None or not visible_text(request.reason).strip():
        raise CarryReasonRequired("Say why the changes do not matter for the carried results")
    return with_choice(plan, preview, request.reason.strip())


def with_choice(plan: CompiledPlan, preview: CarryPreview, reason: str) -> CompiledPlan:
    """Return the plan with what the preview would carry."""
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
        {
            item.step: tuple(
                CarriedParts(run_id=item.run_id, reason=reason, **dict(group))
                for group in item.results
            )
            for item in preview.parts
        },
        {item.step: item.parts_to_run for item in preview.parts},
    )


def with_carried(
    plan: CompiledPlan,
    carried: Mapping[str, CarriedResult],
    parts: Mapping[str, tuple[CarriedParts, ...]],
    parts_to_run: Mapping[str, int | None],
) -> CompiledPlan:
    """Return the plan with these choices. Its key and default run ID then cover them.

    ``parts_to_run`` has the number of other parts, if it is known. The plan does not save it.
    """
    if not (carried or parts or any(step.carried or step.carried_parts for step in plan.steps)):
        return plan
    entries = {}
    for name, entry in plan.snapshot["steps"].items():
        entry = {key: v for key, v in entry.items() if key not in {"carried", "carried_parts"}}
        if name in carried:
            entry["carried"] = carried[name].model_dump(mode="json")
        if parts.get(name):
            entry["carried_parts"] = [item.model_dump(mode="json") for item in parts[name]]
        entries[name] = entry
    return replace(
        plan,
        steps=tuple(
            replace(
                step,
                carried=carried.get(step.name),
                carried_parts=parts.get(step.name, ()),
                parts_to_run=parts_to_run.get(step.name),
            )
            for step in plan.steps
        ),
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
        {
            name: tuple(CarriedParts.model_validate(item) for item in entry["carried_parts"])
            for name, entry in saved["steps"].items()
            if "carried_parts" in entry
        },
        {},
    )


def with_known_counts(
    plan: CompiledPlan,
    state: StateStore,
    run_id: str,
    *,
    open_store: Callable[[str | None], FileArtifactStore],
) -> CompiledPlan:
    """Count the parts without a carried result, for a resume with the saved choice in ``plan``.

    A list that the run did not reach yet can be in the pipeline or in a carried result. Without
    one the count stays unknown.
    """
    made_by = {
        step.name: state.made_result(step.carried.attempt_id)
        for step in plan.steps
        if step.carried is not None
    }
    outputs = {name: _outputs(made) for name, made in made_by.items()}
    lists: dict[str, PartList] = {}
    counts: dict[str, int] = {}
    for planned in plan.steps:
        if not planned.carried_parts:
            continue
        linked = linked_inputs(plan.snapshot["steps"], planned.name).values()
        read = _producers(planned) | {step_reference(value)[0] for value in linked}
        if not read <= outputs.keys() | lists.keys():
            continue
        values: object = None
        if not linked:
            saved, _ = state.saved_list(run_id, planned.name)
            # The run reads the file again and reports what is wrong with it.
            with contextlib.suppress(ValueError):
                values = (
                    _known_values(planned, made_by, open_store)
                    if saved is None
                    else list(saved.values)
                )
            if values is None:
                continue
        step = with_part_inputs(planned, lists)
        parts, steps, inputs = _open_list(plan, step, values, lists=lists, outputs=outputs)
        found = match_parts(planned.carried_parts, steps, inputs)
        made = state.made_results(found.values())
        outputs.update({name: _outputs(made[attempt]) for name, attempt in found.items()})
        lists[planned.name] = parts
        counts[planned.name] = len(steps) - len(found)
    return replace(
        plan,
        steps=tuple(replace(step, parts_to_run=counts.get(step.name)) for step in plan.steps),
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
        outputs[step.name] = _outputs(state.made_result(step.carried.attempt_id))
        owners.setdefault(step.carried.task_key, step.name)
        # Every step that a carried step reads is carried too, and comes before it. One that reads
        # the results of parts needs no planned key, because no other step can be equal to it.
        if _producers(step) <= outputs.keys():
            owners.setdefault(step.task_key(_resolve_inputs(step, outputs)), step.name)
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
) -> tuple[dict[str, _Source], dict[str, _PartsSource]]:
    """Find the results of each named step, and of each step that it read, in the same run."""
    if not steps:
        raise ValueError("Name at least one step to carry")
    planned = {step.name for step in plan.steps}
    for name in steps:
        if name not in planned:
            raise UnknownStep(f"The pipeline has no step {name}", name, planned)

    # The runs that a step has to come from, each with the step that read its output there.
    wanted: dict[str, dict[str, str | None]] = {name: {run: None} for name, run in steps.items()}
    sources: dict[str, _Source] = {}
    parts: dict[str, _PartsSource] = {}
    # Each step whose whole list a carried step needs, with that step and what it read.
    whole: dict[str, tuple[str, str]] = {}
    for step in reversed(plan.steps):  # A step comes after everything that it reads.
        if step.name not in wanted:
            continue
        runs = wanted[step.name]
        read = _producers(step)
        whole |= {producer: (step.name, producer) for producer in read}
        if step.spec.each is None:
            sources[step.name] = _find_source(plan, state, step.name, runs)
        else:
            parts[step.name] = _find_parts(
                plan, state, step.name, runs, whole_for=whole.get(step.name)
            )
            linked = linked_inputs(plan.snapshot["steps"], step.name)
            for value in step.spec.each.values():
                # Without all parts, the step that makes the list can run again.
                if isinstance(value, str) and (linked or step.name in whole):
                    producer = step_reference(value)[0]
                    read.add(producer)
                    if step.name in whole:
                        whole[producer] = whole[step.name]
        for producer in read:
            for run_id in runs:
                wanted.setdefault(producer, {}).setdefault(run_id, step.name)
    return sources, parts


def _find_attempts(
    plan: CompiledPlan, state: StateStore, step: str, runs: Mapping[str, str | None]
) -> tuple[str, dict[str, str]]:
    """Return one of ``runs`` and the attempts that made the result of the step, or of its parts.

    Each of the runs must have the same ones.
    """
    has_each = "each" in plan.snapshot["steps"][step]
    found: dict[frozenset[str], str] = {}
    attempts: dict[str, str] = {}
    for run_id, reader in runs.items():
        needed = "" if reader is None else f". Step {reader} read its output, so it has to come too"
        tasks = {task["name"] for task in state.status(run_id)["tasks"]}
        if step not in tasks:
            raise UnknownStep(f"Run {run_id} has no step {step}{needed}", step, tasks)
        attempts = state.origin_attempts(run_id, step)
        if has_each:
            attempts.pop(step, None)  # Forge made the list of the results itself.
        elif step not in attempts:
            raise ValueError(
                f"Step {step} has no valid result in run {run_id}, so Forge cannot carry it{needed}"
            )
        else:
            attempts = {step: attempts[step]}
        found.setdefault(frozenset(attempts.values()), run_id)
    if len(found) > 1:
        raise ValueError(
            f"Step {step} would come from different results, those of the runs "
            f"{', '.join(sorted(found.values()))}. Carry the steps that read it from one run"
        )
    return next(iter(found.values())), attempts


def _find_source(
    plan: CompiledPlan, state: StateStore, step: str, runs: Mapping[str, str | None]
) -> _Source:
    run_id, attempts = _find_attempts(plan, state, step, runs)
    made = state.made_result(attempts[step])
    changed = _check_changes(plan, state, step, run_id, runs, [made])
    read_by = None if None in runs.values() else next(iter(runs.values()))
    return _Source(made, read_by, changed)


def _find_parts(
    plan: CompiledPlan,
    state: StateStore,
    step: str,
    runs: Mapping[str, str | None],
    *,
    whole_for: tuple[str, str] | None,
) -> _PartsSource:
    run_id, attempts = _find_attempts(plan, state, step, runs)
    made = tuple(state.made_results(attempts.values()).values())
    _check_changes(plan, state, step, run_id, runs, made)
    values, list_source = state.saved_list(run_id, step)
    if values is None:  # The run ended before it knew the list, so it started no part.
        values = PartList.of([])
    read_by = None if None in runs.values() else next(iter(runs.values()))
    return _PartsSource(run_id, read_by, made, values, list_source, whole_for)


def _check_changes(
    plan: CompiledPlan,
    state: StateStore,
    step: str,
    run_id: str,
    runs: Mapping[str, str | None],
    results: Iterable[MadeResult],
) -> tuple[str, ...]:
    """Name what the user has to judge. Refuse the carry if anything else changed.

    The values of ``each`` can differ, because each part finds its result by its value.
    """
    planned = json.loads(canonical_bytes(plan.snapshot["steps"][step]))
    entry = _without_values(planned)
    changed: dict[str, None] = {}
    moved: dict[str, None] = {}
    # An equal step can have made the result. It can read other steps, whose outputs are the same.
    named = [state.saved_plan(run)["steps"][step] for run in runs]
    ignored = _NO_EFFECT | {"inputs"}
    entries = {(made.run_id, owning_step(made.step)): made.entry for made in results}
    for made_entry in entries.values() if entries else named:
        moved |= dict.fromkeys(reordered(made_entry, planned).get("params", ()))
        for name in _differences(_without_values(made_entry), entry):
            if name.split(".")[0] not in ignored:
                changed[name] = None
    inputs = {
        name for saved in named for name in _differences(saved["inputs"], entry["inputs"], "inputs")
    }
    refused = [name for name in changed if name not in _JUDGED] + sorted(inputs)
    refused += [f"the order of the entries in params.{name}" for name in moved]
    if refused:
        reader = runs[run_id]
        needed = "" if reader is None else f" Step {reader} read its output, so it has to come too."
        raise ValueError(
            f"Step {step} cannot be carried from run {run_id}. Only its code and packages may "
            f"differ, and this differs too: {', '.join(refused)}.{needed} Undo the change, or run the step again"
        )
    if plan.profile is None and any(made.result.location.remote for made in results):
        raise ValueError(
            f"Step {step} cannot be carried from run {run_id} without a compute profile, because "
            "its files are at a provider. Give the compute profile"
        )
    return tuple(name.removeprefix("operation.") for name in changed)


def _without_values(entry: Mapping[str, Any]) -> dict[str, Any]:
    """Return a plan entry without the order of its values and without the list of ``each``."""
    kept = without_order(entry)
    return kept | {"each": dict.fromkeys(kept["each"])} if kept.get("each") else kept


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


def _check_files(
    open_store: Callable[[str | None], FileArtifactStore],
    step: PlannedStep,
    inputs: Mapping[str, ArtifactRef],
    made: MadeResult,
) -> FileCheck:
    """Check the files of a result in a local store. A preview does not ask a provider."""
    if made.result.location.remote:
        return "unchecked_remote"
    verify_task_outputs(
        open_store(made.result.location.identity),
        step.operation,
        made.task_key,
        inputs,
        made.result.outputs,
        producer=made.producer,
    )
    return "verified"
