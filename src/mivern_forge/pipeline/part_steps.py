"""Turn the planned steps around ``each`` into steps that the runner can run.

The plan has one entry for a step with ``each`` and one for a step that reads its output, because
the list is known only in the run. The steps from here have the result keys that the same steps
would have if the user had written every value and every input by hand.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path

from pydantic import BaseModel, JsonValue

from mivern_forge.pipeline.artifacts import (
    ArtifactDraft,
    ArtifactIdentity,
    ArtifactRef,
    Record,
    canonical_bytes,
    digest,
)
from mivern_forge.pipeline.operations import BoundParameters, Operation, TaskContext, entry_port
from mivern_forge.pipeline.parts import (
    MAX_FAILED_PARTS,
    PartList,
    part_name,
    part_position,
    part_reference,
    shown_value,
)
from mivern_forge.pipeline.planning import PlannedStep, StepSpec, step_reference
from mivern_forge.pipeline.values import PARTS_PORT

# How many failed parts the error of a step lists. ``forge show`` lists all.
SHOWN_FAILED_PARTS = 10

_GATHER = "mivern.forge.parts@1"


@dataclass
class PartGroup:
    """The parts of one step in one invocation. ``left`` has those that can still end.

    ``taken`` has the outputs of the parts that took a carried result when Forge opened the list.
    """

    step: PlannedStep
    parts: PartList
    steps: dict[str, PlannedStep]
    failed: set[str]
    taken: dict[str, dict[str, ArtifactRef]] = field(default_factory=dict)
    left: set[str] = field(init=False)

    def __post_init__(self) -> None:
        self.left = self.steps.keys() - self.failed - self.taken.keys()

    @property
    def max_failed_parts(self) -> int:
        return (
            MAX_FAILED_PARTS if self.step.max_failed_parts is None else self.step.max_failed_parts
        )

    @property
    def stopped(self) -> bool:
        return len(self.failed) >= self.max_failed_parts and bool(self.left)


def plan_parts(step: PlannedStep, values: object) -> tuple[PartList, dict[str, PlannedStep]]:
    """Check the list of a step with ``each``, and return the step of each different value."""
    assert step.spec.each is not None and step.operation.bind_each is not None
    (name,) = step.spec.each
    bound = step.operation.bind_each(step.parameters.value, values)
    parts = PartList.of([value for value, _ in bound])
    spec = step.spec.model_copy(update={"each": None})
    steps = {}
    for position in parts.positions:
        value, parameters = bound[position]
        part = replace(
            step,
            name=part_name(step.name, position),
            spec=spec,
            parameters=parameters,
            dependencies=(),
        )
        steps[part.name] = _with_source(part, {name: value}, {})
    return parts, steps


def link_parts(step: PlannedStep, parts: PartList) -> dict[str, PlannedStep]:
    """Return the step of each part that reads the result of the same part of another step.

    ``parts`` is the list of that other step. This step then has the same values in the same order.
    """
    assert step.spec.each is not None
    ((name, reference),) = step.spec.each.items()
    assert isinstance(reference, str)
    steps = {}
    for position in parts.positions:
        inputs = {**step.spec.inputs, name: part_reference(reference, position)}
        spec = step.spec.model_copy(update={"each": None, "inputs": inputs})
        part = replace(step, name=part_name(step.name, position), spec=spec, dependencies=())
        steps[part.name] = part
    return steps


def _with_source(
    step: PlannedStep, arguments: Mapping[str, JsonValue], input_lists: Mapping[str, int]
) -> PlannedStep:
    """Give the process that runs the step more arguments and the lengths of more lists."""
    if step.compute is None:
        return step
    source = step.compute.source
    source = source.model_copy(
        update={
            "arguments": {**source.arguments, **arguments},
            "input_lists": {**source.input_lists, **input_lists},
        }
    )
    return replace(step, compute=replace(step.compute, source=source))


def with_part_inputs(step: PlannedStep, lists: Mapping[str, PartList]) -> PlannedStep:
    """Give a step one input port for each part whose result it reads.

    ``lists`` has the steps with ``each`` that are complete. Forge then checks, copies and records
    each result under its own part, as for a list of step outputs in the plan.
    """
    inputs: dict[str, str | ArtifactRef] = {}
    # A part that is linked to another part gets that input later, so only its port is there now.
    ports = {
        name: port for name, port in step.operation.inputs.items() if name not in step.spec.inputs
    }
    lengths: dict[str, int] = {}
    for name, value in step.spec.inputs.items():
        producer, output = step_reference(value) if isinstance(value, str) else ("", "")
        port = step.operation.inputs[name]
        if producer not in lists:
            inputs[name], ports[name] = value, port
            continue
        parts = lists[producer].names(producer)
        lengths[name] = len(parts)
        for index, part in enumerate(parts):
            entry = entry_port(name, index)
            inputs[entry], ports[entry] = f"step://{part}/{output}", port
    if not lengths:
        return step

    empty = [name for name, length in lengths.items() if not length]
    parameters = step.parameters
    if empty:
        assert step.operation.bind_empty is not None
        parameters = step.operation.bind_empty(parameters.value, empty)
    read = replace(
        step,
        spec=step.spec.model_copy(update={"inputs": inputs}),
        operation=replace(step.operation, inputs=ports),
        parameters=parameters,
    )
    full = {name: length for name, length in lengths.items() if length}
    return _with_source(read, {name: [] for name in empty}, full)


class _Results(Record):
    """The results of the parts in list order. They have one kind and one contract."""

    kind: str
    contract: str
    artifacts: tuple[str, ...]


def _write_results(context: TaskContext, raw: BaseModel) -> dict[str, ArtifactDraft]:
    root = context.workdir / "result"
    root.mkdir()
    (root / "parts.json").write_bytes(canonical_bytes(raw.model_dump(mode="json")))
    files = {"parts.json": "application/json"}
    draft = ArtifactDraft(kind=PARTS_PORT.kind, contract=PARTS_PORT.contract, files=files)
    return {"result": draft}


def _bind_results(raw: BaseModel, base_dir: Path) -> BoundParameters:
    return BoundParameters(raw, raw.model_dump(mode="json"))


_OPERATION = Operation(
    name=_GATHER,
    parameters=_Results,
    bind=_bind_results,
    execute=_write_results,
    inputs={},
    outputs={"result": PARTS_PORT},
    # The version in the name stands for the code, because the list depends on nothing else.
    code_sha256=digest(_GATHER),
    environment_sha256=digest(_GATHER),
    replay_safe=True,
)


def gather_step(step: PlannedStep, results: Sequence[ArtifactRef]) -> PlannedStep:
    """Return the step that writes the result of a step with ``each``.

    It reads no file of a part. Forge checked each result when it accepted it, and the step that
    reads the list checks it again.
    """
    port = step.operation.outputs["result"]
    raw = _Results(
        kind=port.kind,
        contract=port.contract,
        artifacts=tuple(ref.artifact_id for ref in results),
    )
    return PlannedStep(
        name=step.name,
        spec=StepSpec(operation=_GATHER, cache=step.cache),
        operation=_OPERATION,
        parameters=_bind_results(raw, Path()),
        dependencies=(),
        no_reuse=None if step.cache == "reuse" else "cache_never",
    )


def list_identity(ref: ArtifactRef) -> dict[str, JsonValue]:
    identity: ArtifactIdentity = ref.identity()
    return identity.model_dump(mode="json")


def problem_lines(
    step: str, parts: PartList, errors: Mapping[str, str], *, rest: str = ""
) -> list[str]:
    """Name the first parts with their values and problems. ``rest`` says where the others are."""
    names = parts.names(step)
    lines = []
    for name, error in list(errors.items())[:SHOWN_FAILED_PARTS]:
        position = part_position(name)
        equal = names.count(name) - 1
        same = f" and {equal} equal part{'s' if equal > 1 else ''}" if equal else ""
        lines.append(f"  Part {position}{same}, {shown_value(parts.values[position])}. {error}")
    if len(errors) > SHOWN_FAILED_PARTS:
        lines.append(f"  And {len(errors) - SHOWN_FAILED_PARTS} more{rest}")
    return lines


def failure_message(group: PartGroup, errors: Mapping[str, str], done: Collection[str]) -> str:
    """Name the parts that failed, and say how to go on. ``done`` has the parts with a result."""
    names = group.parts.names(group.step.name)
    count = sum(name in errors for name in names)
    remaining = group.steps.keys() - done - errors.keys()
    stopped = len(errors) >= group.max_failed_parts and bool(remaining)
    lines = [f"{count} of {len(names)} parts of step {group.step.name} failed"]
    if stopped:
        lines[0] += f", and Forge stops a step after {group.max_failed_parts} different ones"
    lines[0] += "."
    lines += problem_lines(
        group.step.name,
        group.parts,
        errors,
        rest=". forge show lists all of them with value and error",
    )
    saved = sum(name in done for name in names)
    if group.taken:  # Another run finds no carried result by its key, also with the same code.
        changed = (
            "After a change of the code or the list, use a new run ID and carry these results again"
        )
    elif group.step.reusable:
        changed = (
            "After a change of the list, use a new run ID, and it takes these results too. After a "
            "change of the step's code, every part runs again unless you carry these results"
        )
    else:
        changed = (
            "After a change of the code or the list, use a new run ID. The step does not reuse "
            "results of other runs, so every part runs again unless you carry these results"
        )
    raise_limit = (
        f" Raise max_failed_parts on step {group.step.name} to let more parts finish."
        if stopped
        else ""
    )
    lines.append(
        f"{saved} {'part has' if saved == 1 else 'parts have'} a saved result.{raise_limit} "
        f"Resume the run to start only the others. {changed}."
    )
    return "\n".join(lines)
