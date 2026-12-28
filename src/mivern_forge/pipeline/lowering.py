"""Lower dataset workflow conveniences into ordinary, statically declared runner steps."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import TYPE_CHECKING, Literal

from pydantic import BaseModel, JsonValue

from mivern_forge.adapters.base import Adapter, CallBinding, ModelExport, TrainingAdapter
from mivern_forge.adapters.training.request import TrainingRequest
from mivern_forge.datasets.contracts import DatasetRequirement
from mivern_forge.datasets.table import DatasetInput
from mivern_forge.pipeline.artifacts import ArtifactRef
from mivern_forge.pipeline.bindings import DatasetBinding, DatasetMetadata, Resolve
from mivern_forge.pipeline.dataset_operations import DatasetChecks
from mivern_forge.pipeline.diagnostics import RunDiagnostics, StepFailure
from mivern_forge.pipeline.identity_callable import callable_state
from mivern_forge.pipeline.identity_environment import SourceInventory
from mivern_forge.pipeline.operations import Operation, entry_port
from mivern_forge.pipeline.type_hints import needed_hints
from mivern_forge.pipeline.values import PORTS, json_value, output_kind

if TYPE_CHECKING:
    from mivern_forge.pipeline.authoring import Step


@dataclass(frozen=True)
class _CheckedInput:
    source: object
    evidence: object


class TrainingCall(Adapter):
    """Bridge an authored request to the adapter's resolved execution request."""

    def __init__(self, adapter: TrainingAdapter, inventory: SourceInventory) -> None:
        self.adapter = adapter
        self.inventory = inventory
        self.cache: Literal["reuse", "never"] = adapter.cache
        self.replay_safe = adapter.replay_safe
        self.packages = adapter.packages

    def configuration(self) -> dict[str, JsonValue]:
        return {
            "configuration": self.adapter.configuration(),
            "train": callable_state(
                self.adapter.train,
                self.inventory,
                advice="Keep train undecorated, and call a decorated function from it.",
            ),
        }

    def bind(self, method: str, arguments: Mapping[str, JsonValue], base_dir: Path) -> CallBinding:
        return self.adapter.bind("train", arguments, base_dir)

    def operation(self, inputs: Mapping[str, object]) -> Callable[..., ModelExport]:
        """Return the call for these inputs.

        A request without a model has its own method, so that its result key says nothing of models.
        """
        return self.invoke_with_model if "model" in inputs else self.invoke

    def invoke(self, dataset: DatasetInput, recipe: dict[str, JsonValue]) -> ModelExport:
        return self.adapter.train(TrainingRequest(dataset=dataset, recipe=recipe))

    def invoke_with_model(
        self, dataset: DatasetInput, recipe: dict[str, JsonValue], model: ModelExport
    ) -> ModelExport:
        return self.adapter.train(TrainingRequest(dataset=dataset, recipe=recipe, model=model))


def _recipe(value: Mapping[str, JsonValue] | BaseModel) -> dict[str, JsonValue]:
    result = json_value(value)
    if not isinstance(result, dict):
        raise ValueError("A training recipe must be a JSON object")
    return result


def _is_model(value: object) -> bool:
    from mivern_forge.pipeline.authoring import StepOutput

    port = PORTS["model"]
    if isinstance(value, ArtifactRef):
        return (value.kind, value.contract) == (port.kind, port.contract)
    if not isinstance(value, StepOutput):
        return False
    operation = value.step.operation
    if isinstance(operation, Operation):
        return operation.outputs.get(value.port) == port
    hints = needed_hints(operation, value.step.name, {"return"})
    return output_kind(hints.get("return")) == "model"


def holds_reference(value: object) -> bool:
    """Find a step output, or an object that can hold one, at any depth of an input."""
    from mivern_forge.pipeline.authoring import StepOutput

    if isinstance(value, Mapping):
        return any(map(holds_reference, value.values()))
    if isinstance(value, (list, tuple)):
        return any(map(holds_reference, value))
    return isinstance(value, (StepOutput, DatasetBinding, DatasetMetadata, TrainingRequest))


def _check_each(step: Step) -> None:
    """Refuse an ``each`` that Forge cannot turn into parts."""
    from mivern_forge.pipeline.authoring import StepOutput

    label = f"each of step {step.name}"
    if not isinstance(step.each, Mapping) or len(step.each) != 1:
        raise ValueError(f'{label} names one parameter and its list, as {{"files": files.output}}')
    ((name, value),) = step.each.items()
    if name in step.inputs:
        raise ValueError(
            f"Step {step.name} has {name} in each and in inputs. Remove it from inputs, because "
            "every part gets its own value"
        )
    if isinstance(step.operation, Operation):
        raise ValueError(
            f"{label} needs a Python function, and the step has a registered operation"
        )
    owner = getattr(step.operation, "__self__", None)
    if isinstance(owner, Adapter) and (
        isinstance(owner, TrainingAdapter) or type(owner).bind is not Adapter.bind
    ):
        raise ValueError(
            f"{label} is not possible with {type(owner).__name__}. This adapter needs every "
            "argument when Forge plans the step. Write one step for each value, or do the "
            "work in a Python function of your own"
        )
    if not isinstance(value, StepOutput) and (
        not isinstance(value, (list, tuple)) or holds_reference(value)
    ):
        raise ValueError(
            f"{label} needs a list of plain values for {name}, or the output of one step that "
            "returns such a list or has each itself"
        )


def _check_part_readers(step: Step, authored: bool) -> None:
    """Refuse the uses of an output with parts that need one artifact.

    ``authored`` is false for a step that Forge added for a dataset binding.
    """
    from mivern_forge.pipeline.authoring import StepOutput

    for name, value in step.inputs.items():
        entries = value if isinstance(value, (list, tuple)) else (value,)
        made_by = next(
            (item.step for item in entries if isinstance(item, StepOutput) and item.step.each), None
        )
        if made_by is None:
            continue
        problem = f"The output of step {made_by.name} is a list with one result for each part"
        if entries is value:
            raise ValueError(
                f"{problem}, so it cannot be an entry of the list {name} of step {step.name}. Give "
                "it an input of its own"
            )
        training = isinstance(getattr(step.operation, "__self__", None), TrainingCall)
        if not authored or training or name in step._dataset_checks:
            raise ValueError(
                f"{problem}, so it cannot be a dataset or a model of step {step.name}. Read the "
                "list in a step that returns one"
            )
        if isinstance(step.operation, Operation):
            raise ValueError(
                f"{problem}, and the registered operation of step {step.name} cannot take a list"
            )


def _split_lists(step: Step) -> None:
    """Give each entry of a list of step outputs its own input port.

    Forge then checks, copies and records an entry like every other input.
    """
    from mivern_forge.pipeline.authoring import StepOutput

    inputs: dict[str, object] = {}
    for name, value in step.inputs.items():
        if not isinstance(value, (Mapping, list, tuple)) or not holds_reference(value):
            inputs[name] = value
            continue
        label = f"Input {name} of step {step.name}"
        if isinstance(value, Mapping):
            raise ValueError(
                f"{label} has a step output or a dataset binding inside a mapping. Pass it as an "
                "input of its own. A list can hold step outputs too"
            )
        for index, item in enumerate(value):
            if not isinstance(item, StepOutput):
                raise ValueError(
                    f"{label} is a list that refers to other steps, so every entry must be a step "
                    f"output. Entry {index} is a value of type {type(item).__name__}. Pass other "
                    "values through an input of their own"
                )
            if isinstance(step.operation, Operation):
                raise ValueError(
                    f"{label} is a list of step outputs, and a registered operation cannot take "
                    "one. Give each output its own input"
                )
            port = entry_port(name, index)
            if port in step.inputs:
                raise ValueError(f"{label} is a list, and {port} names one of its entries")
            inputs[port] = item
        step._input_lists[name] = len(value)
    step.inputs = inputs


def lower_steps(
    originals: Sequence[Step],
    inventory: SourceInventory,
    diagnostics: RunDiagnostics | None = None,
) -> tuple[Step, ...]:
    """Preserve the graph; runtime resolvers return inputs, never new graph nodes."""
    from mivern_forge.pipeline.authoring import Step, StepOutput, _json_argument

    if len({step.name for step in originals}) != len(originals):
        raise ValueError("A pipeline requires uniquely named steps")
    clones = {step: replace(step, inputs={}) for step in originals}
    for original, clone in clones.items():
        clone._source_folder = original._source_folder
    generated: list[Step] = []
    used_names = {step.name for step in originals}
    tools = DatasetChecks()
    active_bindings: set[int] = set()

    def reference(value: object) -> object:
        if isinstance(value, StepOutput):
            if value.step not in clones:
                raise ValueError("A step input depends on a step outside the pipeline")
            return StepOutput(clones[value.step], value.port)
        if isinstance(value, (list, tuple)) and any(isinstance(i, StepOutput) for i in value):
            return [reference(item) for item in value]
        return value

    def emit(name: str, operation: object, inputs: Mapping[str, object], owner: Step) -> Step:
        if name in used_names:
            raise ValueError(f"Generated dataset stage conflicts with step {name!r}")
        if not callable(operation):
            raise ValueError("Dataset workflow stages require a Python callable")
        used_names.add(name)
        flattened: dict[str, object] = {}
        checks: dict[str, str] = {}
        for port, value in inputs.items():
            if isinstance(value, _CheckedInput):
                check_port = f"forge_check_{port}"
                if check_port in inputs:
                    raise ValueError("Dataset evidence port conflicts with an authored argument")
                flattened[port] = value.source
                flattened[check_port] = value.evidence
                checks[port] = check_port
            else:
                flattened[port] = value
        stage = Step(name, operation, inputs=flattened, needs=owner.needs)
        stage._dataset_checks = checks
        generated.append(stage)
        return stage

    def metadata(value: DatasetMetadata, name: str, owner: Step) -> object:
        if isinstance(value.source, DatasetBinding):
            source, checked = binding(value.source, f"{name}.input", owner, None)
            selected: object = _CheckedInput(source, checked)
        else:
            selected = reference(value.source)
        return emit(name, tools.describe, {"dataset": selected}, owner).output

    def arguments(
        values: Mapping[str, object], prefix: str, owner: Step, *, lower_bindings: bool = True
    ) -> dict[str, object]:
        result: dict[str, object] = {}
        for name, value in values.items():
            if isinstance(value, DatasetMetadata):
                result[name] = metadata(value, f"{prefix}.{name}.describe", owner)
            elif lower_bindings and isinstance(value, DatasetBinding):
                source, checked = binding(value, f"{prefix}.{name}", owner, None)
                result[name] = _CheckedInput(source, checked)
            else:
                result[name] = reference(value)
        return result

    def binding(
        value: DatasetBinding,
        prefix: str,
        owner: Step,
        required: DatasetRequirement | None,
    ) -> tuple[object, object]:
        identity = id(value)
        if identity in active_bindings or len(active_bindings) >= 32:
            raise ValueError("Dataset bindings contain a cycle or exceed 32 nested bindings")
        active_bindings.add(identity)
        try:
            return expand_binding(value, prefix, owner, required)
        finally:
            active_bindings.remove(identity)

    def expand_binding(
        value: DatasetBinding,
        prefix: str,
        owner: Step,
        required: DatasetRequirement | None,
    ) -> tuple[object, object]:
        source = reference(value.source)
        if not isinstance(source, (StepOutput, ArtifactRef)):
            raise ValueError("Dataset bindings require a task output or immutable ArtifactRef")
        for index, preparation in enumerate(value.prepare):
            inputs = arguments(preparation.inputs, f"{prefix}.prepare.{index}", owner)
            if preparation.input_name in inputs:
                raise ValueError("Preparation inputs overwrite its primary dataset argument")
            inputs[preparation.input_name] = source
            stage = emit(f"{prefix}.prepare.{index}", preparation.operation, inputs, owner)
            stage.code_dependencies = preparation.code_dependencies
            stage.packages = preparation.packages
            stage.cache = preparation.cache
            stage.replay_safe = preparation.replay_safe
            stage._source_folder = preparation._source_folder
            source = stage.output
        fields = value.fields
        if isinstance(fields, Resolve):
            description = emit(f"{prefix}.describe", tools.describe, {"dataset": source}, owner)
            inputs = arguments(fields.inputs, f"{prefix}.resolve", owner)
            if fields.input_name in inputs:
                raise ValueError("Resolver inputs overwrite its metadata argument")
            inputs[fields.input_name] = description.output
            stage = emit(f"{prefix}.resolve", fields.operation, inputs, owner)
            stage.code_dependencies = fields.code_dependencies
            stage.packages = fields.packages
            stage.cache = fields.cache
            stage.replay_safe = fields.replay_safe
            stage._source_folder = fields._source_folder
            resolved: object = stage.output
        elif isinstance(fields, Mapping):
            if any(
                not isinstance(key, str) or not isinstance(item, str)
                for key, item in fields.items()
            ):
                raise ValueError("Dataset field mappings require string role and column names")
            resolved = dict(fields)
        elif fields is None:
            resolved = None
        else:
            resolved = reference(fields)
            if not isinstance(resolved, (StepOutput, ArtifactRef)):
                raise ValueError("Dataset fields require a mapping, resolver or JSON task output")
        requirements = [item for item in (value.requirement, required) if item is not None]
        specifications = [item.model_dump(mode="json") for item in requirements]
        checked = emit(
            f"{prefix}.validate",
            tools.validate,
            {"dataset": source, "fields": resolved, "requirements": specifications},
            owner,
        )
        return source, checked.output

    for original, step in clones.items():
        if original.max_failed_parts is not None and not original.each:
            raise ValueError(
                f"Step {original.name} sets max_failed_parts, which applies only to a step with "
                "each. Remove max_failed_parts, or add each"
            )
        if original.each:
            _check_each(original)
            step.each = {name: reference(value) for name, value in original.each.items()}
        step.needs = tuple(
            clones[dependency] for dependency in original.needs if dependency in clones
        )
        if len(step.needs) != len(original.needs):
            raise ValueError("Step depends on an ordering predecessor outside the pipeline")
        owner = getattr(original.operation, "__self__", None)
        request = original.inputs.get("request")
        if isinstance(request, TrainingRequest):
            if (
                not isinstance(owner, TrainingAdapter)
                or isinstance(original.operation, Operation)
                or original.operation.__name__ != "train"
            ):
                raise ValueError("TrainingRequest is supported by TrainingAdapter.train")
            if set(original.inputs) != {"request"}:
                raise ValueError("A training request is the complete train call input")
            recipe = _recipe(request.recipe)
            owner.check_request(replace(request, recipe=recipe), original.compute)
            requirement = owner.requirements("train", {"recipe": recipe}).get("dataset")
            dataset = request.dataset
            declared = dataset if isinstance(dataset, DatasetBinding) else DatasetBinding(dataset)
            source, checked = binding(declared, f"{step.name}.dataset", step, requirement)
            step._traced = original.operation
            step.inputs = {"dataset": source, "recipe": recipe, "forge_check_dataset": checked}
            if request.model is not None:
                if not _is_model(request.model):
                    raise ValueError(
                        f"The model in the request of step {step.name} has to be the output of a "
                        "step that returns ModelExport, or the ArtifactRef of such an output"
                    )
                step.inputs["model"] = reference(request.model)
            step.operation = TrainingCall(owner, inventory).operation(step.inputs)
            step._dataset_checks = {"dataset": "forge_check_dataset"}
        else:
            inputs = arguments(original.inputs, step.name, step, lower_bindings=False)
            requirements: dict[str, DatasetRequirement] = {}
            if isinstance(owner, Adapter) and not isinstance(original.operation, Operation):
                hints = needed_hints(original.operation, original.name, original.inputs.keys())
                literals: dict[str, JsonValue] = {}
                for name, value in original.inputs.items():
                    if isinstance(value, ArtifactRef) or holds_reference(value):
                        continue
                    annotation = hints.get(name, object)
                    try:
                        literals[name] = _json_argument(value, annotation, name)
                    except Exception as error:
                        if diagnostics is not None:
                            failure = StepFailure(original.name, input=name, annotation=annotation)
                            diagnostics.fail(error, failure)
                        raise
                requirements = owner.requirements(original.operation.__name__, literals)
            for name, value in original.inputs.items():
                if isinstance(value, DatasetBinding):
                    source, checked = binding(
                        value, f"{step.name}.{name}", step, requirements.get(name)
                    )
                    check_port = f"forge_check_{name}"
                    if check_port in inputs:
                        raise ValueError(
                            "Dataset evidence port conflicts with an authored argument"
                        )
                    inputs[name] = source
                    inputs[check_port] = checked
                    step._dataset_checks[name] = check_port
            step.inputs = inputs
    lowered = (*generated, *clones.values())
    for step in lowered:
        _check_part_readers(step, step not in generated)
        _split_lists(step)
    return lowered
