"""Lower dataset workflow conveniences into ordinary, statically declared runner steps."""

from __future__ import annotations

import inspect
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import TYPE_CHECKING, Literal, get_type_hints

from pydantic import BaseModel, JsonValue

from mivern_forge.adapters.base import Adapter, CallBinding, ModelExport, TrainingAdapter
from mivern_forge.adapters.training.request import TrainingRequest
from mivern_forge.datasets.contracts import DatasetRequirement
from mivern_forge.datasets.table import DatasetInput
from mivern_forge.pipeline.artifacts import ArtifactRef
from mivern_forge.pipeline.bindings import DatasetBinding, DatasetMetadata, Resolve, verify_stage
from mivern_forge.pipeline.dataset_operations import DatasetChecks
from mivern_forge.pipeline.values import json_value

if TYPE_CHECKING:
    from mivern_forge.pipeline.authoring import Step


@dataclass(frozen=True)
class _CheckedInput:
    source: object
    evidence: object


class TrainingCall(Adapter):
    """Bridge an authored request to the adapter's resolved execution request."""

    def __init__(self, adapter: TrainingAdapter) -> None:
        self.adapter = adapter
        self.cache: Literal["reuse", "never"] = adapter.cache
        self.replay_safe = adapter.replay_safe
        self.packages = adapter.packages

    def configuration(self) -> dict[str, JsonValue]:
        from mivern_forge.pipeline.authoring import _call_state

        return {
            "adapter": type(self.adapter).__module__ + "." + type(self.adapter).__qualname__,
            "configuration": self.adapter.configuration(),
            "train": _call_state(self.adapter.train),
        }

    def bind(self, method: str, arguments: Mapping[str, JsonValue], base_dir: Path) -> CallBinding:
        return self.adapter.bind("train", arguments, base_dir)

    def invoke(self, dataset: DatasetInput, recipe: dict[str, JsonValue]) -> ModelExport:
        return self.adapter.train(TrainingRequest(dataset=dataset, recipe=recipe))


def _recipe(value: Mapping[str, JsonValue] | BaseModel) -> dict[str, JsonValue]:
    result = json_value(value.model_dump(mode="json") if isinstance(value, BaseModel) else value)
    if not isinstance(result, dict):
        raise ValueError("A training recipe must be a JSON object")
    return result


def lower_steps(originals: Sequence[Step]) -> tuple[Step, ...]:
    """Preserve the graph; runtime resolvers return inputs, never new graph nodes."""
    from mivern_forge.pipeline.authoring import Step, StepOutput, _json_argument, _source_paths
    from mivern_forge.pipeline.callables import verify_loaded_sources
    from mivern_forge.pipeline.operations import Operation, code_identity

    if len({step.name for step in originals}) != len(originals):
        raise ValueError("A pipeline requires uniquely named steps")
    clones: dict[Step, Step] = {}
    for step in originals:
        if not isinstance(step.operation, Operation):
            paths = _source_paths(step.operation, step.code_dependencies)
            if paths != step._loaded_paths or code_identity(*paths) != step._loaded_identity:
                raise ValueError("Python source changed since constructing the step; reload it")
            verify_loaded_sources(step.operation, paths)
        clones[step] = replace(step, inputs={})
    generated: list[Step] = []
    used_names = {step.name for step in originals}
    tools = DatasetChecks()
    active_bindings: set[int] = set()

    def reference(value: object) -> object:
        if isinstance(value, StepOutput):
            if value.step not in clones:
                raise ValueError("Dataset binding depends on a step outside the pipeline")
            return StepOutput(clones[value.step], value.port)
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
            verify_stage(preparation)
            inputs = arguments(preparation.inputs, f"{prefix}.prepare.{index}", owner)
            if preparation.input_name in inputs:
                raise ValueError("Preparation inputs overwrite its primary dataset argument")
            inputs[preparation.input_name] = source
            stage = emit(f"{prefix}.prepare.{index}", preparation.operation, inputs, owner)
            stage.code_dependencies = preparation.code_dependencies
            stage.packages = preparation.packages
            stage.cache = preparation.cache
            stage.replay_safe = preparation.replay_safe
            stage.__post_init__()
            source = stage.output
        fields = value.fields
        if isinstance(fields, Resolve):
            verify_stage(fields)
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
            stage.__post_init__()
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
            requirement = owner.requirements("train", {"recipe": recipe}).get("dataset")
            dataset = request.dataset
            declared = dataset if isinstance(dataset, DatasetBinding) else DatasetBinding(dataset)
            source, checked = binding(declared, f"{step.name}.dataset", step, requirement)
            wrapper = TrainingCall(owner)
            source_file = inspect.getsourcefile(type(owner))
            dependencies = list(original._loaded_paths)
            if source_file is not None:
                dependencies.append(Path(source_file))
            step.operation = wrapper.invoke
            step.code_dependencies = tuple(dependencies)
            step.inputs = {"dataset": source, "recipe": recipe, "forge_check_dataset": checked}
            step._dataset_checks = {"dataset": "forge_check_dataset"}
            step.__post_init__()
        else:
            inputs = arguments(original.inputs, step.name, step, lower_bindings=False)
            requirements: dict[str, DatasetRequirement] = {}
            if isinstance(owner, Adapter) and not isinstance(original.operation, Operation):
                hints = get_type_hints(original.operation)
                literals = {
                    name: _json_argument(value, hints.get(name, object))
                    for name, value in original.inputs.items()
                    if not isinstance(
                        value, (DatasetBinding, DatasetMetadata, StepOutput, ArtifactRef)
                    )
                }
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
    return (*generated, *clones.values())
