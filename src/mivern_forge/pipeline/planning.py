from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import Field, PrivateAttr, field_validator

from mivern_forge.pipeline.artifacts import NAME, ArtifactRef, Record, digest
from mivern_forge.pipeline.operations import BoundParameters, Operation, OperationRegistry
from mivern_forge.pipeline.storage import FileArtifactStore


class StepSpec(Record):
    operation: str
    params: dict[str, Any] = Field(default_factory=dict)
    inputs: dict[str, str | ArtifactRef] = Field(default_factory=dict)
    needs: tuple[str, ...] = ()
    cache: Literal["reuse", "never"] | None = None
    executor: Literal["local"] = "local"


class PipelineSpec(Record):
    apiVersion: Literal["mivern.pipeline/v1"]
    kind: Literal["Pipeline"]
    name: str = Field(min_length=1)
    steps: dict[str, StepSpec] = Field(min_length=1)
    _source: Mapping[str, str] | None = PrivateAttr(default=None)

    @field_validator("steps")
    @classmethod
    def safe_step_names(cls, steps: dict[str, StepSpec]) -> dict[str, StepSpec]:
        if any(not re.fullmatch(NAME, name) for name in steps):
            raise ValueError("Invalid pipeline step name")
        return steps


def step_reference(value: str) -> tuple[str, str]:
    match = re.fullmatch(r"step://([A-Za-z][A-Za-z0-9_.-]*)/([A-Za-z][A-Za-z0-9_.-]*)", value)
    if match is None:
        raise ValueError(f"Invalid step artifact reference: {value}")
    return match.group(1), match.group(2)


@dataclass(frozen=True)
class PlannedStep:
    name: str
    spec: StepSpec
    operation: Operation
    parameters: BoundParameters
    dependencies: tuple[str, ...]
    # Whether the step may take a saved result of another run.
    reuses_other_runs: bool = False

    @property
    def cache(self) -> Literal["reuse", "never"]:
        return self.spec.cache or self.operation.default_cache


@dataclass(frozen=True)
class CompiledPlan:
    steps: tuple[PlannedStep, ...]
    snapshot: dict[str, Any]
    pipeline: str | None = field(default=None, compare=False, repr=False)

    @property
    def key(self) -> str:
        return digest(self.snapshot)

    @property
    def default_run_id(self) -> str:
        return "run-" + self.key[:24]


def compile_pipeline(
    path: str | Path,
    registry: OperationRegistry,
    store: FileArtifactStore | None = None,
) -> CompiledPlan:
    path = Path(path).resolve()
    try:
        spec = PipelineSpec.model_validate(yaml.safe_load(path.read_text(encoding="utf-8")))
    except yaml.YAMLError as error:
        raise ValueError(f"Invalid pipeline YAML: {error}") from error
    return compile_pipeline_spec(spec, path.parent, registry, store)


def compile_pipeline_spec(
    spec: PipelineSpec,
    base_dir: str | Path,
    registry: OperationRegistry,
    store: FileArtifactStore | None = None,
) -> CompiledPlan:
    """Compile an in-memory specification, resolving parameters against its declaring base."""
    spec = PipelineSpec.model_validate(spec.model_dump(mode="python"))
    base_dir = Path(base_dir).resolve()
    operations = {name: registry.require(step.operation) for name, step in spec.steps.items()}
    dependencies: dict[str, set[str]] = {}
    for name, step in spec.steps.items():
        operation = operations[name]
        if operation.funded:
            raise ValueError(
                "Funded operations require I3/I4; the local runner admits only $0 work"
            )
        if set(step.inputs) != set(operation.inputs):
            raise ValueError(f"Input ports do not match the operation: {name}")
        dependencies[name] = set(step.needs)
        for port_name, value in step.inputs.items():
            expected = operation.inputs[port_name]
            if isinstance(value, str):
                producer, output = step_reference(value)
                if producer not in operations or output not in operations[producer].outputs:
                    raise ValueError(f"Missing artifact producer/output: {value}")
                actual_kind = operations[producer].outputs[output].kind
                actual_contract = operations[producer].outputs[output].contract
                dependencies[name].add(producer)
            else:
                actual_kind, actual_contract = value.kind, value.contract
                if store is None:
                    raise ValueError("An artifact store is required to verify existing inputs")
                store.read(value)
            if (actual_kind, actual_contract) != (expected.kind, expected.contract):
                raise ValueError(f"Incompatible artifact contract at {name}/{port_name}")
        if not dependencies[name] <= spec.steps.keys():
            raise ValueError(f"Missing ordering dependency at {name}")

    ordered: list[str] = []
    remaining = dict(dependencies)
    while remaining:
        ready = sorted(name for name, needs in remaining.items() if needs <= set(ordered))
        if not ready:
            raise ValueError("Pipeline has a dependency cycle")
        ordered.extend(ready)
        remaining = {name: needs for name, needs in remaining.items() if name not in ready}

    steps, snapshots = [], {}
    for name in ordered:
        step, operation = spec.steps[name], operations[name]
        raw = operation.parameters.model_validate(step.params)
        bound = operation.bind(raw, base_dir)
        steps.append(PlannedStep(name, step, operation, bound, tuple(sorted(dependencies[name]))))
        snapshots[name] = {
            "operation": operation.identity(),
            "params": bound.semantic,
            "inputs": {
                port: value if isinstance(value, str) else value.identity().model_dump(mode="json")
                for port, value in sorted(step.inputs.items())
            },
            "needs": sorted(dependencies[name]),
            "cache": step.cache or operation.default_cache,
        }
    # A step that never reuses can share a result key with a step that does, and equal keys share
    # one result in a run. Such a step must not get files of another run that way.
    never = {
        (step.operation.name, digest(step.parameters.semantic))
        for step in steps
        if step.cache == "never"
    }
    steps = [
        replace(
            step,
            reuses_other_runs=step.cache == "reuse"
            and (step.operation.name, digest(step.parameters.semantic)) not in never,
        )
        for step in steps
    ]
    snapshot = {"apiVersion": spec.apiVersion, "steps": snapshots}
    digest(snapshot)  # Reject non-JSON/nonfinite semantic parameters during planning.
    return CompiledPlan(tuple(steps), snapshot, pipeline=spec.name)
