"""Build version 2 callable keys without changing the planner or runner."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Literal, TypedDict

from pydantic import JsonValue

from mivern_forge.compute.records import ComputeRequest
from mivern_forge.pipeline.artifacts import ArtifactRef, digest
from mivern_forge.pipeline.identity_code import CodeTrace
from mivern_forge.pipeline.identity_environment import LocalEnvironment
from mivern_forge.pipeline.operations import Port
from mivern_forge.pipeline.tasks import OperationIdentity, semantic_task_key


class ComputeIdentity(TypedDict):
    world_size: int
    device_type: str
    precision: str | None


def compute_identity(request: ComputeRequest) -> ComputeIdentity:
    device = request.device_type
    if device is None:
        if request.gpus_per_node:
            raise ValueError("Resolve the GPU model before computing step identity.")
        device = "cpu"
    return {
        "world_size": request.world_size,
        "device_type": device,
        "precision": request.precision,
    }


@dataclass(frozen=True)
class CallableStepIdentity:
    name: str
    code: CodeTrace
    environment: LocalEnvironment
    input_ports: Mapping[str, Port]
    output_ports: Mapping[str, Port]
    binding: Mapping[str, JsonValue]
    callable_state: Mapping[str, JsonValue]
    compute: ComputeRequest | None = None

    def __post_init__(self) -> None:
        if self.compute is not None and self.compute.image is not None:
            raise ValueError("A step in an image requires an image environment identity.")

    def operation(self) -> OperationIdentity:
        return OperationIdentity(
            operation="python." + digest(self.name)[:24] + "@1",
            code_sha256=self.code.code_sha256,
            environment_sha256=self.environment.sha256,
            inputs=dict(self.input_ports),
            outputs=dict(self.output_ports),
        )

    def semantic_parameters(self) -> dict[str, JsonValue]:
        # The caller supplies the serialized state from callable binding.
        state = {
            name: value for name, value in self.callable_state.items() if name != "implementation"
        }
        state["index"] = self.code.callable_index
        return {"identity": 2, "binding": dict(self.binding), "callable": state}

    def result_key(self, inputs: Mapping[str, ArtifactRef]) -> str:
        """Use verified inputs. A runner must apply code.reusable for both cache operations."""
        operation = self.operation()
        params = self.semantic_parameters()
        if self.compute is None:
            return semantic_task_key(operation, params, inputs)
        return digest(
            {
                "operation": operation.model_dump(mode="json"),
                "params": params,
                "inputs": {
                    name: ref.identity().model_dump(mode="json")
                    for name, ref in sorted(inputs.items())
                },
                "compute": compute_identity(self.compute),
            }
        )

    def plan_entry(
        self,
        inputs: Mapping[str, str | ArtifactRef],
        *,
        needs: Sequence[str] = (),
        cache: Literal["reuse", "never"],
        replay_safe: bool,
    ) -> dict[str, object]:
        entry: dict[str, object] = {
            "operation": self.operation().model_dump(mode="json"),
            "params": self.semantic_parameters(),
            "inputs": {
                name: value if isinstance(value, str) else value.identity().model_dump(mode="json")
                for name, value in sorted(inputs.items())
            },
            "needs": sorted(needs),
            "cache": cache,
            "replay_safe": replay_safe,
        }
        if self.compute is not None:
            entry["compute"] = compute_identity(self.compute)
        return entry


def plan_key(steps: Mapping[str, Mapping[str, object]]) -> str:
    """Hash plan entries with the existing plan envelope."""
    return digest({"apiVersion": "mivern.pipeline/v1", "steps": dict(steps)})
