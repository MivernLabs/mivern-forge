"""Identity for registered pipeline operations."""

from __future__ import annotations

import re
from collections.abc import Mapping

from pydantic import ConfigDict, Field, field_validator

from mivern_forge.pipeline.artifacts import NAME, SHA256, ArtifactRef, Record, digest
from mivern_forge.pipeline.identity_keys import ComputeIdentity
from mivern_forge.pipeline.operations import Operation, Port


class OperationIdentity(Record):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    operation: str = Field(pattern=r"^[a-z][a-z0-9_.-]*@[1-9][0-9]*$")
    code_sha256: str = Field(pattern=SHA256)
    environment_sha256: str = Field(pattern=SHA256)
    inputs: dict[str, Port]
    outputs: dict[str, Port] = Field(min_length=1)

    @field_validator("inputs", "outputs")
    @classmethod
    def safe_port_names(cls, ports: dict[str, Port]) -> dict[str, Port]:
        if any(not re.fullmatch(NAME, name) for name in ports):
            raise ValueError("Invalid operation port name")
        return ports

    @classmethod
    def from_operation(cls, operation: Operation) -> OperationIdentity:
        return cls.model_validate(operation.identity(), strict=True)


def semantic_task_key(
    operation: OperationIdentity,
    semantic_parameters: Mapping[str, object],
    inputs: Mapping[str, ArtifactRef],
    compute: ComputeIdentity | None = None,
) -> str:
    """Preserve runner identity while excluding artifact and execution placement."""
    parts: dict[str, object] = {
        "operation": operation.model_dump(mode="json"),
        "params": dict(semantic_parameters),
        "inputs": {name: ref.identity().model_dump() for name, ref in sorted(inputs.items())},
    }
    if compute is not None:
        parts["compute"] = compute
    return digest(parts)
