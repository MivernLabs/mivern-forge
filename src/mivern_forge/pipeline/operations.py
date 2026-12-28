from __future__ import annotations

import hashlib
import re
import sys
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass, field
from importlib.metadata import version
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

from pydantic import BaseModel, Field, JsonValue

from mivern_forge.pipeline.artifacts import (
    CONTRACT,
    NAME,
    ArtifactDraft,
    ArtifactManifest,
    ArtifactRef,
    ContractRegistry,
    Producer,
    Record,
    digest,
)
from mivern_forge.pipeline.checkpoint_publication import CheckpointPublisher
from mivern_forge.pipeline.files import ArtifactLimits

if TYPE_CHECKING:
    from mivern_forge.pipeline.identity_code import CodeTrace


class Port(Record):
    kind: str = Field(min_length=1)
    contract: str = Field(pattern=CONTRACT)


def entry_port(name: str, index: int) -> str:
    """Name the input port of one entry of a list. No Python parameter has such a name."""
    return f"{name}.{index}"


@dataclass(frozen=True)
class BoundParameters:
    value: BaseModel
    semantic: dict[str, Any]
    # Where the adapter finds its files on this machine. It is no part of the identity.
    placement: dict[str, Any] = field(default_factory=dict)
    warnings: tuple[str, ...] = ()
    tracked_file_path: str | None = field(default=None, repr=False)


@dataclass(frozen=True)
class TaskContext:
    workdir: Path
    inputs: dict[str, Path]
    input_refs: dict[str, ArtifactRef]
    input_manifests: dict[str, ArtifactManifest]
    semantic_parameters: dict[str, Any]
    log: Callable[[str], None]
    check_cancelled: Callable[[], None]
    checkpoints: CheckpointPublisher | None = None
    limits: ArtifactLimits = field(default_factory=ArtifactLimits)
    remote: bool = False
    # Forge keeps what node 0 returns, so an operation makes no drafts on another node.
    node_rank: int = 0


@dataclass(frozen=True)
class Operation:
    name: str
    parameters: type[BaseModel]
    bind: Callable[[BaseModel, Path], BoundParameters]
    execute: Callable[[TaskContext, BaseModel], dict[str, ArtifactDraft]]
    inputs: dict[str, Port]
    outputs: dict[str, Port]
    code_sha256: str
    environment_sha256: str
    replay_safe: bool = False
    funded: bool = False
    default_cache: Literal["reuse", "never"] = "never"
    # Only a callable step has one. Forge does not trace a registered operation.
    trace: CodeTrace | None = None
    # Checks a list for ``each`` and binds each of its values. Other steps have none.
    bind_each: Callable[[BaseModel, object], list[tuple[JsonValue, BoundParameters]]] | None = None
    # Binds an empty list to parameters that read the parts of other steps, if there are any.
    bind_empty: Callable[[BaseModel, Collection[str]], BoundParameters] | None = None
    # A worker can rebuild a pinned call without re-reading its source before execution.
    _bind_for_worker: Callable[[BaseModel, Path, Mapping[str, object]], BoundParameters] | None = (
        None
    )

    def identity(self) -> dict[str, Any]:
        return {
            "operation": self.name,
            "code_sha256": self.code_sha256,
            "environment_sha256": self.environment_sha256,
            "inputs": {name: port.model_dump() for name, port in sorted(self.inputs.items())},
            "outputs": {name: port.model_dump() for name, port in sorted(self.outputs.items())},
        }

    def producer(self, task_key: str) -> Producer:
        return Producer(
            operation=self.name,
            code_sha256=self.code_sha256,
            environment_sha256=self.environment_sha256,
            task_key=task_key,
        )


class OperationRegistry:
    def __init__(self, contracts: ContractRegistry) -> None:
        self.contracts = contracts
        self._operations: dict[str, Operation] = {}

    def register(self, operation: Operation) -> None:
        if operation.name in self._operations:
            raise ValueError(f"Duplicate operation registration: {operation.name}")
        operation.producer("0" * 64)  # Validate identity before allowing any execution.
        if not operation.outputs:
            raise ValueError("An operation must declare at least one artifact output")
        if any(not re.fullmatch(NAME, name) for name in (*operation.inputs, *operation.outputs)):
            raise ValueError("Invalid operation port name")
        for port in (*operation.inputs.values(), *operation.outputs.values()):
            self.contracts.require(port.contract)
        self._operations[operation.name] = operation

    def copy(self) -> OperationRegistry:
        result = OperationRegistry(self.contracts.copy())
        result._operations = self._operations.copy()
        return result

    def require(self, name: str) -> Operation:
        if name not in self._operations:
            raise ValueError(f"Unsupported pipeline operation: {name}")
        return self._operations[name]


def code_identity(*paths: Path) -> str:
    checksum = hashlib.sha256()
    for path in paths:
        content = path.read_bytes()
        checksum.update(len(content).to_bytes(8, "big"))
        checksum.update(content)
    return checksum.hexdigest()


def environment_identity(*packages: str) -> str:
    return digest(
        {
            "python": list(sys.version_info[:3]),
            "packages": {name: version(name) for name in sorted(packages)},
        }
    )
