"""Verify an operation's complete output set without changing execution state."""

from __future__ import annotations

from collections.abc import Mapping

from pydantic import ConfigDict, Field

from mivern_forge.pipeline.artifacts import SHA256, ArtifactRef, Record
from mivern_forge.pipeline.operations import Operation
from mivern_forge.pipeline.storage import FileArtifactStore


class StepCompletion(Record):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    step: str
    task_key: str = Field(pattern=SHA256)
    outputs: dict[str, ArtifactRef]


def verify_task_outputs(
    store: FileArtifactStore,
    operation: Operation,
    task_key: str,
    inputs: Mapping[str, ArtifactRef],
    values: Mapping[str, object],
) -> dict[str, ArtifactRef]:
    if set(values) != set(operation.outputs):
        raise ValueError("Incomplete operation output set")
    refs = {name: ArtifactRef.model_validate(value) for name, value in values.items()}
    lineage = tuple(ref.identity() for _, ref in sorted(inputs.items()))
    for name, ref in refs.items():
        port = operation.outputs[name]
        _, manifest = store.read(ref)
        if (
            (ref.kind, ref.contract) != (port.kind, port.contract)
            or manifest.producer != operation.producer(task_key)
            or manifest.lineage != lineage
        ):
            raise ValueError("Output producer, contract or lineage does not match the task")
    return refs
