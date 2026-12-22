"""Verify an operation's complete output set without changing execution state."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path

from pydantic import ConfigDict, Field

from mivern_forge.pipeline.artifacts import SHA256, ArtifactDraft, ArtifactRef, Producer, Record
from mivern_forge.pipeline.operations import Operation
from mivern_forge.pipeline.storage import FileArtifactStore


class StepCompletion(Record):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    step: str
    task_key: str = Field(pattern=SHA256)
    outputs: dict[str, ArtifactRef]


def publish_task_outputs(
    store: FileArtifactStore,
    operation: Operation,
    drafts: Mapping[str, ArtifactDraft],
    *,
    workdir: Path,
    producer: Producer,
    inputs: Mapping[str, ArtifactRef],
    directory: str,
) -> dict[str, ArtifactRef]:
    """Save every declared output below ``attempts/<directory>``."""
    if set(drafts) != set(operation.outputs):
        raise ValueError("Operation returned an incomplete or undeclared output set")
    lineage = tuple(ref.identity() for _, ref in sorted(inputs.items()))
    refs = {}
    for name, draft in drafts.items():
        port = operation.outputs[name]
        if (draft.kind, draft.contract) != (port.kind, port.contract):
            raise ValueError("Operation output does not satisfy its declared port")
        refs[name] = store.publish(draft, workdir / name, producer, lineage, directory, name)
    return refs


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
