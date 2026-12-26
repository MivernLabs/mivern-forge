"""Verify an operation's complete output set without changing execution state."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from pathlib import Path

from pydantic import ConfigDict, Field

from mivern_forge.pipeline.artifacts import (
    SHA256,
    ArtifactDraft,
    ArtifactManifest,
    ArtifactRef,
    Producer,
    Record,
)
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
    *,
    producer: Producer | None = None,
) -> dict[str, ArtifactRef]:
    """Check the files of every output. ``producer`` made them if ``operation`` did not."""
    producer = producer or operation.producer(task_key)
    return verify_outputs(operation, producer, inputs, values, lambda ref: store.read(ref)[1])


def verify_outputs(
    operation: Operation,
    producer: Producer,
    inputs: Mapping[str, ArtifactRef],
    values: Mapping[str, object],
    read_manifest: Callable[[ArtifactRef], ArtifactManifest],
) -> dict[str, ArtifactRef]:
    """Check that ``producer`` made every output of an operation from ``inputs``.

    ``read_manifest`` returns the manifest of an output, and raises ValueError for a bad file.
    """
    if set(values) != set(operation.outputs):
        raise ValueError("Incomplete operation output set")
    refs = {name: ArtifactRef.model_validate(value) for name, value in values.items()}
    lineage = tuple(ref.identity() for _, ref in sorted(inputs.items()))
    for name, ref in refs.items():
        port = operation.outputs[name]
        manifest = read_manifest(ref)
        if (
            (ref.kind, ref.contract) != (port.kind, port.contract)
            or manifest.producer != producer
            or manifest.lineage != lineage
        ):
            raise ValueError("Output producer, contract or lineage does not match the task")
    return refs
