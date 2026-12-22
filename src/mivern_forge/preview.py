"""Preview saved result reuse for a new local run."""

from pathlib import Path
from typing import Literal

from pydantic import ValidationError

from mivern_forge.pipeline.artifacts import ArtifactRef, Record
from mivern_forge.pipeline.planning import CompiledPlan, step_reference
from mivern_forge.pipeline.state import StateStore
from mivern_forge.pipeline.storage import FileArtifactStore
from mivern_forge.pipeline.tasks import OperationIdentity, semantic_task_key
from mivern_forge.pipeline.verification import verify_task_outputs
from mivern_forge.workspace import Workspace


class StepPreview(Record):
    """What a new run would do with a step.

    ``depends`` means that Forge does not know the outputs of the steps in ``upstream`` yet, because
    they or steps before them have to run. This step is still reused if those outputs come out the
    same.
    """

    status: Literal["reuses", "runs", "depends"]
    reason: Literal[
        "verified_saved_result", "cache_never", "upstream_runs", "no_saved_result", "invalid_result"
    ]
    task_key: str | None = None
    upstream: tuple[str, ...] = ()


def preview_reuse(
    plan: CompiledPlan, store: FileArtifactStore, workspace: str | Path
) -> dict[str, StepPreview]:
    """Verify existing results in dependency order without executing steps or invalidating entries."""
    try:
        StateStore(workspace).path.stat()
    except FileNotFoundError:
        catalog = None
    else:
        catalog = Workspace(workspace)

    results: dict[str, StepPreview] = {}
    outputs: dict[str, dict[str, ArtifactRef]] = {}
    for step in plan.steps:
        inputs: dict[str, ArtifactRef] = {}
        upstream: set[str] = set()
        for name, value in step.spec.inputs.items():
            if isinstance(value, str):
                producer, port = step_reference(value)
                if producer not in outputs:
                    upstream.add(producer)
                    continue
                value = outputs[producer][port]
            inputs[name] = value
        if upstream:
            never = step.cache == "never"
            results[step.name] = StepPreview(
                status="runs" if never else "depends",
                reason="cache_never" if never else "upstream_runs",
                upstream=tuple(sorted(upstream)),
            )
            continue

        task_key = semantic_task_key(
            OperationIdentity.from_operation(step.operation), step.parameters.semantic, inputs
        )
        if step.cache == "never":
            results[step.name] = StepPreview(status="runs", reason="cache_never", task_key=task_key)
            continue

        try:
            candidate = catalog.reusable(task_key) if catalog is not None else None
        except ValidationError:
            results[step.name] = StepPreview(
                status="runs", reason="invalid_result", task_key=task_key
            )
            continue
        if candidate is None:
            results[step.name] = StepPreview(
                status="runs", reason="no_saved_result", task_key=task_key
            )
            continue

        try:
            outputs[step.name] = verify_task_outputs(
                store, step.operation, task_key, inputs, candidate.outputs
            )
        except ValueError:
            results[step.name] = StepPreview(
                status="runs", reason="invalid_result", task_key=task_key
            )
        else:
            results[step.name] = StepPreview(
                status="reuses", reason="verified_saved_result", task_key=task_key
            )
    return results
