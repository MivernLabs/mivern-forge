"""Preview saved result reuse for a new local run."""

from typing import Literal

from mivern_forge.pipeline.artifacts import ArtifactRef, Record
from mivern_forge.pipeline.planning import CompiledPlan, PlannedStep, step_reference
from mivern_forge.pipeline.runner import LocalRunner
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
        "verified_saved_result",
        "equal_step",
        "cache_never",
        "upstream_runs",
        "no_saved_result",
        "invalid_result",
    ]
    task_key: str | None = None
    upstream: tuple[str, ...] = ()


def _saved_outputs(
    runner: LocalRunner, step: PlannedStep, task_key: str, inputs: dict[str, ArtifactRef]
) -> tuple[bool, dict[str, ArtifactRef] | None]:
    """Return whether other runs offer a result, and the outputs of the first that verifies."""
    saved = runner.state.reusable_results(task_key)
    for result in saved:
        try:
            return True, verify_task_outputs(
                runner.open_store(result.identity), step.operation, task_key, inputs, result.outputs
            )
        except ValueError:
            continue
    return bool(saved), None


def preview_reuse(plan: CompiledPlan, runner: LocalRunner) -> dict[str, StepPreview]:
    """Verify existing results in dependency order without executing steps or invalidating entries."""
    has_state = runner.state.path.exists()
    if has_state:
        # A read through the catalog rolls back what a killed process left.
        Workspace(runner.workspace).runs(limit=1)

    results: dict[str, StepPreview] = {}
    outputs: dict[str, dict[str, ArtifactRef]] = {}
    running: set[str] = set()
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
        if task_key in running:
            results[step.name] = StepPreview(
                status="reuses", reason="equal_step", task_key=task_key
            )
            continue
        offered, verified = False, None
        if has_state and step.reuses_other_runs:
            offered, verified = _saved_outputs(runner, step, task_key, inputs)
        if verified is not None:
            outputs[step.name] = verified
            results[step.name] = StepPreview(
                status="reuses", reason="verified_saved_result", task_key=task_key
            )
            continue
        running.add(task_key)
        reason: Literal["cache_never", "invalid_result", "no_saved_result"]
        if not step.reuses_other_runs:
            reason = "cache_never"
        else:
            reason = "invalid_result" if offered else "no_saved_result"
        results[step.name] = StepPreview(status="runs", reason=reason, task_key=task_key)
    return results
