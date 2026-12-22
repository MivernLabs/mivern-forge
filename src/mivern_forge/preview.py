"""Preview saved result reuse for a new local run."""

from typing import Literal

from mivern_forge.pipeline.artifacts import ArtifactRef, Record, digest
from mivern_forge.pipeline.planning import CompiledPlan, PlannedStep, step_reference
from mivern_forge.pipeline.runner import LocalRunner
from mivern_forge.pipeline.tasks import OperationIdentity, semantic_task_key
from mivern_forge.pipeline.verification import verify_task_outputs
from mivern_forge.workspace import Workspace


class StepPreview(Record):
    """What a new run would do with a step.

    ``depends`` means that Forge does not know the outputs of the steps in ``upstream`` yet, because
    they or steps before them have to run. This step is still reused if those outputs come out the
    same. Of several equal steps, the preview names the first in plan order as the one that runs. A
    runner that runs steps in parallel can start another of them first.

    ``problems`` say why Forge cannot know the code of the step, and what to do about it. Such a
    step runs. ``warnings`` name what Forge does not follow. They do not stop reuse.
    """

    status: Literal["reuses", "runs", "depends"]
    reason: Literal[
        "verified_saved_result",
        "equal_step",
        "cache_never",
        "equal_cache_never",
        "code_uncertain",
        "upstream_runs",
        "no_saved_result",
        "invalid_result",
    ]
    task_key: str | None = None
    upstream: tuple[str, ...] = ()
    problems: tuple[str, ...] = ()
    warnings: tuple[str, ...] = ()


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
    previews = _preview_steps(plan, runner)
    return {
        step.name: previews[step.name].model_copy(
            update={"problems": step.problems, "warnings": step.warnings}
        )
        for step in plan.steps
    }


def _preview_steps(plan: CompiledPlan, runner: LocalRunner) -> dict[str, StepPreview]:
    has_state = runner.state.path.exists()
    if has_state:
        # A read through the catalog rolls back what a killed process left.
        Workspace(runner.workspace).runs(limit=1)

    results: dict[str, StepPreview] = {}
    outputs: dict[str, dict[str, ArtifactRef]] = {}
    # Equal steps share one result in a run. The first step with a key gets it for all of them.
    first_with: dict[str, str] = {}
    result_of: dict[str, str] = {}
    for step in plan.steps:
        inputs: dict[str, ArtifactRef] = {}
        unknown: dict[str, str] = {}
        upstream: set[str] = set()
        for name, value in step.spec.inputs.items():
            if isinstance(value, str):
                producer, port = step_reference(value)
                if producer not in outputs:
                    upstream.add(producer)
                    unknown[name] = f"step://{result_of[producer]}/{port}"
                    continue
                value = outputs[producer][port]
            inputs[name] = value

        identity = OperationIdentity.from_operation(step.operation)
        key = semantic_task_key(identity, step.parameters.semantic, inputs)
        task_key = None if upstream else key
        waits_for = tuple(sorted(upstream))
        # Steps with the same unknown inputs get the same key, whatever that key will be.
        first = first_with.setdefault(digest([key, unknown]), step.name)
        result_of[step.name] = first
        if first != step.name:
            if first in outputs:
                outputs[step.name] = outputs[first]
            results[step.name] = StepPreview(
                status="reuses", reason="equal_step", task_key=task_key, upstream=waits_for
            )
            continue
        if step.no_reuse is not None:
            results[step.name] = StepPreview(
                status="runs", reason=step.no_reuse, task_key=task_key, upstream=waits_for
            )
            continue
        if upstream:
            results[step.name] = StepPreview(
                status="depends", reason="upstream_runs", upstream=waits_for
            )
            continue

        offered, verified = (
            _saved_outputs(runner, step, key, inputs) if has_state else (False, None)
        )
        if verified is not None:
            outputs[step.name] = verified
            results[step.name] = StepPreview(
                status="reuses", reason="verified_saved_result", task_key=key
            )
            continue
        results[step.name] = StepPreview(
            status="runs", reason="invalid_result" if offered else "no_saved_result", task_key=key
        )
    return results
