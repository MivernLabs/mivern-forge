"""Preview saved result reuse for a new local run."""

from collections.abc import Mapping
from typing import Literal

from mivern_forge.pipeline.artifacts import ArtifactRef, Record, digest
from mivern_forge.pipeline.carry import CarriedStep
from mivern_forge.pipeline.planning import CompiledPlan, PlannedStep, step_reference
from mivern_forge.pipeline.runner import LocalRunner
from mivern_forge.pipeline.verification import verify_task_outputs
from mivern_forge.workspace import Workspace


class StepPreview(Record):
    """What a new run would do with a step.

    ``depends`` means that Forge does not know the outputs of the steps in ``upstream`` yet, because
    they or steps before them have to run. This step is still reused if those outputs come out the
    same. Of several equal steps, the preview names the first in plan order as the one that runs. A
    runner that runs steps in parallel can start another of them first.

    ``unchecked_remote_result`` means that the result is at a provider, which a preview does not ask.
    The run checks that its files still exist, and the step runs if they do not.

    ``parts_not_checked`` means that the step has ``each``. Forge looks for the result of each part
    in the run, when it knows the list.

    ``problems`` say why Forge cannot know the code of the step, and what to do about it. Such a
    step runs. ``warnings`` name what Forge does not follow. They do not stop reuse.
    """

    status: Literal["reuses", "runs", "depends", "carries"]
    reason: Literal[
        "verified_saved_result",
        "unchecked_remote_result",
        "equal_step",
        "cache_never",
        "equal_cache_never",
        "code_uncertain",
        "upstream_runs",
        "no_saved_result",
        "invalid_result",
        "parts_not_checked",
        "verified_carried_result",
    ]
    task_key: str | None = None
    upstream: tuple[str, ...] = ()
    problems: tuple[str, ...] = ()
    warnings: tuple[str, ...] = ()


def _saved_outputs(
    runner: LocalRunner, step: PlannedStep, task_key: str, inputs: dict[str, ArtifactRef]
) -> tuple[StepPreview, dict[str, ArtifactRef]]:
    """Return what the first usable result of another run means for the step, and its outputs."""
    saved = runner.state.reusable_results(task_key) if runner.state.path.exists() else []
    for result in saved:
        if result.location.remote:
            preview = StepPreview(
                status="reuses", reason="unchecked_remote_result", task_key=task_key
            )
            refs = {name: ArtifactRef.model_validate(ref) for name, ref in result.outputs.items()}
            return preview, refs
        store = runner.open_store(result.location.identity)
        try:
            refs = verify_task_outputs(store, step.operation, task_key, inputs, result.outputs)
        except ValueError:
            continue
        preview = StepPreview(status="reuses", reason="verified_saved_result", task_key=task_key)
        return preview, refs
    reason: Literal["invalid_result", "no_saved_result"]
    reason = "invalid_result" if saved else "no_saved_result"
    return StepPreview(status="runs", reason=reason, task_key=task_key), {}


def preview_reuse(
    plan: CompiledPlan, runner: LocalRunner, *, carries: tuple[CarriedStep, ...] = ()
) -> dict[str, StepPreview]:
    """Verify existing results in dependency order without executing steps or invalidating entries."""
    previews = _preview_steps(plan, runner, {step.step: step for step in carries})
    return {
        step.name: previews[step.name].model_copy(
            update={"problems": step.problems, "warnings": step.warnings}
        )
        for step in plan.steps
    }


def _preview_steps(
    plan: CompiledPlan, runner: LocalRunner, carries: Mapping[str, CarriedStep]
) -> dict[str, StepPreview]:
    if not carries and runner.state.path.exists():
        # A read through the catalog rolls back what a killed process left.
        Workspace(runner.workspace).runs(limit=1)

    results: dict[str, StepPreview] = {}
    outputs: dict[str, dict[str, ArtifactRef]] = {}
    # Equal steps share one result in a run. The first step with a key gets it for all of them.
    first_with: dict[str, str] = {}
    result_of: dict[str, str] = {}
    for step in plan.steps:
        if (carry := carries.get(step.name)) is not None:
            made = runner.state.made_result(carry.attempt_id)
            outputs[step.name] = {
                name: ArtifactRef.model_validate(ref) for name, ref in made.result.outputs.items()
            }
            results[step.name] = StepPreview(
                status="carries",
                reason="verified_carried_result"
                if carry.files == "verified"
                else "unchecked_remote_result",
                task_key=carry.task_key,
            )
            result_of[step.name] = step.name
            continue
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

        if step.spec.each is not None:
            results[step.name] = StepPreview(status="depends", reason="parts_not_checked")
            result_of[step.name] = step.name
            continue

        key = step.task_key(inputs)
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

        results[step.name], saved = _saved_outputs(runner, step, key, inputs)
        if results[step.name].status == "reuses":
            outputs[step.name] = saved
    return results
