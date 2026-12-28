"""Preview saved result reuse for a new local run."""

from collections.abc import Callable, Mapping
from dataclasses import replace
from typing import Literal

from pydantic import JsonValue

from mivern_forge.compute.remote_job import check_planned_workspace, remote_path_warnings
from mivern_forge.pipeline.artifacts import ArtifactRef, Record, digest
from mivern_forge.pipeline.carry import CarriedStep, CarriedStepParts, match_parts
from mivern_forge.pipeline.part_steps import plan_parts
from mivern_forge.pipeline.parts import part_position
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
        "carried_parts",
    ]
    task_key: str | None = None
    upstream: tuple[str, ...] = ()
    problems: tuple[str, ...] = ()
    warnings: tuple[str, ...] = ()


def _saved_outputs(
    runner: LocalRunner,
    step: PlannedStep,
    task_key: str,
    inputs: dict[str, ArtifactRef],
    *,
    verify_local: bool,
) -> tuple[StepPreview, dict[str, ArtifactRef]]:
    """Return a candidate result and verify its files when the caller previews local reuse."""
    saved = runner.state.reusable_results(task_key) if runner.state.path.exists() else []
    for result in saved:
        if result.location.remote or not verify_local:
            preview = StepPreview(
                status="reuses",
                reason="unchecked_remote_result"
                if result.location.remote
                else "verified_saved_result",
                task_key=task_key,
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
    plan: CompiledPlan,
    runner: LocalRunner,
    *,
    carries: tuple[CarriedStep | CarriedStepParts, ...] = (),
) -> dict[str, StepPreview]:
    """Verify existing results in dependency order without executing steps or invalidating entries."""
    _, previews = preview_remote_paths(plan, runner, carries=carries, verify_local=True)
    return previews


def preview_remote_paths(
    plan: CompiledPlan,
    runner: LocalRunner,
    *,
    carries: tuple[CarriedStep | CarriedStepParts, ...] = (),
    verify_local: bool = False,
) -> tuple[CompiledPlan, dict[str, StepPreview]]:
    """Check paths only for steps that may launch, using saved results to skip reuse."""
    warnings: dict[str, dict[str, str]] = {}

    def check(step: PlannedStep, parts: Mapping[str, JsonValue] | None, may_reuse: bool) -> None:
        if paths := remote_path_warnings(step, parts=parts):
            warnings[step.name] = paths
        try:
            check_planned_workspace(step, runner.workspace, parts=parts)
        except ValueError:
            if step.carried_parts and parts is None:
                return  # Every part can take a carried result, which only the list shows.
            # Without a result to take, the job would be refused after the steps before it ran.
            if not may_reuse or not runner.state.has_result_of(plan.snapshot["steps"][step.name]):
                raise

    previews = _preview_steps(
        plan,
        runner,
        {item.step: item for item in carries},
        verify_local=verify_local,
        check=check if plan.profile else None,
    )
    if warnings:
        plan = replace(
            plan,
            steps=tuple(_with_path_warnings(step, warnings.get(step.name)) for step in plan.steps),
        )
    return plan, {
        step.name: previews[step.name].model_copy(
            update={"problems": step.problems, "warnings": step.warnings}
        )
        for step in plan.steps
    }


def _with_path_warnings(step: PlannedStep, warnings: dict[str, str] | None) -> PlannedStep:
    if not warnings:
        return step
    prefixes = tuple(f"Input {name} names the file " for name in warnings)
    untracked = tuple(note for note in step.parameters.warnings if not note.startswith(prefixes))
    parameters = replace(step.parameters, warnings=untracked)
    return replace(step, parameters=parameters, remote_warnings=tuple(warnings.values()))


def _preview_steps(
    plan: CompiledPlan,
    runner: LocalRunner,
    carries: Mapping[str, CarriedStep | CarriedStepParts],
    *,
    verify_local: bool,
    check: Callable[[PlannedStep, Mapping[str, JsonValue] | None, bool], None] | None,
) -> dict[str, StepPreview]:
    # A read through the catalog rolls back what a killed process left. A new run
    # can already have an empty catalog because it opened the workspace first.
    has_history = bool(carries) or (
        runner.state.path.exists() and bool(Workspace(runner.workspace).runs(limit=1))
    )

    results: dict[str, StepPreview] = {}
    outputs: dict[str, dict[str, ArtifactRef]] = {}
    # Equal steps share one result in a run. The first step with a key gets it for all of them.
    first_with: dict[str, str] = {}
    result_of: dict[str, str] = {}
    for step in plan.steps:
        preview_carry = carries.get(step.name)
        carry = preview_carry if isinstance(preview_carry, CarriedStep) else step.carried
        if carry is not None or (step.carried_parts and step.parts_to_run == 0):
            if carry is not None:
                made = runner.state.made_result(carry.attempt_id)
                outputs[step.name] = {
                    name: ArtifactRef.model_validate(ref)
                    for name, ref in made.result.outputs.items()
                }
            results[step.name] = StepPreview(
                status="carries",
                reason="verified_carried_result"
                if preview_carry is None or preview_carry.files == "verified"
                else "unchecked_remote_result",
                task_key=None if carry is None else carry.task_key,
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

        check_paths = check if step.compute is not None and step.compute.target != "local" else None
        if step.spec.each is not None:
            (values,) = step.spec.each.values()
            may_reuse = has_history and step.no_reuse is None
            if check_paths is not None and isinstance(values, list):
                listed, parts = plan_parts(step, values)
                saved_keys: set[str] = set()
                if may_reuse and not upstream:
                    saved_keys = runner.state.cached_keys(
                        part.task_key(inputs) for part in parts.values()
                    )
                taken = match_parts(step.carried_parts, parts, dict.fromkeys(parts, inputs))
                running = {
                    name: listed.values[part_position(name)]
                    for name, part in parts.items()
                    if name not in taken
                    and (not saved_keys or part.task_key(inputs) not in saved_keys)
                }
                if running:
                    check_paths(step, running, may_reuse and bool(upstream))
            elif check_paths is not None:
                check_paths(step, None, may_reuse)
            results[step.name] = StepPreview(
                status="depends",
                reason="carried_parts" if step.carried_parts else "parts_not_checked",
            )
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
            preview = StepPreview(
                status="runs", reason=step.no_reuse, task_key=task_key, upstream=waits_for
            )
        elif upstream:
            preview = StepPreview(status="depends", reason="upstream_runs", upstream=waits_for)
        else:
            preview, saved = _saved_outputs(runner, step, key, inputs, verify_local=verify_local)
            if preview.status == "reuses":
                outputs[step.name] = saved
        results[step.name] = preview
        if check_paths is not None and preview.status != "reuses":
            check_paths(step, None, has_history and preview.status == "depends")
    return results
