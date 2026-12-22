from __future__ import annotations

import json
import re
import sqlite3
import uuid
from collections.abc import Callable, Mapping
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass
from pathlib import Path
from threading import Event, Lock
from typing import Any

from pydantic import JsonValue

from mivern_forge.pipeline.artifacts import ArtifactRef
from mivern_forge.pipeline.checkpoint_publication import (
    AttemptCheckpointPublisher,
    CheckpointLimits,
)
from mivern_forge.pipeline.operations import OperationRegistry, TaskContext
from mivern_forge.pipeline.planning import (
    CompiledPlan,
    PipelineSpec,
    PlannedStep,
    compile_pipeline,
    compile_pipeline_spec,
    step_reference,
)
from mivern_forge.pipeline.state import StateStore, controller_lock
from mivern_forge.pipeline.storage import FileArtifactStore
from mivern_forge.pipeline.tasks import OperationIdentity, semantic_task_key
from mivern_forge.pipeline.verification import StepCompletion, verify_task_outputs


class PipelineCancelled(ValueError):
    pass


@dataclass(frozen=True)
class LocalRunInterruption:
    workspace: Path
    run_id: str
    non_replay_safe_steps: tuple[str, ...] | None


class LocalRunner:
    def __init__(
        self,
        workspace: str | Path,
        registry: OperationRegistry,
        store: FileArtifactStore | None = None,
        *,
        checkpoint_limits: CheckpointLimits | None = None,
        concurrency: int = 1,
        describe: Callable[[CompiledPlan], Mapping[str, JsonValue]] | None = None,
    ) -> None:
        """Save what ``describe`` returns with each new run. It runs under the workspace lock."""
        if (
            isinstance(concurrency, bool)
            or not isinstance(concurrency, int)
            or not 1 <= concurrency <= 64
        ):
            raise ValueError("Pipeline concurrency must be an integer between 1 and 64")
        self.workspace = Path(workspace).resolve()
        self.registry = registry
        self.store = store or FileArtifactStore(self.workspace / "artifacts", registry.contracts)
        self.store.validate_control_workspace(self.workspace)
        self.state = StateStore(self.workspace)
        self._checkpoint_limits = checkpoint_limits
        self._concurrency = concurrency
        self._describe = describe

    @property
    def concurrency(self) -> int:
        return self._concurrency

    @property
    def checkpoint_limits(self) -> CheckpointLimits | None:
        return self._checkpoint_limits

    def plan(self, config: str | Path) -> CompiledPlan:
        return compile_pipeline(config, self.registry, self.store)

    def _check_cancelled(
        self, run_id: str, check_cancelled: Callable[[], None] | None = None
    ) -> None:
        if self.state.cancelled(run_id):
            raise PipelineCancelled("Pipeline cancellation requested")
        if check_cancelled is not None:
            check_cancelled()

    def _verified_outputs(
        self,
        values: dict[str, Any],
        step: PlannedStep,
        task_key: str,
        inputs: dict[str, ArtifactRef],
    ) -> dict[str, ArtifactRef]:
        return verify_task_outputs(self.store, step.operation, task_key, inputs, values)

    def verified_step_outputs(
        self,
        run_id: str,
        step: PlannedStep,
        inputs: dict[str, ArtifactRef],
    ) -> dict[str, ArtifactRef]:
        """Verify current inputs and read outputs of a succeeded task matching the semantics.

        This does not recover partial attempts, execute operations or change local state.
        """
        task_key = semantic_task_key(
            OperationIdentity.from_operation(step.operation), step.parameters.semantic, inputs
        )
        task = self.state.task(run_id, step.name)
        if task["status"] != "succeeded":
            raise ValueError("Pipeline task has not succeeded")
        if task["task_key"] != task_key:
            raise ValueError("Pipeline task does not match the expected semantic task key")
        for ref in inputs.values():
            self.store.read(ref)
        return self._verified_outputs(
            json.loads(task["outputs_json"] or "{}"), step, task_key, inputs
        )

    def _step(
        self,
        run_id: str,
        step: PlannedStep,
        inputs: dict[str, ArtifactRef],
        *,
        check_cancelled: Callable[[], None] | None = None,
        log: Callable[[str], None] | None = None,
    ) -> dict[str, ArtifactRef]:
        for ref in inputs.values():
            self.store.read(ref)
        task_key = semantic_task_key(
            OperationIdentity.from_operation(step.operation), step.parameters.semantic, inputs
        )
        old = self.state.task(run_id, step.name)
        if old["task_key"] == task_key:
            candidates = json.loads(old["outputs_json"] or "{}")
            if old["attempt_id"] and not candidates:
                try:
                    candidates = {
                        name: self.store.recover(old["attempt_id"], name).model_dump(mode="json")
                        for name in step.operation.outputs
                    }
                except ValueError:
                    candidates = {}
            if candidates:
                try:
                    refs = self._verified_outputs(candidates, step, task_key, inputs)
                except ValueError as error:
                    self.state.event(run_id, step.name, "invalidated", str(error))
                else:
                    self.state.finish_task(
                        run_id,
                        step.name,
                        task_key,
                        candidates,
                        cache=step.cache == "reuse",
                        attempt_id=old["attempt_id"],
                    )
                    self.state.event(run_id, step.name, "reused", "verified owned attempt")
                    return refs
            if old["attempt_id"] and not step.operation.replay_safe:
                raise ValueError("No verified output/checkpoint; operation does not permit replay")

        if step.cache == "reuse":
            cached = self.state.cached(task_key)
            if cached is not None:
                try:
                    refs = self._verified_outputs(cached, step, task_key, inputs)
                except ValueError:
                    self.state.invalidate(task_key)
                    self.state.event(
                        run_id, step.name, "invalidated", "shared cache failed verification"
                    )
                else:
                    self.state.finish_task(run_id, step.name, task_key, cached, cache=True)
                    self.state.event(run_id, step.name, "reused", "verified shared cache")
                    return refs

        attempt = uuid.uuid4().hex
        self.state.start_attempt(run_id, step.name, task_key, attempt)
        self.state.event(run_id, step.name, "started", attempt)
        workdir = self.workspace / "work" / attempt
        try:
            workdir.mkdir(parents=True, exist_ok=False)
            manifests, paths = {}, {}
            for name, ref in inputs.items():
                paths[name], manifests[name] = self.store.read(ref)

            def log_message(message: str) -> None:
                self.state.event(run_id, step.name, "log", message)
                if log is not None:
                    log(message)

            context = TaskContext(
                workdir=workdir,
                inputs=paths,
                input_refs=inputs,
                input_manifests=manifests,
                semantic_parameters=step.parameters.semantic,
                log=log_message,
                check_cancelled=lambda: self._check_cancelled(run_id, check_cancelled),
                checkpoints=(
                    AttemptCheckpointPublisher(
                        store=self.store,
                        producer=step.operation.producer(task_key),
                        attempt_id=attempt,
                        limits=self.checkpoint_limits,
                        check_cancelled=lambda: self._check_cancelled(run_id, check_cancelled),
                    )
                    if self.checkpoint_limits is not None
                    else None
                ),
            )
            context.check_cancelled()
            drafts = step.operation.execute(context, step.parameters.value)
            context.check_cancelled()
            if set(drafts) != set(step.operation.outputs):
                raise ValueError("Operation returned an incomplete or undeclared output set")
            for ref in inputs.values():
                self.store.read(ref)  # Consumers must leave immutable inputs unchanged.
            refs = {}
            for name, draft in drafts.items():
                port = step.operation.outputs[name]
                if (draft.kind, draft.contract) != (port.kind, port.contract):
                    raise ValueError("Operation output does not satisfy its declared port")
                refs[name] = self.store.publish(
                    draft,
                    workdir / name,
                    step.operation.producer(task_key),
                    tuple(ref.identity() for _, ref in sorted(inputs.items())),
                    attempt,
                    name,
                )
            values = {name: ref.model_dump(mode="json") for name, ref in refs.items()}
            self._verified_outputs(values, step, task_key, inputs)
            self.state.finish_task(
                run_id, step.name, task_key, values, cache=step.cache == "reuse", attempt_id=attempt
            )
            self.state.event(run_id, step.name, "succeeded", attempt)
            return refs
        except Exception as error:
            self.state.fail_task(
                run_id, step.name, str(error), cancelled=isinstance(error, PipelineCancelled)
            )
            raise

    def run(
        self,
        config: str | Path,
        *,
        run_id: str | None = None,
        resume: bool = False,
        expected_plan_key: str | None = None,
        check_cancelled: Callable[[], None] | None = None,
        log: Callable[[str], None] | None = None,
        on_step_completed: Callable[[StepCompletion], None] | None = None,
    ) -> dict[str, Any]:
        """Run the current plan, optionally requiring an accepted semantic plan key.

        Cancellation checks include local state and the per-run callback. The callback
        must raise PipelineCancelled to request cancellation; other exceptions fail the run.
        Operation log messages are recorded locally before being forwarded to ``log``.
        Completion observers run after each verified task finish and before downstream
        execution. Observer failures fail the run while retaining the completed task.
        """
        plan = self.plan(config)  # Structural/domain failures create no control state.
        return self._run_plan(
            plan,
            source={"pipeline": str(Path(config).resolve())},
            run_id=run_id,
            resume=resume,
            expected_plan_key=expected_plan_key,
            check_cancelled=check_cancelled,
            log=log,
            on_step_completed=on_step_completed,
        )

    def run_spec(
        self,
        spec: PipelineSpec,
        *,
        base_dir: str | Path,
        run_id: str | None = None,
        resume: bool = False,
        expected_plan_key: str | None = None,
        check_cancelled: Callable[[], None] | None = None,
        log: Callable[[str], None] | None = None,
        on_step_completed: Callable[[StepCompletion], None] | None = None,
    ) -> dict[str, Any]:
        """Compile and run an in-memory spec with the same guards and callbacks as run.

        Relative operation parameter paths are resolved against ``base_dir``.
        Completion observers have the same ordering and failure semantics as ``run``.
        """
        plan = compile_pipeline_spec(spec, base_dir, self.registry, self.store)
        return self._run_plan(
            plan,
            source=spec._source,
            run_id=run_id,
            resume=resume,
            expected_plan_key=expected_plan_key,
            check_cancelled=check_cancelled,
            log=log,
            on_step_completed=on_step_completed,
        )

    def _run_plan(
        self,
        plan: CompiledPlan,
        *,
        source: Mapping[str, str] | None,
        run_id: str | None,
        resume: bool,
        expected_plan_key: str | None,
        check_cancelled: Callable[[], None] | None,
        log: Callable[[str], None] | None,
        on_step_completed: Callable[[StepCompletion], None] | None,
    ) -> dict[str, Any]:
        if expected_plan_key is not None and plan.key != expected_plan_key:
            raise ValueError("Pipeline plan does not match the expected plan key")
        run_id = run_id or plan.default_run_id
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", run_id):
            raise ValueError("Invalid pipeline run ID")
        if resume and not self.state.path.exists():
            raise ValueError("Cannot resume a run without existing local state")
        assert plan.pipeline is not None  # Local compilation always names the pipeline.
        with controller_lock(self.workspace, run_id=run_id):
            self.state.initialize()
            if resume:
                self.state.status(run_id)
            details = None
            # A run that exists keeps the record of its first start, or has none.
            if self._describe is not None and not self.state.has_run(run_id):
                details = self._describe(plan)
            self.state.register(
                run_id,
                plan.key,
                plan.snapshot,
                [step.name for step in plan.steps],
                pipeline=plan.pipeline,
                source=source,
                details=details,
            )
            status = self.state.status(run_id)
            if status["status"] in {"failed", "cancelled", "cancelling"} and not resume:
                raise ValueError("Run needs an explicit pipeline resume")
            self.state.set_run_status(run_id, "running", clear_cancel=resume)
            outputs: dict[str, dict[str, ArtifactRef]] = {}
            try:
                serial_steps = plan.steps
                if self.concurrency > 1:
                    self._run_parallel(
                        plan,
                        run_id,
                        check_cancelled=check_cancelled,
                        log=log,
                        on_step_completed=on_step_completed,
                    )
                    serial_steps = ()
                for step in serial_steps:
                    self._check_cancelled(run_id, check_cancelled)
                    inputs = {}
                    for name, value in step.spec.inputs.items():
                        if isinstance(value, str):
                            producer, output = step_reference(value)
                            inputs[name] = outputs[producer][output]
                        else:
                            inputs[name] = value
                    outputs[step.name] = self._step(
                        run_id, step, inputs, check_cancelled=check_cancelled, log=log
                    )
                    if on_step_completed is not None:
                        completed = self.verified_step_outputs(run_id, step, inputs)
                        on_step_completed(
                            StepCompletion(
                                step=step.name,
                                task_key=semantic_task_key(
                                    OperationIdentity.from_operation(step.operation),
                                    step.parameters.semantic,
                                    inputs,
                                ),
                                outputs=completed,
                            )
                        )
                self._check_cancelled(run_id, check_cancelled)
            except KeyboardInterrupt as interrupt:
                non_replay_safe = {
                    step.name for step in plan.steps if not step.operation.replay_safe
                }
                try:
                    blocked = tuple(
                        task["name"]
                        for task in self.state.status(run_id)["tasks"]
                        if task["status"] == "running" and task["name"] in non_replay_safe
                    )
                except (OSError, ValueError, sqlite3.Error):
                    blocked = None
                # Keep the original KeyboardInterrupt for Python callers and leave state intact.
                vars(interrupt)["forge_run"] = LocalRunInterruption(self.workspace, run_id, blocked)
                raise
            except PipelineCancelled:
                self.state.set_run_status(run_id, "cancelled")
                self.state.event(run_id, None, "cancelled")
            except Exception as error:
                self.state.set_run_status(run_id, "failed")
                self.state.event(run_id, None, "failed", str(error))
                raise
            else:
                self.state.set_run_status(run_id, "succeeded")
                self.state.event(run_id, None, "succeeded")
            return self.state.status(run_id)

    def _run_parallel(
        self,
        plan: CompiledPlan,
        run_id: str,
        *,
        check_cancelled: Callable[[], None] | None,
        log: Callable[[str], None] | None,
        on_step_completed: Callable[[StepCompletion], None] | None,
    ) -> None:
        stop = Event()
        failure_lock, cancellation_lock, log_lock = Lock(), Lock(), Lock()
        failure: BaseException | None = None
        outputs: dict[str, dict[str, ArtifactRef]] = {}
        pending = list(plan.steps)
        active: dict[Future[dict[str, ArtifactRef]], PlannedStep] = {}

        def check_external_cancelled() -> None:
            if check_cancelled is not None:
                with cancellation_lock:
                    check_cancelled()

        def check_worker_cancelled() -> None:
            if stop.is_set():
                with failure_lock:
                    if isinstance(failure, KeyboardInterrupt):
                        # Leave this attempt running so the reader can show it as interrupted.
                        raise KeyboardInterrupt
                raise PipelineCancelled("Another pipeline task stopped the run")
            check_external_cancelled()

        def log_message(message: str) -> None:
            if log is not None:
                with log_lock:
                    log(message)

        def inputs_for(step: PlannedStep) -> dict[str, ArtifactRef]:
            inputs: dict[str, ArtifactRef] = {}
            for name, value in step.spec.inputs.items():
                if isinstance(value, str):
                    producer, output = step_reference(value)
                    inputs[name] = outputs[producer][output]
                else:
                    inputs[name] = value
            return inputs

        def execute(step: PlannedStep, inputs: dict[str, ArtifactRef]) -> dict[str, ArtifactRef]:
            nonlocal failure
            try:
                self._check_cancelled(run_id, check_worker_cancelled)
                return self._step(
                    run_id,
                    step,
                    inputs,
                    check_cancelled=check_worker_cancelled,
                    log=log_message,
                )
            except BaseException as error:
                # Record the cause before signalling peers so cooperative cancellation
                # cannot replace the operation failure that stopped the run.
                with failure_lock:
                    if failure is None:
                        failure = error
                    stop.set()
                raise

        with ThreadPoolExecutor(max_workers=self.concurrency) as executor:
            try:
                while pending or active:
                    self._check_cancelled(run_id, check_external_cancelled)
                    for step in tuple(pending):
                        if len(active) >= self.concurrency or stop.is_set():
                            break
                        if not all(name in outputs for name in step.dependencies):
                            continue
                        self._check_cancelled(run_id, check_external_cancelled)
                        active[executor.submit(execute, step, inputs_for(step))] = step
                        pending.remove(step)

                    completed, _ = wait(active, return_when=FIRST_COMPLETED)
                    with failure_lock:
                        if failure is not None:
                            raise failure
                    for future in completed:
                        step = active.pop(future)
                        future.result()
                        inputs = inputs_for(step)
                        verified = self.verified_step_outputs(run_id, step, inputs)
                        if on_step_completed is not None:
                            on_step_completed(
                                StepCompletion(
                                    step=step.name,
                                    task_key=semantic_task_key(
                                        OperationIdentity.from_operation(step.operation),
                                        step.parameters.semantic,
                                        inputs,
                                    ),
                                    outputs=dict(verified),
                                )
                            )
                        outputs[step.name] = verified
            except BaseException as error:
                with failure_lock:
                    if isinstance(error, KeyboardInterrupt):
                        failure = error
                    stop.set()
                for future in active:
                    future.cancel()
                # Executor shutdown joins all workers before _run_plan records a
                # terminal status or releases the workspace controller lock.
                if isinstance(error, PipelineCancelled):
                    with failure_lock:
                        if failure is not None:
                            raise failure from None
                raise
