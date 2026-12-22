from __future__ import annotations

import contextlib
import json
import os
import re
import sqlite3
import subprocess
import time
import uuid
from collections.abc import Callable, Mapping
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass, replace
from pathlib import Path
from threading import Event, Lock
from typing import Any

from pydantic import JsonValue

from mivern_forge.compute.inventory import GPU
from mivern_forge.compute.local import LiveProcessesError
from mivern_forge.compute.records import Receipt
from mivern_forge.compute.recovery import Recovery
from mivern_forge.compute.steps import (
    ADAPTER,
    AttemptEnd,
    CancelReason,
    LocalCompute,
    StepLaunch,
    UnreadableReceipt,
    accepted_receipt,
    generations,
    new_attempt,
    read_end,
    recover_attempt,
    recovered_end,
    unreadable_path,
)
from mivern_forge.pipeline.artifacts import ArtifactManifest, ArtifactRef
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
from mivern_forge.pipeline.state import (
    IN_PROCESS,
    AttemptCause,
    ControllerBusy,
    SavedInput,
    StateStore,
    controller_lock,
)
from mivern_forge.pipeline.storage import FileArtifactStore, failure_reason
from mivern_forge.pipeline.verification import (
    StepCompletion,
    publish_task_outputs,
    verify_task_outputs,
)

# How often one run starts a replay-safe step again by itself after an infrastructure failure.
MAX_INFRASTRUCTURE_RETRIES = 2


class PipelineCancelled(ValueError):
    pass


class ApprovalNeeded(ValueError):
    """Only the user can say whether a step may run again. ``Pipeline.retry`` approves it."""

    def __init__(self, run_id: str, step: str, message: str) -> None:
        super().__init__(message)
        self.run_id = run_id
        self.step = step


class ReplayRefused(ApprovalNeeded):
    """A step that is not replay-safe started before and has no result that Forge can use."""


class UnsettledStep(ApprovalNeeded):
    """The last attempt of a step ended, and Forge cannot tell whether the step finished."""


class _InfrastructureFailure(ValueError):
    """An attempt ended for a reason outside the step."""


class _PeerFailed(PipelineCancelled):
    """Another step of the run failed, so this one has to stop."""


@dataclass(frozen=True)
class LocalRunInterruption:
    workspace: Path
    run_id: str
    non_replay_safe_steps: tuple[str, ...] | None


@dataclass(frozen=True)
class StepRetry:
    """The user's approval of one more attempt of a step in a run that exists.

    ``confirmed`` also covers an earlier attempt that finished without usable files.
    """

    step: str
    confirmed: bool = False


@dataclass(frozen=True)
class _InputSource:
    """An input with its accepted result. Without a result it is in the runner's own store."""

    ref: ArtifactRef
    producer: str | None
    task: Mapping[str, Any]

    @property
    def result_id(self) -> int | None:
        return self.task.get("result_id")

    @property
    def location_id(self) -> int | None:
        return self.task.get("location_id")

    @property
    def identity(self) -> str | None:
        return self.task.get("identity_json")


def _failure_message(directory: Path, message: str) -> str:
    return f"{message.rstrip('.')}. The step printed to {directory / 'log.txt'}"


def _with_dependencies(plan: CompiledPlan, name: str) -> tuple[PlannedStep, ...]:
    """Return a step and the steps that it needs, in plan order."""
    needed = {name}
    for step in reversed(plan.steps):
        if step.name in needed:
            needed.update(step.dependencies)
    return tuple(step for step in plan.steps if step.name in needed)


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
        self._compute = LocalCompute(self.workspace)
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
            self.state.mark_cancelling(run_id)
            raise PipelineCancelled("Pipeline cancellation requested")
        if check_cancelled is not None:
            check_cancelled()

    def _check_requests(self, run_id: str, check_cancelled: Callable[[], None] | None) -> None:
        """Act on the cancel requests of every run, before the active run goes on."""
        if self._settle_cancels(active=run_id):
            self.state.mark_cancelling(run_id)
            raise PipelineCancelled("Pipeline cancellation requested")
        if check_cancelled is not None:
            check_cancelled()

    def cancel(self, run_id: str) -> str:
        """Request a cancel, wait until the run has its final status and return that status.

        If no other process holds the workspace, this call acts on the request itself. Do not
        call it from step code, because the run cannot end while the step waits for it.
        """
        if not self.state.path.is_file():
            raise ValueError("No local pipeline state exists in this workspace")
        # A free workspace may need the conversion, or a rollback after a killed process.
        self._try_settle_cancels()
        self.state.cancel(run_id)
        while run_id in self.state.pending_cancels():
            if not self._try_settle_cancels():
                time.sleep(0.2)
            else:
                self._refuse_live(run_id)
        return str(self.state.status(run_id)["status"])

    def _try_settle_cancels(self) -> bool:
        try:
            with controller_lock(self.workspace):
                self.state.initialize()
                self._recover_attempts()
                self._settle_cancels()
        except ControllerBusy:
            return False
        return True

    def _recover_attempts(self) -> dict[str, str]:
        """End the step processes that a stopped Forge process left, in every run.

        The caller holds the workspace lock and has not started a step. A step that finished keeps
        its result. A run whose step failed for its own reason fails too, and the caller gets the
        error of that run. An attempt whose processes Forge cannot identify stays ``unknown`` and
        keeps its GPUs.
        """
        unknown = set()
        for attempt in self.state.open_attempts(ADAPTER):
            store = self.open_store(attempt.identity).root
            recovery = Recovery("ended") if attempt.ended else recover_attempt(store, attempt)
            if recovery.state == "unknown":
                problem = recovery.reason or "Processes of the step may still run"
                if recovery.pids:
                    problem += f". Process IDs: {', '.join(map(str, recovery.pids))}"
                self.state.mark_unknown(attempt.run_id, attempt.step, attempt.attempt_id, problem)
                unknown.add(attempt.attempt_id)
                continue
            run_id, step = attempt.run_id, attempt.step
            end = recovered_end(store, attempt)
            if end.receipt is not None:
                self._accept_receipt(
                    run_id,
                    step,
                    attempt.attempt_id,
                    end.receipt,
                    attempt.replaced,
                    reusable=attempt.reusable,
                )
            elif end.failure == "unknown":
                self.state.mark_unknown(run_id, step, attempt.attempt_id, end.message, ended=True)
            else:
                self._fail_compute(run_id, step, attempt.attempt_id, end)
        self._compute.release_all_except(unknown)

        failed: dict[str, str] = {}
        for failure in self.state.failed_attempts(ADAPTER):
            if failure.run_id in failed:
                continue
            store = self.open_store(failure.identity).root
            error = failure.error
            with contextlib.suppress(OSError, IndexError):  # The log can be away.
                error = _failure_message(generations(store, failure.attempt_id)[-1], error)
            if self.state.finish_run(failure.run_id, error=error) == "failed":
                failed[failure.run_id] = error
        return failed

    def _refuse_live(self, run_id: str) -> None:
        """Refuse to go on while a process of an earlier attempt can still be alive."""
        for attempt in self.state.open_attempts(ADAPTER):
            if attempt.run_id == run_id and not attempt.ended:
                raise ValueError(
                    f"Forge cannot tell whether an earlier process of step {attempt.step} still "
                    f"runs, so run {run_id} cannot go on. {attempt.error}. Stop the process, then "
                    "try again"
                )

    def _refuse_unknown(self, run_id: str) -> None:
        """Refuse to start steps while Forge cannot tell how an earlier attempt ended."""
        self._refuse_live(run_id)
        for attempt in self.state.open_attempts(ADAPTER):
            if attempt.run_id == run_id:
                raise self._unsettled(run_id, attempt.step, attempt.error)

    def _unsettled(self, run_id: str, step: str, problem: str | None) -> UnsettledStep:
        return UnsettledStep(
            run_id,
            step,
            f"Step {step} ended, but Forge cannot use its files, so run {run_id} cannot go on. "
            f"{problem}. Restore the files, approve another attempt, or use a new run ID",
        )

    def _check_retry(self, run_id: str, retry: StepRetry, plan: CompiledPlan) -> None:
        """Refuse a retry with a changed plan, or of a step that has a result."""
        tasks = {task["name"] for task in self.state.status(run_id)["tasks"]}
        if retry.step not in tasks:
            raise ValueError(f"Run {run_id} has no step {retry.step}")
        self.state.check_plan(run_id, plan.key)
        unchecked = self._check_held_results(run_id)
        task = self.state.task(run_id, retry.step)
        if task["result_id"] is not None and task["result_id"] not in unchecked:
            raise ValueError(
                f"Step {retry.step} already has a result in run {run_id}, so there is nothing to "
                "retry"
            )

    def _check_readable(self, step: str, attempt_id: str, identity: str | None) -> None:
        """Refuse an approval while the files of the last attempt can hold an unread result."""
        if identity is not None and self._store_is_away(identity):
            raise self._store_away(step, identity)
        path = unreadable_path(self.open_store(identity).root, attempt_id)
        if path is not None:
            raise ValueError(
                f"Step {step} ended, and Forge cannot read {path}. Make it readable, then try again"
            )

    def _check_confirmed(self, run_id: str, retry: StepRetry) -> None:
        """Ask for a confirmation if Forge cannot use the files of the last attempt."""
        for attempt in self.state.open_attempts(ADAPTER):
            if (attempt.run_id, attempt.step) != (run_id, retry.step):
                continue
            self._check_readable(retry.step, attempt.attempt_id, attempt.identity)
            if not retry.confirmed:
                raise UnsettledStep(
                    run_id,
                    retry.step,
                    f"Step {retry.step} ended, but Forge cannot use its files. "
                    f"{attempt.error}. A new attempt repeats its work, and Forge then ignores the "
                    f"earlier attempt {attempt.attempt_id}",
                )

    def _settle_cancels(self, *, active: str | None = None) -> bool:
        """Act on the cancel requests of the runs that no process drives.

        The caller holds the workspace lock and has recovered the attempts of these runs, so their
        steps have ended. A run waits while a process of an attempt can still be alive. Return
        whether the active run has a request too.
        """
        pending = self.state.pending_cancels()
        live = {a.run_id for a in self.state.open_attempts(ADAPTER) if not a.ended}
        for run_id in pending:
            if run_id != active and run_id not in live:
                unchecked = self._check_held_results(run_id)
                self.state.finish_run(run_id, cancelled=True, unchecked=unchecked)
        return active in pending

    @property
    def _store_identity(self) -> str:
        default = self.workspace / "artifacts"
        path = "artifacts" if self.store.root == default.resolve() else str(self.store.root)
        return json.dumps({"path": path})

    def open_store(self, identity: str | None) -> FileArtifactStore:
        """Open the store of a saved result. Without an identity it is this runner's store."""
        if identity is None or identity == self._store_identity:
            return self.store
        path = self.workspace / json.loads(identity)["path"]
        return FileArtifactStore(path, self.registry.contracts)

    def _store_is_away(self, identity: str | None) -> bool:
        """Say whether files that are missing from a store can still exist.

        Without an identity they can be in another store. The folder of a store can be on a disk
        that is not mounted. The workspace's own folder is not removable, but a link in its place
        can lead to such a disk.
        """
        if identity is None:
            return True
        path = json.loads(identity)["path"]
        folder = self.workspace / path
        return not folder.is_dir() and (path != "artifacts" or os.path.lexists(folder))

    def _store_away(self, step: str, identity: str) -> ValueError:
        folder = self.workspace / json.loads(identity)["path"]
        return ValueError(
            f"Step {step}: Forge cannot read the artifact store {folder}, which can hold a result "
            "of the step. Make it available, then try again"
        )

    def _reject(
        self,
        run_id: str,
        step: str | None,
        error: ValueError,
        *,
        result_id: int,
        identity: str | None,
    ) -> bool:
        """Mark a result whose files failed their check. Return False if that proved nothing.

        A file that cannot be read, or whose store is away, can be intact.
        """
        reason = failure_reason(error)
        if reason == "unreadable" or (reason == "missing" and self._store_is_away(identity)):
            return False
        self.state.mark_invalid(result_id, reason, run_id=run_id, step=step, detail=str(error))
        return True

    def _check_held_results(self, run_id: str) -> set[int]:
        """Check the digests of the results that a run holds, and mark those that fail.

        Return the results that this check could not settle. They do not complete a step.
        """
        unchecked = set()
        for result in self.state.held_results(run_id):
            store = self.open_store(result.identity)
            try:
                for value in result.outputs.values():
                    store.verify(ArtifactRef.model_validate(value))
            except ValueError as error:
                if not self._reject(
                    run_id,
                    result.step,
                    error,
                    result_id=result.result_id,
                    identity=result.identity,
                ):
                    unchecked.add(result.result_id)
        return unchecked

    def _sources(
        self, run_id: str, step: PlannedStep, inputs: Mapping[str, ArtifactRef]
    ) -> dict[str, _InputSource]:
        """Find the store of each input, and the accepted result if a step made it."""
        sources = {}
        for name, ref in inputs.items():
            value = step.spec.inputs[name]
            producer = step_reference(value)[0] if isinstance(value, str) else None
            sources[name] = _InputSource(
                ref, producer, self.state.task(run_id, producer) if producer else {}
            )
        return sources

    def _read_input(self, run_id: str, source: _InputSource) -> tuple[Path, ArtifactManifest]:
        """Check an input. A failure marks the result it came from, so no run gets it again."""
        store = self.open_store(source.identity)
        try:
            return store.read(source.ref)
        except ValueError as error:
            if source.result_id is not None:
                self._reject(
                    run_id,
                    source.producer,
                    error,
                    result_id=source.result_id,
                    identity=source.identity,
                )
            raise

    def verified_step_outputs(
        self,
        run_id: str,
        step: PlannedStep,
        inputs: dict[str, ArtifactRef],
    ) -> dict[str, ArtifactRef]:
        """Verify current inputs and read outputs of a succeeded task matching the semantics.

        This does not recover partial attempts, execute operations or change local state.
        """
        task_key = step.task_key(inputs)
        task = self.state.task(run_id, step.name)
        if task["status"] != "succeeded" or task["outputs_json"] is None:
            raise ValueError("Pipeline task has not succeeded")
        if task["task_key"] != task_key:
            raise ValueError("Pipeline task does not match the expected semantic task key")
        for source in self._sources(run_id, step, inputs).values():
            self.open_store(source.identity).read(source.ref)
        return verify_task_outputs(
            self.open_store(task["identity_json"]),
            step.operation,
            task_key,
            inputs,
            json.loads(task["outputs_json"]),
        )

    def _saved_outputs(
        self,
        run_id: str,
        step: PlannedStep,
        inputs: dict[str, ArtifactRef],
        task_key: str,
        unchecked: set[int],
        *,
        approved: bool,
    ) -> tuple[dict[str, ArtifactRef] | None, dict[int, str]]:
        """Complete the step with a saved result, or return no outputs if it has to run.

        ``approved`` lets a step run again that is not replay-safe. It needs a store that Forge
        can read, because the step can have a result there.

        A new result then replaces the results of this run that are also returned. Their store is
        away. They stay valid until Forge accepts the new one.
        """
        # The unavailable results of this run, each under the executed result that it came from.
        unavailable: dict[int, int] = {}
        replaced: dict[int, str] = {}
        own = self.state.own_work(run_id, step.name, task_key)
        for result in own.results:
            store = self.open_store(result.identity)
            try:
                refs = verify_task_outputs(store, step.operation, task_key, inputs, result.outputs)
            except ValueError as error:
                if self._reject(
                    run_id,
                    step.name,
                    error,
                    result_id=result.result_id,
                    identity=result.identity,
                ):
                    continue
                self.state.event(run_id, step.name, "skipped", str(error))
                if failure_reason(error) == "unreadable":
                    raise ValueError(f"Step {step.name}: {error}") from error
                if approved and result.identity is not None:
                    raise self._store_away(step.name, result.identity) from error
                unavailable[result.origin_id or result.result_id] = result.result_id
                if not result.migrated:  # The database allows a new result beside a migrated one.
                    replaced[result.result_id] = str(error)
                continue
            unchecked.discard(result.result_id)
            self.state.accept_held(run_id, step.name, result.result_id, "verified owned attempt")
            return refs, {}

        for attempt in own.attempts:
            if attempt.has_result:
                continue
            if approved:
                self._check_readable(attempt.step, attempt.attempt_id, attempt.identity)
            store = self.open_store(attempt.identity)
            given_up = approved and attempt.step == step.name
            receipt = None
            try:
                if attempt.in_process:
                    refs = {
                        name: store.recover(attempt.attempt_id, name)
                        for name in step.operation.outputs
                    }
                else:
                    receipt = accepted_receipt(
                        store.root, attempt, step, run_id=run_id, result_key=task_key, inputs=inputs
                    )
                    if receipt is None:
                        if attempt.problem is None or given_up:
                            continue
                        raise UnreadableReceipt(attempt.problem)
                    refs = {name: output.ref for name, output in receipt.outputs.items()}
                verify_task_outputs(store, step.operation, task_key, inputs, refs)
            except ValueError:
                continue
            except UnreadableReceipt as error:
                if given_up:
                    continue
                raise self._unsettled(run_id, attempt.step, str(error)) from error
            event = ("reused", "verified owned attempt")
            accepted = self._accept(
                run_id,
                step.name,
                attempt.attempt_id,
                refs,
                event,
                replaced,
                reusable=step.reusable,
                receipt=receipt,
            )
            return accepted, {}
        if own.started and not step.operation.replay_safe and not approved:
            message = (
                f"Step {step.name}: No verified output/checkpoint; operation does not permit replay"
            )
            raise ReplayRefused(run_id, step.name, message)

        # A step without an own result takes one of another run now, or runs.
        for problem in step.problems:
            self.state.event(run_id, step.name, "not-reusable", problem)
        for warning in step.warnings:
            self.state.event(run_id, step.name, "warning", warning)
        if step.no_reuse is None:
            for result in self.state.reusable_results(task_key):
                store = self.open_store(result.identity)
                try:
                    refs = verify_task_outputs(
                        store, step.operation, task_key, inputs, result.outputs
                    )
                except ValueError as error:
                    if not self._reject(
                        run_id,
                        step.name,
                        error,
                        result_id=result.result_id,
                        identity=result.identity,
                    ):
                        self.state.event(run_id, step.name, "skipped", str(error))
                    continue
                if result.result_id in unavailable:  # The store came back since the check above.
                    held = unavailable[result.result_id]
                    unchecked.discard(held)
                    self.state.accept_held(run_id, step.name, held, "verified owned attempt")
                    return refs, {}
                self.state.accept_reused(
                    run_id,
                    step.name,
                    result.result_id,
                    "verified shared cache",
                    replaced=replaced,
                )
                return refs, {}
        return None, replaced

    def _accept(
        self,
        run_id: str,
        step: str,
        attempt_id: str,
        refs: Mapping[str, ArtifactRef],
        event: tuple[str, str],
        replaced: Mapping[int, str],
        *,
        reusable: bool,
        receipt: Receipt | None = None,
    ) -> dict[str, ArtifactRef]:
        untraced = () if receipt is None else receipt.untraced_files
        accepted = self.state.accept_attempt(
            run_id,
            step,
            attempt_id,
            {name: ref.model_dump(mode="json") for name, ref in refs.items()},
            reusable=reusable and not untraced,
            event=event,
            replaced=replaced,
            receipt=None if receipt is None else receipt.model_dump(mode="json", by_alias=True),
        )
        if untraced and reusable:
            self.state.event(
                run_id,
                step,
                "warning",
                "The step loaded files that its result key does not cover, so other runs do not "
                f"reuse this result. List them in code_dependencies: {', '.join(untraced)}",
            )
        return {name: ArtifactRef.model_validate(value) for name, value in accepted.items()}

    def _accept_receipt(
        self,
        run_id: str,
        step: str,
        attempt_id: str,
        receipt: Receipt,
        replaced: Mapping[int, str],
        *,
        reusable: bool,
    ) -> dict[str, ArtifactRef]:
        refs = {name: output.ref for name, output in receipt.outputs.items()}
        event = ("succeeded", attempt_id)
        return self._accept(
            run_id, step, attempt_id, refs, event, replaced, reusable=reusable, receipt=receipt
        )

    def _fail_compute(self, run_id: str, step: str, attempt_id: str, end: AttemptEnd) -> None:
        outcome = end.outcome
        self.state.fail_attempt(
            run_id,
            step,
            attempt_id,
            end.message,
            cancelled=end.failure == "cancelled",
            outcome_class=end.failure,
            outcome=None if outcome is None else outcome.model_dump(mode="json", by_alias=True),
        )

    def _complete_step(
        self,
        run_id: str,
        step: PlannedStep,
        inputs: dict[str, ArtifactRef],
        *,
        unchecked: set[int],
        verify_new: bool,
        check_cancelled: Callable[[], None] | None,
        log: Callable[[str], None] | None,
        approved: bool = False,
    ) -> dict[str, ArtifactRef]:
        """Take a saved result, whose files this call has just verified, or run the step.

        A verified result leaves ``unchecked``. With ``verify_new``, Forge also reads the outputs of
        a new attempt again after it accepted them. A replay-safe step runs again after an
        infrastructure failure, up to the limit of the run.
        """
        sources = self._sources(run_id, step, inputs)
        for source in sources.values():
            self._read_input(run_id, source)
        saved, replaced = self._saved_outputs(
            run_id, step, inputs, step.task_key(inputs), unchecked, approved=approved
        )
        if saved is not None:
            return saved
        execute = self._execute if step.compute is None else self._execute_compute
        cause: AttemptCause | None = "approved" if approved else None
        while True:
            try:
                outputs = execute(
                    run_id,
                    step,
                    sources,
                    cause=cause,
                    replaced=replaced,
                    check_cancelled=check_cancelled,
                    log=log,
                )
                break
            except _InfrastructureFailure as error:
                retries = self.state.automatic_attempts(run_id, step.name)
                if not step.operation.replay_safe or retries >= MAX_INFRASTRUCTURE_RETRIES:
                    raise
                self._check_cancelled(run_id, check_cancelled)
                message = f"Retry {retries + 1} of {MAX_INFRASTRUCTURE_RETRIES}. {error}"
                self.state.event(run_id, step.name, "retrying", message)
                if log is not None:
                    log(message)
                cause = "automatic"
        return self.verified_step_outputs(run_id, step, inputs) if verify_new else outputs

    def _start_attempt(
        self,
        run_id: str,
        step: PlannedStep,
        task_key: str,
        attempt: str,
        sources: Mapping[str, _InputSource],
        *,
        cause: AttemptCause | None,
        adapter: str = IN_PROCESS,
        request: Mapping[str, JsonValue] | None = None,
    ) -> None:
        self.state.start_attempt(
            run_id,
            step.name,
            task_key,
            attempt,
            inputs={
                name: SavedInput(
                    source.ref.model_dump(mode="json"), source.location_id, source.result_id
                )
                for name, source in sources.items()
            },
            store_identity=self._store_identity,
            adapter=adapter,
            request=request,
            cause=cause,
        )

    def _execute_compute(
        self,
        run_id: str,
        step: PlannedStep,
        sources: Mapping[str, _InputSource],
        *,
        cause: AttemptCause | None,
        replaced: Mapping[int, str],
        check_cancelled: Callable[[], None] | None = None,
        log: Callable[[str], None] | None = None,
    ) -> dict[str, ArtifactRef]:
        """Run the step in its own processes, under the compute wrapper."""
        assert step.compute is not None
        inputs = {name: source.ref for name, source in sources.items()}
        attempt = uuid.uuid4().hex
        launch = StepLaunch(
            step=step,
            compute=step.compute,
            attempt=new_attempt(run_id, step.name, step.task_key(inputs), attempt),
            inputs=inputs,
            input_stores={
                name: self.open_store(source.identity).root for name, source in sources.items()
            },
        )

        def check() -> None:
            self._check_cancelled(run_id, check_cancelled)

        def on_wait(message: str) -> None:
            self.state.event(run_id, step.name, "waiting", message)
            if log is not None:
                log(message)

        gpus = self._compute.reserve(attempt, step.compute, on_wait=on_wait, check_cancelled=check)
        ended = True
        try:
            check()  # A request can arrive while the step waits for its GPUs.
            self._start_attempt(
                run_id,
                step,
                launch.attempt.result_key,
                attempt,
                sources,
                cause=cause,
                adapter=ADAPTER,
                request={
                    **launch.request.model_dump(mode="json"),
                    "reusable": step.reusable,
                    "replaced": {str(result): problem for result, problem in replaced.items()},
                },
            )
            return self._finish_compute(run_id, launch, gpus, check, replaced)
        except LiveProcessesError as error:
            ended = False
            self.state.mark_unknown(run_id, step.name, attempt, str(error))
            raise
        finally:
            if ended:
                self._compute.release(attempt)

    def _finish_compute(
        self,
        run_id: str,
        launch: StepLaunch,
        gpus: tuple[GPU, ...],
        check_cancelled: Callable[[], None],
        replaced: Mapping[int, str],
    ) -> dict[str, ArtifactRef]:
        """Follow the processes of an attempt to their end, then accept its receipt or fail."""
        step, attempt = launch.step, launch.attempt.execution_key
        stopped: Exception | None = None
        problem: Exception | None = None
        cancel_reason: CancelReason | None = None

        def check() -> None:
            nonlocal stopped, cancel_reason
            try:
                check_cancelled()
            except Exception as error:  # Any other exception than a cancel fails the run.
                by_user = isinstance(error, PipelineCancelled) and not isinstance(
                    error, _PeerFailed
                )
                stopped, cancel_reason = error, "user" if by_user else "run-failed"
                self.state.save_cancel_reason(attempt, cancel_reason)
                raise

        try:
            self._compute.run(
                launch,
                self.store.root,
                gpus,
                save_process=lambda entries: self.state.save_process(attempt, entries),
                check_cancelled=check,
            )
        except LiveProcessesError:
            raise
        except Exception as error:  # noqa: BLE001 - the code below raises it, unless the step finished
            problem = None if error is stopped else error

        end = read_end(
            self.store.root,
            launch.attempt,
            launch.request,
            outputs=step.operation.outputs,
            producer=launch.producer,
            cancel_reason=cancel_reason,
        )
        if end.receipt is not None:
            return self._accept_receipt(
                run_id, step.name, attempt, end.receipt, replaced, reusable=step.reusable
            )
        if end.failure == "unknown":
            self.state.mark_unknown(run_id, step.name, attempt, end.message, ended=True)
            raise ValueError(f"Step {step.name}: {end.message}")
        if stopped is not None:
            end = replace(end, message=str(stopped))
        elif problem is not None and end.failure == "infrastructure-failure":
            end = replace(end, message=str(problem))
        self._fail_compute(run_id, step.name, attempt, end)
        if stopped is not None:
            raise stopped
        if problem is not None and end.failure == "infrastructure-failure":
            if isinstance(problem, (OSError, subprocess.SubprocessError)):
                raise _InfrastructureFailure(end.message) from problem
            raise problem
        if end.outcome is not None and end.outcome.input is not None:
            source = self._sources(run_id, step, launch.inputs)[end.outcome.input]
            self._read_input(run_id, source)  # Marks the result that the input came from.
        failure = _InfrastructureFailure if end.failure == "infrastructure-failure" else ValueError
        raise failure(_failure_message(self.store.root / launch.attempt.directory, end.message))

    def _execute(
        self,
        run_id: str,
        step: PlannedStep,
        sources: Mapping[str, _InputSource],
        *,
        cause: AttemptCause | None,
        replaced: Mapping[int, str],
        check_cancelled: Callable[[], None] | None = None,
        log: Callable[[str], None] | None = None,
    ) -> dict[str, ArtifactRef]:
        inputs = {name: source.ref for name, source in sources.items()}
        task_key = step.task_key(inputs)
        attempt = uuid.uuid4().hex
        self._start_attempt(run_id, step, task_key, attempt, sources, cause=cause)
        workdir = self.workspace / "work" / attempt
        try:
            workdir.mkdir(parents=True, exist_ok=False)
            manifests, paths = {}, {}
            for name, source in sources.items():
                paths[name], manifests[name] = self._read_input(run_id, source)

            def log_message(message: str) -> None:
                self.state.event(run_id, step.name, "log", message, attempt_id=attempt)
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
            for source in sources.values():
                # Consumers must leave immutable inputs unchanged.
                self._read_input(run_id, source)
            refs = publish_task_outputs(
                self.store,
                step.operation,
                drafts,
                workdir=workdir,
                producer=step.operation.producer(task_key),
                inputs=inputs,
                directory=attempt,
            )
            verify_task_outputs(self.store, step.operation, task_key, inputs, refs)
            event = ("succeeded", attempt)
            return self._accept(
                run_id, step.name, attempt, refs, event, replaced, reusable=step.reusable
            )
        except Exception as error:
            self.state.fail_attempt(
                run_id,
                step.name,
                attempt,
                str(error),
                cancelled=isinstance(error, PipelineCancelled),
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
        retry: StepRetry | None = None,
    ) -> dict[str, Any]:
        """Compile and run an in-memory spec with the same guards and callbacks as run.

        Relative operation parameter paths are resolved against ``base_dir``.
        Completion observers have the same ordering and failure semantics as ``run``.
        ``retry`` resumes the run and gives one of its steps one more attempt. That step and the
        steps before it run first, so another step that needs an approval cannot stop it.
        """
        plan = compile_pipeline_spec(spec, base_dir, self.registry, self.store)
        return self._run_plan(
            plan,
            source=spec._source,
            run_id=run_id,
            resume=resume or retry is not None,
            expected_plan_key=expected_plan_key,
            check_cancelled=check_cancelled,
            log=log,
            on_step_completed=on_step_completed,
            retry=retry,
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
        retry: StepRetry | None = None,
    ) -> dict[str, Any]:
        if plan.profile is not None:
            raise ValueError(
                "LocalRunner cannot run a pipeline planned with a Modal compute profile"
            )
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
            # A resume goes on after an old cancel request, and not after one that arrives now.
            requested = resume and self.state.cancelled(run_id)
            if retry is not None:
                # A receipt that the recovery finds completes the step, and the run goes on.
                self._check_retry(run_id, retry, plan)
            failed = self._recover_attempts()
            if self._settle_cancels(active=run_id if resume and not requested else None):
                self._refuse_live(run_id)
                held = self._check_held_results(run_id)
                self.state.finish_run(run_id, cancelled=True, unchecked=held)
                return self.state.status(run_id)
            if retry is None:
                self._refuse_unknown(run_id)
            else:
                self._refuse_live(run_id)
                self._check_confirmed(run_id, retry)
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
            if run_id in failed and not resume:
                raise ValueError(failed[run_id])
            if status["status"] in {"failed", "cancelled", "cancelling"} and not resume:
                raise ValueError("Run needs an explicit pipeline resume")
            self.state.begin_run(run_id)
            outputs: dict[str, dict[str, ArtifactRef]] = {}
            unchecked: set[int] = set()
            try:
                unchecked = self._check_held_results(run_id)
                first = () if retry is None else _with_dependencies(plan, retry.step)
                serial_steps = first if self.concurrency > 1 else plan.steps
                for step in sorted(serial_steps, key=lambda step: step not in first):
                    self._check_requests(run_id, check_cancelled)
                    inputs = {}
                    for name, value in step.spec.inputs.items():
                        if isinstance(value, str):
                            producer, output = step_reference(value)
                            inputs[name] = outputs[producer][output]
                        else:
                            inputs[name] = value
                    outputs[step.name] = self._complete_step(
                        run_id,
                        step,
                        inputs,
                        unchecked=unchecked,
                        verify_new=on_step_completed is not None,
                        check_cancelled=check_cancelled,
                        log=log,
                        approved=retry is not None and step.name == retry.step,
                    )
                    if on_step_completed is not None:
                        on_step_completed(
                            StepCompletion(
                                step=step.name,
                                task_key=step.task_key(inputs),
                                outputs=dict(outputs[step.name]),
                            )
                        )
                if self.concurrency > 1:
                    self._run_parallel(
                        plan,
                        run_id,
                        outputs,
                        unchecked=unchecked,
                        check_cancelled=check_cancelled,
                        log=log,
                        on_step_completed=on_step_completed,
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
                        if task["attempt_id"] is not None
                        and not task["outputs"]
                        and task["name"] in non_replay_safe
                    )
                except (OSError, ValueError, sqlite3.Error):
                    blocked = None
                # Keep the original KeyboardInterrupt for Python callers and leave state intact.
                vars(interrupt)["forge_run"] = LocalRunInterruption(self.workspace, run_id, blocked)
                raise
            except PipelineCancelled:
                self._refuse_live(run_id)
                self.state.finish_run(run_id, cancelled=True, unchecked=unchecked)
            except Exception as error:
                if self.state.cancelled(run_id):
                    # The request stays open until the processes of every step have ended.
                    self._refuse_live(run_id)
                # A cancel request decides the outcome. The error stays in the events.
                final = self.state.finish_run(run_id, error=str(error), unchecked=unchecked)
                if final != "cancelled":
                    raise
            else:
                if self.state.finish_run(run_id) == "failed":
                    raise ValueError("A result that the run used failed a later check")
            return self.state.status(run_id)

    def _run_parallel(
        self,
        plan: CompiledPlan,
        run_id: str,
        outputs: dict[str, dict[str, ArtifactRef]],
        *,
        unchecked: set[int],
        check_cancelled: Callable[[], None] | None,
        log: Callable[[str], None] | None,
        on_step_completed: Callable[[StepCompletion], None] | None,
    ) -> None:
        """Run the steps that have no entry in ``outputs`` yet, and add their outputs to it."""
        stop = Event()
        failure_lock, cancellation_lock, log_lock = Lock(), Lock(), Lock()
        failure: BaseException | None = None
        pending = [step for step in plan.steps if step.name not in outputs]
        active: dict[Future[dict[str, ArtifactRef]], PlannedStep] = {}
        owned_keys: dict[str, str] = {}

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
                    if isinstance(failure, PipelineCancelled):
                        raise PipelineCancelled("The run was cancelled")
                raise _PeerFailed("Another pipeline task stopped the run")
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
                return self._complete_step(
                    run_id,
                    step,
                    inputs,
                    unchecked=unchecked,
                    verify_new=True,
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
                    self._check_requests(run_id, check_external_cancelled)
                    for step in tuple(pending):
                        if len(active) >= self.concurrency or stop.is_set():
                            break
                        if not all(name in outputs for name in step.dependencies):
                            continue
                        inputs = inputs_for(step)
                        task_key = step.task_key(inputs)
                        if task_key in owned_keys.values():
                            continue  # An equal step is running. This one takes its result.
                        self._check_cancelled(run_id, check_external_cancelled)
                        owned_keys[step.name] = task_key
                        active[executor.submit(execute, step, inputs)] = step
                        pending.remove(step)

                    completed, _ = wait(active, return_when=FIRST_COMPLETED)
                    with failure_lock:
                        if failure is not None:
                            raise failure
                    for future in completed:
                        step = active.pop(future)
                        verified = future.result()
                        task_key = owned_keys.pop(step.name)
                        if on_step_completed is not None:
                            on_step_completed(
                                StepCompletion(
                                    step=step.name,
                                    task_key=task_key,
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
