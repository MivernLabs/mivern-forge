from __future__ import annotations

import contextlib
import json
import os
import re
import sqlite3
import subprocess
import sys
import time
import uuid
from collections.abc import Callable, Collection, Mapping, Sequence
from concurrent.futures import FIRST_COMPLETED, Executor, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from threading import Event, Lock
from typing import Any, Literal, NoReturn, ParamSpec, TypeVar

from pydantic import JsonValue

from mivern_forge.compute.checkpoints import MANIFEST as CHECKPOINT_RECORD
from mivern_forge.compute.copies import (
    answered,
    check_manifest,
    copy_ref,
    fetch_copy,
    holds_copy,
    upload_copy,
)
from mivern_forge.compute.inventory import GPU
from mivern_forge.compute.local import LiveProcessesError
from mivern_forge.compute.modal_image import ModalImageBuilds
from mivern_forge.compute.profile import ComputeProfile
from mivern_forge.compute.provider_rules import (
    UnknownLocationKind,
    require_location_rules,
    require_provider_rules,
)
from mivern_forge.compute.records import (
    AttemptIdentity,
    CheckpointLocation,
    CheckpointRef,
    CheckpointSource,
    Receipt,
    write_atomic,
)
from mivern_forge.compute.recovery import Recovery
from mivern_forge.compute.remote import (
    AttemptLimits,
    JobNotStarted,
    ProviderRefused,
    RemoteTarget,
)
from mivern_forge.compute.remote_follow import (
    SLICE_SECONDS,
    JobFollower,
    LostJob,
    follow_jobs,
)
from mivern_forge.compute.remote_job import build_remote_job
from mivern_forge.compute.remote_results import RemoteResults
from mivern_forge.compute.steps import (
    ADAPTER,
    AttemptEnd,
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
from mivern_forge.compute.targets import Targets
from mivern_forge.pipeline.artifacts import ArtifactManifest, ArtifactRef
from mivern_forge.pipeline.carry import (
    CarryRequest,
    carried_keys,
    confirm_carry,
    match_parts,
    refuse_equal_step,
    with_known_counts,
    with_saved_choice,
)
from mivern_forge.pipeline.checkpoint_publication import (
    AttemptCheckpointPublisher,
    CheckpointLimits,
)
from mivern_forge.pipeline.diagnostics import (
    LocalRunInterruption,
    RunDiagnostics,
    StepFailure,
    exception_message,
)
from mivern_forge.pipeline.operations import OperationRegistry, TaskContext
from mivern_forge.pipeline.part_steps import (
    PartGroup,
    failure_message,
    gather_step,
    link_parts,
    list_identity,
    plan_parts,
    problem_lines,
    with_part_inputs,
)
from mivern_forge.pipeline.parts import (
    MAX_FAILED_PARTS,
    PartList,
    belongs_to,
    choose_part,
    equal_part_note,
    is_part,
    owning_step,
    part_name,
    part_position,
    refuse_part_name,
)
from mivern_forge.pipeline.planning import (
    CarriedResult,
    CompiledPlan,
    PipelineSpec,
    PlannedStep,
    compile_pipeline,
    compile_pipeline_spec,
    step_reference,
)
from mivern_forge.pipeline.state import (
    IN_PROCESS,
    MAX_INFRASTRUCTURE_RETRIES,
    AttemptCause,
    CancelReason,
    ControllerBusy,
    FailedAttempt,
    Location,
    MadeResult,
    OpenAttempt,
    PlanChanged,
    SavedInput,
    SavedResult,
    StateStore,
    controller_lock,
)
from mivern_forge.pipeline.storage import FileArtifactStore, failure_reason
from mivern_forge.pipeline.values import load_value
from mivern_forge.pipeline.verification import (
    StepCompletion,
    publish_task_outputs,
    verify_outputs,
    verify_task_outputs,
)
from mivern_forge.pruning_delete import prune_finished_work
from mivern_forge.suggestions import UnknownStep
from mivern_forge.text import counted
from mivern_forge.tracked_files import TRACKED_FILE_PREFIX
from mivern_forge.workspace_paths import RUN_ID

_P = ParamSpec("_P")
_T = TypeVar("_T")
CANCEL_REQUESTED = "Pipeline cancellation requested"
_CHECKPOINT_PATH = re.compile(
    r"attempts/[\w-][\w.-]*/gen-[\w-][\w.-]*/checkpoints/[\w-][\w.-]*", re.ASCII
)


class PipelineCancelled(ValueError):
    pass


class ApprovalNeeded(ValueError):
    """Only the user can say whether a step may run again. ``Pipeline.retry`` approves it."""

    def __init__(self, run_id: str, step: str, message: str) -> None:
        super().__init__(message)
        self.run_id = run_id
        self.step = owning_step(step)
        # The position of the one part that needs the approval, if it is not a whole step.
        self.part = part_position(step) if is_part(step) else None


class ReplayRefused(ApprovalNeeded):
    """A step that is not replay-safe started before and has no result that Forge can use."""


class UnsettledStep(ApprovalNeeded):
    """The last attempt of a step has no usable files, or Forge cannot tell whether it finished."""


class ConfirmationNeeded(UnsettledStep):
    """A retry needs ``confirmed``, and nothing was started."""


class _InfrastructureFailure(ValueError):
    """An attempt ended for a reason outside the step."""


class _PeerFailed(PipelineCancelled):
    """Another step of the run failed, so this one has to stop."""


class CorruptInput(ValueError):
    """An input of a step failed its check. All parts of a step share it, so none of them goes on."""


class _PartFailed(ValueError):
    """A part of a step failed and its failure is saved, so the other parts go on."""


class _StepStopped(ValueError):
    """Too many parts of a step failed. The message has to wait until the running parts ended."""

    def __init__(self, group: PartGroup) -> None:
        super().__init__(f"Too many parts of step {group.step.name} failed")
        self.group = group


class _SameThread(Executor):
    """Run each call when it is submitted, in the thread that submits it.

    With a concurrency of 1, a step then runs in the main thread. Some libraries need that, and
    Ctrl-C reaches the step at once.
    """

    def submit(self, call: Callable[_P, _T], /, *args: _P.args, **kwargs: _P.kwargs) -> Future[_T]:
        future: Future[_T] = Future()
        try:
            future.set_result(call(*args, **kwargs))
        except KeyboardInterrupt:
            raise
        except BaseException as error:  # noqa: BLE001 - the scheduler raises it from the future
            future.set_exception(error)
        return future


def _cancel_reason(error: Exception) -> CancelReason:
    by_user = isinstance(error, PipelineCancelled) and not isinstance(error, _PeerFailed)
    return "user" if by_user else "run-failed"


@dataclass(frozen=True)
class StepRetry:
    """The user's approval of one more attempt of a step in a run that exists.

    ``confirmed`` also covers an earlier attempt that finished without usable files. ``checkpoint``
    is the folder of the checkpoint to resume from, in the file location of the new attempt.
    ``part`` limits the approval to the part at that position in the list of a step with ``each``.
    """

    step: str
    confirmed: bool = False
    checkpoint: str | None = None
    part: int | None = None

    def __post_init__(self) -> None:
        if self.checkpoint is not None and not _CHECKPOINT_PATH.fullmatch(self.checkpoint):
            raise ValueError(
                f"{self.checkpoint} is not the folder of a checkpoint. Write it like "
                "attempts/<attempt>/gen-<start>/checkpoints/<checkpoint>, as the log of the step "
                "shows it"
            )


@dataclass(frozen=True)
class _ChosenCheckpoint:
    """The checkpoint of a retry. ``before`` has the attempts whose checkpoints it replaces."""

    path: str
    before: frozenset[str]


@dataclass(frozen=True)
class _InputSource:
    """An input with its accepted result. Without a result it is in the runner's own store."""

    ref: ArtifactRef
    producer: str | None
    task: Mapping[str, Any]
    # A checked copy in the runner's own store, if the result is at a provider.
    copy: ArtifactRef | None = None

    @property
    def result_id(self) -> int | None:
        return self.task.get("result_id")

    @property
    def location_id(self) -> int | None:
        return self.task.get("location_id")

    @property
    def location(self) -> Location:
        return Location(self.task.get("kind") or "local", self.task.get("identity_json"))


def _no_check() -> None:
    """Take the place of a cancel check where no run is active."""


def _producer(reference: object) -> str | None:
    """Return the step that an input of a plan refers to. An external artifact has none."""
    return step_reference(reference)[0] if isinstance(reference, str) else None


def _failure_message(directory: Path, message: str) -> str:
    return f"{message.rstrip('.')}. The step printed to {directory / 'log.txt'}"


def _nothing_to_retry(run_id: str, step: str) -> ValueError:
    return ValueError(
        f"Step {step} already has a result in run {run_id}, so there is nothing to retry"
    )


def _with_dependencies(plan: CompiledPlan, name: str) -> tuple[PlannedStep, ...]:
    """Return a step and the steps that it needs, in plan order."""
    needed = {name}
    for step in reversed(plan.steps):
        if step.name in needed:
            needed.update(step.dependencies)
    return tuple(step for step in plan.steps if step.name in needed)


def validate_concurrency(concurrency: int) -> int:
    if type(concurrency) is not int or not 1 <= concurrency <= 64:
        raise ValueError("Local concurrency must be an integer between 1 and 64")
    return concurrency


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
        diagnostics: RunDiagnostics | None = None,
        prune_work: Callable[[str], None] | None = None,
    ) -> None:
        """Save what ``describe`` returns with each new run. It runs under the workspace lock.

        With ``prune_work``, delete the working copy of each step that a run finished. The callable
        gets a message about the first one that Forge cannot delete.
        """
        concurrency = validate_concurrency(concurrency)
        self.workspace = Path(workspace).resolve()
        self.registry = registry
        self.store = store or FileArtifactStore(self.workspace / "artifacts", registry.contracts)
        self.store.validate_control_workspace(self.workspace)
        self.state = StateStore(
            self.workspace, on_event=diagnostics.on_event if diagnostics is not None else None
        )
        self._compute = LocalCompute(self.workspace)
        self._targets = Targets()
        # Where the steps with a compute request run, if the plan has a profile.
        self._target: RemoteTarget | None = None
        self._image_builds = ModalImageBuilds()
        self._infrastructure_retries = MAX_INFRASTRUCTURE_RETRIES
        # The step that owns each result key of a carried result, in the run of the plan.
        self._carried_keys: dict[str, str] = {}
        self._remote = RemoteResults(self._targets, self.state.receipt)
        self._copies = Lock()
        # The jobs of cancelled runs that no process drives, by their execution key.
        self._cancelling: dict[str, JobFollower] = {}
        # Why Forge could not cancel a job at its last try, by run and attempt ID.
        self._cancel_problems: dict[str, dict[str, str]] = {}
        self._checkpoint_limits = checkpoint_limits
        self._concurrency = concurrency
        self._describe = describe
        self._diagnostics = diagnostics
        self._prune_work = prune_work
        self._prune_failed = False
        self._prune_lock = Lock()
        self._in_process: set[str] = set()
        # What a step raised that is no Exception, such as SystemExit.
        self._step_exits: list[BaseException] = []
        self._in_process_lock = Lock()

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
            raise PipelineCancelled(CANCEL_REQUESTED)
        if check_cancelled is not None:
            check_cancelled()

    def _check_requests(self, run_id: str, check_cancelled: Callable[[], None] | None) -> None:
        """Act on the cancel requests of every run, before the active run goes on."""
        if self._settle_cancels(active=run_id):
            self.state.mark_cancelling(run_id)
            raise PipelineCancelled(CANCEL_REQUESTED)
        if check_cancelled is not None:
            check_cancelled()

    def cancel(self, run_id: str, *, log: Callable[[str], None] | None = None) -> str:
        """Request a cancel, wait until the run has its final status and return that status.

        If no other process holds the workspace, this call acts on the request itself. Do not
        call it from step code, because the run cannot end while the step waits for it. ``log``
        gets what the provider of a remote step does not answer.
        """
        if not self.state.path.is_file():
            raise ValueError("No local pipeline state exists in this workspace")
        self._cancel_problems.pop(run_id, None)
        # A free workspace may need the conversion, or a rollback after a killed process.
        self._try_settle_cancels(log)
        self.state.cancel(run_id)
        while run_id in self.state.pending_cancels():
            if self._try_settle_cancels(log):
                self._refuse_live(run_id, "local")
                problems = self._cancel_problems.get(run_id, {})
                if problems:
                    live = [
                        a.attempt_id
                        for a in self.state.open_attempts("remote")
                        if a.run_id == run_id and not a.ended
                    ]
                    if live and all(key in problems for key in live):
                        raise ValueError("\n".join(problems[key] for key in live))
            if run_id in self.state.pending_cancels():
                time.sleep(0.2)
        return str(self.state.status(run_id)["status"])

    def _try_settle_cancels(self, log: Callable[[str], None] | None) -> bool:
        try:
            with controller_lock(self.workspace):
                self.state.initialize()
                self._recover_attempts()
                self._settle_cancels(log=log)
        except ControllerBusy:
            return False
        return True

    def _recover_attempts(self) -> dict[str, FailedAttempt]:
        """End the step processes that a stopped Forge process left, in every run.

        The caller holds the workspace lock and has not started a step. A step that finished keeps
        its result. A run whose step failed for its own reason fails too, and the caller gets the
        error of that run. An attempt whose processes Forge cannot identify stays ``unknown`` and
        keeps its GPUs. A job at a provider goes on, and only its own run follows it.
        """
        unknown = set()
        for attempt in self.state.open_attempts("local"):
            store = self.open_store(attempt.location.identity).root
            recovery = Recovery("ended") if attempt.ended else recover_attempt(store, attempt)
            if recovery.state == "unknown":
                problem = recovery.reason or "Processes of the step may still run"
                if recovery.pids:
                    problem += f". Process IDs: {', '.join(map(str, recovery.pids))}"
                self.state.mark_unknown(attempt.run_id, attempt.step, attempt.attempt_id, problem)
                unknown.add(attempt.attempt_id)
                continue
            self._save_end(attempt, recovered_end(store, attempt))
        self._compute.release_all_except(unknown)

        failed: dict[str, FailedAttempt] = {}
        for failure in self.state.failed_attempts():
            if failure.run_id in failed:
                continue
            error = failure.error
            if failure.location is not None and not failure.location.remote:
                store = self.open_store(failure.location.identity).root
                with contextlib.suppress(OSError, IndexError):  # The log can be away.
                    error = _failure_message(generations(store, failure.attempt_id)[-1], error)
            # A job of another step can still run, and the run then has no final status yet.
            if self.state.finish_run(failure.run_id, error=error) in ("failed", "running"):
                failed[failure.run_id] = replace(failure, error=error)
        return failed

    def _clean_up_jobs(self, plan: CompiledPlan, log: Callable[[str], None] | None) -> None:
        """End jobs that an earlier process left at a provider that does not end them itself."""
        if self._target is None or self._target.clean_up is None:
            return
        if all(step.compute is None for step in plan.steps):
            return
        for message in self._target.clean_up(self.state.attempt_ended):
            if log is not None:
                log(message)

    def _save_end(self, attempt: OpenAttempt, end: AttemptEnd) -> dict[str, ArtifactRef] | None:
        """Save how an attempt ended, and return its outputs if it has a receipt."""
        run_id, step, key = attempt.run_id, attempt.step, attempt.attempt_id
        if end.receipt is not None:
            return self._accept_receipt(
                run_id, step, key, end.receipt, attempt.replaced, reusable=attempt.reusable
            )
        if end.failure == "unknown":
            self.state.mark_unknown(run_id, step, key, end.message, ended=True)
        else:
            self._fail_compute(run_id, step, key, end)
        return None

    def _refuse_live(self, run_id: str, kind: Literal["local"] | None = None) -> None:
        """Refuse to go on while a process or a job of an earlier attempt can still be alive."""
        live = [a for a in self.state.open_attempts(kind) if a.run_id == run_id and not a.ended]
        for attempt in live:
            if attempt.location.remote:
                require_location_rules(attempt.location.kind)
        if not live:
            return
        attempt = live[0]
        detail = f" {attempt.error}" if attempt.error else ""
        if attempt.location.remote:
            raise UnsettledStep(
                run_id,
                attempt.step,
                f"Forge cannot tell whether the job of step {attempt.step} still runs, so "
                f"run {run_id} cannot end.{detail}",
            )
        if detail:
            detail = f"{detail.rstrip('.')}."
        raise ValueError(
            f"Forge cannot tell whether an earlier process of step {attempt.step} still "
            f"runs, so run {run_id} cannot go on.{detail} "
            "Stop the process, then try again"
        )

    def _refuse_unknown(self, run_id: str) -> None:
        """Refuse to start steps while Forge cannot tell how an earlier local attempt ended."""
        self._refuse_live(run_id, "local")
        for attempt in self.state.open_attempts("local"):
            if attempt.run_id == run_id:
                raise self._unsettled(run_id, attempt.step, attempt.error)

    def _unsettled(self, run_id: str, step: str, problem: str | None) -> UnsettledStep:
        return UnsettledStep(
            run_id,
            step,
            f"Step {step} ended, but Forge cannot use its files, so run {run_id} cannot go on. "
            f"{problem}. Restore the files, approve another attempt, or use a new run ID",
        )

    def _check_retry(self, run_id: str, retry: StepRetry, plan: CompiledPlan) -> str:
        """Refuse a retry with a changed plan, or of a step that has a result.

        Return the name of the step or of the one part that the user approved.
        """
        refuse_part_name(retry.step)
        status = self.state.status(run_id)
        tasks = {task["name"] for task in status["tasks"]}
        if retry.step not in tasks:
            raise UnknownStep(f"Run {run_id} has no step {retry.step}", retry.step, tasks)
        self.state.check_plan(run_id, plan.key)
        step = next(step for step in plan.steps if step.name == retry.step)
        if step.carried is not None:
            raise ValueError(
                f"Run {run_id} carries the result of step {retry.step} from run "
                f"{step.carried.run_id}, so the step cannot run in it. Start a new run without "
                "the carry"
            )
        approved = retry.step
        if retry.part is not None:
            parts = status.get("parts", {}).get(retry.step)
            approved = choose_part(
                retry.step,
                retry.part,
                None if parts is None else [part["name"] for part in parts],
                run_id=run_id,
                has_each=step.spec.each is not None,
            )
            note = equal_part_note(retry.part, approved)
            if note is not None and self._diagnostics is not None:
                self._diagnostics.note(f"{note}.")
        elif retry.checkpoint is not None and step.spec.each is not None:
            raise ValueError(
                f"Step {retry.step} has each, so one checkpoint cannot serve its parts. Choose one "
                "part for it. Without a chosen checkpoint, each part goes on from its own newest one"
            )
        if retry.checkpoint is not None and step.compute is None:
            raise ValueError(
                f"Step {retry.step} has no compute request, so it cannot resume from a checkpoint"
            )
        unchecked = self._check_held_results(run_id, remote=True)
        if self._has_results(run_id, approved, unchecked):
            for name in self._step_and_parts(run_id, approved):
                self._check_remote_content(run_id, name)
        if self._has_results(run_id, approved, unchecked):
            raise _nothing_to_retry(run_id, approved)
        if retry.checkpoint is not None:
            self._check_chosen(retry.checkpoint)
        return approved

    def _step_and_parts(self, run_id: str, step: str) -> dict[str, int | None]:
        """Return the result ID of a step and of each part that it has."""
        rows = {step: self.state.task(run_id, step)["result_id"]}
        for part in self.state.status(run_id).get("parts", {}).get(step, ()):
            rows[part["name"]] = part["result_id"]
        return rows

    def _has_results(self, run_id: str, step: str, unchecked: Collection[int]) -> bool:
        results = self._step_and_parts(run_id, step).values()
        return all(result is not None and result not in unchecked for result in results)

    def _check_chosen(self, checkpoint: str) -> None:
        """Refuse a checkpoint that is not there before a job starts. The wrapper checks its files."""
        path, target = f"{checkpoint}/{CHECKPOINT_RECORD}", self._target
        if target is None:
            found, place = (self.store.root / path).is_file(), str(self.store.root)
        else:
            found = answered(lambda: target.files.read(path), _no_check) is not None
            place = str(target.location)
        if not found:
            raise ValueError(f"There is no complete checkpoint in {checkpoint} of {place}")

    def _check_remote_content(self, run_id: str, step: str) -> None:
        """Download the result of a step at a provider, and mark it if its digests are wrong."""
        source_task = self.state.task(run_id, step)
        if source_task["result_id"] is None or source_task["kind"] == "local":
            return
        for value in json.loads(source_task["outputs_json"]).values():
            source = _InputSource(ArtifactRef.model_validate(value), step, source_task)
            try:
                self._fetch_copy(source, _no_check, again=True)
            except ValueError as error:
                self._reject_source(run_id, source, error)

    def _check_readable(self, step: str, attempt_id: str, location: Location) -> None:
        """Refuse an approval while the files of the last attempt can hold an unread result."""
        if location.remote:
            if not self._remote.same_storage(location, _no_check):
                raise self._store_away(step, location)
            return  # The caller reads the receipts, and a missing answer stops it.
        if location.identity is not None and self._store_is_away(location):
            raise self._store_away(step, location)
        path = unreadable_path(self.open_store(location.identity).root, attempt_id)
        if path is not None:
            raise ValueError(
                f"Step {step} ended, and Forge cannot read {path}. Make it readable, then try again"
            )

    def _check_confirmed(
        self,
        run_id: str,
        approved: str,
        log: Callable[[str], None] | None,
        *,
        confirmed: bool,
    ) -> None:
        """Ask for a confirmation if Forge cannot use the files of the last attempt.

        One confirmation is for every part of a step, so the question names each of them.
        """
        questions = []
        for attempt in self.state.open_attempts():
            if attempt.run_id != run_id or not belongs_to(attempt.step, approved):
                continue
            self._check_readable(attempt.step, attempt.attempt_id, attempt.location)
            if attempt.location.remote:
                problem = self._inspect_job(attempt, log)
                if problem is not None:
                    questions.append(
                        f"{problem}. A new attempt repeats the work of the step and can cost money "
                        f"twice, and Forge then ignores the earlier attempt {attempt.attempt_id}"
                    )
            else:
                questions.append(
                    f"Step {attempt.step} ended, but Forge cannot use its files. "
                    f"{attempt.error}. A new attempt repeats its work, and Forge then ignores the "
                    f"earlier attempt {attempt.attempt_id}"
                )
        if questions and not confirmed:
            raise ConfirmationNeeded(run_id, approved, ".\n".join(questions))

    def _inspect_job(self, attempt: OpenAttempt, log: Callable[[str], None] | None) -> str | None:
        """Settle the last attempt of a step before an approval, and say what stays open.

        Raise ValueError if its job still runs, or if Forge cannot see that.
        """
        follower = self._follower(attempt, log)
        end: AttemptEnd | LostJob | None = None
        while end is None:
            try:
                end = follower.advance()
            except LostJob as lost:
                end = lost
            accepted = isinstance(end, AttemptEnd) and end.receipt is not None
            if follower.silence is not None and not accepted:
                unseen = "whether the earlier job still runs"
                if isinstance(end, AttemptEnd):
                    self._finish_job(attempt, end)
                    unseen = "what the earlier job left"
                raise ValueError(
                    f"Step {attempt.step}: Forge cannot see {unseen}. {follower.silence}. "
                    "Try again later"
                )
            if follower.running:
                raise ValueError(
                    f"The job of step {attempt.step} still runs ({follower.names}). Follow it with "
                    "forge run --resume, or cancel the run first"
                )
            if end is None:
                time.sleep(SLICE_SECONDS)
        result = self._finish_job(attempt, end)
        return str(result) if isinstance(result, UnsettledStep) else None

    def _settle_cancels(
        self, *, active: str | None = None, log: Callable[[str], None] | None = None
    ) -> bool:
        """Act on the cancel requests of the runs that no process drives.

        The caller holds the workspace lock and has recovered the attempts of these runs, so their
        local steps have ended. A run waits while a process or a job of an attempt can still be
        alive, and this call then only looks at the job. Return whether the active run has a request
        too.
        """
        pending = self.state.pending_cancels()
        if not pending:
            return False
        self._advance_cancels({run_id for run_id in pending if run_id != active}, log)
        live = {a.run_id for a in self.state.open_attempts() if not a.ended}
        for run_id in pending:
            if run_id != active and run_id not in live:
                unchecked = self._check_held_results(run_id)
                self.state.finish_run(run_id, cancelled=True, unchecked=unchecked)
        return active in pending

    def _advance_cancels(self, run_ids: set[str], log: Callable[[str], None] | None) -> None:
        """Cancel the jobs of these runs at the provider, or look whether they have ended."""
        for attempt in self.state.open_attempts("remote"):
            if attempt.run_id not in run_ids or attempt.ended:
                continue
            key = attempt.attempt_id
            end: AttemptEnd | LostJob | None
            try:
                if key not in self._cancelling:
                    self._cancelling[key] = self._follower(attempt, log)
                self._cancelling[key].cancel("user")
                end = self._cancelling[key].advance()
            except LostJob as lost:
                end = lost
            except UnknownLocationKind as error:
                self._cancel_problems.setdefault(attempt.run_id, {})[key] = (
                    f"Forge did not stop the job of step {attempt.step}, which can still cost "
                    f"money. {error}"
                )
                continue
            except Exception as error:  # noqa: BLE001 - it must not stop a run that is not cancelled
                problem = f"Forge could not cancel the job of step {attempt.step}. {error}"
                if key in self._cancelling:
                    problem += f" ({self._cancelling[key].names})"
                self._cancel_problems.setdefault(attempt.run_id, {})[key] = problem
                continue
            if end is None:
                continue
            result = self._finish_job(attempt, end)
            if isinstance(end, AttemptEnd):
                del self._cancelling[key]
                continue
            self._cancel_problems.setdefault(attempt.run_id, {})[key] = str(result)
            if attempt.error != str(end) and log is not None:
                log(str(result))

    def _cancel_jobs(
        self, run_id: str, log: Callable[[str], None] | None, cause: PipelineCancelled
    ) -> None:
        """Cancel the jobs of a run because of ``cause``, and wait until they have ended."""

        def stop() -> None:
            raise cause

        results: dict[str, dict[str, ArtifactRef] | Exception] = {}
        self._follow_run(run_id, results, skip=None, check=stop, log=log)
        for step, result in results.items():
            if isinstance(result, UnsettledStep):
                self.state.event(run_id, step, "warning", str(result))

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

    def _store_is_away(self, location: Location) -> bool:
        """Say whether files that are missing from a store can still exist.

        Without an identity they can be in another store. The folder of a store can be on a disk
        that is not mounted. The workspace's own folder is not removable, but a link in its place
        can lead to such a disk. At a provider, only a location with a known wait shows that a file
        is gone.
        """
        if location.remote:
            return self._remote.is_away(location, _no_check)
        if location.identity is None:
            return True
        path = json.loads(location.identity)["path"]
        folder = self.workspace / path
        return not folder.is_dir() and (path != "artifacts" or os.path.lexists(folder))

    def _store_away(self, step: str, location: Location) -> ValueError:
        if location.remote:
            return ValueError(
                f"Step {step}: The storage {location} was deleted or created again, or its "
                "wait for late files is not known. It can hold a result of the step. Use a new "
                "run ID"
            )
        folder = self.workspace / str(location.fields["path"])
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
        location: Location,
    ) -> bool:
        """Mark a result whose files failed their check. Return False if that proved nothing.

        A file that cannot be read, or whose store is away, can be intact. A cancel that arrived
        during the check goes on.
        """
        if isinstance(error, PipelineCancelled):
            raise error
        reason = failure_reason(error)
        if reason == "unreadable" or (reason == "missing" and self._store_is_away(location)):
            return False
        self.state.mark_invalid(result_id, reason, run_id=run_id, step=step, detail=str(error))
        return True

    def _check_held_results(self, run_id: str, *, remote: bool = False) -> set[int]:
        """Check the digests of the results that a run holds, and mark those that fail.

        Return the results that this check could not settle. They do not complete a step. With
        ``remote``, also check that the files of results at a provider exist.
        """
        unchecked = set()
        for result in self.state.held_results(run_id):
            if result.location.remote and not remote:
                continue  # The step or its consumer checks them before it uses them.
            try:
                if result.location.remote:
                    self._remote.check_outputs(result, _no_check)
                    continue
                store = self.open_store(result.location.identity)
                for value in result.outputs.values():
                    store.verify(ArtifactRef.model_validate(value))
            except ValueError as error:
                if not self._reject(
                    run_id,
                    result.step,
                    error,
                    result_id=result.result_id,
                    location=result.location,
                ):
                    unchecked.add(result.result_id)
        return unchecked

    def _sources(
        self, run_id: str, step: PlannedStep, inputs: Mapping[str, ArtifactRef]
    ) -> dict[str, _InputSource]:
        """Find the store of each input, and the accepted result if a step made it."""
        producers = {name: _producer(step.spec.inputs[name]) for name in inputs}
        made_by = {producer for producer in producers.values() if producer is not None}
        tasks = self.state.tasks(run_id, made_by) if made_by else {}
        sources = {}
        for name, ref in inputs.items():
            producer = producers[name]
            sources[name] = _InputSource(ref, producer, tasks[producer] if producer else {})
        return sources

    def _read_input(self, run_id: str, source: _InputSource) -> tuple[Path, ArtifactManifest]:
        """Check an input. A failure marks the result it came from, so no run gets it again."""
        if source.copy is not None:
            return self.store.read(source.copy)  # A bad copy says nothing about the result.
        store = self.open_store(source.location.identity)
        try:
            return store.read(source.ref)
        except ValueError as error:
            self._raise_bad_input(run_id, source, error)

    def _verify_result(
        self,
        step: PlannedStep,
        task_key: str,
        inputs: Mapping[str, ArtifactRef],
        result: SavedResult,
        check: Callable[[], None],
    ) -> dict[str, ArtifactRef]:
        """Check the files of a saved result before a step takes it.

        For files at a provider this shows only that they exist. Whoever reads them checks the
        digests.
        """
        if result.location.remote:
            return self._remote.check_outputs(result, check)
        store = self.open_store(result.location.identity)
        return verify_task_outputs(store, step.operation, task_key, inputs, result.outputs)

    def _fetch_copy(
        self, source: _InputSource, check: Callable[[], None], *, again: bool = False
    ) -> ArtifactRef:
        """Return a checked copy of a remote artifact in the runner's own store.

        ``again`` reads the remote files even if the store has a good copy.
        """
        assert source.result_id is not None  # An external input is in the runner's own store.
        manifest = self._remote.manifest(source.result_id, source.ref)
        with self._copies:  # Two steps can need the same copy.
            copy = copy_ref(source.ref)
            if again or not holds_copy(self.store.root, source.ref):
                files = self._remote.check_files(
                    source.location, source.result_id, source.ref, check
                )
                if again:
                    check_manifest(files, source.ref, manifest, check)
                fetch_copy(files, self.store.root, source.ref, manifest, check)
        self.store.contracts.validate(self.store.root / copy.path / "payload", manifest)
        return copy

    def _fetch_input(
        self, run_id: str, source: _InputSource, check: Callable[[], None]
    ) -> _InputSource:
        """Give a local step a copy of an input that is at a provider."""
        if not source.location.remote:
            return source
        check()  # A step can have many inputs to copy.
        try:
            return replace(source, copy=self._fetch_copy(source, check))
        except ValueError as error:
            self._raise_bad_input(run_id, source, error)

    def _raise_bad_input(self, run_id: str, source: _InputSource, error: ValueError) -> NoReturn:
        """Mark the result that a bad input came from, and name its step in the error."""
        self._reject_source(run_id, source, error)
        if source.producer is None:
            raise error
        made_by = self.state.step_label(run_id, source.producer)
        message = f"The result of step {made_by} failed its check. {error}"
        raise CorruptInput(message) from error

    def _reject_source(self, run_id: str, source: _InputSource, error: ValueError) -> None:
        if source.result_id is not None:
            self._reject(
                run_id,
                source.producer,
                error,
                result_id=source.result_id,
                location=source.location,
            )

    def fetch_output(
        self, run_id: str, step: str, ref: ArtifactRef, result_id: int, location: Location
    ) -> ArtifactRef:
        """Download an output of a remote step, and return its checked copy in this store.

        ``result_id`` names the result that has the output. The step can have a newer one.
        """
        task = {
            "result_id": result_id,
            "kind": location.kind,
            "identity_json": location.identity,
        }
        source = _InputSource(ref, step, task)
        try:
            return self._fetch_copy(source, _no_check)
        except ValueError as error:
            # Another run finds the same problem when it uses the result.
            with contextlib.suppress(ControllerBusy), controller_lock(self.workspace):
                self._reject_source(run_id, source, error)
            raise

    def _upload_input(
        self,
        run_id: str,
        source: _InputSource,
        target: RemoteTarget,
        check: Callable[[], None],
        *,
        again: bool = False,
    ) -> ArtifactRef:
        """Make sure that a remote step finds an input, and return its place at the provider."""
        check()
        if source.location == target.location:
            assert source.result_id is not None
            try:
                self._remote.check_files(source.location, source.result_id, source.ref, check)
            except ValueError as error:
                self._raise_bad_input(run_id, source, error)
            return source.ref
        payload, manifest = self._read_input(run_id, self._fetch_input(run_id, source, check))
        with self._copies:
            return upload_copy(target.files, payload, source.ref, manifest, check, again=again)

    def _input_producer(self, attempt: OpenAttempt, name: str) -> str | None:
        """Return the step or the part that made an input. An external artifact has none."""
        if name in attempt.references:
            return _producer(attempt.references[name])
        # The plan has one reference to a step with each, and its reader has an input per part.
        port, _, index = name.rpartition(".")
        step = _producer(attempt.references[port])
        assert step is not None
        return self.state.part_at(attempt.run_id, step, int(index))

    def _settle_corrupt_input(self, attempt: OpenAttempt, name: str) -> str | None:
        """Act on an input whose content was wrong on the worker, and return the step that made it.

        A result that the worker read in place is corrupt. A copy says nothing about its result, so
        Forge checks the result and writes the copy again.
        """
        saved = attempt.inputs[name]
        producer = self._input_producer(attempt, name)
        assert saved.location_id is not None
        location = self.state.location(saved.location_id)
        ref = ArtifactRef.model_validate(saved.artifact)
        if location == attempt.location:
            assert saved.result_id is not None
            self.state.mark_invalid(
                saved.result_id,
                "corrupt",
                run_id=attempt.run_id,
                step=producer,
                detail=f"The worker of step {attempt.step} found wrong content in {ref.path}",
            )
            return producer
        task = {
            "result_id": saved.result_id,
            "location_id": saved.location_id,
            "kind": location.kind,
            "identity_json": location.identity,
        }
        source = _InputSource(ref, producer, task)
        target = self._targets.saved(attempt.location)
        try:
            self._upload_input(attempt.run_id, source, target, _no_check, again=True)
        except (OSError, ValueError, RuntimeError) as error:
            # The step has failed already. A bad copy fails the next attempt in the same way.
            message = f"Forge could not write the copy of input {name} again. {error}"
            self.state.event(attempt.run_id, attempt.step, "warning", message)
        return producer

    def _follower(
        self,
        attempt: OpenAttempt,
        log: Callable[[str], None] | None,
        target: RemoteTarget | None = None,
    ) -> JobFollower:
        """Follow an attempt at ``target``. A saved attempt has only what finds its job again."""
        key = attempt.attempt_id

        def notify(message: str) -> None:
            self.state.event(attempt.run_id, attempt.step, "waiting", message, attempt_id=key)
            if log is not None:
                log(f"Step {attempt.step}: {message}")

        target = target or self._targets.saved(attempt.location)
        announced: set[str] = set()

        def observe(status: str) -> None:
            announce = status in {"queued", "running"} and status not in announced
            self.state.save_observed(key, status, announce=announce)
            if announce:
                announced.add(status)

        return JobFollower(
            target,
            attempt,
            save_id=lambda kind, value: self.state.save_provider_id(
                key, kind, value, sent=kind == target.provider.job_kind
            ),
            save_cancel_reason=lambda reason: self.state.save_cancel_reason(key, reason),
            observe=observe,
            notify=notify,
        )

    def _finish_job(
        self, attempt: OpenAttempt, end: AttemptEnd | LostJob
    ) -> dict[str, ArtifactRef] | Exception:
        """Save how a remote attempt ended, and return its outputs or why it has none."""
        run_id, step = attempt.run_id, attempt.step
        if isinstance(end, LostJob) and attempt.ended:
            end = AttemptEnd(None, "unknown", str(end))
        if isinstance(end, LostJob):
            self.state.mark_unknown(run_id, step, attempt.attempt_id, str(end), status=end.status)
            return UnsettledStep(
                run_id,
                step,
                f"Step {step}: {end}. The job can still run and cost money. Look for it at the "
                "provider, or start or cancel the run again later to look once more",
            )
        outputs = self._save_end(attempt, end)
        if outputs is not None:
            return outputs
        if end.failure == "unknown":
            return self._unsettled(run_id, step, end.message)
        if end.failure == "cancelled":
            return PipelineCancelled(end.message)
        message = end.message
        failure: type[ValueError] = ValueError
        if end.failure == "infrastructure-failure":
            failure = _InfrastructureFailure
        if end.outcome is not None:
            if (name := end.outcome.input) is not None:
                failure = CorruptInput
                producer = self._settle_corrupt_input(attempt, name)
                if producer is not None:
                    made_by = self.state.step_label(run_id, producer)
                    message = f"Input {name} comes from step {made_by}. {message}"
            directory = AttemptIdentity.model_validate(end.outcome.model_dump()).directory
            message = (
                f"{message.rstrip('.')}. The step printed to {directory}/log.txt in "
                f"{attempt.location}"
            )
        return failure(message)

    def _follow_run(
        self,
        run_id: str,
        results: dict[str, dict[str, ArtifactRef] | Exception],
        *,
        skip: str | None,
        check: Callable[[], None],
        log: Callable[[str], None] | None,
        replay_safe: Collection[str] = (),
        max_failed_parts: Mapping[str, int] | None = None,
    ) -> Exception | None:
        """Follow the open jobs of a run together, and return what stopped them.

        Add what came out of each step to ``results``, also before an interrupt.

        A step that failed for its own reason stops the others. A job that Forge cannot settle does
        not, and neither does a failure after which a ``replay_safe`` step can start again. A failed
        part stops the others only once the step's failed-part limit is reached, or if an input of
        the step is corrupt. A part that can start again does not count toward the limit.
        """
        attempts = [
            attempt
            for attempt in self.state.open_attempts("remote")
            if attempt.run_id == run_id and (skip is None or not belongs_to(attempt.step, skip))
        ]

        again: set[str] = set()

        def finish(attempt: OpenAttempt, end: AttemptEnd | LostJob) -> Exception | None:
            result = self._finish_job(attempt, end)
            results[attempt.step] = result
            step = owning_step(attempt.step)
            if isinstance(result, _InfrastructureFailure) and step in replay_safe:
                again.add(attempt.step)
                return None
            if isinstance(result, (dict, UnsettledStep, PipelineCancelled)):
                return None
            if is_part(attempt.step) and not isinstance(result, CorruptInput):
                count = len(self.state.failed_parts(run_id, step).keys() - again)
                limit = (max_failed_parts or {}).get(step, MAX_FAILED_PARTS)
                return _PartFailed(step) if count >= limit else None
            return result

        for attempt in attempts:
            self.state.event(run_id, attempt.step, "following", attempt_id=attempt.attempt_id)
            if log is not None and self.state.on_event is None:
                log(f"Step {attempt.step}: Forge looks for the job of an earlier process")
        return follow_jobs(
            [self._follower(attempt, log) for attempt in attempts],
            check=check,
            reason=_cancel_reason,
            finish=finish,
        )

    def _reattach(
        self,
        run_id: str,
        plan: CompiledPlan,
        *,
        skip: str | None,
        check: Callable[[], None],
        log: Callable[[str], None] | None,
    ) -> tuple[dict[str, _InfrastructureFailure], dict[str, UnsettledStep]]:
        """Settle the jobs that an earlier Forge process left, before the run starts a step.

        Return the failures after which a step can start again by itself, and the steps that stay
        unsettled, at a provider or on this machine. ``skip`` names a step or part that the user
        approved. An unsettled step stops the run without one. With one, it stops the run after the
        approved step and before any step that this one does not need.
        """
        replay_safe = {step.name for step in plan.steps if step.operation.replay_safe}
        max_failed_parts = {
            step.name: step.max_failed_parts
            for step in plan.steps
            if step.max_failed_parts is not None
        }
        results: dict[str, dict[str, ArtifactRef] | Exception] = {}
        try:
            stopped = self._follow_run(
                run_id,
                results,
                skip=skip,
                check=check,
                log=log,
                replay_safe=replay_safe,
                max_failed_parts=max_failed_parts,
            )
        except KeyboardInterrupt:
            self._report_failures(run_id, results, replay_safe)
            raise
        if stopped is not None and not isinstance(stopped, _PartFailed):
            self._report_failures(run_id, results, replay_safe)
            raise stopped
        # After too many failed parts, the run fails when it opens the list of their step.
        failures = {s: r for s, r in results.items() if isinstance(r, _InfrastructureFailure)}
        unsettled = {s: r for s, r in results.items() if isinstance(r, UnsettledStep)}
        if unsettled and skip is None:
            raise next(iter(unsettled.values()))
        # A run without an approval has refused these before it began.
        for attempt in self.state.open_attempts("local"):
            if skip is not None and attempt.run_id == run_id:
                if not belongs_to(attempt.step, skip):
                    unsettled[attempt.step] = self._unsettled(run_id, attempt.step, attempt.error)
        return failures, unsettled

    def _report_failures(
        self,
        run_id: str,
        results: Mapping[str, dict[str, ArtifactRef] | Exception],
        replay_safe: Collection[str],
    ) -> None:
        for step, result in results.items():
            if not isinstance(result, ValueError):
                continue
            if isinstance(result, (ApprovalNeeded, PipelineCancelled)):
                continue
            if isinstance(result, _InfrastructureFailure) and step in replay_safe:
                continue
            if isinstance(result, CorruptInput) and is_part(step):
                self._fail_step_with_parts(run_id, owning_step(step), result)
                # Another part met the same input, or a bad one of its own that Forge marked too.
                return
            self._report_failure(result, StepFailure(step, run_id, worker=True))

    def _report_failure(self, error: BaseException, failure: StepFailure) -> None:
        """Tell the caller which step failed. A step reports its failed parts together."""
        if self._diagnostics is not None and not is_part(failure.step):
            self._diagnostics.fail(error, failure)

    def _fail_step_with_parts(self, run_id: str, step: str, error: Exception) -> None:
        """Save and report the failure of a step that has parts and no attempt of its own."""
        self.state.fail_step(run_id, step, str(error))
        self._report_failure(error, StepFailure(step, run_id, worker=True))

    def verified_step_outputs(
        self,
        run_id: str,
        step: PlannedStep,
        inputs: dict[str, ArtifactRef],
    ) -> dict[str, ArtifactRef]:
        """Verify current inputs and read outputs of a succeeded task matching the semantics.

        Files at a provider are not read again. Forge checked them when it accepted the result. This
        does not recover partial attempts, execute operations or change local state.
        """
        task_key = step.task_key(inputs)
        task = self.state.task(run_id, step.name)
        if task["status"] != "succeeded" or task["outputs_json"] is None:
            raise ValueError("Pipeline task has not succeeded")
        if task["task_key"] != task_key:
            raise ValueError("Pipeline task does not match the expected semantic task key")
        for source in self._sources(run_id, step, inputs).values():
            if not source.location.remote:
                self.open_store(source.location.identity).read(source.ref)
        if task["kind"] != "local":
            return {
                name: ArtifactRef.model_validate(value)
                for name, value in json.loads(task["outputs_json"]).items()
            }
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
        check: Callable[[], None],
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
            try:
                refs = self._verify_result(step, task_key, inputs, result, check)
            except ValueError as error:
                if self._reject(
                    run_id,
                    step.name,
                    error,
                    result_id=result.result_id,
                    location=result.location,
                ):
                    continue
                self.state.event(run_id, step.name, "skipped", str(error))
                if failure_reason(error) == "unreadable":
                    raise ValueError(f"Step {step.name}: {error}") from error
                if approved and result.location.identity is not None:
                    raise self._store_away(step.name, result.location) from error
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
                self._check_readable(attempt.step, attempt.attempt_id, attempt.location)
            store = self.open_store(None if attempt.location.remote else attempt.location.identity)
            given_up = approved and attempt.step == step.name
            receipt = None
            try:
                if attempt.in_process:
                    refs = {
                        name: store.recover(attempt.attempt_id, name)
                        for name in step.operation.outputs
                    }
                else:
                    if attempt.location.remote:
                        receipt = self._remote.receipt(
                            attempt,
                            step,
                            run_id=run_id,
                            task_key=task_key,
                            inputs=inputs,
                            check=check,
                        )
                    else:
                        receipt = accepted_receipt(
                            store.root,
                            attempt,
                            step,
                            run_id=run_id,
                            result_key=task_key,
                            inputs=inputs,
                        )
                    if receipt is None:
                        if attempt.problem is None or given_up:
                            continue
                        raise UnreadableReceipt(attempt.problem)
                    refs = {name: output.ref for name, output in receipt.outputs.items()}
                if not attempt.location.remote:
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
            message = f"Step {step.name}: No verified output. This step does not permit replay without explicit approval"
            raise ReplayRefused(run_id, step.name, message)

        # A step without an own result takes one of another run now, or runs.
        for problem in step.problems:
            self.state.event(run_id, step.name, "not-reusable", problem)
        for warning in step.warnings:
            self.state.event(run_id, step.name, "warning", warning)
        if step.no_reuse is None:
            for result in self.state.reusable_results(task_key):
                try:
                    refs = self._verify_result(step, task_key, inputs, result, check)
                except UnknownLocationKind as error:
                    raise RuntimeError(
                        f"Step {step.name}: {error} to reuse this result, or set cache: never "
                        "for this step to run it again"
                    ) from error
                except ValueError as error:
                    if not self._reject(
                        run_id,
                        step.name,
                        error,
                        result_id=result.result_id,
                        location=result.location,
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

    def _carried_outputs(
        self,
        run_id: str,
        step: PlannedStep,
        carried: CarriedResult,
        inputs: Mapping[str, ArtifactRef],
        unchecked: set[int],
        check: Callable[[], None],
    ) -> dict[str, ArtifactRef]:
        """Complete the step with the result that the user chose, or fail.

        The user asked for no new work, so the step never runs in its place.
        """
        no_run = (
            f"Forge does not run step {step.name} in its place. To run it, start a new run without "
            "the carry"
        )
        failed_before = (
            f"Step {step.name}: The result carried from run {carried.run_id} failed an earlier "
            f"check. {no_run}"
        )
        made = self.state.made_result(carried.attempt_id)
        if not made.valid:
            raise ValueError(failed_before)
        try:
            refs = self._check_carried(run_id, step, made, inputs, check)
        except ValueError as error:
            if isinstance(error, PipelineCancelled):
                raise
            raise ValueError(
                f"Step {step.name}: Forge cannot use the result carried from run "
                f"{carried.run_id}. {str(error).rstrip('.')}. {no_run}"
            ) from error
        detail = f"verified result of run {carried.run_id}"
        held = self.state.accept_carried(run_id, step.name, made.result.result_id, detail)
        if held is None:  # Another step or process marked it since the check above.
            raise ValueError(failed_before)
        unchecked.discard(held)
        return refs

    def _check_carried(
        self,
        run_id: str,
        step: PlannedStep,
        made: MadeResult,
        inputs: Mapping[str, ArtifactRef],
        check: Callable[[], None],
    ) -> dict[str, ArtifactRef]:
        """Check the files of a carried result. Mark it and raise ValueError if they fail."""
        result = made.result

        def read_remote(ref: ArtifactRef) -> ArtifactManifest:
            self._remote.check_files(result.location, result.result_id, ref, check)
            return self._remote.manifest(result.result_id, ref)

        try:
            if result.location.remote:
                return verify_outputs(
                    step.operation, made.producer, inputs, result.outputs, read_remote
                )
            return verify_task_outputs(
                self.open_store(result.location.identity),
                step.operation,
                made.task_key,
                inputs,
                result.outputs,
                producer=made.producer,
            )
        except ValueError as error:
            self._reject(
                run_id, step.name, error, result_id=result.result_id, location=result.location
            )
            raise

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
        checkpoint: str | None = None,
        failure: _InfrastructureFailure | None = None,
    ) -> dict[str, ArtifactRef]:
        """Take a saved result, whose files this call has just verified, or run the step.

        A verified result leaves ``unchecked``. With ``verify_new``, Forge also reads the outputs of
        a new attempt again after it accepted them. A replay-safe step runs again after an
        infrastructure failure, up to the limit of the run. ``failure`` is one that this process
        found in an attempt of an earlier process. ``checkpoint`` is the one that the user chose.
        A new attempt that this call starts by itself goes on from it too, or from a later one.
        """

        def check() -> None:
            self._check_cancelled(run_id, check_cancelled)

        if step.carried is None:
            refuse_equal_step(step.name, step.task_key(inputs), self._carried_keys)
        sources = self._sources(run_id, step, inputs)
        for source in sources.values():
            if not source.location.remote:
                self._read_input(run_id, source)
        if step.carried is not None:
            return self._carried_outputs(run_id, step, step.carried, inputs, unchecked, check)
        saved, replaced = self._saved_outputs(
            run_id, step, inputs, step.task_key(inputs), unchecked, check, approved=approved
        )
        if saved is not None:
            self._drop_work(run_id, step.name)
            return saved
        execute = self._execute
        if step.compute is not None:
            chosen = None
            if checkpoint is not None:
                before = self.state.compute_attempts(run_id, step.name, step.task_key(inputs))
                chosen = _ChosenCheckpoint(checkpoint, frozenset(key for key, _ in before))
            execute = partial(
                self._execute_compute if self._target is None else self._execute_remote,
                chosen=chosen,
            )
        cause: AttemptCause | None = "approved" if approved else None
        while True:
            if failure is not None:
                self._allow_retry(run_id, step, failure, log)
                check()
                cause = "automatic"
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
                failure = error
        if verify_new:
            outputs = self.verified_step_outputs(run_id, step, inputs)
        self._drop_work(run_id, step.name)
        return outputs

    def _drop_work(self, run_id: str, step: str) -> None:
        """Delete the working copy of a step with a saved result, if the user asked for that.

        A problem fails nothing. Forge says the first one, because the others are often the same.
        """
        if self._prune_work is None:
            return
        problem = prune_finished_work(self.state, run_id, step)
        if problem is None:
            return
        with self._prune_lock:
            if self._prune_failed:
                return
            self._prune_failed = True
        with contextlib.suppress(OSError):  # The reader of the message can be gone.
            self._prune_work(
                f"Forge could not delete the working copy of step {step}. {problem.rstrip('.')}. "
                "The run goes on, and Forge does not repeat this message for other steps. After "
                "the run, forge prune lists the working copies that are left"
            )

    def _allow_retry(
        self,
        run_id: str,
        step: PlannedStep,
        failure: _InfrastructureFailure,
        log: Callable[[str], None] | None,
    ) -> None:
        """Raise the failure again if the step may not start once more by itself."""
        retries = self.state.automatic_attempts(run_id, step.name)
        limit = self._infrastructure_retries
        if not step.operation.replay_safe or retries >= limit:
            self._report_failure(failure, StepFailure(step.name, run_id, worker=True))
            raise failure
        message = f"Retry {retries + 1} of {limit}. {failure}"
        self.state.event(run_id, step.name, "retrying", message)
        if log is not None and self.state.on_event is None:
            log(message)

    def _checkpoints(
        self,
        run_id: str,
        step: PlannedStep,
        task_key: str,
        location: Location,
        chosen: _ChosenCheckpoint | None,
        log: Callable[[str], None] | None,
    ) -> tuple[CheckpointSource, CheckpointRef | None]:
        """Say where a new attempt looks for checkpoints, and which one the user chose."""
        place = CheckpointLocation(kind=location.kind, identity_json=location.fields)
        attempts = self.state.compute_attempts(run_id, step.name, task_key)
        if chosen is not None:
            attempts = [item for item in attempts if item[0] not in chosen.before]
        here = tuple(key for key, found in attempts if found == location)
        if attempts and not here:
            others = ", ".join(dict.fromkeys(str(found) for _, found in attempts))
            message = (
                f"Step {step.name} starts without a checkpoint. Its earlier attempts used {others}, "
                f"and Forge does not copy checkpoints to {location}"
            )
            self.state.event(run_id, step.name, "warning", message)
            if log is not None:
                log(message)
        reference = None if chosen is None else CheckpointRef(location=place, path=chosen.path)
        return CheckpointSource(location=place, earlier_attempts=here), reference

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
        target: RemoteTarget | None = None,
        limits: AttemptLimits | None = None,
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
            store=Location("local", self._store_identity),
            location=None if target is None else target.location,
            adapter=adapter,
            request=request,
            start_by=None if limits is None else limits.start_by,
            deadline=None if limits is None else limits.deadline,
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
        chosen: _ChosenCheckpoint | None,
        check_cancelled: Callable[[], None] | None = None,
        log: Callable[[str], None] | None = None,
    ) -> dict[str, ArtifactRef]:
        """Run the step in its own processes, under the compute wrapper."""
        assert step.compute is not None

        def check() -> None:
            self._check_cancelled(run_id, check_cancelled)

        # A remote input is not possible here. Only steps with an image make one, and the image is in
        # the result key, so a plan without a profile never meets it.
        inputs = {name: source.ref for name, source in sources.items()}
        attempt = uuid.uuid4().hex
        task_key = step.task_key(inputs)
        checkpoints, resume_checkpoint = self._checkpoints(
            run_id, step, task_key, Location("local", self._store_identity), chosen, log
        )
        launch = StepLaunch(
            step=step,
            compute=step.compute,
            attempt=new_attempt(run_id, step.name, task_key, attempt),
            inputs=inputs,
            input_stores={
                name: self.open_store(source.location.identity).root
                for name, source in sources.items()
            },
            checkpoints=checkpoints,
            resume_checkpoint=resume_checkpoint,
        )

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

    def _execute_remote(
        self,
        run_id: str,
        step: PlannedStep,
        sources: Mapping[str, _InputSource],
        *,
        cause: AttemptCause | None,
        replaced: Mapping[int, str],
        chosen: _ChosenCheckpoint | None,
        check_cancelled: Callable[[], None] | None = None,
        log: Callable[[str], None] | None = None,
    ) -> dict[str, ArtifactRef]:
        """Submit the step to the provider of the plan, and follow its job to the end."""
        assert step.compute is not None and self._target is not None
        target = self._target

        def check() -> None:
            self._check_cancelled(run_id, check_cancelled)

        answered(lambda: target.location, check)
        if target.check_start is not None:
            answered(target.check_start, check)
        image_id = None
        if (image := step.compute.locked_image) is not None:
            assert target.build_image is not None
            log_path = (
                self.workspace / "images" / f"{image.identity.key.removeprefix('locked:')}.log"
            )
            waiting = False

            def observe(starting: bool) -> None:
                nonlocal waiting
                waiting = True
                event = "image-building" if starting else "image-waiting"
                self.state.event(run_id, step.name, event, str(log_path))

            try:
                image_id = self._image_builds.get(
                    image, target.build_image, log_path, check, observe=observe
                )
            finally:
                if waiting:
                    self.state.event(run_id, step.name, "image-wait-ended")
        inputs = {
            name: self._upload_input(run_id, source, target, check)
            for name, source in sources.items()
        }
        attempt_id = uuid.uuid4().hex
        task_key = step.task_key(inputs)
        checkpoints, resume_checkpoint = self._checkpoints(
            run_id, step, task_key, target.location, chosen, log
        )
        launch = StepLaunch(
            step=step,
            compute=step.compute,
            attempt=new_attempt(run_id, step.name, task_key, attempt_id),
            inputs=inputs,
            input_stores={},
            checkpoints=checkpoints,
            resume_checkpoint=resume_checkpoint,
        )
        limits = AttemptLimits.at_submit(
            datetime.now(UTC), launch.request, finish_margin=target.finish_margin
        )
        job = build_remote_job(launch, limits, workspace=self.workspace)
        if image_id is not None:
            job = replace(job, image_id=image_id)
        check()  # A request can arrive during the uploads.
        self._start_attempt(
            run_id,
            step,
            launch.attempt.result_key,
            attempt_id,
            sources,
            cause=cause,
            adapter=target.provider.name,
            request={
                **launch.request.model_dump(mode="json"),
                "reusable": step.reusable,
                "replaced": {str(result): problem for result, problem in replaced.items()},
                "settle_seconds": target.files.settle_seconds,
            },
            target=target,
            limits=limits,
        )
        # The saved row is all that a later process has, so this one uses it too.
        attempt = self.state.open_attempt(attempt_id)
        follower = self._follower(attempt, log, target)
        if log is not None and self.state.on_event is None:
            name = target.provider.name
            log(f"Step {step.name}: sending to {name}. A new image can take {name} some minutes")
        try:
            follower.submit(job)
        except Exception as error:
            # The follower raises only if the provider has nothing that could run.
            end = AttemptEnd(None, "infrastructure-failure", str(error))
            self._fail_compute(run_id, step.name, attempt_id, end)
            again = error.again if isinstance(error, JobNotStarted) else isinstance(error, OSError)
            if again:
                raise _InfrastructureFailure(str(error)) from error
            raise
        if log is not None and self.state.on_event is None:
            log(f"Step {step.name}: sent to {target.provider.name} ({follower.names})")
        result: dict[str, ArtifactRef] | Exception = {}

        def finish(attempt: OpenAttempt, end: AttemptEnd | LostJob) -> None:
            nonlocal result
            result = self._finish_job(attempt, end)

        stopped = follow_jobs([follower], check=check, reason=_cancel_reason, finish=finish)
        if isinstance(result, dict):
            return result
        if stopped is not None and not isinstance(result, UnsettledStep):
            raise stopped
        if not isinstance(result, (ApprovalNeeded, PipelineCancelled, _InfrastructureFailure)):
            self._report_failure(result, StepFailure(step.name, run_id, worker=True))
        raise result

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
                stopped, cancel_reason = error, _cancel_reason(error)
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
        failure: type[ValueError] = ValueError
        if end.failure == "infrastructure-failure":
            failure = _InfrastructureFailure
        elif end.failure == "input-corrupt":
            failure = CorruptInput
        failed = failure(_failure_message(self.store.root / launch.attempt.directory, end.message))
        if end.failure != "infrastructure-failure":
            self._report_failure(failed, StepFailure(step.name, run_id, worker=True))
        raise failed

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
        sources = {
            name: self._fetch_input(
                run_id, source, lambda: self._check_cancelled(run_id, check_cancelled)
            )
            for name, source in sources.items()
        }
        inputs = {name: source.copy or source.ref for name, source in sources.items()}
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
                    step_log = self._diagnostics.step_log if self._diagnostics is not None else None
                    (step_log or log)(message)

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
            with self._in_process_lock:
                self._in_process.add(step.name)
            try:
                drafts = step.operation.execute(context, step.parameters.value)
            finally:
                with self._in_process_lock:
                    self._in_process.remove(step.name)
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
        except KeyboardInterrupt:
            raise
        except BaseException as error:
            cancelled = isinstance(error, PipelineCancelled)
            if not isinstance(error, Exception):
                self._step_exits.append(error)
            self.state.fail_attempt(
                run_id,
                step.name,
                attempt,
                str(error) if cancelled else exception_message(error),
                cancelled=cancelled,
                event_detail=str(error),
            )
            if not cancelled:
                self._report_failure(error, StepFailure(step.name, run_id))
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
        profile: ComputeProfile | None = None,
        carry: CarryRequest | None = None,
    ) -> dict[str, Any]:
        """Compile and run an in-memory spec with the same guards and callbacks as run.

        Relative operation parameter paths are resolved against ``base_dir``. With a ``profile``,
        each step with a compute request runs at its provider, which costs money.
        Completion observers have the same ordering and failure semantics as ``run``.
        ``retry`` resumes the run and gives one of its steps one more attempt. That step and the
        steps before it run first, so another step that needs an approval cannot stop it.
        ``carry`` takes finished results of earlier runs, and raises CarryNotConfirmed with a
        preview if the user has not confirmed exactly those. A resume or a retry takes the choice
        from the saved plan of the run.
        """
        if run_id and not re.fullmatch(RUN_ID, run_id):
            raise ValueError("Invalid pipeline run ID")
        plan = compile_pipeline_spec(spec, base_dir, self.registry, self.store, profile=profile)
        if carry is not None:
            if resume or retry is not None:
                raise ValueError("A resume uses the saved carry. Give the carry with a new run ID")
            if not self.state.path.is_file():
                raise ValueError("No local pipeline state exists in this workspace")
            with contextlib.suppress(ControllerBusy), controller_lock(self.workspace):
                self.state.recover_journal()
            if run_id:
                self._check_carry_run_id(plan, run_id, choosing=True)
            plan = confirm_carry(plan, self.state, carry, open_store=self.open_store)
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

    def _check_carry_run_id(self, plan: CompiledPlan, run_id: str, *, choosing: bool) -> None:
        if not self.state.has_run(run_id):
            return
        saved = self.state.saved_plan(run_id)
        if any({"carried", "carried_parts"} & step.keys() for step in saved["steps"].values()):
            resumed = with_saved_choice(plan, saved)
            self.state.check_plan(run_id, resumed.key)
            raise PlanChanged(
                f"Run {run_id} has a saved carry. Resume it with --resume or resume=True, "
                "or use a new run ID for a new carry"
            )
        if choosing:
            raise PlanChanged(
                "Run ID already belongs to a different semantic plan; use a new run ID"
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
        def check_expected_key() -> None:
            if expected_plan_key is not None and plan.key != expected_plan_key:
                raise ValueError("Pipeline plan does not match the expected plan key")

        with_parts = any(step.spec.each is not None for step in plan.steps)
        if not resume:
            check_expected_key()
        run_id = run_id or plan.default_run_id
        if not re.fullmatch(RUN_ID, run_id):
            raise ValueError("Invalid pipeline run ID")
        if resume and not self.state.path.exists():
            raise ValueError("Cannot resume a run without existing local state")
        pipeline = plan.pipeline
        assert pipeline is not None  # Local compilation always names the pipeline.
        if self._diagnostics is not None and self._diagnostics.on_plan is not None:
            shown = plan
            if resume:
                # This reads before the run holds the workspace. A killed process can have left
                # a write that SQLite must roll back first.
                self.state.read_snapshot(lambda db: db.execute("SELECT 1 FROM runs").fetchone())
            if resume and self.state.has_run(run_id):
                shown = with_saved_choice(plan, self.state.saved_plan(run_id))
                if any(step.carried_parts for step in shown.steps):
                    # The run refuses another plan below, so that one needs no counts.
                    with contextlib.suppress(PlanChanged):
                        self.state.check_plan(run_id, shown.key)
                        shown = with_known_counts(
                            shown, self.state, run_id, open_store=self.open_store
                        )
            self._diagnostics.on_plan(shown)
        self._target = None if plan.profile is None else self._targets.open(plan.profile)
        self._infrastructure_retries = (
            MAX_INFRASTRUCTURE_RETRIES
            if plan.profile is None
            else require_provider_rules(plan.profile.provider).infrastructure_retries
        )
        if self._diagnostics is not None:
            dependencies = {name for step in plan.steps for name in step.dependencies}
            self._diagnostics.last_steps = tuple(
                step.name for step in plan.steps if step.name not in dependencies
            )

        def check_requests() -> None:
            self._check_requests(run_id, check_cancelled)

        with controller_lock(self.workspace, run_id=run_id):
            self.state.initialize()
            if resume:
                self.state.status(run_id)
                plan = with_saved_choice(plan, self.state.saved_plan(run_id))
                check_expected_key()
            else:
                self._check_carry_run_id(plan, run_id, choosing=False)
                if plan.profile is not None and not self.state.has_run(run_id):
                    from mivern_forge.preview import preview_remote_paths

                    checked, _ = preview_remote_paths(plan, self)
                    if log is not None:
                        for step in checked.steps:
                            for warning in step.remote_warnings:
                                log(f"Warning for step {step.name}. {warning}")
            # A resume goes on after an old cancel request, and not after one that arrives now.
            requested = resume and self.state.cancelled(run_id)
            approved: str | None = None
            if retry is not None:
                # A receipt that the recovery finds completes the step, and the run goes on.
                approved = self._check_retry(run_id, retry, plan)
            failed = self._recover_attempts()
            self._clean_up_jobs(plan, log)
            # What an earlier process left is no news of this run. The events are in its log.
            self.state.event_run = run_id
            if requested and run_id in self.state.pending_cancels():
                # The run ends as cancelled before it goes on.
                self._cancel_jobs(run_id, log, PipelineCancelled(CANCEL_REQUESTED))
            if self._settle_cancels(active=run_id if resume and not requested else None):
                self._refuse_live(run_id, "local")
                self._cancel_jobs(run_id, log, PipelineCancelled(CANCEL_REQUESTED))
                self._refuse_live(run_id)
                held = self._check_held_results(run_id)
                self.state.finish_run(run_id, cancelled=True, unchecked=held)
                return self.state.status(run_id)
            if retry is None or approved is None:
                self._refuse_unknown(run_id)
            else:
                self._refuse_live(run_id, "local")
                self._check_confirmed(run_id, approved, log, confirmed=retry.confirmed)
            details = None
            # A run that exists keeps the record of its first start, or has none.
            if self._describe is not None and not self.state.has_run(run_id):
                details = self._describe(plan)
            self.state.register(
                run_id,
                plan.key,
                plan.snapshot,
                [step.name for step in plan.steps],
                pipeline=pipeline,
                source={
                    **(source or {}),
                    **{
                        TRACKED_FILE_PREFIX + step.name: path
                        for step in plan.steps
                        if (path := step.parameters.tracked_file_path) is not None
                    },
                },
                details=details,
            )
            status = self.state.status(run_id)
            if run_id in failed and not resume:
                recovered = failed[run_id]
                if status["status"] != "failed":
                    # A failed step stops the others, also when Forge was away at that time.
                    self._cancel_jobs(run_id, log, _PeerFailed(recovered.error))
                    self._refuse_live(run_id)
                    self.state.finish_run(run_id, error=recovered.error)
                problem = ValueError(recovered.error)
                if self._diagnostics is not None and recovered.step is not None:
                    self._diagnostics.fail(
                        problem, StepFailure(recovered.step, run_id, worker=True)
                    )
                raise problem
            if status["status"] in {"failed", "cancelled", "cancelling"} and not resume:
                raise ValueError("Run needs an explicit pipeline resume")
            for result in self.state.held_results(run_id):
                if result.location.remote:
                    require_location_rules(result.location.kind)
            for step in plan.steps:
                if step.compute is not None and (image := step.compute.locked_image) is not None:
                    folder = self.workspace / "images"
                    folder.mkdir(exist_ok=True)
                    record = folder / f"{step.operation.environment_sha256}.json"
                    write_atomic(record, image.identity.model_dump_json().encode())
            self._image_builds = ModalImageBuilds()
            self._carried_keys = carried_keys(plan, self.state)
            self.state.begin_run(run_id, resume=resume, retries=self._infrastructure_retries)
            outputs: dict[str, dict[str, ArtifactRef]] = {}
            unchecked: set[int] = set()
            try:
                unchecked = self._check_held_results(run_id)
                failures, unsettled = self._reattach(
                    run_id,
                    plan,
                    skip=approved,
                    check=check_requests,
                    log=log,
                )
                first = () if retry is None else _with_dependencies(plan, retry.step)
                parallel = self.concurrency > 1 or with_parts
                run_parallel = partial(
                    self._run_parallel,
                    run_id=run_id,
                    outputs=outputs,
                    groups={},
                    approved=approved,
                    checkpoint=None if retry is None else retry.checkpoint,
                    unchecked=unchecked,
                    failures=failures,
                    check_cancelled=check_cancelled,
                    log=log,
                    on_step_completed=on_step_completed,
                )
                if first and with_parts:
                    assert retry is not None  # Only a retry has steps that run first.
                    needed = {step.name for step in first} - {retry.step}
                    for name, problem in unsettled.items():
                        if owning_step(name) in needed:
                            raise problem
                    run_parallel(first)
                    first = ()
                serial_steps = first if parallel else plan.steps
                for step in sorted(serial_steps, key=lambda step: step not in first):
                    if step.name in unsettled:
                        raise unsettled[step.name]
                    if unsettled and step not in first:
                        raise next(iter(unsettled.values()))
                    check_requests()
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
                        # A remote step can take hours, and other runs can get a cancel request.
                        check_cancelled=check_requests if self._target else check_cancelled,
                        log=log,
                        approved=step.name == approved,
                        checkpoint=(
                            retry.checkpoint
                            if retry is not None and step.name == approved
                            else None
                        ),
                        failure=failures.get(step.name),
                    )
                    if on_step_completed is not None:
                        on_step_completed(
                            StepCompletion(
                                step=step.name,
                                task_key=step.result_key(inputs),
                                outputs=dict(outputs[step.name]),
                            )
                        )
                if unsettled:
                    raise next(iter(unsettled.values()))
                if parallel:
                    run_parallel(plan.steps)
                self._check_cancelled(run_id, check_cancelled)
            except KeyboardInterrupt:
                if self._diagnostics is None:
                    raise
                non_replay_safe = {
                    step.name for step in plan.steps if not step.operation.replay_safe
                }
                blocked: tuple[str, ...] | None = None
                remote: tuple[str, ...] = ()
                with contextlib.suppress(OSError, ValueError, sqlite3.Error):
                    remote = tuple(
                        attempt.step
                        for attempt in self.state.open_attempts("remote")
                        if attempt.run_id == run_id and not attempt.ended
                    )
                    blocked = tuple(
                        task["name"]
                        for task in self.state.status(run_id)["tasks"]
                        if task["attempt_id"] is not None
                        and not task["outputs"]
                        and task["name"] in non_replay_safe
                        and task["name"] not in remote
                    )
                self._diagnostics.interruption = LocalRunInterruption(
                    self.workspace, run_id, blocked, remote
                )
                raise
            except PipelineCancelled:
                self._refuse_live(run_id)
                self.state.finish_run(run_id, cancelled=True, unchecked=unchecked)
            except BaseException as error:
                exits = any(error is raised for raised in self._step_exits)
                if not isinstance(error, Exception) and not exits:
                    # For example a signal handler that exits. The run can go on later.
                    raise
                if self.state.cancelled(run_id):
                    # The request stays open until the processes of every step have ended.
                    self._refuse_live(run_id)
                # A cancel request decides the outcome. The error stays in the events.
                final = self.state.finish_run(
                    run_id,
                    error=str(error),
                    unchecked=unchecked,
                    refused=error.step if isinstance(error, ApprovalNeeded) else None,
                )
                if final != "cancelled":
                    raise
            else:
                self._refuse_live(run_id)
                if self.state.finish_run(run_id) == "failed":
                    raise ValueError("A result that the run used failed a later check")
            return self.state.status(run_id)

    def _open_parts(
        self,
        run_id: str,
        step: PlannedStep,
        inputs: Mapping[str, ArtifactRef],
        outputs: Mapping[str, Mapping[str, ArtifactRef]],
        lists: Mapping[str, PartList],
        check: Callable[[], None],
        *,
        again: Collection[str],
        unchecked: set[int],
    ) -> PartGroup:
        """Read the list of a step with ``each``, and save it before the first part starts.

        ``lists`` has the lists of the steps with ``each`` before this one. A step that takes the
        results of one of them has the same list. ``again`` has the failed parts that can start
        again by themselves. The parts with a carried result take it here, so a damaged one stops
        the step before another part starts.
        """
        assert step.spec.each is not None
        ((name, values),) = step.spec.each.items()
        listed: ArtifactRef | None = None
        found: object = values
        linked: dict[str, dict[str, ArtifactRef]] = {}
        if isinstance(values, str):
            producer, port = step_reference(values)
            listed = outputs[producer][port]
        if listed is not None and producer in lists:
            parts = lists[producer]
            steps = link_parts(step, parts)
            for position in parts.positions:
                made = outputs[part_name(producer, position)][port]
                linked[part_name(step.name, position)] = {name: made}
        else:
            if listed is not None:
                source = _InputSource(listed, producer, self.state.task(run_id, producer))
                path, _ = self._read_input(run_id, self._fetch_input(run_id, source, check))
                found = load_value(path, "json")
            parts, steps = plan_parts(step, found)
        part_inputs = {name: {**inputs, **linked.get(name, {})} for name in steps}
        chosen = match_parts(step.carried_parts, steps, part_inputs)
        results = self.state.made_results(chosen.values()) if chosen else {}
        taking = {name: results[attempt] for name, attempt in chosen.items()}
        keys = {
            name: taking[name].task_key if name in taking else part.task_key(part_inputs[name])
            for name, part in steps.items()
        }
        made_by = None if listed is None else list_identity(listed)
        self.state.open_parts(run_id, step.name, parts, keys, source=made_by)
        failed = self.state.failed_parts(run_id, step.name).keys() - set(again)
        taken: dict[str, dict[str, ArtifactRef]] = {}
        if step.carried_parts and steps:
            taken = self._take_parts(
                run_id, step, parts, steps, taking, part_inputs, check, unchecked
            )
        return PartGroup(step, parts, steps, failed, taken)

    def _take_parts(
        self,
        run_id: str,
        step: PlannedStep,
        parts: PartList,
        steps: Mapping[str, PlannedStep],
        made: Mapping[str, MadeResult],
        inputs: Mapping[str, Mapping[str, ArtifactRef]],
        check: Callable[[], None],
        unchecked: set[int],
    ) -> dict[str, dict[str, ArtifactRef]]:
        """Complete each part in ``made`` with its carried result, or fail before any part runs."""
        source_run = step.carried_parts[0].run_id
        if not made:
            raise ValueError(
                f"No value of step {step.name} has a result that the user carried from run "
                f"{source_run}, so Forge started no part. Compare the list with the one of that "
                "run, or start a new run without the carry"
            )
        taken: dict[str, dict[str, ArtifactRef]] = {}
        errors: dict[str, str] = {}

        def take(name: str) -> None:
            check()
            if not made[name].valid:
                errors[name] = "The result failed an earlier check"
                return
            try:
                taken[name] = self._check_carried(
                    run_id, steps[name], made[name], inputs[name], check
                )
            except PipelineCancelled:
                raise
            except ValueError as error:
                errors[name] = str(error)

        with ThreadPoolExecutor(max_workers=self.concurrency) as pool:
            list(pool.map(take, made))
        if not errors:
            names = parts.names(step.name)
            count = sum(name in made for name in names)
            held = self.state.accept_carried_parts(
                run_id,
                step.name,
                {name: item.result.result_id for name, item in made.items()},
                f"{count:,} of {counted(len(names), 'part')} from run {source_run}",
            )
            if held is not None:
                unchecked.difference_update(held.values())
                return taken
            errors = {
                name: "The result failed an earlier check"
                for name, item in made.items()
                if not self.state.made_result(item.attempt_id).valid
            }
        message = (
            f"Forge cannot use {len(errors):,} of the {counted(len(made), 'result')} of step "
            f"{step.name} carried from run {source_run}, so it started no part. It does not run a "
            "part in place of a carried result. Preview the carry again for a new run. The preview "
            "leaves out damaged results, and those parts run."
        )
        ordered = {name: errors[name] for name in made if name in errors}
        raise ValueError("\n".join([message, *problem_lines(step.name, parts, ordered)]))

    def _part_failure(self, run_id: str, group: PartGroup) -> ValueError:
        """Save and return the failure of a step whose parts failed."""
        name = group.step.name
        errors = self.state.failed_parts(run_id, name)
        done = {
            task["name"]
            for task in self.state.status(run_id)["parts"][name]
            if task["result_id"] is not None
        }
        error = ValueError(failure_message(group, errors, done))
        self._fail_step_with_parts(run_id, name, error)
        return error

    def _run_parallel(
        self,
        steps: Sequence[PlannedStep],
        *,
        run_id: str,
        outputs: dict[str, dict[str, ArtifactRef]],
        groups: dict[str, PartGroup],
        approved: str | None,
        checkpoint: str | None,
        unchecked: set[int],
        failures: Mapping[str, _InfrastructureFailure],
        check_cancelled: Callable[[], None] | None,
        log: Callable[[str], None] | None,
        on_step_completed: Callable[[StepCompletion], None] | None,
    ) -> None:
        """Run the steps that have no entry in ``outputs`` yet, and add their outputs to it.

        A step with ``each`` goes through three stages here. One task reads its list, its parts run
        like steps, and one more task writes its result. ``outputs`` also gets those of the parts,
        and ``groups`` keeps the lists for the steps of a later call.

        ``approved`` names the step or part of a retry, and ``checkpoint`` is the one chosen for it.
        An approved part runs without the other parts of its step, so none of them can stop it. A
        later call then runs those.

        A remote step that Forge cannot settle, or that the provider refuses, starts no other step.
        The jobs that run already go on to their end, because their work is paid.
        """
        stop = Event()
        failure_lock, cancellation_lock, log_lock = Lock(), Lock(), Lock()
        failure: BaseException | None = None
        unsettled: UnsettledStep | ProviderRefused | None = None
        pending = [step for step in steps if step.name not in outputs]
        for opened_before in [step for step in pending if step.name in groups]:
            # An earlier call opened the list for the approved part. The other parts are left.
            group = groups[opened_before.name]
            pending.remove(opened_before)
            pending += [part for name, part in group.steps.items() if name in group.left]
        active: dict[Future[dict[str, ArtifactRef]], PlannedStep] = {}
        opening: dict[Future[PartGroup], PlannedStep] = {}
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
            if self.concurrency == 1 and self._target is not None:
                # A remote step can take hours, and other runs can get a cancel request.
                self._check_requests(run_id, check_external_cancelled)
            else:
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

        def stop_with(error: BaseException) -> bool:
            """Record the cause before signalling peers. Return whether this is the cause.

            Cooperative cancellation then cannot replace the failure that stopped the run.
            """
            nonlocal failure
            with failure_lock:
                first = failure is None
                if first:
                    failure = error
                stop.set()
            return first

        def stays_open(error: BaseException) -> bool:
            """Say whether the other jobs go on, because their work is paid."""
            return self._target is not None and isinstance(error, (UnsettledStep, ProviderRefused))

        def open_parts(
            step: PlannedStep, inputs: dict[str, ArtifactRef], lists: Mapping[str, PartList]
        ) -> PartGroup:
            try:
                self._check_cancelled(run_id, check_worker_cancelled)
                return self._open_parts(
                    run_id,
                    step,
                    inputs,
                    outputs,
                    lists,
                    check_worker_cancelled,
                    again=failures,
                    unchecked=unchecked,
                )
            except BaseException as error:
                if stays_open(error):
                    raise
                stop_with(error)
                # Another list says nothing about the step. It needs another run.
                if isinstance(error, Exception) and not isinstance(
                    error, (PipelineCancelled, PlanChanged)
                ):
                    self._fail_step_with_parts(run_id, step.name, error)
                raise

        def go_on(group: PartGroup, cause: BaseException | None = None) -> None:
            """Fail the step of the parts, or write its result, once no part has to end first."""
            if group.stopped:
                stopped = _StepStopped(group)
                stop_with(stopped)
                raise stopped from cause
            if group.failed and not group.left:
                error = self._part_failure(run_id, group)
                stop_with(error)
                raise error from cause
            if not group.left:
                parts = group.parts.names(group.step.name)
                results = [outputs[name]["result"] for name in parts]
                pending.insert(0, gather_step(group.step, results))

        def is_approved(step: PlannedStep) -> bool:
            """Say whether a retry is for this step.

            After the approval of a whole step, a part without an attempt needs none.
            """
            if approved is None or not belongs_to(step.name, approved):
                return False
            if is_part(step.name):
                if step.name == approved:
                    return True
                return self.state.task(run_id, step.name)["attempt_id"] is not None
            return step.name not in groups

        def execute(step: PlannedStep, inputs: dict[str, ArtifactRef]) -> dict[str, ArtifactRef]:
            try:
                self._check_cancelled(run_id, check_worker_cancelled)
                by_user = is_approved(step)
                return self._complete_step(
                    run_id,
                    step,
                    inputs,
                    unchecked=unchecked,
                    verify_new=True,
                    check_cancelled=check_worker_cancelled,
                    log=log_message,
                    approved=by_user,
                    checkpoint=checkpoint if by_user else None,
                    failure=failures.get(step.name),
                )
            except BaseException as error:
                if stays_open(error):
                    raise
                shared = (KeyboardInterrupt, PipelineCancelled, CorruptInput)
                if is_part(step.name) and not isinstance(error, shared):
                    # A part without a saved failure met a problem that is not its own.
                    if self.state.task(run_id, step.name)["status"] == "failed":
                        raise _PartFailed(step.name) from error
                first = stop_with(error)
                if first and is_part(step.name) and isinstance(error, CorruptInput):
                    self._fail_step_with_parts(run_id, owning_step(step.name), error)
                raise

        executor: Executor = (
            _SameThread()
            if self.concurrency == 1
            else ThreadPoolExecutor(max_workers=self.concurrency)
        )

        def join_workers() -> None:
            """Let the running steps end. The first Ctrl-C keeps waiting, and the second leaves."""
            nonlocal failure
            raised = sys.exc_info()[1]
            interrupt = raised if isinstance(raised, KeyboardInterrupt) else None
            late: KeyboardInterrupt | None = None
            while True:
                try:
                    with failure_lock:
                        failure = interrupt or failure
                        stop.set()
                    running: list[Future[Any]] = [*active, *opening]
                    for future in running:
                        future.cancel()
                    if interrupt is not None and self._diagnostics is not None:
                        with self._in_process_lock:
                            waiting = tuple(sorted(self._in_process))
                        if waiting:
                            self._diagnostics.waiting(waiting)
                    # An interrupt can mark a live thread as stopped if it lands in Thread.join().
                    wait(running)
                    executor.shutdown()
                    break
                except KeyboardInterrupt as error:
                    if interrupt is not None:
                        if self._diagnostics is not None:
                            self._diagnostics.force_exit = True
                        raise
                    interrupt = late = error
            if late is not None:
                raise late

        try:
            while active or opening or (pending and unsettled is None):
                self._check_requests(run_id, check_external_cancelled)
                for planned in tuple(pending):
                    if len(active) + len(opening) >= self.concurrency or stop.is_set() or unsettled:
                        break
                    if not all(name in outputs for name in planned.dependencies):
                        continue
                    lists = {name: group.parts for name, group in groups.items()}
                    step = with_part_inputs(planned, lists)
                    inputs = inputs_for(step)
                    if step.spec.each is not None:
                        opening[executor.submit(open_parts, step, inputs, lists)] = step
                        pending.remove(planned)
                        continue
                    task_key = step.result_key(inputs)
                    if task_key in owned_keys.values():
                        continue  # An equal step is running. This one takes its result.
                    self._check_cancelled(run_id, check_external_cancelled)
                    owned_keys[step.name] = task_key
                    active[executor.submit(execute, step, inputs)] = step
                    pending.remove(planned)

                # The limit lets a cancel request of another run act meanwhile.
                started: list[Future[Any]] = [*active, *opening]
                wait(started, timeout=1, return_when=FIRST_COMPLETED)
                with failure_lock:
                    if failure is not None:
                        raise failure
                for opened in [future for future in opening if future.done()]:
                    name = opening.pop(opened).name
                    try:
                        group = opened.result()
                    except (UnsettledStep, ProviderRefused) as error:
                        if unsettled is None or isinstance(unsettled, ProviderRefused):
                            unsettled = error
                        continue
                    groups[name] = group
                    outputs.update(group.taken)
                    if approved is not None and approved in group.taken:
                        # The retry began before the run had matched the list with the results.
                        nothing = _nothing_to_retry(run_id, approved)
                        stop_with(nothing)
                        raise nothing
                    # If the approved part has failed already, the others still wait for a later call.
                    ready = group.left & {approved} if approved in group.steps else group.left
                    pending += [part for name, part in group.steps.items() if name in ready]
                    go_on(group)
                for future in [future for future in active if future.done()]:
                    step = active.pop(future)
                    parts_of = groups[owning_step(step.name)] if is_part(step.name) else None
                    task_key = owned_keys.pop(step.name)
                    try:
                        verified = future.result()
                    except (UnsettledStep, ProviderRefused) as error:
                        # An unsettled step names a job that can still cost money.
                        if unsettled is None or isinstance(unsettled, ProviderRefused):
                            unsettled = error
                        continue
                    except _PartFailed as failed:
                        assert parts_of is not None
                        parts_of.left.discard(step.name)
                        parts_of.failed.add(step.name)
                        go_on(parts_of, failed.__cause__)
                        continue
                    if on_step_completed is not None and parts_of is None:
                        on_step_completed(
                            StepCompletion(
                                step=step.name,
                                task_key=task_key,
                                outputs=dict(verified),
                            )
                        )
                    outputs[step.name] = verified
                    if parts_of is not None:
                        parts_of.left.discard(step.name)
                        go_on(parts_of)
            if unsettled is not None:
                raise unsettled
        except _StepStopped as stopped:
            join_workers()  # The parts that run now can fail too, and the message names them all.
            raise self._part_failure(run_id, stopped.group) from stopped.__cause__
        except PipelineCancelled as cancelled:
            # A step that fails after this point does not replace the cancellation.
            with failure_lock:
                cause = failure
            if cause is not None and cause is not cancelled:
                raise cause from None
            raise
        finally:
            # The caller records the end of the run and releases the controller lock after this.
            join_workers()
