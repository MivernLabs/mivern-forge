"""Follow the job of one remote attempt to its end.

The state of an attempt is its row. A follower keeps only what one process needs between two looks
at the provider, so a later Forge process goes on with a new follower for the same row.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Literal

from mivern_forge.compute.acceptance import (
    ReceiptAcceptance,
    TerminalEvidence,
    accept_receipt,
    read_outcome,
    retry_class,
)
from mivern_forge.compute.records import AttemptIdentity, ComputeRequest, Outcome
from mivern_forge.compute.remote import (
    FileLocation,
    JobNotStarted,
    JobStatus,
    ProviderRefused,
    ProviderUnavailable,
    RemoteJob,
    RemoteTarget,
    generations,
)
from mivern_forge.compute.steps import AttemptEnd
from mivern_forge.pipeline.artifacts import Producer
from mivern_forge.pipeline.operations import Port
from mivern_forge.pipeline.state import CancelReason, Location, OpenAttempt

# How long Forge looks for a job whose ID it does not have, from the start of the attempt.
LOOKUP_SECONDS = 60.0
# How long the provider can be silent after the deadline before Forge stops waiting.
SILENCE_SECONDS = 600.0
# How long a job can go on after the provider took the request to stop it.
STOP_SECONDS = 600.0
# For a provider that does not end jobs itself. How long after max_queue_time the start of a worker
# can take to show up, and how long Forge waits for the end of a job that saved its receipt.
START_SECONDS = 60.0
GONE_SECONDS = 60.0
# How soon Forge acts on Ctrl-C or a cancel request.
SLICE_SECONDS = 0.25
_FIRST_POLL_SECONDS = 0.5
_MAX_POLL_SECONDS = 15.0


class LostJob(RuntimeError):
    """Forge cannot follow an attempt any further, and its job can still run."""

    def __init__(self, status: Literal["unresolved", "unknown"], message: str) -> None:
        super().__init__(message)
        self.status = status


@dataclass(frozen=True)
class AttemptRecords:
    """What the generations of an attempt left in a file location."""

    receipts: tuple[ReceiptAcceptance, ...]
    outcomes: tuple[Outcome, ...]
    outcome_unknown: bool

    @property
    def accepted(self) -> ReceiptAcceptance | None:
        return next((item for item in self.receipts if item.state == "accepted"), None)


class _WatchedFiles:
    """Remember what kept a file from being read. The receipt checks report it like a missing file."""

    def __init__(self, files: FileLocation) -> None:
        self._files = files
        self.problem: ProviderUnavailable | ProviderRefused | None = None
        self.kind = files.kind
        self.identity = files.identity
        self.settle_seconds = files.settle_seconds
        self.upload = files.upload
        self.download = files.download
        self.remove = files.remove

    def list(self, path: str) -> dict[str, int]:
        try:
            return self._files.list(path)
        except (ProviderUnavailable, ProviderRefused) as error:
            self.problem = error
            raise

    def read(self, path: str) -> bytes | None:
        try:
            return self._files.read(path)
        except (ProviderUnavailable, ProviderRefused) as error:
            self.problem = error
            raise


def read_records(
    files: FileLocation,
    identity: AttemptIdentity,
    request: ComputeRequest,
    *,
    outputs: Mapping[str, Port],
    producer: Producer,
) -> AttemptRecords:
    """Read what every generation of an attempt left. ``identity`` can name any of them.

    Raise ProviderUnavailable or ProviderRefused if the location does not let Forge read them.
    """
    watched = _WatchedFiles(files)
    receipts, outcomes, outcome_unknown = [], [], False
    for generation in generations(watched, identity.execution_key):
        attempt = identity.model_copy(update={"generation": generation})
        receipt = accept_receipt(watched, attempt, request, outputs=outputs, producer=producer)
        receipts.append(receipt)
        if receipt.state == "accepted":
            break
        outcome = read_outcome(watched, attempt)
        if outcome.record is not None:
            outcomes.append(outcome.record)
        outcome_unknown = outcome_unknown or outcome.state == "unknown"
        if watched.problem is not None:
            raise watched.problem
    return AttemptRecords(tuple(receipts), tuple(outcomes), outcome_unknown)


class JobFollower:
    """Watch one attempt. The caller calls ``advance`` until it returns an end.

    ``save_id`` and ``save_cancel_reason`` have to save before they return. ``observe`` gets each
    status of the provider, and ``notify`` what a person has to know. ``clock`` measures waits in
    seconds, and ``now`` is the time that the limits of the attempt refer to.
    """

    def __init__(
        self,
        target: RemoteTarget,
        attempt: OpenAttempt,
        *,
        save_id: Callable[[str, str], None],
        save_cancel_reason: Callable[[CancelReason], None],
        observe: Callable[[str], None],
        notify: Callable[[str], None],
        clock: Callable[[], float] = lambda: time.monotonic(),
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self.attempt = attempt
        # Why the last look did not say how the job is doing, if it did not.
        self.silence: str | None = None
        self.running = False
        self._files_read = False
        self._target = target
        self._save_id = save_id
        self._save_cancel_reason = save_cancel_reason
        self._observe = observe
        self._notify = notify
        self._clock = clock
        self._now = now
        self._ids = dict(attempt.provider_ids)
        self._found: tuple[str, ...] = ()
        self._cancel_reason = attempt.cancel_reason
        self._cancel_sent_at: float | None = None
        # When the provider first agreed to stop the job, whoever wanted it.
        self._stopping_since: float | None = None
        self._interval = _FIRST_POLL_SECONDS
        self._next_look = 0.0
        self._heard_at, self._told = clock(), False
        self._ended_at = attempt.ended_at
        # Nothing else ends a job that Forge does not find here, so a new process looks again.
        self._looking_since = attempt.created_at if target.provider_ends_jobs else now()
        # Why Forge stopped a job that it did not cancel.
        self._stop_message: str | None = None
        # The end with a receipt, while Forge waits until the job is gone.
        self._finished: AttemptEnd | None = None
        self._gone_by = 0.0
        operation = attempt.operation
        self._request = ComputeRequest.model_validate_json(attempt.request_json)
        self._outputs = {n: Port.model_validate(port) for n, port in operation["outputs"].items()}
        self._producer = Producer(
            operation=operation["operation"],
            code_sha256=operation["code_sha256"],
            environment_sha256=operation["environment_sha256"],
            task_key=attempt.task_key,
        )

    @property
    def names(self) -> str:
        """What a person needs to find the job at the provider."""
        ids = ", ".join(f"{kind} {value}" for kind, value in self._ids.items())
        return f"{ids or 'no provider ID'}, execution key {self.attempt.attempt_id}"

    def submit(self, job: RemoteJob) -> None:
        """Start the job. A lost answer is no failure, because the provider can have the job.

        JobNotStarted, or any other error without an ID, means that the provider has nothing that
        could run.
        """
        try:
            self._target.provider.submit(job, self._keep_id, self._notify)
        except JobNotStarted:
            raise
        except ProviderUnavailable as error:
            self._notify(
                f"The provider did not confirm the start of the job ({self.names}). {error}"
            )
        except Exception as error:
            if not self._ids:
                raise
            # The provider has at least an app, so the job can exist.
            self._notify(
                f"The provider did not confirm the start of the job ({self.names}). {error}"
            )
        if not self._target.provider_ends_jobs:
            # The search for a machine can take longer than the time to look for a job.
            self._looking_since = self._now()

    def cancel(self, reason: CancelReason) -> None:
        """Ask the provider to stop the job. The next look sends the request."""
        if self._cancel_reason is None and self._finished is None:
            self._cancel_reason = reason
            self._save_cancel_reason(reason)
            self._next_look = 0.0

    def advance(self) -> AttemptEnd | None:
        """Look at the job if it is time to, and return how the attempt ended.

        Raise LostJob if Forge has to stop before it knows the end.
        """
        if self._clock() < self._next_look:
            return None
        self.silence, self.running, self._files_read = None, False, False
        self._next_look = self._clock() + self._interval
        self._interval = min(self._interval * 1.5, _MAX_POLL_SECONDS)
        try:
            end = self._look() if self._finished is None else self._wait_until_gone(self._finished)
        except ProviderUnavailable as error:
            return self._keep_silence(str(error))
        if self.silence is None:
            self._heard_at, self._told = self._clock(), False
        return end

    def _look(self) -> AttemptEnd | None:
        """Apply the order of checks once."""
        provider = self._target.provider
        # A location that cannot be read must not keep a job alive that has to stop.
        if self._cancel_reason is not None and self._cancel_sent_at is None:
            if not self._ids:
                problem = self._find_job()
                if self.silence is not None:
                    return self._keep_silence(self.silence)
                if self._found and not self._ids:
                    raise LostJob("unresolved", f"{problem} ({self.names})")
            if self._ids:
                provider.cancel(self._ids)
            self._cancel_sent_at = self._clock()
            self._note_stop()
        unread: Exception | None = None
        try:
            same_files = same_storage(self._target, self.attempt.location)
            if same_files and (end := self._accepted(self._records())) is not None:
                return self._finish(end)
            self._files_read = True
        except Exception as error:  # noqa: BLE001 - the job has to stop at its deadline anyway
            unread = error  # Forge reads the files again when the job has ended.

        try:
            status = self._status()
        except LostJob:
            if unread is None:
                raise
            raise unread from None  # The files can hold the receipt of a job without an ID.
        if status is None:
            return None
        if status.status == "cancelled" and self._can_still_start():
            return None
        self._observe(status.status)
        ends_jobs = self._target.provider_ends_jobs
        if status.status == "unknown":
            if not ends_jobs and self._cancel_sent_at is None and self._past_deadline():
                self.cancel("deadline")
                self.silence = status.provider
                return None
            return self._keep_silence(status.provider)
        if status.status not in ("exited", "timed_out", "cancelled"):
            self.running = True
            if status.status == "cancelling":
                self._note_stop()
            if self._stopping_since is None and self._past_deadline():
                self.cancel("deadline")
            elif not ends_jobs and status.status == "queued":
                self._stop_late_job()
            since = self._stopping_since
            if since is not None and self._clock() - since >= STOP_SECONDS:
                raise LostJob(
                    "unknown",
                    f"The provider took the request to stop the job, but {STOP_SECONDS / 60:.0f} "
                    f"minutes later the job still shows as active ({self.names})",
                )
            return None
        if self._ended_at is None:
            self._ended_at = self._now()
            self._interval = _FIRST_POLL_SECONDS  # The last upload shows up soon.
        try:
            if not same_storage(self._target, self.attempt.location):
                message = (
                    f"The storage {self.attempt.location} was deleted or created again, so the "
                    "files of the attempt are gone"
                )
                return AttemptEnd(None, "unknown", message)
            # The job can have saved its receipt after the look above.
            records = self._records()
        except ProviderUnavailable:
            raise
        except Exception as error:  # noqa: BLE001 - a refusal does not change that the job has ended
            self.silence = str(error)
            message = f"The job ended, but Forge cannot read its files. {error}"
            return AttemptEnd(None, "unknown", message)
        if (end := self._accepted(records)) is not None:
            return self._finish(end)
        wait = self._settle_seconds
        if wait is None:
            message = (
                "The job ended without a receipt, and Forge does not know how long an upload to "
                f"this storage can take. The provider said: {status.provider}"
            )
            return AttemptEnd(None, "unknown", message)
        left = wait - (self._now() - self._ended_at).total_seconds()
        if left > 0:
            self._next_look = min(self._next_look, self._clock() + left)
            return None
        return self._classify(records, status)

    @property
    def _settle_seconds(self) -> float | None:
        saved = self.attempt.settle_seconds
        return self._target.files.settle_seconds if saved is None else saved

    def _records(self) -> AttemptRecords:
        attempt = self.attempt
        identity = AttemptIdentity(
            run_id=attempt.run_id,
            step=attempt.step,
            result_key=attempt.task_key,
            execution_key=attempt.attempt_id,
            generation="0" * 12,
        )
        return read_records(
            self._target.files,
            identity,
            self._request,
            outputs=self._outputs,
            producer=self._producer,
        )

    def _accepted(self, records: AttemptRecords) -> AttemptEnd | None:
        accepted = records.accepted
        if accepted is None:
            return None
        return AttemptEnd(accepted.receipt, None, "")

    def _finish(self, end: AttemptEnd) -> AttemptEnd | None:
        """Stop what is left of a job that saved its receipt, which is the last file it uploads."""
        if self._target.provider_ends_jobs:
            self._stop_finished_job()
            return end
        if not self._ids or self._ended_at is not None:
            return end
        self._finished = end
        self._gone_by = self._clock() + GONE_SECONDS
        self._interval = _FIRST_POLL_SECONDS
        return self._wait_until_gone(end)

    def _wait_until_gone(self, end: AttemptEnd) -> AttemptEnd | None:
        """Return the end once the job is gone, or after ``GONE_SECONDS`` with a warning."""
        try:
            # After a cancel request, a provider that does not end jobs stops what it still finds.
            status = self._target.provider.status(self._ids, True)
            if status.status in ("exited", "cancelled"):
                return end
            problem = status.provider
        except Exception as error:  # noqa: BLE001 - the result counts, whatever the provider says
            problem = str(error)
        if self._clock() < self._gone_by:
            return None
        self._warn_about_finished_job(problem)
        return end

    def _warn_about_finished_job(self, problem: str) -> None:
        self._notify(
            f"The step finished, but Forge could not stop its job ({self.names}). It can cost "
            f"money until its time limit. {problem}"
        )

    def _stop_late_job(self) -> None:
        """Stop a job whose worker did not start in time, because the user pays while it waits."""
        start_by = self.attempt.start_by
        if start_by is None or self._now() < start_by + timedelta(seconds=START_SECONDS):
            return
        self._stop_message = (
            "The worker did not start within max_queue_time, so Forge stopped the job. A longer "
            "one gives it more time"
        )
        self._target.provider.cancel(self._ids)
        self._note_stop()

    def _note_stop(self) -> None:
        if self._stopping_since is None:
            self._stopping_since = self._clock()

    def _can_still_start(self) -> bool:
        """Say whether a request to start the job can still be on its way after a cancel.

        A Forge process that was killed can have sent it, after it saved the first ID.
        """
        sent, target = self._cancel_sent_at, self._target
        if target.provider_ends_jobs or not self._ids or target.provider.job_kind in self._ids:
            return False
        return sent is not None and self._clock() - sent < LOOKUP_SECONDS

    def _stop_finished_job(self) -> None:
        stopped = self._ended_at is not None or self._cancel_sent_at is not None
        if not self._ids or stopped:
            return
        try:
            self._target.provider.cancel(self._ids)
        except Exception as error:  # noqa: BLE001 - the result counts, whatever the provider says
            self._warn_about_finished_job(str(error))

    def _status(self) -> JobStatus | None:
        """Ask for the status, or look for a job whose ID Forge does not have."""
        provider = self._target.provider
        if self._cancel_sent_at is not None:
            if not self._ids:  # Forge saves the first ID before a job can exist.
                return JobStatus("cancelled", "The provider has no job")
            return provider.status(self._ids, True)
        if provider.job_kind not in self._ids and (problem := self._find_job()) is not None:
            if self._past_deadline():
                self.cancel("deadline")
                return None
            if self.silence is not None and not self._target.provider_ends_jobs:
                raise ProviderUnavailable(problem)  # The user pays for a job that Forge gives up.
            age = (self._now() - self._looking_since).total_seconds()
            if age >= LOOKUP_SECONDS:
                raise LostJob("unresolved", f"{problem} ({self.names})")
            return None
        return provider.status(self._ids, False)

    def _find_job(self) -> str | None:
        """Save the ID of the one job of the attempt, or say why there is none."""
        provider = self._target.provider
        try:
            found = self._found = provider.lookup(self.attempt.attempt_id)
        except ProviderUnavailable as error:
            self.silence = str(error)
            return f"Forge could not look for the job. {error}"
        if len(found) == 1:
            self._keep_id(provider.job_kind, found[0])
            return None
        if found:
            return f"The provider has {len(found)} jobs for one attempt: {', '.join(found)}"
        return "Forge found no job. One that has not started yet can still show up"

    def _keep_id(self, kind: str, value: str) -> None:
        self._save_id(kind, value)
        self._ids[kind] = value

    def _past_deadline(self) -> bool:
        deadline = self.attempt.deadline
        return deadline is not None and self._now() >= deadline

    def _keep_silence(self, problem: str) -> AttemptEnd | None:
        """Keep an attempt that Forge cannot see now. A missing answer is no failure."""
        self.silence = problem
        if self.attempt.ended:
            if self._files_read:
                self.silence = None  # The files are all that an ended job left.
            return AttemptEnd(None, "unknown", self.attempt.error or problem)
        silent = self._clock() - self._heard_at
        if self._past_deadline() and silent >= SILENCE_SECONDS:
            raise LostJob("unknown", f"The provider does not say how the job ended. {problem}")
        if not self._told:
            self._told = True
            self._notify(f"Forge cannot see the job of the step now and keeps trying. {problem}")
        return None

    def _classify(self, records: AttemptRecords, status: JobStatus) -> AttemptEnd:
        failure = retry_class(
            TerminalEvidence(
                receipts=records.receipts,
                cancel_reason=self._cancel_reason,
                provider_timed_out=status.status == "timed_out",
                outcomes=records.outcomes,
                outcome_unknown=records.outcome_unknown,
                provider_lost_result=status.result_lost,
                provider_succeeded=status.succeeded,
            )
        )
        outcome = max(
            records.outcomes, key=lambda item: (item.finished_at, item.generation), default=None
        )
        reason = next((item.reason for item in records.receipts if item.reason is not None), None)
        if self._cancel_reason == "deadline":
            message = "The step reached its deadline, and Forge stopped the job"
        elif outcome is not None and failure == outcome.outcome_class:
            message = outcome.message
        else:
            message = (
                self._stop_message
                or reason
                or f"The job ended without a receipt. The provider said: {status.provider}"
            )
        return AttemptEnd(None, failure, message, outcome)


def same_storage(target: RemoteTarget, location: Location) -> bool:
    """Say whether the saved storage still exists and was not created again."""
    try:
        return target.location == location
    except ValueError:  # The provider answered that it has no such storage.
        return False


def follow_jobs(
    followers: Iterable[JobFollower],
    *,
    check: Callable[[], None],
    reason: Callable[[Exception], CancelReason],
    finish: Callable[[OpenAttempt, AttemptEnd | LostJob], Exception | None],
) -> Exception | None:
    """Follow jobs until Forge knows the end of each, and return the error that stopped them.

    An exception from ``check``, or one that ``finish`` returns, cancels the jobs that are left for
    its ``reason``. A KeyboardInterrupt leaves them running. So does an error of the provider, such
    as a login that expired, because it says nothing about the job.
    """
    left = list(followers)
    stopped: Exception | None = None

    def stop(error: Exception) -> None:
        nonlocal stopped
        if stopped is None:
            stopped = error
            for follower in left:
                follower.cancel(reason(error))

    while left:
        if stopped is None:
            try:
                check()
            except Exception as error:  # noqa: BLE001 - the caller gets it after the jobs have ended
                stop(error)
        for follower in tuple(left):
            end: AttemptEnd | LostJob | None
            try:
                end = follower.advance()
            except LostJob as lost:
                end = lost
            except Exception as error:  # noqa: BLE001 - the job goes on, whatever this process meets
                end = LostJob("unknown", f"Forge cannot follow the job. {error} ({follower.names})")
                end.__cause__ = error
            if end is not None:
                left.remove(follower)
                if (failure := finish(follower.attempt, end)) is not None:
                    stop(failure)
        if left:
            time.sleep(SLICE_SECONDS)
    return stopped
