"""A durable local queue driven explicitly in the caller's process."""

from __future__ import annotations

import fcntl
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Generic, Literal

from pydantic import Field

from mivern_forge.execution._persistence import (
    MAX_METADATA_BYTES,
    DurableFiles,
    PersistenceUncertain,
)
from mivern_forge.execution.invocations import (
    Active,
    InvocationCancelled,
    InvocationContext,
    InvocationIntent,
    InvocationRecord,
    InvocationStatus,
    LogEntry,
    LogPage,
    ProviderError,
    ProviderHandle,
    ProviderObservation,
    RequestT,
    ResultT,
    Stopped,
    Succeeded,
    specialize_model,
)
from mivern_forge.pipeline.artifacts import Record, digest

_RECEIPTS = ("intent.json", "execution.json", "status.json", "cancel.json", "logs.json")


class _ExecutionClaim(InvocationRecord):
    handle: ProviderHandle
    intent_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")


class _Logs(Record):
    entries: tuple[LogEntry, ...] = Field(default=(), max_length=10000)


class QueuedLocalProvider(Generic[RequestT, ResultT]):
    """Queue typed work durably; only ``run`` may invoke the injected worker.

    Storage is POSIX-local. Cancellation and deadlines are cooperative, without
    hard termination. An execution claim is permanent, including after a process
    interruption; reconciliation never makes that invocation executable again.
    ``max_metadata_bytes`` bounds all receipt contents together per invocation.
    """

    def __init__(
        self,
        root: Path,
        *,
        request_model: type[RequestT],
        result_model: type[ResultT],
        worker_key: str,
        worker: Callable[[RequestT, InvocationContext], ResultT],
        max_metadata_bytes: int = MAX_METADATA_BYTES,
    ) -> None:
        if not 1 <= len(worker_key) <= 256:
            raise ValueError("Worker key must contain between 1 and 256 characters")
        for model in (request_model, result_model):
            if not issubclass(model, InvocationRecord) or any(
                model.model_config.get(key) != value
                for key, value in (("strict", True), ("frozen", True), ("extra", "forbid"))
            ):
                raise ValueError("Worker schemas must be strict frozen InvocationRecord models")
        if max_metadata_bytes < 1:
            raise ValueError("Metadata bound must be positive")
        self.root = root.resolve()
        self.request_model = request_model
        self.result_model = result_model
        self.worker_key = worker_key
        self.worker = worker
        self.max_metadata_bytes = max_metadata_bytes
        self._provider_id = "local:" + digest({"root": str(self.root), "worker_key": worker_key})
        self._files: dict[str, DurableFiles] = {}
        self._uncertain = False
        self._intent_model = specialize_model(InvocationIntent[RequestT], request_model)
        self._status_model = specialize_model(
            InvocationStatus[RequestT, ResultT], request_model, result_model
        )
        self._observation_model = specialize_model(ProviderObservation[ResultT], result_model)
        self._success_model = specialize_model(Succeeded[ResultT], result_model)

    @property
    def provider_id(self) -> str:
        return self._provider_id

    def _ensure_writable(self) -> None:
        if self._uncertain:
            raise PersistenceUncertain("Local provider storage is uncertain; no further mutations")
        try:
            for files in self._files.values():
                files.ensure_writable()
        except PersistenceUncertain:
            self._latch_uncertainty()
            raise

    def _latch_uncertainty(self) -> None:
        self._uncertain = True
        for files in self._files.values():
            files.latch_uncertainty()

    def _storage(self, handle: ProviderHandle) -> DurableFiles:
        ProviderHandle.model_validate_json(handle.model_dump_json())
        if handle.provider_id != self.provider_id:
            raise ValueError("Provider handle belongs to a different local provider")
        key = f"{handle.job_id}-{handle.invocation_id}"
        if key not in self._files:
            self._files[key] = DurableFiles(self.root / key, max_bytes=self.max_metadata_bytes)
        return self._files[key]

    def _handle(self, intent: InvocationIntent[RequestT]) -> ProviderHandle:
        return ProviderHandle(
            job_id=intent.job_id,
            invocation_id=intent.invocation_id,
            provider_id=self.provider_id,
            token=digest(intent.model_dump(mode="json")),
        )

    def _validate_intent(self, intent: InvocationIntent[RequestT]) -> InvocationIntent[RequestT]:
        checked = self._intent_model.model_validate_json(intent.model_dump_json())
        if not isinstance(intent.request, self.request_model):
            raise ValueError("Request does not use the configured request model")
        if checked.worker_key != self.worker_key:
            raise ValueError("Invocation worker key does not match this provider")
        return checked

    def _read(self, files: DurableFiles, name: str) -> bytes | None:
        try:
            return files.read(name)
        except OSError as error:
            self._latch_uncertainty()
            raise ProviderError("Local provider evidence could not be read") from error

    def _write(
        self, files: DurableFiles, name: str, payload: bytes, *, exclusive: bool = False
    ) -> None:
        self._ensure_writable()
        total = len(payload)
        for receipt in _RECEIPTS:
            if receipt != name:
                total += len(self._read(files, receipt) or b"")
        if total > self.max_metadata_bytes:
            raise ValueError("Total invocation metadata exceeds its byte bound")
        try:
            files.write(name, payload, exclusive=exclusive)
        except PersistenceUncertain:
            self._latch_uncertainty()
            raise

    def _owned(
        self, intent: InvocationIntent[RequestT], handle: ProviderHandle | None
    ) -> tuple[InvocationIntent[RequestT], ProviderHandle, DurableFiles, bool]:
        checked = self._validate_intent(intent)
        expected = self._handle(checked)
        if handle is not None and handle != expected:
            raise ValueError("Invocation handle identity or token mismatch")
        files = self._storage(expected)
        payload = self._read(files, "intent.json")
        if payload is None:
            return checked, expected, files, False
        queued = self._intent_model.model_validate_json(payload)
        if queued != checked:
            raise ValueError("Invocation already belongs to a different input or original deadline")
        return checked, expected, files, True

    def submit(
        self,
        intent: InvocationIntent[RequestT],
        accepted: Callable[[ProviderHandle], None],
    ) -> None:
        self._ensure_writable()
        checked, handle, files, exists = self._owned(intent, None)
        with files.lock("state.lock"):
            # Recheck after acquiring the lock, since another submitter may have queued it.
            checked, handle, files, exists = self._owned(checked, None)
            if not exists:
                self._write(
                    files, "intent.json", checked.model_dump_json().encode(), exclusive=True
                )
        try:
            accepted(handle)
        except PersistenceUncertain:
            self._latch_uncertainty()
            raise

    def _claim(self, files: DurableFiles, handle: ProviderHandle) -> _ExecutionClaim | None:
        payload = self._read(files, "execution.json")
        if payload is None:
            return None
        claim = _ExecutionClaim.model_validate_json(payload)
        if (
            claim.handle != handle
            or (claim.job_id, claim.invocation_id) != (handle.job_id, handle.invocation_id)
            or claim.intent_sha256 != handle.token
        ):
            raise ValueError("Execution claim ownership mismatch")
        return claim

    def _live(self, files: DurableFiles) -> bool:
        path = files.root / "execution.lock"
        if path.is_symlink():
            raise ValueError("Execution lock may not be a symlink")
        try:
            stream = path.open("rb")
        except FileNotFoundError:
            return False
        with stream:
            try:
                fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return True
            fcntl.flock(stream, fcntl.LOCK_UN)
        return False

    def _cancel_requested(self, files: DurableFiles, handle: ProviderHandle) -> bool:
        payload = self._read(files, "cancel.json")
        if payload is None:
            return False
        if ProviderHandle.model_validate_json(payload) != handle:
            raise ValueError("Cancellation marker ownership mismatch")
        return True

    def _status(
        self, files: DurableFiles, intent: InvocationIntent[RequestT], handle: ProviderHandle
    ) -> InvocationStatus[RequestT, ResultT] | None:
        payload = self._read(files, "status.json")
        if payload is None:
            return None
        status = self._status_model.model_validate_json(payload)
        if status.intent != intent or status.handle != handle:
            raise ValueError("Local provider receipt ownership mismatch")
        if isinstance(status.outcome, Succeeded) and status.outcome.ended_at >= intent.deadline:
            raise ValueError("Successful result exceeds the original invocation deadline")
        return status

    def _observe(
        self, files: DurableFiles, intent: InvocationIntent[RequestT], handle: ProviderHandle
    ) -> ProviderObservation[ResultT]:
        claim = self._claim(files, handle)
        status = self._status(files, intent, handle)
        if status is not None and not isinstance(status.outcome, Active):
            # A worker can claim and finish between the two independent atomic reads.
            if claim is None:
                claim = self._claim(files, handle)
            if claim is None and (
                status.outcome.state != "cancelled" or not self._cancel_requested(files, handle)
            ):
                raise ValueError(
                    "Terminal receipt has no exclusive execution claim or cancellation"
                )
            if self._live(files):
                return self._observation_model(
                    handle=handle,
                    outcome=Active(
                        state="running", detail="Terminal receipt awaits execution lock release"
                    ),
                )
            return self._observation_model(handle=handle, outcome=status.outcome)
        if claim is None:
            if status is not None:
                return self._observation_model(
                    handle=handle,
                    outcome=Active(
                        state="unknown", detail="Execution receipt has no exclusive claim"
                    ),
                )
            return self._observation_model(handle=handle, outcome=Active(state="pending"))
        if not self._live(files):
            return self._observation_model(
                handle=handle,
                outcome=Active(
                    state="unknown", detail="Execution claimed; no live owner or terminal receipt"
                ),
            )
        state: Literal["cancelling", "running"] = (
            "cancelling" if self._cancel_requested(files, handle) else "running"
        )
        return self._observation_model(handle=handle, outcome=Active(state=state))

    def reconcile(
        self, intent: InvocationIntent[RequestT], handle: ProviderHandle | None
    ) -> ProviderObservation[ResultT]:
        checked, expected, files, exists = self._owned(intent, handle)
        if not exists:
            return self._observation_model(
                handle=handle,
                outcome=Active(state="unknown", detail="No durable local acceptance evidence"),
            )
        return self._observe(files, checked, expected)

    def cancel(
        self, intent: InvocationIntent[RequestT], handle: ProviderHandle | None
    ) -> ProviderObservation[ResultT]:
        self._ensure_writable()
        checked, expected, files, exists = self._owned(intent, handle)
        if not exists:
            return self.reconcile(checked, handle)
        with files.lock("state.lock"):
            observation = self._observe(files, checked, expected)
            if not isinstance(observation.outcome, Active):
                return observation
            if not self._cancel_requested(files, expected):
                self._write(
                    files, "cancel.json", expected.model_dump_json().encode(), exclusive=True
                )
            if self._claim(files, expected) is None:
                self._save(
                    files,
                    checked,
                    expected,
                    Stopped(
                        state="cancelled",
                        detail="Cancelled before execution",
                        ended_at=datetime.now(UTC),
                    ),
                )
        return self._observe(files, checked, expected)

    def _save(
        self,
        files: DurableFiles,
        intent: InvocationIntent[RequestT],
        handle: ProviderHandle,
        outcome: Active | Succeeded[ResultT] | Stopped,
    ) -> None:
        status = self._status_model(
            intent=intent,
            handle=handle,
            outcome=outcome,
            cancel_requested=self._cancel_requested(files, handle),
        )
        self._write(files, "status.json", status.model_dump_json().encode())

    def _logs(self, files: DurableFiles) -> _Logs:
        payload = self._read(files, "logs.json")
        logs = _Logs.model_validate_json(payload) if payload is not None else _Logs()
        if any(entry.sequence != index for index, entry in enumerate(logs.entries, start=1)):
            raise ValueError("Local log sequence is not contiguous")
        return logs

    def logs(
        self,
        intent: InvocationIntent[RequestT],
        handle: ProviderHandle,
        *,
        after: int = 0,
        limit: int = 100,
    ) -> LogPage:
        if type(after) is not int or after < 0 or type(limit) is not int or not 1 <= limit <= 1000:
            raise ValueError("Log cursor must be nonnegative and limit between 1 and 1000")
        _, _, files, exists = self._owned(intent, handle)
        if not exists:
            raise ProviderError("No durable local acceptance evidence")
        entries = self._logs(files).entries[after : after + limit]
        return LogPage(entries=entries, next_sequence=entries[-1].sequence if entries else after)

    def result(self, intent: InvocationIntent[RequestT], handle: ProviderHandle) -> ResultT:
        observation = self.reconcile(intent, handle)
        if not isinstance(observation.outcome, Succeeded):
            raise ProviderError("Local invocation has no verified successful result")
        return self.result_model.model_validate_json(observation.outcome.result.model_dump_json())

    def run(self, handle: ProviderHandle) -> ProviderObservation[ResultT]:
        """Execute an accepted invocation at most once, retaining its claim forever.

        Ordinary worker failures are recorded and re-raised. Process interruptions
        leave the claim unresolved. Failed error reporting never replaces the
        original worker exception.
        """
        self._ensure_writable()
        files = self._storage(handle)
        payload = self._read(files, "intent.json")
        if payload is None:
            raise ProviderError("Cannot run an invocation without durable acceptance")
        intent = self._intent_model.model_validate_json(payload)
        intent, handle, files, _ = self._owned(intent, handle)
        with files.lock("execution.lock"):
            with files.lock("state.lock"):
                previous = self._status(files, intent, handle)
                unclaimed = previous is None and self._claim(files, handle) is None
                if unclaimed:
                    claim = _ExecutionClaim(
                        job_id=handle.job_id,
                        invocation_id=handle.invocation_id,
                        handle=handle,
                        intent_sha256=handle.token,
                    )
                    self._write(
                        files, "execution.json", claim.model_dump_json().encode(), exclusive=True
                    )
                    self._save(files, intent, handle, Active(state="running"))
            if unclaimed:
                self._execute(files, intent, handle)
        return self._observe(files, intent, handle)

    def _execute(
        self, files: DurableFiles, intent: InvocationIntent[RequestT], handle: ProviderHandle
    ) -> None:
        cancelled: InvocationCancelled | None = None
        log_error: Exception | None = None

        def check_cancelled() -> None:
            nonlocal cancelled
            self._ensure_writable()
            if datetime.now(UTC) >= intent.deadline:
                cancelled = InvocationCancelled("Original absolute invocation deadline elapsed")
            elif self._cancel_requested(files, handle):
                cancelled = InvocationCancelled("Worker acknowledged cancellation")
            if cancelled is not None:
                raise cancelled

        def log(message: str) -> None:
            nonlocal log_error
            try:
                self._ensure_writable()
                with files.lock("state.lock"):
                    entries = self._logs(files).entries
                    entry = LogEntry(sequence=len(entries) + 1, message=message)
                    payload = _Logs(entries=(*entries, entry)).model_dump_json().encode()
                    self._write(files, "logs.json", payload)
            except Exception as error:
                log_error = error
                raise

        try:
            check_cancelled()
            result = self.worker(
                intent.request, InvocationContext(log=log, check_cancelled=check_cancelled)
            )
            self._ensure_writable()
            if log_error is not None:
                raise log_error
            if cancelled is not None:
                raise cancelled
            if datetime.now(UTC) >= intent.deadline:
                raise InvocationCancelled(
                    "Original absolute invocation deadline elapsed after work"
                )
            if not isinstance(result, self.result_model):
                raise ValueError("Worker result does not use the configured result model")
            result = self.result_model.model_validate_json(result.model_dump_json(warnings="error"))
            if (result.job_id, result.invocation_id) != (intent.job_id, intent.invocation_id):
                raise ValueError("Worker result identity mismatch")
        except InvocationCancelled as error:
            try:
                self._finish(
                    files,
                    intent,
                    handle,
                    Stopped(state="cancelled", detail=str(error), ended_at=datetime.now(UTC)),
                )
            except BaseException as reporting_error:
                error.add_note(f"Could not persist cancellation acknowledgement: {reporting_error}")
                raise error from reporting_error
        except PersistenceUncertain:
            self._latch_uncertainty()
            raise
        except Exception as error:
            detail = f"{type(error).__name__}: {error}"
            if len(detail) > 4096:
                detail = (
                    f"{type(error).__name__}: Worker failed; error detail exceeds metadata bound"
                )
            try:
                self._finish(
                    files,
                    intent,
                    handle,
                    Stopped(state="failed", detail=detail, ended_at=datetime.now(UTC)),
                )
            except BaseException as reporting_error:
                error.add_note(f"Could not persist worker failure: {reporting_error}")
                raise error from reporting_error
            raise
        else:
            self._finish(
                files,
                intent,
                handle,
                self._success_model(result=result, ended_at=datetime.now(UTC)),
            )

    def _finish(
        self,
        files: DurableFiles,
        intent: InvocationIntent[RequestT],
        handle: ProviderHandle,
        outcome: Succeeded[ResultT] | Stopped,
    ) -> None:
        self._ensure_writable()
        with files.lock("state.lock"):
            if isinstance(outcome, Succeeded) and datetime.now(UTC) >= intent.deadline:
                outcome = Stopped(
                    state="cancelled",
                    detail="Original absolute invocation deadline elapsed before result commit",
                    ended_at=datetime.now(UTC),
                )
            self._save(files, intent, handle, outcome)
