"""Durable receipt-only invocation ownership, composed with an optional Modal transport."""

from __future__ import annotations

import hashlib
import sys
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from threading import Event, Lock
from typing import Generic, Literal, Self, TypeVar

from pydantic import ConfigDict, Field, model_validator

from mivern_forge.execution._modal_contracts import (
    AppEvidence,
    AppIdentity,
    ModalBinding,
    ModalInvocationOwnership,
    ModalTransport,
    WorkerEnvelope,
    WorkerReceipt,
    WorkerSucceeded,
    control_relative_path,
    log_relative_path,
    stable_handle,
    validate_receipt,
)
from mivern_forge.execution._persistence import DurableFiles, PersistenceUncertain
from mivern_forge.execution.invocations import (
    Active,
    InvocationIntent,
    InvocationRecord,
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
from mivern_forge.pipeline.artifacts import SHA256, Record, digest

_TransportResultT = TypeVar("_TransportResultT")


def _transport_call(operation: Callable[[], _TransportResultT]) -> _TransportResultT:
    try:
        return operation()
    except Exception as error:
        raise ProviderError(f"{type(error).__name__}: {error}"[:4096]) from error


class _Journal(Record, Generic[RequestT]):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    envelope: WorkerEnvelope[RequestT]
    launch_claimed: bool = False
    app: AppIdentity | None = None
    call_id: str | None = Field(default=None, pattern=r"^fc-[A-Za-z0-9_-]+$")
    cancel_requested: bool = False
    terminal_sha256: str | None = Field(default=None, pattern=SHA256)
    quiet_evidence: AppEvidence | None = None
    last_error: str = Field(default="", max_length=4096)

    @model_validator(mode="after")
    def ordered_evidence(self) -> Self:
        if self.app is not None and not self.launch_claimed:
            raise ValueError("App evidence requires a permanent launch claim")
        if self.call_id is not None and self.app is None:
            raise ValueError("Call evidence requires the owned app and Volume")
        if self.terminal_sha256 is not None and self.app is None:
            raise ValueError("Terminal evidence requires the owned app and Volume")
        if self.quiet_evidence is not None:
            if (
                self.app is None
                or self.quiet_evidence.app_id != self.app.app_id
                or not self.quiet_evidence.quiet
            ):
                raise ValueError("Quiescence requires exact owned STOPPED app and zero tasks")
            if self.terminal_sha256 is None and not self.cancel_requested:
                raise ValueError("Terminal quiescence requires a worker receipt or cancellation")
        return self


class ModalInvocationProvider(Generic[RequestT, ResultT]):
    """Never resubmit an existing intent, even when launch acceptance is unknown.

    Journals and locks belong on local POSIX storage. Artifact bytes stay on the
    configured mounted Volume. Network authorization belongs to the transport;
    this provider does not create clients, provider resources or background jobs.
    """

    def __init__(
        self,
        root: Path,
        *,
        request_model: type[RequestT],
        result_model: type[ResultT],
        worker_key: str,
        transport: ModalTransport,
    ) -> None:
        for model in (request_model, result_model):
            if any(
                model.model_config.get(key) != value
                for key, value in (("strict", True), ("frozen", True), ("extra", "forbid"))
            ):
                raise ValueError("Invocation schemas must be strict and frozen")
        self.root = root.resolve()
        self.request_model = request_model
        self.result_model = result_model
        self.worker_key = worker_key
        self.transport = transport
        self.binding = ModalBinding.model_validate_json(transport.binding.model_dump_json())
        if self.binding.worker_key != worker_key:
            raise ValueError("Modal binding and provider worker keys differ")
        self._provider_id = "modal:" + digest(
            {"root": str(self.root), "worker_key": worker_key, "binding_sha256": self.binding.key}
        )
        self._files: dict[str, DurableFiles] = {}
        self._uncertain = False
        self._envelope_model = specialize_model(WorkerEnvelope[RequestT], request_model)
        self._journal_model = specialize_model(_Journal[RequestT], request_model)
        self._receipt_model = specialize_model(WorkerReceipt[ResultT], result_model)
        self._observation_model = specialize_model(ProviderObservation[ResultT], result_model)
        self._success_model = specialize_model(Succeeded[ResultT], result_model)

    @property
    def provider_id(self) -> str:
        return self._provider_id

    def owned_invocation(
        self, *, job_id: str, invocation_id: str
    ) -> ModalInvocationOwnership[RequestT] | None:
        """Read one bounded atomic journal snapshot without locking or mutating it.

        Safe to call from transport admission while submission holds the journal
        lock. This projects ownership evidence, not launch or network authority.
        """
        identity = InvocationRecord(job_id=job_id, invocation_id=invocation_id)
        files = DurableFiles(
            self.root / f"{identity.job_id}-{identity.invocation_id}",
            max_bytes=self.binding.limits.max_control_bytes,
        )
        payload = files.read("journal.json")
        if payload is None:
            return None
        journal = self._journal_model.model_validate_json(payload)
        intent = journal.envelope.intent
        if (intent.job_id, intent.invocation_id) != (job_id, invocation_id):
            raise ValueError("Modal journal does not own the requested invocation")
        if journal.envelope != self._envelope(intent):
            raise ValueError("Modal journal owns different intent or placement")
        model = specialize_model(ModalInvocationOwnership[RequestT], self.request_model)
        return model(
            envelope=journal.envelope,
            launch_claimed=journal.launch_claimed,
            app=journal.app,
            call_id=journal.call_id,
        )

    def _latch_uncertainty(self) -> None:
        self._uncertain = True
        for files in self._files.values():
            files.latch_uncertainty()

    def _ensure_writable(self) -> None:
        if self._uncertain:
            raise PersistenceUncertain("Modal journal uncertainty requires external inspection")
        try:
            for files in self._files.values():
                files.ensure_writable()
        except PersistenceUncertain:
            self._latch_uncertainty()
            raise

    def _handle_failure(self, error: BaseException) -> None:
        if isinstance(error, (PersistenceUncertain, OSError)) or not isinstance(error, Exception):
            self._latch_uncertainty()

    def _envelope(self, intent: InvocationIntent[RequestT]) -> WorkerEnvelope[RequestT]:
        if self.transport.binding != self.binding:
            raise ValueError("Modal transport binding changed")
        if not isinstance(intent.request, self.request_model):
            raise ValueError("Request must use the configured concrete schema")
        handle = stable_handle(intent, self.binding, provider_id=self.provider_id)
        envelope = self._envelope_model(intent=intent, handle=handle, binding=self.binding)
        return self._envelope_model.model_validate_json(envelope.model_dump_json())

    def _storage(self, envelope: WorkerEnvelope[RequestT]) -> DurableFiles:
        key = f"{envelope.handle.job_id}-{envelope.handle.invocation_id}"
        if key not in self._files:
            self._files[key] = DurableFiles(
                self.root / key, max_bytes=self.binding.limits.max_control_bytes
            )
        return self._files[key]

    def _load(
        self, files: DurableFiles, envelope: WorkerEnvelope[RequestT]
    ) -> _Journal[RequestT] | None:
        payload = files.read("journal.json")
        if payload is None:
            return None
        journal = self._journal_model.model_validate_json(payload)
        if journal.envelope != envelope:
            raise ValueError("Modal journal owns different intent or placement")
        return journal

    def _write(
        self, files: DurableFiles, journal: _Journal[RequestT], *, exclusive: bool = False
    ) -> None:
        self._ensure_writable()
        try:
            files.write("journal.json", journal.model_dump_json().encode(), exclusive=exclusive)
        except BaseException:
            self._latch_uncertainty()
            raise

    def _replace(self, journal: _Journal[RequestT], **changes: object) -> _Journal[RequestT]:
        values = journal.model_dump(mode="python")
        values.update(changes)
        return self._journal_model.model_validate(values)

    def _owned(
        self, intent: InvocationIntent[RequestT], handle: ProviderHandle | None
    ) -> tuple[WorkerEnvelope[RequestT], DurableFiles, _Journal[RequestT] | None]:
        envelope = self._envelope(intent)
        if handle is not None and handle != envelope.handle:
            raise ValueError("Modal handle does not own this invocation")
        files = self._storage(envelope)
        return envelope, files, self._load(files, envelope)

    def _accept(self, accepted: Callable[[ProviderHandle], None], handle: ProviderHandle) -> None:
        try:
            accepted(handle)
        except BaseException:
            # The controller callback may have been interrupted during durable publication.
            self._latch_uncertainty()
            raise

    def submit(
        self, intent: InvocationIntent[RequestT], accepted: Callable[[ProviderHandle], None]
    ) -> None:
        self._ensure_writable()
        envelope, files, _ = self._owned(intent, None)
        try:
            with files.lock("state.lock"):
                previous = self._load(files, envelope)
                if previous is not None:
                    self._accept(accepted, envelope.handle)
                    return
                journal = self._journal_model(envelope=envelope)
                self._write(files, journal, exclusive=True)
                self._accept(accepted, envelope.handle)
                journal = self._replace(journal, launch_claimed=True)
                self._write(files, journal)
                callbacks_closed = Event()
                callback_lock = Lock()

                def check_history() -> None:
                    self._ensure_writable()
                    try:
                        current = self._load(files, envelope)
                    except (OSError, ValueError):
                        self._latch_uncertainty()
                        raise
                    if current != journal:
                        self._latch_uncertainty()
                        raise ValueError("Modal submission callback lost journal ownership")

                def check_callback() -> None:
                    if callbacks_closed.is_set():
                        raise ValueError("Modal submission callbacks are closed")
                    check_history()

                def app_started(identity: AppIdentity) -> None:
                    nonlocal journal
                    with callback_lock:
                        check_callback()
                        identity = AppIdentity.model_validate_json(identity.model_dump_json())
                        if journal.app is not None:
                            if journal.app != identity:
                                raise ValueError("An owned Modal app identity is immutable")
                            return
                        journal = self._replace(journal, app=identity)
                        self._write(files, journal)

                def call_submitted(call_id: str) -> None:
                    nonlocal journal
                    with callback_lock:
                        check_callback()
                        if journal.app is None:
                            raise ValueError("Persist the owned app before the function call")
                        if journal.call_id is not None:
                            if journal.call_id != call_id:
                                raise ValueError("An owned Modal call identity is immutable")
                            return
                        journal = self._replace(journal, call_id=call_id)
                        self._write(files, journal)

                try:
                    try:
                        self.transport.submit(
                            envelope.model_dump_json(),
                            app_started=app_started,
                            call_submitted=call_submitted,
                        )
                    finally:
                        # Close before waiting on an in-flight SDK callback so a
                        # queued callback cannot enter after transport submission exits.
                        callbacks_closed.set()
                    with callback_lock:
                        check_history()
                        if journal.app is None or journal.call_id is None:
                            raise ProviderError(
                                "Modal submission returned without persisted app/call IDs"
                            )
                except BaseException as error:
                    with callback_lock:
                        if not self._uncertain:
                            try:
                                check_history()
                                journal = self._replace(journal, last_error=self._describe(error))
                                self._write(files, journal)
                            finally:
                                reporting_error = sys.exception()
                                if reporting_error is not None and reporting_error is not error:
                                    error.add_note(
                                        "Could not record Modal submission uncertainty: "
                                        f"{reporting_error}"
                                    )
                                    raise error from error.__cause__
                    if not isinstance(error, Exception):
                        self._latch_uncertainty()
                    raise
        except BaseException as error:
            self._handle_failure(error)
            raise

    @staticmethod
    def _describe(error: BaseException) -> str:
        return f"{type(error).__name__}: {error}"[:4096]

    def _unknown(self, handle: ProviderHandle | None, detail: str) -> ProviderObservation[ResultT]:
        return self._observation_model(
            handle=handle, outcome=Active(state="unknown", detail=detail[:4096])
        )

    def _read_control(self, app: AppIdentity, path: str, *, max_bytes: int) -> bytes | None:
        payload = _transport_call(
            lambda: self.transport.read_control(app.volume_id, path, max_bytes=max_bytes)
        )
        if payload is not None and (not isinstance(payload, bytes) or len(payload) > max_bytes):
            raise ProviderError("Modal control response exceeds its byte bound or is not bytes")
        return payload

    def _app_evidence(self, identity: AppIdentity) -> AppEvidence:
        evidence = AppEvidence.model_validate_json(
            _transport_call(lambda: self.transport.observe_app(identity.app_id)).model_dump_json()
        )
        if evidence.app_id != identity.app_id:
            raise ValueError("Modal lifecycle evidence belongs to another app")
        return evidence

    def _request_cancellation(self, app: AppIdentity, call_id: str | None) -> list[str]:
        errors: list[str] = []
        if call_id is not None:
            try:
                _transport_call(lambda: self.transport.cancel_call(call_id))
            except ProviderError as error:
                errors.append(self._describe(error))
        try:
            _transport_call(lambda: self.transport.stop_app(app.app_id))
        except ProviderError as error:
            errors.append(self._describe(error))
        return errors

    def _inspect(
        self, files: DurableFiles, journal: _Journal[RequestT]
    ) -> ProviderObservation[ResultT]:
        envelope = journal.envelope
        handle = envelope.handle
        app = journal.app
        if app is None:
            return self._unknown(
                handle, "No durable owned app identity; submission cannot be retried"
            )
        try:
            evidence = self._app_evidence(app)
        except ProviderError as error:
            errors = [self._describe(error)]
            if journal.cancel_requested:
                errors.extend(self._request_cancellation(app, journal.call_id))
            return self._unknown(handle, "; ".join(errors))
        if journal.cancel_requested and not evidence.quiet:
            errors = self._request_cancellation(app, journal.call_id)
            if errors:
                return self._unknown(handle, "; ".join(errors))
            try:
                evidence = self._app_evidence(app)
            except ProviderError as error:
                return self._unknown(handle, self._describe(error))
        try:
            payload = self._read_control(
                app,
                control_relative_path(self.binding.workspace, handle, "terminal.json"),
                max_bytes=self.binding.limits.max_control_bytes,
            )
        except ProviderError as error:
            return self._unknown(handle, self._describe(error))
        receipt = None
        if payload is not None:
            receipt = self._receipt_model.model_validate_json(payload)
            validate_receipt(receipt, envelope)
            checksum = hashlib.sha256(payload).hexdigest()
            if journal.terminal_sha256 is not None and journal.terminal_sha256 != checksum:
                raise ValueError("An immutable Modal terminal receipt changed")
            if journal.terminal_sha256 is None:
                journal = self._replace(journal, terminal_sha256=checksum)
                self._write(files, journal)
        elif journal.terminal_sha256 is not None:
            return self._unknown(handle, "Previously observed terminal receipt is missing")
        try:
            if receipt is not None and not journal.cancel_requested and not evidence.quiet:
                _transport_call(lambda: self.transport.stop_app(app.app_id))
                evidence = self._app_evidence(app)
        except ProviderError as error:
            return self._unknown(handle, self._describe(error))
        if not evidence.quiet:
            if not evidence.present or evidence.lifecycle_state is None:
                return self._unknown(handle, "Owned app lifecycle is unavailable")
            state: Literal["cancelling", "running"] = (
                "cancelling" if journal.cancel_requested else "running"
            )
            return self._observation_model(
                handle=handle,
                outcome=Active(
                    state=state, detail="Awaiting exact owned STOPPED app and zero tasks"
                ),
            )
        if receipt is None:
            if not journal.cancel_requested:
                return self._unknown(handle, "Owned app is quiet without a terminal worker receipt")
            outcome: Active | Succeeded[ResultT] | Stopped = Stopped(
                state="cancelled",
                detail="Explicit cancellation; owned app stopped with zero tasks",
                ended_at=datetime.now(UTC),
            )
        elif isinstance(receipt.outcome, WorkerSucceeded):
            outcome = self._success_model(result=receipt.outcome.result, ended_at=receipt.ended_at)
        else:
            outcome = Stopped(
                state=receipt.outcome.state,
                detail=receipt.outcome.detail,
                ended_at=receipt.ended_at,
            )
        if journal.quiet_evidence != evidence:
            journal = self._replace(journal, quiet_evidence=evidence)
            self._write(files, journal)
        return self._observation_model(handle=handle, outcome=outcome)

    def reconcile(
        self, intent: InvocationIntent[RequestT], handle: ProviderHandle | None
    ) -> ProviderObservation[ResultT]:
        envelope, files, journal = self._owned(intent, handle)
        if journal is None:
            return self._unknown(handle, "No durable Modal acceptance evidence")
        self._ensure_writable()
        try:
            with files.lock("state.lock"):
                journal = self._load(files, envelope)
                if journal is None:
                    return self._unknown(handle, "Modal journal disappeared")
                return self._inspect(files, journal)
        except BaseException as error:
            self._handle_failure(error)
            raise

    def cancel(
        self, intent: InvocationIntent[RequestT], handle: ProviderHandle | None
    ) -> ProviderObservation[ResultT]:
        self._ensure_writable()
        envelope, files, journal = self._owned(intent, handle)
        if journal is None:
            return self._unknown(handle, "No durable Modal acceptance evidence")
        try:
            with files.lock("state.lock"):
                journal = self._load(files, envelope)
                if journal is None:
                    return self._unknown(handle, "Modal journal disappeared")
                if not journal.cancel_requested:
                    journal = self._replace(journal, cancel_requested=True)
                    self._write(files, journal)
                return self._inspect(files, journal)
        except BaseException as error:
            self._handle_failure(error)
            raise

    def result(self, intent: InvocationIntent[RequestT], handle: ProviderHandle) -> ResultT:
        observation = self.reconcile(intent, handle)
        if not isinstance(observation.outcome, Succeeded):
            raise ProviderError("Modal invocation has no verified quiescent successful result")
        return self.result_model.model_validate_json(observation.outcome.result.model_dump_json())

    def logs(
        self,
        intent: InvocationIntent[RequestT],
        handle: ProviderHandle,
        *,
        after: int = 0,
        limit: int = 100,
    ) -> LogPage:
        if type(after) is not int or after < 0 or type(limit) is not int or not 1 <= limit <= 1000:
            raise ValueError("Invalid bounded log cursor or limit")
        _, _, journal = self._owned(intent, handle)
        if journal is None or journal.app is None:
            raise ProviderError("No durable owned Modal app for logs")
        entries: list[LogEntry] = []
        read_bytes = 0
        last = min(after + limit, self.binding.limits.max_log_entries)
        for sequence in range(after + 1, last + 1):
            remaining_bytes = self.binding.limits.max_control_bytes - read_bytes
            if remaining_bytes <= 0:
                break
            payload = self._read_control(
                journal.app,
                log_relative_path(self.binding.workspace, handle, sequence),
                max_bytes=min(remaining_bytes, 32768),
            )
            if payload is None:
                break
            entry = LogEntry.model_validate_json(payload)
            if entry.sequence != sequence:
                raise ValueError("Modal log sequence does not match its immutable path")
            read_bytes += len(payload)
            candidate = LogPage(entries=(*entries, entry), next_sequence=sequence)
            if len(candidate.model_dump_json().encode()) > self.binding.limits.max_control_bytes:
                if not entries:
                    raise ValueError("Modal log entry exceeds the page byte bound")
                break
            entries.append(entry)
        return LogPage(
            entries=tuple(entries), next_sequence=entries[-1].sequence if entries else after
        )
