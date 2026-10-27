"""Provider-neutral ownership records for bounded, typed invocations."""

from __future__ import annotations

import sys
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from threading import get_ident
from typing import Annotated, Generic, Literal, Protocol, Self, TypeVar

from pydantic import BaseModel, ConfigDict, Field, model_validator

from mivern_forge.execution._persistence import DurableFiles, PersistenceUncertain
from mivern_forge.pipeline.artifacts import Record, digest

RequestT = TypeVar("RequestT", bound="InvocationRecord")
ResultT = TypeVar("ResultT", bound="InvocationRecord")
ModelT = TypeVar("ModelT", bound=BaseModel)


def specialize_model(model: type[ModelT], *parameters: type[InvocationRecord]) -> type[ModelT]:
    """Resolve Pydantic's runtime generic class and verify its model ancestry."""
    specialized = model.__class_getitem__(parameters)
    if not isinstance(specialized, type) or not issubclass(specialized, model):
        raise TypeError("Pydantic did not return the requested specialized model")
    return specialized


class InvocationRecord(Record):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    job_id: str = Field(pattern=r"^[0-9a-f]{32}$")
    invocation_id: str = Field(pattern=r"^[0-9a-f]{32}$")


class InvocationIntent(InvocationRecord, Generic[RequestT]):
    worker_key: str = Field(min_length=1, max_length=256)
    request: RequestT
    request_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    created_at: datetime
    deadline: datetime

    @model_validator(mode="after")
    def consistent_identity(self) -> Self:
        if (self.job_id, self.invocation_id) != (self.request.job_id, self.request.invocation_id):
            raise ValueError("Intent/request identity mismatch")
        if self.request_sha256 != digest(self.request.model_dump(mode="json")):
            raise ValueError("Intent/request digest mismatch")
        if self.created_at.tzinfo is None or self.deadline.tzinfo is None:
            raise ValueError("Invocation timestamps require timezones")
        if self.deadline <= self.created_at:
            raise ValueError("Invocation deadline must follow creation")
        return self


class ProviderHandle(InvocationRecord):
    provider_id: str = Field(min_length=1, max_length=256)
    token: str = Field(min_length=1, max_length=1024)


class Active(Record):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)
    state: Literal["intent", "pending", "running", "unknown", "cancelling"]
    detail: str = Field(default="", max_length=4096)


class Succeeded(Record, Generic[ResultT]):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)
    state: Literal["succeeded"] = "succeeded"
    result: ResultT
    ended_at: datetime
    quiescent: Literal[True] = True


class Stopped(Record):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)
    state: Literal["failed", "cancelled"]
    detail: str = Field(max_length=4096)
    ended_at: datetime
    quiescent: Literal[True] = True


class ProviderObservation(Record, Generic[ResultT]):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)
    handle: ProviderHandle | None
    outcome: Annotated[Active | Succeeded[ResultT] | Stopped, Field(discriminator="state")]


class InvocationStatus(Record, Generic[RequestT, ResultT]):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)
    intent: InvocationIntent[RequestT]
    handle: ProviderHandle | None
    outcome: Annotated[Active | Succeeded[ResultT] | Stopped, Field(discriminator="state")]
    cancel_requested: bool = False

    @model_validator(mode="after")
    def consistent_ownership(self) -> Self:
        identity = (self.intent.job_id, self.intent.invocation_id)
        if self.handle is not None and (self.handle.job_id, self.handle.invocation_id) != identity:
            raise ValueError("Provider handle identity mismatch")
        if isinstance(self.outcome, Succeeded):
            result = self.outcome.result
            if (result.job_id, result.invocation_id) != identity:
                raise ValueError("Result identity mismatch")
        if not isinstance(self.outcome, Active):
            if self.handle is None:
                raise ValueError("Terminal state requires an owned provider handle")
            if self.outcome.ended_at.tzinfo is None:
                raise ValueError("Terminal timestamp requires a timezone")
            if self.outcome.ended_at < self.intent.created_at:
                raise ValueError("Terminal timestamp precedes invocation creation")
        return self


class LogEntry(Record):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)
    sequence: int = Field(ge=1)
    message: str = Field(max_length=4096)


class LogPage(Record):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)
    entries: tuple[LogEntry, ...] = Field(max_length=1000)
    next_sequence: int = Field(ge=0)


class InvocationCancelled(RuntimeError):
    """A worker observed cooperative cancellation or its absolute deadline."""


class ProviderError(RuntimeError):
    """Provider evidence or transport is unavailable; acceptance may be uncertain."""


class InvocationContext:
    def __init__(
        self,
        *,
        log: Callable[[str], None],
        check_cancelled: Callable[[], None],
    ) -> None:
        self.log = log
        self.check_cancelled = check_cancelled


class InvocationProvider(Protocol[RequestT, ResultT]):
    @property
    def provider_id(self) -> str: ...

    def submit(
        self,
        intent: InvocationIntent[RequestT],
        accepted: Callable[[ProviderHandle], None],
    ) -> None:
        """Call accepted synchronously on the submitting thread before returning."""
        ...

    def reconcile(
        self, intent: InvocationIntent[RequestT], handle: ProviderHandle | None
    ) -> ProviderObservation[ResultT]: ...

    def cancel(
        self, intent: InvocationIntent[RequestT], handle: ProviderHandle | None
    ) -> ProviderObservation[ResultT]: ...

    def result(self, intent: InvocationIntent[RequestT], handle: ProviderHandle) -> ResultT: ...

    def logs(
        self,
        intent: InvocationIntent[RequestT],
        handle: ProviderHandle,
        *,
        after: int = 0,
        limit: int = 100,
    ) -> LogPage: ...


class _History(Record, Generic[RequestT, ResultT]):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)
    schema_version: Literal["mivern.invocations/v1"] = "mivern.invocations/v1"
    provider_id: str = Field(min_length=1, max_length=256)
    worker_key: str = Field(min_length=1, max_length=256)
    invocations: tuple[InvocationStatus[RequestT, ResultT], ...] = Field(
        min_length=1, max_length=1000
    )

    @model_validator(mode="after")
    def owned_history(self) -> Self:
        first = self.invocations[0].intent
        identifiers: set[str] = set()
        for index, invocation in enumerate(self.invocations):
            intent = invocation.intent
            if intent.job_id != first.job_id or intent.worker_key != self.worker_key:
                raise ValueError("Invocation history ownership mismatch")
            if intent.invocation_id in identifiers:
                raise ValueError("Duplicate invocation identity in history")
            identifiers.add(intent.invocation_id)
            if invocation.handle is not None and invocation.handle.provider_id != self.provider_id:
                raise ValueError("Provider handle belongs to another provider")
            if index < len(self.invocations) - 1 and isinstance(invocation.outcome, Active):
                raise ValueError("Unresolved invocation precedes another invocation")
        return self


class InvocationController(Generic[RequestT, ResultT]):
    """Persist delivery intent and reconcile exact evidence without retrying execution.

    The workspace contains one job's bounded history on local POSIX storage.
    Deadlines are immutable cooperative cancellation policy, not process limits.
    """

    def __init__(
        self,
        workspace: str | Path,
        provider: InvocationProvider[RequestT, ResultT],
        request_model: type[RequestT],
        result_model: type[ResultT],
        *,
        worker_key: str,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        for model in (request_model, result_model):
            if not model.model_config.get("strict") or not model.model_config.get("frozen"):
                raise ValueError("Invocation schemas must be strict and frozen")
        if not worker_key or len(worker_key) > 256:
            raise ValueError("Invalid worker key")
        self.files = DurableFiles(Path(workspace))
        self.provider = provider
        self.request_model = request_model
        self.result_model = result_model
        self.worker_key = worker_key
        self._clock = clock or (lambda: datetime.now(UTC))
        self._history_model = specialize_model(
            _History[RequestT, ResultT], request_model, result_model
        )
        self._status_model = specialize_model(
            InvocationStatus[RequestT, ResultT], request_model, result_model
        )
        self._observation_model = specialize_model(ProviderObservation[ResultT], result_model)
        self._intent_model = specialize_model(InvocationIntent[RequestT], request_model)

    def _load(self) -> _History[RequestT, ResultT] | None:
        payload = self.files.read("invocations.json")
        if payload is None:
            return None
        history = self._history_model.model_validate_json(payload)
        if (
            history.provider_id != self.provider.provider_id
            or history.worker_key != self.worker_key
        ):
            raise ValueError("Workspace belongs to another provider or worker")
        return history

    def _required(self) -> _History[RequestT, ResultT]:
        history = self._load()
        if history is None:
            raise ValueError("No invocation has been submitted in this workspace")
        return history

    def _write(self, history: _History[RequestT, ResultT]) -> None:
        self.files.write("invocations.json", history.model_dump_json().encode("utf-8"))

    def _replace(
        self,
        history: _History[RequestT, ResultT],
        status: InvocationStatus[RequestT, ResultT],
    ) -> _History[RequestT, ResultT]:
        if status.intent != history.invocations[-1].intent:
            raise ValueError("An accepted invocation intent is immutable")
        updated = self._history_model(
            provider_id=history.provider_id,
            worker_key=history.worker_key,
            invocations=(*history.invocations[:-1], status),
        )
        self._write(updated)
        return updated

    def status(
        self, invocation_id: str | None = None
    ) -> InvocationStatus[RequestT, ResultT] | None:
        """Read recorded state without provider inspection or filesystem mutation."""
        history = self._load()
        if history is None:
            return None
        if invocation_id is None:
            return history.invocations[-1]
        for status in history.invocations:
            if status.intent.invocation_id == invocation_id:
                return status
        return None

    def _status(
        self,
        old: InvocationStatus[RequestT, ResultT],
        *,
        handle: ProviderHandle | None,
        outcome: Active | Succeeded[ResultT] | Stopped,
        cancel_requested: bool | None = None,
    ) -> InvocationStatus[RequestT, ResultT]:
        if old.handle is not None and handle != old.handle:
            raise ValueError("Provider observation changed the accepted handle")
        if handle is not None and handle.provider_id != self.provider.provider_id:
            raise ValueError("Provider handle belongs to another provider")
        if handle is None and not (isinstance(outcome, Active) and outcome.state == "unknown"):
            raise ValueError("Provider evidence requires an owned handle")
        return self._status_model(
            intent=old.intent,
            handle=handle,
            outcome=outcome,
            cancel_requested=old.cancel_requested if cancel_requested is None else cancel_requested,
        )

    def _record_error(self, history: _History[RequestT, ResultT], error: BaseException) -> None:
        if isinstance(error, PersistenceUncertain):
            self.files.latch_uncertainty()
            return
        old = history.invocations[-1]
        try:
            self.files.ensure_writable()
            status = self._status_model(
                intent=old.intent,
                handle=old.handle,
                outcome=Active(state="unknown", detail=f"{type(error).__name__}: {error}"[:4096]),
                cancel_requested=old.cancel_requested,
            )
            self._replace(history, status)
        finally:
            reporting_error = sys.exception()
            if reporting_error is not None and reporting_error is not error:
                # Error reporting must never replace the submission/inspection failure.
                error.add_note(f"Could not record invocation uncertainty: {reporting_error}")
                raise error from error.__cause__

    def submit(
        self, request: RequestT, *, deadline: datetime
    ) -> InvocationStatus[RequestT, ResultT]:
        request = self.request_model.model_validate_json(request.model_dump_json())
        request_sha256 = digest(request.model_dump(mode="json"))
        with self.files.lock():
            history = self._load()
            if history is not None:
                if history.invocations[0].intent.job_id != request.job_id:
                    raise ValueError("Workspace belongs to a different job")
                for previous in history.invocations:
                    if previous.intent.invocation_id != request.invocation_id:
                        continue
                    if (
                        previous.intent.request_sha256 != request_sha256
                        or previous.intent.deadline != deadline
                    ):
                        raise ValueError(
                            "Invocation identity already owns different content or deadline"
                        )
                    return previous
                if isinstance(history.invocations[-1].outcome, Active):
                    raise ValueError(
                        "Reconcile the unresolved invocation before another submission"
                    )
            intent = self._intent_model(
                job_id=request.job_id,
                invocation_id=request.invocation_id,
                worker_key=self.worker_key,
                request=request,
                request_sha256=request_sha256,
                created_at=self._clock(),
                deadline=deadline,
            )
            status = self._status_model(intent=intent, handle=None, outcome=Active(state="intent"))
            submitted_history = self._history_model(
                provider_id=self.provider.provider_id,
                worker_key=self.worker_key,
                invocations=(*(history.invocations if history else ()), status),
            )
            self._write(submitted_history)
            accepting = True
            submitting_thread = get_ident()

            def accepted(handle: ProviderHandle) -> None:
                nonlocal submitted_history
                if not accepting or get_ident() != submitting_thread:
                    raise ValueError("The acceptance callback is closed or on another thread")
                handle = ProviderHandle.model_validate_json(handle.model_dump_json())
                current = self._required()
                if current != submitted_history:
                    raise ValueError("The acceptance callback no longer owns the current history")
                if current.invocations[-1].handle == handle:
                    return
                status = self._status(
                    current.invocations[-1],
                    handle=handle,
                    outcome=Active(state="pending"),
                )
                submitted_history = self._replace(submitted_history, status)

            try:
                try:
                    self.provider.submit(intent, accepted)
                finally:
                    accepting = False
                if submitted_history.invocations[-1].handle is None:
                    raise ProviderError("Provider returned without an accepted handle")
            except BaseException as error:
                self._record_error(submitted_history, error)
                raise
            return submitted_history.invocations[-1]

    def _observe(
        self, history: _History[RequestT, ResultT], *, cancel: bool
    ) -> InvocationStatus[RequestT, ResultT]:
        old = history.invocations[-1]
        try:
            if cancel:
                evidence = self.provider.cancel(old.intent, old.handle)
            else:
                evidence = self.provider.reconcile(old.intent, old.handle)
            payload = evidence.model_dump_json()
            if len(payload.encode("utf-8")) > self.files.max_bytes:
                raise ValueError("Provider evidence exceeds its byte bound")
            observed = self._observation_model.model_validate_json(payload)
            status = self._status(old, handle=observed.handle, outcome=observed.outcome)
            return self._replace(history, status).invocations[-1]
        except BaseException as error:
            self._record_error(history, error)
            raise

    def reconcile(self) -> InvocationStatus[RequestT, ResultT]:
        with self.files.lock():
            history = self._required()
            old = history.invocations[-1]
            if not isinstance(old.outcome, Active):
                return old
            expired = self._clock() >= old.intent.deadline
            if expired and not old.cancel_requested:
                status = self._status_model(
                    intent=old.intent,
                    handle=old.handle,
                    outcome=Active(state="cancelling", detail="Cooperative deadline expired"),
                    cancel_requested=True,
                )
                history = self._replace(history, status)
            return self._observe(history, cancel=expired or old.cancel_requested)

    def cancel(self) -> InvocationStatus[RequestT, ResultT]:
        with self.files.lock():
            history = self._required()
            old = history.invocations[-1]
            if not isinstance(old.outcome, Active):
                return old
            status = self._status_model(
                intent=old.intent,
                handle=old.handle,
                outcome=Active(state="cancelling"),
                cancel_requested=True,
            )
            history = self._replace(history, status)
            return self._observe(history, cancel=True)

    def result(self) -> ResultT:
        status = self.status()
        if status is None or not isinstance(status.outcome, Succeeded):
            raise ValueError("Invocation has no verified successful result")
        return self.result_model.model_validate_json(status.outcome.result.model_dump_json())

    def logs(self, *, after: int = 0, limit: int = 100) -> LogPage:
        if after < 0 or not 1 <= limit <= 1000:
            raise ValueError("Invalid bounded log cursor or limit")
        status = self.status()
        if status is None or status.handle is None:
            raise ValueError("Invocation has no accepted log handle; reconcile first")
        page = self.provider.logs(status.intent, status.handle, after=after, limit=limit)
        payload = page.model_dump_json()
        if len(payload.encode("utf-8")) > self.files.max_bytes:
            raise ValueError("Provider log page exceeds its byte bound")
        page = LogPage.model_validate_json(payload)
        sequences = [entry.sequence for entry in page.entries]
        if (
            len(page.entries) > limit
            or any(sequence <= after for sequence in sequences)
            or sequences != sorted(set(sequences))
            or page.next_sequence != (sequences[-1] if sequences else after)
        ):
            raise ValueError("Provider returned an invalid log page")
        return page
