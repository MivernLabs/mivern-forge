from __future__ import annotations

import os
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Event, Thread, current_thread
from typing import Literal

import pytest
from pydantic import ValidationError

from mivern_forge.execution._persistence import DurableFiles, PersistenceUncertain
from mivern_forge.execution.invocations import (
    Active,
    InvocationController,
    InvocationIntent,
    InvocationRecord,
    InvocationStatus,
    LogEntry,
    LogPage,
    ProviderHandle,
    ProviderObservation,
    Stopped,
    Succeeded,
)

START = datetime(2026, 10, 27, tzinfo=UTC)
DEADLINE = START + timedelta(seconds=60)


class Request(InvocationRecord):
    number: int


class Result(InvocationRecord):
    doubled: int


def request(*, invocation_id: str = "2" * 32, number: int = 7) -> Request:
    return Request(job_id="1" * 32, invocation_id=invocation_id, number=number)


class Provider:
    provider_id = "fixture"

    def __init__(self) -> None:
        self.submissions = 0
        self.inspections = 0
        self.cancellations = 0
        self.submission_error: BaseException | None = None
        self.handle = ProviderHandle(
            job_id="1" * 32, invocation_id="2" * 32, provider_id=self.provider_id, token="owned"
        )
        self.observation = ProviderObservation[Result](
            handle=self.handle, outcome=Active(state="pending")
        )
        self.on_submit: Callable[[InvocationIntent[Request]], None] | None = None
        self.accepted: Callable[[ProviderHandle], None] | None = None

    def submit(
        self, intent: InvocationIntent[Request], accepted: Callable[[ProviderHandle], None]
    ) -> None:
        self.submissions += 1
        self.accepted = accepted
        if self.on_submit is not None:
            self.on_submit(intent)
        accepted(self.handle)
        if self.submission_error is not None:
            raise self.submission_error

    def reconcile(
        self, intent: InvocationIntent[Request], handle: ProviderHandle | None
    ) -> ProviderObservation[Result]:
        self.inspections += 1
        return self.observation

    def cancel(
        self, intent: InvocationIntent[Request], handle: ProviderHandle | None
    ) -> ProviderObservation[Result]:
        self.cancellations += 1
        return self.observation

    def result(self, intent: InvocationIntent[Request], handle: ProviderHandle) -> Result:
        if not isinstance(self.observation.outcome, Succeeded):
            raise ValueError("Not complete")
        return self.observation.outcome.result

    def logs(
        self,
        intent: InvocationIntent[Request],
        handle: ProviderHandle,
        *,
        after: int = 0,
        limit: int = 100,
    ) -> LogPage:
        entries = tuple(
            LogEntry(sequence=index, message=f"message {index}")
            for index in range(after + 1, min(after + limit, 3) + 1)
        )
        return LogPage(entries=entries, next_sequence=entries[-1].sequence if entries else after)


def controller(
    workspace: Path, provider: Provider, *, now: datetime = START
) -> InvocationController[Request, Result]:
    return InvocationController(
        workspace, provider, Request, Result, worker_key="fixture@1", clock=lambda: now
    )


def succeed(provider: Provider, *, ended_at: datetime = DEADLINE) -> None:
    provider.observation = ProviderObservation[Result](
        handle=provider.handle,
        outcome=Succeeded[Result](
            result=Result(job_id="1" * 32, invocation_id="2" * 32, doubled=14),
            ended_at=ended_at,
        ),
    )


def test_empty_status_is_read_only_and_submission_persists_intent_first(tmp_path: Path) -> None:
    workspace = tmp_path / "control"
    provider = Provider()
    control = controller(workspace, provider)
    assert control.status() is None
    assert not workspace.exists()

    def inspect(intent: InvocationIntent[Request]) -> None:
        persisted = controller(workspace, provider).status()
        assert persisted is not None
        assert persisted.intent == intent
        assert persisted.outcome.state == "intent"
        assert persisted.handle is None

    provider.on_submit = inspect
    submitted = control.submit(request(), deadline=DEADLINE)
    assert submitted.handle == provider.handle
    assert submitted.intent.request.number == 7
    assert provider.inspections == 0
    assert control.status("f" * 32) is None


def test_typed_result_survives_reconstruction_and_status_never_polls(tmp_path: Path) -> None:
    provider = Provider()
    control = controller(tmp_path, provider)
    control.submit(request(), deadline=DEADLINE)
    succeed(provider)
    assert control.status() is not None
    assert provider.inspections == 0
    completed = control.reconcile()
    assert isinstance(completed.outcome, Succeeded)
    rebuilt = controller(tmp_path, provider)
    assert rebuilt.result().doubled == 14
    assert isinstance(rebuilt.result(), Result)
    assert provider.inspections == 1


def test_identical_resubmission_reattaches_and_changed_content_or_deadline_rejects(
    tmp_path: Path,
) -> None:
    provider = Provider()
    control = controller(tmp_path, provider)
    submitted = control.submit(request(), deadline=DEADLINE)
    assert controller(tmp_path, provider).submit(request(), deadline=DEADLINE) == submitted
    with pytest.raises(ValueError, match="different content or deadline"):
        control.submit(request(number=8), deadline=DEADLINE)
    with pytest.raises(ValueError, match="different content or deadline"):
        control.submit(request(), deadline=DEADLINE + timedelta(seconds=1))
    with pytest.raises(ValueError, match="unresolved"):
        control.submit(request(invocation_id="3" * 32), deadline=DEADLINE)
    assert provider.submissions == 1


def test_lost_submission_response_retains_handle_and_never_redispatches(tmp_path: Path) -> None:
    provider = Provider()
    provider.submission_error = TimeoutError("response lost")
    control = controller(tmp_path, provider)
    with pytest.raises(TimeoutError, match="response lost"):
        control.submit(request(), deadline=DEADLINE)
    status = control.status()
    assert status is not None
    assert status.outcome.state == "unknown"
    assert status.handle == provider.handle
    control.submit(request(), deadline=DEADLINE)
    assert control.reconcile().outcome.state == "pending"
    assert provider.submissions == 1


@pytest.mark.parametrize("state", ["unknown", "pending", "running", "cancelling"])
def test_unresolved_evidence_never_supplies_result_or_allows_next_invocation(
    tmp_path: Path, state: Literal["unknown", "pending", "running", "cancelling"]
) -> None:
    provider = Provider()
    control = controller(tmp_path, provider)
    control.submit(request(), deadline=DEADLINE)
    provider.observation = ProviderObservation[Result](
        handle=provider.handle, outcome=Active(state=state)
    )
    control.reconcile()
    with pytest.raises(ValueError, match="no verified"):
        control.result()
    with pytest.raises(ValueError, match="unresolved"):
        control.submit(request(invocation_id="3" * 32), deadline=DEADLINE)


def test_cancellation_and_deadline_wait_for_terminal_quiescent_evidence(tmp_path: Path) -> None:
    provider = Provider()
    control = controller(tmp_path, provider)
    control.submit(request(), deadline=DEADLINE)
    pending = controller(tmp_path, provider, now=DEADLINE).reconcile()
    assert pending.cancel_requested
    assert pending.outcome.state == "pending"
    assert provider.cancellations == 1
    provider.observation = ProviderObservation[Result](
        handle=provider.handle,
        outcome=Stopped(state="cancelled", detail="worker acknowledged", ended_at=DEADLINE),
    )
    assert control.cancel().outcome.state == "cancelled"
    assert provider.submissions == 1


@pytest.mark.parametrize("foreign", ["provider", "invocation", "token", "result", "time"])
def test_foreign_or_inconsistent_evidence_is_rejected(tmp_path: Path, foreign: str) -> None:
    provider = Provider()
    control = controller(tmp_path, provider)
    control.submit(request(), deadline=DEADLINE)
    succeed(provider)
    if foreign == "result":
        provider.observation = ProviderObservation[Result](
            handle=provider.handle,
            outcome=Succeeded[Result](
                result=Result(job_id="1" * 32, invocation_id="f" * 32, doubled=14),
                ended_at=DEADLINE,
            ),
        )
    elif foreign == "time":
        succeed(provider, ended_at=START - timedelta(seconds=1))
    else:
        changes = {
            "provider": {"provider_id": "foreign"},
            "invocation": {"invocation_id": "f" * 32},
            "token": {"token": "foreign"},
        }
        provider.observation = ProviderObservation[Result](
            handle=ProviderHandle.model_validate(provider.handle.model_dump() | changes[foreign]),
            outcome=provider.observation.outcome,
        )
    with pytest.raises(ValueError):
        control.reconcile()
    status = control.status()
    assert status is not None and status.outcome.state == "unknown"


def test_bounded_logs_preserve_cursor_without_state_mutation(tmp_path: Path) -> None:
    provider = Provider()
    control = controller(tmp_path, provider)
    submitted = control.submit(request(), deadline=DEADLINE)
    page = control.logs(after=1, limit=1)
    assert page.entries == (LogEntry(sequence=2, message="message 2"),)
    assert page.next_sequence == 2
    assert control.status() == submitted
    with pytest.raises(ValueError, match="cursor or limit"):
        control.logs(limit=1001)


def test_strict_models_reject_untyped_and_impossible_success() -> None:
    with pytest.raises(ValidationError):
        Request.model_validate({"job_id": "1" * 32, "invocation_id": "2" * 32, "number": "7"})
    with pytest.raises(ValidationError):
        Succeeded[Result].model_validate({"ended_at": DEADLINE})
    with pytest.raises(ValidationError):
        Stopped.model_validate(
            {"state": "cancelled", "detail": "unproven", "ended_at": DEADLINE, "quiescent": False}
        )


def test_persistence_uncertainty_latches_without_followup_mutations(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    files = DurableFiles(tmp_path)
    files.write("record.json", b"old")
    mutations: list[str] = []

    def replace(source: Path, target: Path) -> None:
        mutations.append("replace")
        raise OSError("storage unavailable")

    monkeypatch.setattr(os, "replace", replace)
    with pytest.raises(PersistenceUncertain):
        files.write("record.json", b"new")
    assert files.read("record.json") == b"old"
    assert len(list(tmp_path.glob(".metadata-*.tmp"))) == 1
    with pytest.raises(PersistenceUncertain):
        files.write("other.json", b"blocked")
    assert mutations == ["replace"]
    assert not (tmp_path / "storage-uncertain").exists()


def test_primary_submit_error_survives_failed_uncertainty_reporting(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    provider = Provider()
    primary = TimeoutError("primary response loss")
    provider.submission_error = primary
    control = controller(tmp_path, provider)
    write = control.files.write
    calls = 0

    def fail_reporting(name: str, payload: bytes, *, exclusive: bool = False) -> None:
        nonlocal calls
        calls += 1
        if calls == 3:
            raise PersistenceUncertain("report storage unavailable")
        write(name, payload, exclusive=exclusive)

    monkeypatch.setattr(control.files, "write", fail_reporting)
    with pytest.raises(TimeoutError, match="primary response loss") as caught:
        control.submit(request(), deadline=DEADLINE)
    assert caught.value is primary
    assert any("report storage unavailable" in note for note in primary.__notes__)


def test_status_schema_preserves_concrete_request_and_result_fields(tmp_path: Path) -> None:
    provider = Provider()
    control = controller(tmp_path, provider)
    control.submit(request(), deadline=DEADLINE)
    succeed(provider)
    complete = control.reconcile()
    restored = InvocationStatus[Request, Result].model_validate_json(complete.model_dump_json())
    assert restored.intent.request.number == 7
    assert isinstance(restored.outcome, Succeeded)
    assert restored.outcome.result.doubled == 14


@pytest.mark.parametrize("submission_fails", [False, True])
def test_closed_acceptance_callback_cannot_erase_successor_intent(
    tmp_path: Path, submission_fails: bool
) -> None:
    provider = Provider()
    control = controller(tmp_path, provider)
    if submission_fails:
        provider.submission_error = TimeoutError("submission response lost")
        with pytest.raises(TimeoutError):
            control.submit(request(), deadline=DEADLINE)
        provider.submission_error = None
    else:
        control.submit(request(), deadline=DEADLINE)
    delayed = provider.accepted
    original_handle = provider.handle
    assert delayed is not None
    succeed(provider)
    control.reconcile()
    provider.handle = ProviderHandle(
        job_id="1" * 32, invocation_id="3" * 32, provider_id="fixture", token="successor"
    )
    successor = control.submit(request(invocation_id="3" * 32), deadline=DEADLINE)
    with pytest.raises(ValueError, match="acceptance callback"):
        delayed(original_handle)
    assert control.status() == successor
    assert control.status("2" * 32) is not None


def test_acceptance_callback_refuses_another_thread_during_submission(tmp_path: Path) -> None:
    provider = Provider()
    control = controller(tmp_path, provider)
    errors: list[ValueError] = []

    def inspect(intent: InvocationIntent[Request]) -> None:
        def accept_on_another_thread() -> None:
            callback = provider.accepted
            assert callback is not None
            try:
                callback(provider.handle)
            except ValueError as error:
                errors.append(error)

        thread = Thread(target=accept_on_another_thread)
        thread.start()
        thread.join(timeout=2)
        assert not thread.is_alive()
        assert len(errors) == 1
        assert "another thread" in str(errors[0])
        status = control.status()
        assert status is not None and status.handle is None

    provider.on_submit = inspect
    assert control.submit(request(), deadline=DEADLINE).handle == provider.handle


def test_preconstructed_invalid_handle_is_revalidated_before_acceptance(tmp_path: Path) -> None:
    provider = Provider()
    provider.handle = provider.handle.model_copy(update={"token": ""})
    control = controller(tmp_path, provider)
    with pytest.raises(ValidationError, match="token"):
        control.submit(request(), deadline=DEADLINE)
    status = control.status()
    assert status is not None
    assert status.handle is None
    assert status.outcome.state == "unknown"


def test_interruption_after_replace_latches_and_prevents_further_mutations(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    files = DurableFiles(tmp_path)
    files.write("record.json", b"old")
    replace = os.replace
    primary = KeyboardInterrupt("interrupted after replace")
    mutations: list[str] = []

    def replace_then_interrupt(source: Path, target: Path) -> None:
        replace(source, target)
        mutations.append("replace")
        raise primary

    monkeypatch.setattr(os, "replace", replace_then_interrupt)
    with pytest.raises(KeyboardInterrupt) as caught:
        files.write("record.json", b"new")
    assert caught.value is primary
    assert files.read("record.json") == b"new"
    with pytest.raises(PersistenceUncertain):
        files.write("other.json", b"blocked")
    assert mutations == ["replace"]


def test_interrupted_acceptance_persistence_prevents_error_reporting_writes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    provider = Provider()
    control = controller(tmp_path, provider)
    replace = os.replace
    primary = KeyboardInterrupt("interrupted handle persistence")
    replacements: list[Path] = []

    def interrupt_accepted_handle(source: Path, target: Path) -> None:
        replace(source, target)
        replacements.append(target)
        if len(replacements) == 2:
            raise primary

    monkeypatch.setattr(os, "replace", interrupt_accepted_handle)
    with pytest.raises(KeyboardInterrupt) as caught:
        control.submit(request(), deadline=DEADLINE)
    assert caught.value is primary
    assert len(replacements) == 2
    with pytest.raises(PersistenceUncertain):
        control.submit(request(), deadline=DEADLINE)
    assert len(replacements) == 2
    assert provider.submissions == 1


@pytest.mark.parametrize("use_lock", [False, True])
def test_each_created_ancestor_entry_is_synced_before_metadata_write(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, use_lock: bool
) -> None:
    workspace = tmp_path / "first" / "second" / "control"
    synced: list[Path] = []
    sync_directory = DurableFiles._sync_directory

    def record_sync(directory: Path) -> None:
        synced.append(directory)
        sync_directory(directory)

    monkeypatch.setattr(DurableFiles, "_sync_directory", staticmethod(record_sync))
    files = DurableFiles(workspace)
    if use_lock:
        with files.lock():
            files.write("record.json", b"complete")
    else:
        files.write("record.json", b"complete")
    assert {tmp_path, tmp_path / "first", tmp_path / "first/second", workspace} <= set(synced)


def test_concurrent_initializer_syncs_existing_unsynced_ancestor_before_dispatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ancestor = tmp_path / "first"
    paused = Event()
    resume = Event()
    secondary_syncs: set[Path] = set()
    primary_errors: list[OSError | ValueError | PersistenceUncertain] = []
    sync_directory = DurableFiles._sync_directory

    def observed_sync(directory: Path) -> None:
        if current_thread() is initializer and directory == ancestor:
            paused.set()
            assert resume.wait(timeout=5), "Second initializer did not release the first"
        elif current_thread() is not initializer:
            secondary_syncs.add(directory)
        sync_directory(directory)

    def initialize_primary() -> None:
        try:
            DurableFiles(ancestor).write("primary.json", b"complete")
        except (OSError, ValueError, PersistenceUncertain) as error:
            primary_errors.append(error)

    monkeypatch.setattr(DurableFiles, "_sync_directory", staticmethod(observed_sync))
    initializer = Thread(target=initialize_primary)
    initializer.start()
    provider = Provider()
    control = controller(ancestor / "second" / "control", provider)

    def inspect_dispatch(intent: InvocationIntent[Request]) -> None:
        assert not resume.is_set()
        assert {control.files.root, *control.files.root.parents} <= secondary_syncs
        status = control.status()
        assert status is not None and status.intent == intent

    provider.on_submit = inspect_dispatch
    try:
        assert paused.wait(timeout=5), "First initializer did not create the ancestor"
        assert ancestor.is_dir()
        control.submit(request(), deadline=DEADLINE)
        assert provider.submissions == 1
    finally:
        resume.set()
        initializer.join(timeout=5)
    assert not initializer.is_alive()
    assert not primary_errors
