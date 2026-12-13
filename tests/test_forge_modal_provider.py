from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Thread
from typing import Literal

import pytest
from pydantic import ValidationError

from mivern_forge.execution._modal_contracts import (
    AppEvidence,
    AppIdentity,
    ModalBinding,
    ModalLimits,
    MountedWorkspace,
    WorkerEnvelope,
    WorkerReceipt,
    WorkerStopped,
    WorkerSucceeded,
    control_relative_path,
    intent_digest,
    log_relative_path,
    stable_handle,
    validate_receipt,
)
from mivern_forge.execution._persistence import DurableFiles, PersistenceUncertain
from mivern_forge.execution.invocations import (
    InvocationController,
    InvocationIntent,
    InvocationRecord,
    LogEntry,
    ProviderError,
    ProviderHandle,
    Succeeded,
)
from mivern_forge.execution.modal import ModalInvocationProvider
from mivern_forge.pipeline.artifacts import digest

START = datetime(2026, 10, 1, tzinfo=UTC)
DEADLINE = datetime(2099, 1, 1, tzinfo=UTC)
APP = AppIdentity(app_id="ap-owned", volume_id="vo-owned")


class Request(InvocationRecord):
    number: int


class Result(InvocationRecord):
    doubled: int


def binding() -> ModalBinding:
    return ModalBinding(
        workspace=MountedWorkspace(
            volume_name="fixture",
            environment_name="test",
            mount_path="/forge",
            resource_root="/forge/resources",
            artifact_root="/forge/artifacts",
            receipt_root="/forge/receipts",
        ),
        limits=ModalLimits(
            cpu=1.0,
            memory_mb=512,
            timeout_seconds=60,
            startup_timeout_seconds=30,
            rpc_timeout_seconds=5.0,
        ),
        entrypoint_identity="a" * 64,
        image_identity="b" * 64,
        worker_key="fixture/v1",
    )


def intent(*, invocation_id: str = "2" * 32, number: int = 7) -> InvocationIntent[Request]:
    request = Request(job_id="1" * 32, invocation_id=invocation_id, number=number)
    return InvocationIntent[Request](
        job_id=request.job_id,
        invocation_id=invocation_id,
        worker_key="fixture/v1",
        request=request,
        request_sha256=digest(request.model_dump(mode="json")),
        created_at=START,
        deadline=DEADLINE,
    )


class Transport:
    def __init__(self, identity: AppIdentity = APP) -> None:
        self.identity = identity
        self.binding = binding()
        self.submissions = 0
        self.failure_after: Literal["launch", "app", "call"] = "call"
        self.submit_error: BaseException | None = None
        self.stop_error: Exception | None = None
        self.cancel_error: Exception | None = None
        self.read_error: Exception | None = None
        self.before_call: Callable[[], None] | None = None
        self.app_callback: Callable[[AppIdentity], None] | None = None
        self.call_callback: Callable[[str], None] | None = None
        self.evidence = AppEvidence(
            app_id=identity.app_id, present=True, lifecycle_state=1, task_count=1
        )
        self.stop_to_quiet = True
        self.stops: list[str] = []
        self.cancels: list[str] = []
        self.reads: list[tuple[str, str, int]] = []
        self.controls: dict[str, bytes] = {}

    def submit(
        self,
        envelope_json: str,
        *,
        app_started: Callable[[AppIdentity], None],
        call_submitted: Callable[[str], None],
    ) -> None:
        WorkerEnvelope[Request].model_validate_json(envelope_json)
        self.submissions += 1
        self.app_callback, self.call_callback = app_started, call_submitted
        if self.submit_error is not None and self.failure_after == "launch":
            raise self.submit_error
        app_started(self.identity)
        if self.submit_error is not None and self.failure_after == "app":
            raise self.submit_error
        if self.before_call is not None:
            self.before_call()
        call_submitted("fc-owned")
        if self.submit_error is not None:
            raise self.submit_error

    def observe_app(self, app_id: str) -> AppEvidence:
        assert app_id == self.identity.app_id
        return self.evidence

    def cancel_call(self, call_id: str) -> None:
        self.cancels.append(call_id)
        if self.cancel_error is not None:
            raise self.cancel_error

    def stop_app(self, app_id: str) -> None:
        self.stops.append(app_id)
        if self.stop_error is not None:
            raise self.stop_error
        if self.stop_to_quiet:
            self.evidence = AppEvidence(
                app_id=app_id, present=True, lifecycle_state=5, task_count=0
            )

    def read_control(self, volume_id: str, path: str, *, max_bytes: int) -> bytes | None:
        self.reads.append((volume_id, path, max_bytes))
        if self.read_error is not None:
            raise self.read_error
        return self.controls.get(path)


@dataclass
class Harness:
    provider: ModalInvocationProvider[Request, Result]
    transport: Transport
    intent: InvocationIntent[Request]
    handle: ProviderHandle

    def submit(self) -> None:
        accepted: list[ProviderHandle] = []
        self.provider.submit(self.intent, accepted.append)
        assert accepted == [self.handle]

    def receipt(
        self, state: Literal["succeeded", "failed", "cancelled"] = "succeeded"
    ) -> WorkerReceipt[Result]:
        if state == "succeeded":
            outcome: WorkerSucceeded[Result] | WorkerStopped = WorkerSucceeded[Result](
                result=Result(
                    job_id=self.intent.job_id, invocation_id=self.intent.invocation_id, doubled=14
                )
            )
        else:
            outcome = WorkerStopped(state=state, detail="authored worker outcome")
        return WorkerReceipt[Result](
            handle=self.handle,
            job_id=self.intent.job_id,
            invocation_id=self.intent.invocation_id,
            intent_sha256=intent_digest(self.intent),
            binding_sha256=self.transport.binding.key,
            worker_key="fixture/v1",
            ended_at=START + timedelta(seconds=1),
            outcome=outcome,
        )

    def publish(self, receipt: WorkerReceipt[Result] | None = None) -> None:
        path = control_relative_path(self.transport.binding.workspace, self.handle, "terminal.json")
        self.transport.controls[path] = (receipt or self.receipt()).model_dump_json().encode()


def harness(tmp_path: Path, *, transport: Transport | None = None) -> Harness:
    transport = transport or Transport()
    provider = ModalInvocationProvider(
        tmp_path / "provider",
        request_model=Request,
        result_model=Result,
        worker_key="fixture/v1",
        transport=transport,
    )
    request_intent = intent()
    handle = stable_handle(request_intent, transport.binding, provider_id=provider.provider_id)
    return Harness(provider, transport, request_intent, handle)


@pytest.mark.parametrize(
    "field,value",
    [
        ("mount_path", "/"),
        ("mount_path", "relative"),
        ("mount_path", "/forge/../forge"),
        ("resource_root", "/other"),
        ("artifact_root", "/forge/resources/nested"),
        ("receipt_root", "/forge/artifacts"),
        ("environment_name", "bad env"),
        ("version", 2),
        ("version", True),
    ],
)
def test_workspace_rejects_unsupported_or_overlapping_placement(field: str, value: object) -> None:
    values = binding().workspace.model_dump()
    values[field] = value
    with pytest.raises(ValidationError):
        MountedWorkspace.model_validate(values)


def test_envelope_and_receipt_bind_full_intent_and_placement(tmp_path: Path) -> None:
    fixture = harness(tmp_path)
    envelope = WorkerEnvelope[Request](
        intent=fixture.intent, handle=fixture.handle, binding=fixture.transport.binding
    )
    validate_receipt(fixture.receipt(), envelope)
    changed = intent(number=8)
    with pytest.raises(ValidationError, match="handle"):
        WorkerEnvelope[Request](
            intent=changed, handle=fixture.handle, binding=fixture.transport.binding
        )
    changed_binding = fixture.transport.binding.model_copy(update={"image_identity": "c" * 64})
    assert (
        stable_handle(fixture.intent, changed_binding, provider_id=fixture.provider.provider_id)
        != fixture.handle
    )


def test_submit_persists_app_before_call_and_duplicate_only_reattaches(tmp_path: Path) -> None:
    fixture = harness(tmp_path)
    journal_path = tmp_path / "provider" / f"{'1' * 32}-{'2' * 32}" / "journal.json"

    def inspect_before_call() -> None:
        record = json.loads(journal_path.read_bytes())
        assert record["launch_claimed"] is True
        assert record["app"] == {"app_id": "ap-owned", "volume_id": "vo-owned"}
        assert record["call_id"] is None

    fixture.transport.before_call = inspect_before_call
    fixture.submit()
    fixture.submit()
    restored = harness(tmp_path, transport=fixture.transport)
    restored.submit()
    assert restored.handle == fixture.handle
    assert fixture.transport.submissions == 1


@pytest.mark.parametrize("stage", ["launch", "app", "call"])
def test_interrupted_transport_never_resubmits(
    tmp_path: Path, stage: Literal["launch", "app", "call"]
) -> None:
    fixture = harness(tmp_path)
    fixture.transport.failure_after = stage
    fixture.transport.submit_error = RuntimeError("lost response")
    with pytest.raises(RuntimeError, match="lost response"):
        fixture.submit()
    fixture.transport.submit_error = None
    restored = harness(tmp_path, transport=fixture.transport)
    restored.submit()
    restored.provider.reconcile(restored.intent, None)
    assert restored.transport.submissions == 1
    if stage == "launch":
        assert restored.transport.stops == []


def test_callbacks_accept_same_identity_from_another_thread_and_close_after_submit(
    tmp_path: Path,
) -> None:
    fixture = harness(tmp_path)
    errors: list[BaseException] = []

    def shared_loop_thread() -> None:
        assert fixture.transport.app_callback is not None
        try:
            fixture.transport.app_callback(APP)
        except ValueError as error:
            errors.append(error)

    def during_submission() -> None:
        thread = Thread(target=shared_loop_thread)
        thread.start()
        thread.join(timeout=2)
        assert not thread.is_alive()

    fixture.transport.before_call = during_submission
    fixture.submit()
    assert errors == []
    assert fixture.transport.app_callback is not None
    with pytest.raises(ValueError, match="closed"):
        fixture.transport.app_callback(APP)
    assert fixture.transport.call_callback is not None
    with pytest.raises(ValueError, match="closed"):
        fixture.transport.call_callback("fc-replacement")


@pytest.mark.parametrize("state", ["succeeded", "failed", "cancelled"])
def test_terminal_receipt_requires_exact_quiet_evidence(
    tmp_path: Path, state: Literal["succeeded", "failed", "cancelled"]
) -> None:
    fixture = harness(tmp_path)
    fixture.submit()
    fixture.publish(fixture.receipt(state))
    fixture.transport.stop_to_quiet = False
    assert fixture.provider.reconcile(fixture.intent, fixture.handle).outcome.state == "running"
    fixture.transport.evidence = AppEvidence(
        app_id=APP.app_id, present=True, lifecycle_state=5, task_count=1
    )
    assert fixture.provider.reconcile(fixture.intent, fixture.handle).outcome.state == "running"
    fixture.transport.evidence = AppEvidence(
        app_id=APP.app_id, present=True, lifecycle_state=5, task_count=0
    )
    assert fixture.provider.reconcile(fixture.intent, fixture.handle).outcome.state == state


def test_already_quiet_success_requires_no_stop_or_cancel(tmp_path: Path) -> None:
    fixture = harness(tmp_path)
    fixture.submit()
    fixture.publish()
    fixture.transport.evidence = AppEvidence(
        app_id=APP.app_id, present=True, lifecycle_state=5, task_count=0
    )
    fixture.transport.stop_error = RuntimeError("unnecessary stop")
    fixture.transport.cancel_error = RuntimeError("unnecessary cancel")
    assert fixture.provider.cancel(fixture.intent, fixture.handle).outcome.state == "succeeded"
    assert fixture.provider.result(fixture.intent, fixture.handle).doubled == 14
    assert fixture.transport.stops == fixture.transport.cancels == []


@pytest.mark.parametrize(
    "present,lifecycle,tasks", [(False, None, 0), (True, None, 0), (True, 5, 1), (True, 4, 0)]
)
def test_incomplete_or_active_evidence_cannot_establish_quiet(
    tmp_path: Path, present: bool, lifecycle: int | None, tasks: int
) -> None:
    fixture = harness(tmp_path)
    fixture.submit()
    fixture.publish()
    fixture.transport.stop_to_quiet = False
    fixture.transport.evidence = AppEvidence(
        app_id=APP.app_id, present=present, lifecycle_state=lifecycle, task_count=tasks
    )
    observation = fixture.provider.reconcile(fixture.intent, fixture.handle)
    assert observation.outcome.state in {"running", "unknown"}


def test_quiet_without_receipt_is_unknown_until_explicit_cancel(tmp_path: Path) -> None:
    fixture = harness(tmp_path)
    fixture.submit()
    fixture.transport.evidence = AppEvidence(
        app_id=APP.app_id, present=True, lifecycle_state=5, task_count=0
    )
    assert fixture.provider.reconcile(fixture.intent, fixture.handle).outcome.state == "unknown"
    assert fixture.provider.cancel(fixture.intent, fixture.handle).outcome.state == "cancelled"
    assert fixture.transport.stops == fixture.transport.cancels == []


def test_cancel_persists_intent_before_both_actions_and_retains_uncertainty(tmp_path: Path) -> None:
    fixture = harness(tmp_path)
    fixture.submit()
    fixture.transport.cancel_error = RuntimeError("lost cancel acknowledgement")
    assert fixture.provider.cancel(fixture.intent, fixture.handle).outcome.state == "unknown"
    assert fixture.transport.cancels == ["fc-owned"]
    assert fixture.transport.stops == ["ap-owned"]
    restored = harness(tmp_path, transport=fixture.transport)
    # The exact quiet app needs no further cancellation acknowledgement.
    assert (
        restored.provider.reconcile(restored.intent, restored.handle).outcome.state == "cancelled"
    )


def test_cancel_stops_owned_app_even_when_control_reads_fail(tmp_path: Path) -> None:
    fixture = harness(tmp_path)
    fixture.submit()
    fixture.transport.read_error = OSError("control unavailable")
    assert fixture.provider.cancel(fixture.intent, fixture.handle).outcome.state == "unknown"
    assert fixture.transport.stops == ["ap-owned"]


@pytest.mark.parametrize(
    "field,value",
    [
        ("job_id", "3" * 32),
        ("intent_sha256", "c" * 64),
        ("binding_sha256", "c" * 64),
        ("worker_key", "other/v1"),
        ("ended_at", "2026-09-01T00:00:00Z"),
    ],
)
def test_wrong_receipt_evidence_never_stops_or_succeeds(
    tmp_path: Path, field: str, value: str
) -> None:
    fixture = harness(tmp_path)
    fixture.submit()
    values = fixture.receipt("failed").model_dump(mode="json")
    values[field] = value
    path = control_relative_path(
        fixture.transport.binding.workspace, fixture.handle, "terminal.json"
    )
    fixture.transport.controls[path] = json.dumps(values).encode()
    with pytest.raises(ValueError):
        fixture.provider.reconcile(fixture.intent, fixture.handle)
    assert fixture.transport.stops == []


def test_result_revalidates_receipt_and_does_not_download_artifact_bodies(tmp_path: Path) -> None:
    fixture = harness(tmp_path)
    fixture.submit()
    fixture.publish()
    assert fixture.provider.result(fixture.intent, fixture.handle).doubled == 14
    fixture.publish(fixture.receipt("failed"))
    with pytest.raises(ValueError, match="changed"):
        fixture.provider.result(fixture.intent, fixture.handle)
    assert all("terminal.json" in path for _, path, _ in fixture.transport.reads)


def test_untrusted_transport_cannot_exceed_control_cap(tmp_path: Path) -> None:
    fixture = harness(tmp_path)
    fixture.submit()
    path = control_relative_path(
        fixture.transport.binding.workspace, fixture.handle, "terminal.json"
    )
    fixture.transport.controls[path] = b"x" * (
        fixture.transport.binding.limits.max_control_bytes + 1
    )
    assert fixture.provider.reconcile(fixture.intent, fixture.handle).outcome.state == "unknown"
    assert fixture.transport.stops == []


def test_logs_read_immutable_sequences_with_bounded_cursor(tmp_path: Path) -> None:
    fixture = harness(tmp_path)
    fixture.submit()
    for sequence in range(1, 4):
        fixture.transport.controls[
            log_relative_path(fixture.transport.binding.workspace, fixture.handle, sequence)
        ] = LogEntry(sequence=sequence, message=f"line {sequence}").model_dump_json().encode()
    page = fixture.provider.logs(fixture.intent, fixture.handle, after=1, limit=1)
    assert page.entries == (LogEntry(sequence=2, message="line 2"),)
    assert page.next_sequence == 2
    assert len(fixture.transport.reads) == 1
    path = log_relative_path(fixture.transport.binding.workspace, fixture.handle, 3)
    fixture.transport.controls[path] = (
        LogEntry(sequence=4, message="wrong path").model_dump_json().encode()
    )
    with pytest.raises(ValueError, match="sequence"):
        fixture.provider.logs(fixture.intent, fixture.handle, after=2)


@pytest.mark.parametrize("error", [OSError("write interrupted"), KeyboardInterrupt("interrupted")])
def test_local_write_uncertainty_latches_all_invocations_and_preserves_primary(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, error: BaseException
) -> None:
    fixture = harness(tmp_path)

    def fail_write(
        self: DurableFiles, name: str, payload: bytes, *, exclusive: bool = False
    ) -> None:
        raise error

    monkeypatch.setattr(DurableFiles, "write", fail_write)
    with pytest.raises(type(error)) as raised:
        fixture.submit()
    assert raised.value is error
    with pytest.raises(PersistenceUncertain):
        fixture.provider.submit(intent(invocation_id="4" * 32), lambda _: None)
    assert fixture.transport.submissions == 0


def test_primary_transport_failure_survives_failed_uncertainty_reporting(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fixture = harness(tmp_path)
    primary = RuntimeError("primary transport failure")
    fixture.transport.submit_error = primary
    original = DurableFiles.write

    def fail_reporting(
        self: DurableFiles, name: str, payload: bytes, *, exclusive: bool = False
    ) -> None:
        if b"primary transport failure" in payload:
            raise OSError("reporting failure")
        original(self, name, payload, exclusive=exclusive)

    monkeypatch.setattr(DurableFiles, "write", fail_reporting)
    with pytest.raises(RuntimeError) as raised:
        fixture.submit()
    assert raised.value is primary
    assert any("reporting failure" in note for note in primary.__notes__)
    with pytest.raises(PersistenceUncertain):
        fixture.provider.cancel(fixture.intent, fixture.handle)


def test_controller_recovers_same_handle_after_restart_without_submission(tmp_path: Path) -> None:
    fixture = harness(tmp_path)
    controller = InvocationController(
        tmp_path / "controller",
        fixture.provider,
        Request,
        Result,
        worker_key="fixture/v1",
        clock=lambda: START,
    )
    status = controller.submit(fixture.intent.request, deadline=DEADLINE)
    assert status.handle == fixture.handle
    fixture.publish()
    restored = harness(tmp_path, transport=fixture.transport)
    reopened = InvocationController(
        tmp_path / "controller",
        restored.provider,
        Request,
        Result,
        worker_key="fixture/v1",
        clock=lambda: START,
    )
    assert isinstance(reopened.reconcile().outcome, Succeeded)
    assert reopened.result().doubled == 14
    assert reopened.submit(fixture.intent.request, deadline=DEADLINE).handle == fixture.handle
    assert fixture.transport.submissions == 1


def test_missing_journal_never_invents_owned_app_or_terminal_result(tmp_path: Path) -> None:
    fixture = harness(tmp_path)
    assert fixture.provider.reconcile(fixture.intent, None).handle is None
    with pytest.raises(ProviderError):
        fixture.provider.result(fixture.intent, fixture.handle)
    assert fixture.transport.reads == []
    assert fixture.transport.stops == []


def test_distinct_provider_roots_have_distinct_control_namespaces(tmp_path: Path) -> None:
    first = harness(tmp_path / "first")
    second = harness(tmp_path / "second")
    workspace = first.transport.binding.workspace
    assert first.intent == second.intent
    assert first.transport.binding == second.transport.binding
    assert first.handle != second.handle
    assert control_relative_path(workspace, first.handle, "terminal.json") != control_relative_path(
        workspace, second.handle, "terminal.json"
    )
    assert log_relative_path(workspace, first.handle, 1) != log_relative_path(
        workspace, second.handle, 1
    )


def test_foreign_success_cannot_stop_owned_app_and_logs_are_isolated(tmp_path: Path) -> None:
    first = harness(tmp_path / "first")
    second_transport = Transport(AppIdentity(app_id="ap-second", volume_id=APP.volume_id))
    second = harness(tmp_path / "second", transport=second_transport)
    first.submit()
    second.submit()
    second.transport.controls = first.transport.controls
    first.publish()
    workspace = first.transport.binding.workspace
    first.transport.controls[log_relative_path(workspace, first.handle, 1)] = (
        LogEntry(sequence=1, message="first provider only").model_dump_json().encode()
    )
    assert second.provider.reconcile(second.intent, second.handle).outcome.state == "running"
    assert second.provider.logs(second.intent, second.handle).entries == ()
    assert first.provider.logs(first.intent, first.handle).entries == (
        LogEntry(sequence=1, message="first provider only"),
    )
    second.publish(first.receipt())
    with pytest.raises(ValueError, match="accepted envelope"):
        second.provider.reconcile(second.intent, second.handle)
    assert second.transport.stops == []
    assert second.transport.cancels == []


@pytest.mark.parametrize("field", ["provider_id", "token"])
def test_receipt_requires_complete_accepted_handle(tmp_path: Path, field: str) -> None:
    fixture = harness(tmp_path)
    fixture.submit()
    foreign_handle = fixture.handle.model_copy(update={field: "f" * 64})
    fixture.publish(fixture.receipt().model_copy(update={"handle": foreign_handle}))
    with pytest.raises(ValueError, match="accepted envelope"):
        fixture.provider.reconcile(fixture.intent, fixture.handle)
    assert fixture.transport.stops == []


@pytest.mark.parametrize("remaining", [0, 500])
def test_padded_logs_obey_remaining_read_budget(tmp_path: Path, remaining: int) -> None:
    transport = Transport()
    limits = transport.binding.limits.model_copy(update={"max_control_bytes": 8192})
    transport.binding = transport.binding.model_copy(update={"limits": limits})
    fixture = harness(tmp_path, transport=transport)
    fixture.submit()
    workspace = transport.binding.workspace
    first = LogEntry(sequence=1, message="first").model_dump_json().encode()
    transport.controls[log_relative_path(workspace, fixture.handle, 1)] = first.ljust(
        limits.max_control_bytes - remaining, b" "
    )
    transport.controls[log_relative_path(workspace, fixture.handle, 2)] = (
        LogEntry(sequence=2, message="second").model_dump_json().encode()
    )
    page = fixture.provider.logs(fixture.intent, fixture.handle, limit=2)
    assert transport.reads[0][2] == limits.max_control_bytes
    if remaining == 0:
        assert len(transport.reads) == 1
        assert page.next_sequence == 1
    else:
        assert len(transport.reads) == 2
        assert transport.reads[1][2] == remaining
        assert page.next_sequence == 2


def test_terminal_outcome_retains_exact_quiet_evidence_in_journal(tmp_path: Path) -> None:
    fixture = harness(tmp_path)
    fixture.submit()
    fixture.publish()
    assert fixture.provider.reconcile(fixture.intent, fixture.handle).outcome.state == "succeeded"
    journal = tmp_path / "provider" / f"{'1' * 32}-{'2' * 32}" / "journal.json"
    persisted = json.loads(journal.read_bytes())
    assert persisted["quiet_evidence"] == {
        "app_id": "ap-owned",
        "present": True,
        "lifecycle_state": 5,
        "task_count": 0,
    }


def test_quiet_evidence_must_be_durable_before_returning_terminal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fixture = harness(tmp_path)
    fixture.submit()
    fixture.publish()
    original = DurableFiles.write

    def fail_quiet_publication(
        self: DurableFiles, name: str, payload: bytes, *, exclusive: bool = False
    ) -> None:
        if json.loads(payload).get("quiet_evidence") is not None:
            raise OSError("quiet evidence durability lost")
        original(self, name, payload, exclusive=exclusive)

    monkeypatch.setattr(DurableFiles, "write", fail_quiet_publication)
    with pytest.raises(OSError, match="quiet evidence durability"):
        fixture.provider.reconcile(fixture.intent, fixture.handle)
    with pytest.raises(PersistenceUncertain):
        fixture.provider.result(fixture.intent, fixture.handle)
