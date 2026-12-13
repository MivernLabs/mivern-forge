"""Exercise durable local invocation ownership with real typed workers and files."""

from __future__ import annotations

import json
import os
import stat
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from mivern_forge.execution import local
from mivern_forge.execution._persistence import DurableFiles, PersistenceUncertain
from mivern_forge.execution.invocations import (
    InvocationCancelled,
    InvocationContext,
    InvocationIntent,
    InvocationRecord,
    ProviderError,
    ProviderHandle,
    Succeeded,
)
from mivern_forge.execution.local import QueuedLocalProvider
from mivern_forge.pipeline.artifacts import digest


class Request(InvocationRecord):
    value: int


class Result(InvocationRecord):
    doubled: int


Worker = Callable[[Request, InvocationContext], Result]
Provider = QueuedLocalProvider[Request, Result]


def intent(*, value: int = 7, invocation_id: str = "b" * 32) -> InvocationIntent[Request]:
    request = Request(job_id="a" * 32, invocation_id=invocation_id, value=value)
    created = datetime.now(UTC)
    return InvocationIntent[Request](
        job_id=request.job_id,
        invocation_id=request.invocation_id,
        worker_key="double/v1",
        request=request,
        request_sha256=digest(request.model_dump(mode="json")),
        created_at=created,
        deadline=created + timedelta(minutes=5),
    )


def double(request: Request, context: InvocationContext) -> Result:
    context.check_cancelled()
    context.log(f"Doubling {request.value}")
    return Result(
        job_id=request.job_id, invocation_id=request.invocation_id, doubled=request.value * 2
    )


def provider(root: Path, worker: Worker = double, *, max_bytes: int = 1024 * 1024) -> Provider:
    return QueuedLocalProvider(
        root,
        request_model=Request,
        result_model=Result,
        worker_key="double/v1",
        worker=worker,
        max_metadata_bytes=max_bytes,
    )


def submit(local_provider: Provider, request: InvocationIntent[Request]) -> ProviderHandle:
    handles: list[ProviderHandle] = []
    local_provider.submit(request, handles.append)
    assert len(handles) == 1
    return handles[0]


def receipt_dir(root: Path, request: InvocationIntent[Request]) -> Path:
    return root / f"{request.job_id}-{request.invocation_id}"


def test_submit_only_queues_and_observation_never_executes(tmp_path: Path) -> None:
    calls: list[int] = []

    def worker(request: Request, context: InvocationContext) -> Result:
        calls.append(request.value)
        return double(request, context)

    local_provider = provider(tmp_path, worker)
    request = intent()
    handle = submit(local_provider, request)
    assert local_provider.reconcile(request, handle).outcome.state == "pending"
    assert local_provider.reconcile(request, None).handle == handle
    assert local_provider.logs(request, handle).entries == ()
    with pytest.raises(ProviderError, match="successful result"):
        local_provider.result(request, handle)
    assert calls == []
    assert local_provider.run(handle).outcome.state == "succeeded"
    assert local_provider.result(request, handle).doubled == 14
    assert calls == [7]
    assert local_provider.run(handle).outcome.state == "succeeded"
    assert calls == [7]


def test_reconstruction_retains_typed_result_and_lock_inode(tmp_path: Path) -> None:
    request = intent()
    handle = submit(provider(tmp_path), request)
    reconstructed = provider(tmp_path)
    outcome = reconstructed.run(handle)
    assert isinstance(outcome.outcome, Succeeded)
    assert outcome.outcome.result.doubled == 14
    path = receipt_dir(tmp_path, request) / "execution.lock"
    inode = path.stat().st_ino
    again = provider(tmp_path)
    assert again.result(request, handle) == Result(
        job_id=request.job_id, invocation_id=request.invocation_id, doubled=14
    )
    assert again.run(handle).outcome.state == "succeeded"
    assert path.stat().st_ino == inode
    assert json.loads(outcome.model_dump_json())["outcome"]["result"]["doubled"] == 14


def test_identical_submit_reattaches_changed_input_or_deadline_rejects(tmp_path: Path) -> None:
    local_provider = provider(tmp_path)
    request = intent()
    handle = submit(local_provider, request)
    assert submit(provider(tmp_path), request) == handle
    changed_request = request.request.model_copy(update={"value": 8})
    changed = request.model_copy(
        update={
            "request": changed_request,
            "request_sha256": digest(changed_request.model_dump(mode="json")),
        }
    )
    with pytest.raises(ValueError, match="different input"):
        submit(local_provider, changed)
    with pytest.raises(ValueError, match="different input"):
        submit(
            local_provider,
            request.model_copy(update={"deadline": request.deadline + timedelta(seconds=1)}),
        )
    assert local_provider.reconcile(request, handle).outcome.state == "pending"


def test_lost_acceptance_callback_reconciles_exact_intent_without_execution(tmp_path: Path) -> None:
    request = intent()
    local_provider = provider(tmp_path)

    def lost_callback(handle: ProviderHandle) -> None:
        raise ConnectionError("acceptance callback lost")

    with pytest.raises(ConnectionError, match="callback lost"):
        local_provider.submit(request, lost_callback)
    recovered = provider(tmp_path).reconcile(request, None)
    assert recovered.outcome.state == "pending"
    assert recovered.handle is not None
    assert local_provider.run(recovered.handle).outcome.state == "succeeded"


@pytest.mark.parametrize(
    "field,value", [("token", "bad"), ("job_id", "c" * 32), ("provider_id", "other")]
)
def test_wrong_handle_is_rejected(tmp_path: Path, field: str, value: str) -> None:
    local_provider = provider(tmp_path)
    request = intent()
    handle = submit(local_provider, request).model_copy(update={field: value})
    with pytest.raises(ValueError):
        local_provider.reconcile(request, handle)
    with pytest.raises((ValueError, ProviderError)):
        local_provider.run(handle)


@pytest.mark.parametrize("wrong_identity", [False, True])
def test_invalid_worker_result_records_failure_and_raises(
    tmp_path: Path, wrong_identity: bool
) -> None:
    def worker(request: Request, context: InvocationContext) -> Result:
        if wrong_identity:
            return Result(job_id="c" * 32, invocation_id=request.invocation_id, doubled=14)
        return Result.model_construct(
            job_id=request.job_id, invocation_id=request.invocation_id, doubled="14"
        )

    local_provider = provider(tmp_path, worker)
    request = intent()
    handle = submit(local_provider, request)
    with pytest.raises(ValueError):
        local_provider.run(handle)
    assert provider(tmp_path).reconcile(request, handle).outcome.state == "failed"
    with pytest.raises(ProviderError):
        local_provider.result(request, handle)


def test_interrupted_running_claim_becomes_unknown_and_cannot_replay(tmp_path: Path) -> None:
    calls: list[int] = []

    def interrupted(request: Request, context: InvocationContext) -> Result:
        calls.append(request.value)
        context.log("Worker entered")
        raise KeyboardInterrupt("process interruption shaped")

    local_provider = provider(tmp_path, interrupted)
    request = intent()
    handle = submit(local_provider, request)
    with pytest.raises(KeyboardInterrupt):
        local_provider.run(handle)
    reconstructed = provider(tmp_path)
    assert reconstructed.reconcile(request, handle).outcome.state == "unknown"
    directory = receipt_dir(tmp_path, request)
    # Even losing mutable progress cannot revoke the immutable execution claim.
    (directory / "status.json").unlink()
    assert reconstructed.run(handle).outcome.state == "unknown"
    assert calls == [7]
    assert reconstructed.cancel(request, handle).outcome.state == "unknown"
    following = intent(invocation_id="d" * 32)
    following_handle = submit(local_provider, following)
    assert local_provider.reconcile(following, following_handle).outcome.state == "pending"
    assert calls == [7]


def test_claim_is_exclusive_and_terminal_identity_is_checked(tmp_path: Path) -> None:
    local_provider = provider(tmp_path)
    request = intent()
    handle = submit(local_provider, request)
    local_provider.run(handle)
    directory = receipt_dir(tmp_path, request)
    claim = (directory / "execution.json").read_bytes()
    with pytest.raises(FileExistsError):
        DurableFiles(directory).write("execution.json", claim, exclusive=True)
    receipt = json.loads((directory / "status.json").read_bytes())
    receipt["outcome"]["result"]["job_id"] = "c" * 32
    DurableFiles(directory).write("status.json", json.dumps(receipt).encode())
    with pytest.raises(ValueError, match="identity mismatch"):
        provider(tmp_path).result(request, handle)


def test_cancel_queued_skips_worker_and_survives_reconstruction(tmp_path: Path) -> None:
    local_provider = provider(tmp_path)
    request = intent()
    handle = submit(local_provider, request)
    assert local_provider.cancel(request, None).outcome.state == "cancelled"
    assert provider(tmp_path).run(handle).outcome.state == "cancelled"
    assert not (receipt_dir(tmp_path, request) / "execution.json").exists()


@pytest.mark.parametrize("acknowledge", [False, True])
def test_running_cancel_requires_worker_acknowledgement(tmp_path: Path, acknowledge: bool) -> None:
    request = intent()
    local_provider: Provider

    def worker(value: Request, context: InvocationContext) -> Result:
        observation = provider(tmp_path).cancel(request, None)
        assert observation.outcome.state == "cancelling"
        assert provider(tmp_path).reconcile(request, None).outcome.state == "cancelling"
        if acknowledge:
            context.check_cancelled()
        return Result(job_id=value.job_id, invocation_id=value.invocation_id, doubled=14)

    local_provider = provider(tmp_path, worker)
    handle = submit(local_provider, request)
    assert local_provider.run(handle).outcome.state == ("cancelled" if acknowledge else "succeeded")


def test_swallowed_cancellation_acknowledgement_cannot_become_success(tmp_path: Path) -> None:
    request = intent()

    def worker(value: Request, context: InvocationContext) -> Result:
        provider(tmp_path).cancel(request, None)
        try:
            context.check_cancelled()
        except InvocationCancelled:
            pass
        return Result(job_id=value.job_id, invocation_id=value.invocation_id, doubled=14)

    local_provider = provider(tmp_path, worker)
    handle = submit(local_provider, request)
    assert local_provider.run(handle).outcome.state == "cancelled"


@pytest.mark.parametrize("expiry", ["queued", "during", "after"])
def test_original_absolute_deadline_before_during_and_after_work(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, expiry: str
) -> None:
    request = intent()
    current = request.created_at
    calls: list[int] = []

    class Clock:
        @staticmethod
        def now(tz: object = None) -> datetime:
            return current

    def worker(value: Request, context: InvocationContext) -> Result:
        nonlocal current
        calls.append(value.value)
        current = request.deadline
        if expiry == "during":
            context.check_cancelled()
        return Result(job_id=value.job_id, invocation_id=value.invocation_id, doubled=14)

    monkeypatch.setattr(local, "datetime", Clock)
    if expiry == "queued":
        current = request.deadline
    local_provider = provider(tmp_path, worker)
    handle = submit(local_provider, request)
    assert local_provider.run(handle).outcome.state == "cancelled"
    assert calls == ([] if expiry == "queued" else [7])
    assert provider(tmp_path).reconcile(request, handle).outcome.state == "cancelled"


def test_log_pages_have_bounded_cursor_and_limit(tmp_path: Path) -> None:
    def worker(value: Request, context: InvocationContext) -> Result:
        for message in ("first", "second", "third"):
            context.log(message)
        return Result(job_id=value.job_id, invocation_id=value.invocation_id, doubled=14)

    local_provider = provider(tmp_path, worker)
    request = intent()
    handle = submit(local_provider, request)
    local_provider.run(handle)
    page = provider(tmp_path).logs(request, handle, limit=2)
    assert [entry.message for entry in page.entries] == ["first", "second"]
    assert page.next_sequence == 2
    page = local_provider.logs(request, handle, after=page.next_sequence, limit=2)
    assert [entry.message for entry in page.entries] == ["third"]
    assert page.next_sequence == 3
    assert local_provider.logs(request, handle, after=3).entries == ()
    for after, limit in ((-1, 1), (0, 0), (0, 1001), (True, 1)):
        with pytest.raises(ValueError, match="cursor"):
            local_provider.logs(request, handle, after=after, limit=limit)


@pytest.mark.parametrize("overflow", ["message", "total"])
def test_log_overflow_caught_by_worker_is_never_success(tmp_path: Path, overflow: str) -> None:
    def worker(value: Request, context: InvocationContext) -> Result:
        try:
            for _ in range(10):
                context.log("x" * (4097 if overflow == "message" else 400))
        except ValueError:
            pass
        return Result(job_id=value.job_id, invocation_id=value.invocation_id, doubled=14)

    local_provider = provider(tmp_path, worker, max_bytes=4000)
    request = intent()
    handle = submit(local_provider, request)
    with pytest.raises(ValueError):
        local_provider.run(handle)
    assert local_provider.reconcile(request, handle).outcome.state != "succeeded"
    with pytest.raises(ProviderError):
        local_provider.result(request, handle)


def test_fsync_fault_latches_entire_provider_and_prevents_terminal_commit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    local_provider: Provider

    def failed_sync(descriptor: int) -> None:
        raise OSError("disk fsync failed")

    def worker(value: Request, context: InvocationContext) -> Result:
        monkeypatch.setattr("mivern_forge.execution._persistence.os.fsync", failed_sync)
        try:
            context.log("not durably logged")
        except PersistenceUncertain:
            pass
        return Result(job_id=value.job_id, invocation_id=value.invocation_id, doubled=14)

    local_provider = provider(tmp_path, worker)
    request = intent()
    handle = submit(local_provider, request)
    with pytest.raises(PersistenceUncertain):
        local_provider.run(handle)
    monkeypatch.undo()
    assert provider(tmp_path).reconcile(request, handle).outcome.state == "unknown"
    with pytest.raises(PersistenceUncertain):
        local_provider.cancel(request, handle)
    with pytest.raises(PersistenceUncertain):
        submit(local_provider, intent(invocation_id="d" * 32))
    assert not (receipt_dir(tmp_path, request) / "storage-uncertain").exists()


def test_primary_worker_error_survives_failure_reporting_fault(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    primary = RuntimeError("original worker failure")

    def failed_sync(descriptor: int) -> None:
        raise OSError("error reporting failed")

    def worker(value: Request, context: InvocationContext) -> Result:
        monkeypatch.setattr("mivern_forge.execution._persistence.os.fsync", failed_sync)
        raise primary

    local_provider = provider(tmp_path, worker)
    request = intent()
    handle = submit(local_provider, request)
    with pytest.raises(RuntimeError, match="original worker failure") as raised:
        local_provider.run(handle)
    assert raised.value is primary
    assert any("Could not persist worker failure" in note for note in primary.__notes__)
    monkeypatch.undo()
    with pytest.raises(PersistenceUncertain):
        local_provider.run(handle)
    assert provider(tmp_path).reconcile(request, handle).outcome.state == "unknown"


def test_uncertain_acceptance_callback_latches_provider_without_losing_queue(
    tmp_path: Path,
) -> None:
    local_provider = provider(tmp_path)
    request = intent()

    def uncertain(handle: ProviderHandle) -> None:
        raise PersistenceUncertain("controller acceptance receipt uncertain")

    with pytest.raises(PersistenceUncertain):
        local_provider.submit(request, uncertain)
    recovered = provider(tmp_path).reconcile(request, None)
    assert recovered.outcome.state == "pending"
    assert recovered.handle is not None
    with pytest.raises(PersistenceUncertain):
        local_provider.run(recovered.handle)


def test_external_worker_storage_uncertainty_prevents_provider_reporting(tmp_path: Path) -> None:
    def worker(value: Request, context: InvocationContext) -> Result:
        raise PersistenceUncertain("worker-owned storage uncertain")

    local_provider = provider(tmp_path, worker)
    request = intent()
    handle = submit(local_provider, request)
    with pytest.raises(PersistenceUncertain, match="worker-owned"):
        local_provider.run(handle)
    assert provider(tmp_path).reconcile(request, handle).outcome.state == "unknown"
    with pytest.raises(PersistenceUncertain):
        submit(local_provider, intent(invocation_id="d" * 32))


def test_live_retained_lock_prevents_second_run_and_observation_stays_running(
    tmp_path: Path,
) -> None:
    request = intent()
    handles: list[ProviderHandle] = []

    def worker(value: Request, context: InvocationContext) -> Result:
        reconstructed = provider(tmp_path)
        assert reconstructed.reconcile(request, handles[0]).outcome.state == "running"
        with pytest.raises(ValueError, match="owner"):
            reconstructed.run(handles[0])
        return double(value, context)

    local_provider = provider(tmp_path, worker)
    local_provider.submit(request, handles.append)
    assert local_provider.run(handles[0]).outcome.state == "succeeded"


def test_running_receipt_without_claim_never_becomes_executable(tmp_path: Path) -> None:
    def interrupted(value: Request, context: InvocationContext) -> Result:
        raise KeyboardInterrupt

    request = intent()
    local_provider = provider(tmp_path, interrupted)
    handle = submit(local_provider, request)
    with pytest.raises(KeyboardInterrupt):
        local_provider.run(handle)
    (receipt_dir(tmp_path, request) / "execution.json").unlink()
    reconstructed = provider(tmp_path)
    assert reconstructed.reconcile(request, handle).outcome.state == "unknown"
    assert reconstructed.run(handle).outcome.state == "unknown"


def test_terminal_receipt_is_not_quiescent_until_execution_lock_releases(tmp_path: Path) -> None:
    request = intent()
    local_provider = provider(tmp_path)
    handle = submit(local_provider, request)
    assert local_provider.run(handle).outcome.state == "succeeded"
    files = DurableFiles(receipt_dir(tmp_path, request))
    with files.lock("execution.lock"):
        reconstructed = provider(tmp_path)
        observation = reconstructed.reconcile(request, handle)
        assert observation.outcome.state == "running"
        assert "quiescent" not in observation.outcome.model_dump()
        with pytest.raises(ProviderError, match="successful result"):
            reconstructed.result(request, handle)
    observation = provider(tmp_path).reconcile(request, handle)
    assert isinstance(observation.outcome, Succeeded)
    assert observation.outcome.quiescent is True
    assert observation.outcome.result.doubled == 14


def test_completion_between_claim_and_status_reads_keeps_verified_success(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    request = intent()
    driver = provider(tmp_path)
    handle = submit(driver, request)
    observer = provider(tmp_path)
    original_read = DurableFiles.read
    interleaved = False

    def read_with_completion(files: DurableFiles, name: str) -> bytes | None:
        nonlocal interleaved
        payload = original_read(files, name)
        if name == "execution.json" and payload is None and not interleaved:
            interleaved = True
            # Complete actual typed work after the observer's missing-claim read,
            # before it reads the atomic terminal receipt from the same filesystem.
            assert driver.run(handle).outcome.state == "succeeded"
        return payload

    monkeypatch.setattr(DurableFiles, "read", read_with_completion)
    observation = observer.reconcile(request, handle)
    assert interleaved
    assert isinstance(observation.outcome, Succeeded)
    assert observation.outcome.quiescent is True
    assert observation.outcome.result.doubled == 14
    assert observer.result(request, handle).doubled == 14


@pytest.mark.parametrize("cached_destination", [False, True])
def test_interrupted_intent_fsync_blocks_other_invocations_without_mutation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cached_destination: bool
) -> None:
    local_provider = provider(tmp_path)
    request = intent()
    following = intent(invocation_id="d" * 32)
    receipt_dir(tmp_path, request).mkdir()
    if cached_destination:
        assert local_provider.reconcile(following, None).outcome.state == "unknown"
    primary = KeyboardInterrupt("intent file fsync interrupted")
    original_sync = os.fsync

    def interrupted_sync(descriptor: int) -> None:
        if stat.S_ISREG(os.fstat(descriptor).st_mode):
            raise primary
        original_sync(descriptor)

    with monkeypatch.context() as patch:
        patch.setattr("mivern_forge.execution._persistence.os.fsync", interrupted_sync)
        with pytest.raises(KeyboardInterrupt) as raised:
            submit(local_provider, request)
    assert raised.value is primary
    assert not (receipt_dir(tmp_path, request) / "intent.json").exists()
    retained = {
        path.relative_to(tmp_path): path.read_bytes() if path.is_file() else None
        for path in tmp_path.rglob("*")
    }
    assert any(path.name.startswith(".metadata-") for path in retained)
    with pytest.raises(PersistenceUncertain):
        submit(local_provider, following)
    assert not receipt_dir(tmp_path, following).exists()
    assert {
        path.relative_to(tmp_path): path.read_bytes() if path.is_file() else None
        for path in tmp_path.rglob("*")
    } == retained


@pytest.mark.parametrize("cancelled", [False, True])
def test_interrupted_terminal_reporting_preserves_primary_and_blocks_mutation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cancelled: bool
) -> None:
    primary = (
        InvocationCancelled("worker cancellation acknowledgement")
        if cancelled
        else RuntimeError("original worker failure")
    )
    reporting_error = KeyboardInterrupt("terminal receipt file fsync interrupted")
    original_sync = os.fsync

    def interrupted_sync(descriptor: int) -> None:
        if stat.S_ISREG(os.fstat(descriptor).st_mode):
            raise reporting_error
        original_sync(descriptor)

    def worker(value: Request, context: InvocationContext) -> Result:
        monkeypatch.setattr("mivern_forge.execution._persistence.os.fsync", interrupted_sync)
        raise primary

    local_provider = provider(tmp_path, worker)
    request = intent()
    handle = submit(local_provider, request)
    with pytest.raises((RuntimeError, KeyboardInterrupt)) as raised:
        local_provider.run(handle)
    monkeypatch.undo()
    assert raised.value is primary
    assert primary.__cause__ is reporting_error
    expected_note = "cancellation acknowledgement" if cancelled else "worker failure"
    assert any(f"Could not persist {expected_note}" in note for note in primary.__notes__)
    assert provider(tmp_path).reconcile(request, handle).outcome.state == "unknown"
    retained = {
        path.relative_to(tmp_path): path.read_bytes() if path.is_file() else None
        for path in tmp_path.rglob("*")
    }
    assert any(path.name.startswith(".metadata-") for path in retained)
    following = intent(invocation_id="d" * 32)
    with pytest.raises(PersistenceUncertain):
        submit(local_provider, following)
    with pytest.raises(PersistenceUncertain):
        local_provider.cancel(request, handle)
    assert not receipt_dir(tmp_path, following).exists()
    assert {
        path.relative_to(tmp_path): path.read_bytes() if path.is_file() else None
        for path in tmp_path.rglob("*")
    } == retained
