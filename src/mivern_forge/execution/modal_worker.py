"""Run one injected operation against an explicitly mounted Volume v1 workspace.

This module imports no provider SDK. Volume persistence and the application registry
are injected; container-local SQLite is discarded only after result verification.
"""

from __future__ import annotations

import hashlib
import sys
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory

from mivern_forge.execution._modal_contracts import (
    ModalBinding,
    WorkerEnvelope,
    WorkerReceipt,
    WorkerStopped,
    WorkerSucceeded,
    control_relative_path,
    intent_digest,
    log_relative_path,
    validate_receipt,
)
from mivern_forge.execution._persistence import PersistenceUncertain
from mivern_forge.execution.invocations import (
    InvocationCancelled,
    InvocationContext,
    LogEntry,
    RequestT,
    specialize_model,
)
from mivern_forge.execution.tasks import (
    OperationTaskAdapter,
    ParametersT,
    TaskInvocation,
    TaskResult,
)
from mivern_forge.pipeline.artifacts import ArtifactDraft, ArtifactIdentity, ArtifactRef, Producer
from mivern_forge.pipeline.operations import OperationRegistry
from mivern_forge.pipeline.runner import LocalRunner
from mivern_forge.storage.modal_volume import ModalVolumeArtifactStore, VolumeIO


def _parse_envelope(payload: str, request_model: type[RequestT]) -> WorkerEnvelope[RequestT]:
    model = specialize_model(WorkerEnvelope[RequestT], request_model)
    return model.model_validate_json(payload)


def _validate_workspace(binding: ModalBinding) -> None:
    workspace = binding.workspace
    for value in (
        workspace.mount_path,
        workspace.resource_root,
        workspace.artifact_root,
        workspace.receipt_root,
    ):
        path = Path(value)
        if path.resolve() != path:
            raise ValueError("Mounted workspace paths may not redirect through symlinks")


class GuardedVolumeIO:
    """Share one permanent, process-local uncertainty latch across all Volume I/O.

    A fresh process must reconcile retained evidence. This latch is not a durable
    cross-container lock or a replacement for Volume consistency guarantees.
    """

    def __init__(self, volume: VolumeIO, *, after_reload: Callable[[], None]) -> None:
        self.volume = volume
        self.uncertain = False
        self.after_reload = after_reload

    def ensure_writable(self) -> None:
        if self.uncertain:
            raise PersistenceUncertain("Mounted persistence is uncertain; stop and reconcile")

    def commit(self) -> None:
        self.ensure_writable()
        try:
            self.volume.commit()
        except BaseException:
            self.uncertain = True
            raise

    def reload(self) -> None:
        self.ensure_writable()
        try:
            self.volume.reload()
            self.after_reload()
        except BaseException:
            self.uncertain = True
            raise


class _GuardedArtifactStore(ModalVolumeArtifactStore):
    def __init__(
        self, binding: ModalBinding, registry: OperationRegistry, volume: GuardedVolumeIO
    ) -> None:
        super().__init__(
            binding.workspace.artifact_root, registry.contracts, volume, volume_version=1
        )
        self.guarded = volume

    def publish(
        self,
        draft: ArtifactDraft,
        source: Path,
        producer: Producer,
        lineage: tuple[ArtifactIdentity, ...],
        attempt_id: str,
        output: str,
    ) -> ArtifactRef:
        self.guarded.ensure_writable()
        try:
            return super().publish(draft, source, producer, lineage, attempt_id, output)
        except BaseException:
            # Publication includes direct mounted writes before its first Volume commit.
            self.guarded.uncertain = True
            raise


class _MountedRecords:
    def __init__(self, binding: ModalBinding, volume: GuardedVolumeIO) -> None:
        self.binding = binding
        self.volume = volume

    def path(self, relative: str) -> Path:
        mount = Path(self.binding.workspace.mount_path)
        path = mount / relative
        if not path.is_relative_to(mount) or path.resolve() != path:
            raise ValueError("Mounted control path escapes its canonical namespace")
        return path

    def read(self, relative: str) -> bytes | None:
        path = self.path(relative)
        try:
            with path.open("rb") as stream:
                payload = stream.read(self.binding.limits.max_control_bytes + 1)
        except FileNotFoundError:
            return None
        if len(payload) > self.binding.limits.max_control_bytes:
            raise ValueError("Mounted control record exceeds its byte bound")
        return payload

    def publish(self, relative: str, payload: bytes) -> None:
        self.volume.ensure_writable()
        if len(payload) > self.binding.limits.max_control_bytes:
            raise ValueError("Mounted control record exceeds its byte bound")
        path = self.path(relative)
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("xb") as stream:
                stream.write(payload)
            self.volume.commit()
        except FileExistsError:
            raise
        except BaseException:
            self.volume.uncertain = True
            raise


def run_mounted_task(
    envelope_json: str,
    *,
    binding: ModalBinding,
    registry: OperationRegistry,
    operation_name: str,
    parameters_model: type[ParametersT],
    volume: VolumeIO,
    admit_request: Callable[[TaskInvocation[ParametersT]], None],
    clock: Callable[[], datetime] | None = None,
) -> str:
    """Execute an admitted operation and return its small terminal-receipt SHA.

    The caller must admit paths embedded in application parameters; Forge cannot
    identify arbitrary strings as paths. No parameters or references are rewritten.
    Resources and input artifacts must already be present in the mounted namespace.
    This single-owner claim is conservative reentry protection, not distributed fencing.
    """
    binding = ModalBinding.model_validate_json(binding.model_dump_json())
    if len(envelope_json.encode("utf-8")) > binding.limits.max_control_bytes:
        raise ValueError("Worker envelope exceeds its byte bound")
    request_model = specialize_model(TaskInvocation[ParametersT], parameters_model)
    receipt_model = WorkerReceipt[TaskResult]
    envelope = _parse_envelope(envelope_json, request_model)
    if envelope.binding != binding:
        raise ValueError("Worker binding does not match the fixed application binding")
    request = envelope.intent.request
    base = Path(request.base_dir)
    if not base.is_relative_to(Path(binding.workspace.resource_root)):
        raise ValueError("Task base directory is outside the mounted resource namespace")
    now = clock or (lambda: datetime.now(UTC))
    guarded = GuardedVolumeIO(volume, after_reload=lambda: _validate_workspace(binding))
    records = _MountedRecords(binding, guarded)
    started_path = control_relative_path(binding.workspace, envelope.handle, "started.json")
    terminal_path = control_relative_path(binding.workspace, envelope.handle, "terminal.json")
    guarded.reload()
    admit_request(request)
    started = records.read(started_path)
    if started is not None:
        previous = _parse_envelope(started.decode(), request_model)
        if previous != envelope:
            raise ValueError("Existing worker claim belongs to different content")
        terminal = records.read(terminal_path)
        if terminal is None:
            raise ValueError("Existing worker claim has no terminal evidence; reexecution refused")
        receipt = receipt_model.model_validate_json(terminal)
        validate_receipt(receipt, envelope)
        return hashlib.sha256(terminal).hexdigest()
    if records.read(terminal_path) is not None:
        raise ValueError("Terminal evidence without a matching worker claim")
    logs_written = 0
    log_failure: ValueError | None = None

    def check_cancelled() -> None:
        guarded.ensure_writable()
        if now() >= envelope.intent.deadline:
            raise InvocationCancelled("Worker observed its absolute invocation deadline")
        if log_failure is not None:
            raise log_failure

    def log(message: str) -> None:
        nonlocal logs_written, log_failure
        check_cancelled()
        if logs_written >= binding.limits.max_log_entries:
            log_failure = ValueError("Mounted log-entry allocation exhausted")
            raise log_failure
        entry = LogEntry(sequence=logs_written + 1, message=message)
        records.publish(
            log_relative_path(binding.workspace, envelope.handle, entry.sequence),
            entry.model_dump_json().encode(),
        )
        logs_written += 1

    with TemporaryDirectory(prefix="forge-modal-control-") as directory:
        local = Path(directory).resolve()
        if local.is_relative_to(Path(binding.workspace.mount_path)):
            raise ValueError("Worker control SQLite must be outside the mounted Volume")
        store = _GuardedArtifactStore(binding, registry, guarded)
        runner = LocalRunner(local, registry, store)
        adapter = OperationTaskAdapter(
            operation_name=operation_name,
            parameters_model=parameters_model,
            registry=registry,
            runner=runner,
        )
        if adapter.worker_key != envelope.intent.worker_key:
            raise ValueError("Application operation worker key does not match accepted intent")
        records.publish(started_path, envelope.model_dump_json().encode())
        try:
            check_cancelled()
            result = adapter.worker(
                request, InvocationContext(log=log, check_cancelled=check_cancelled)
            )
            adapter.verify_result(request, result)
            check_cancelled()
            ended_at = now()
            if ended_at >= envelope.intent.deadline:
                raise InvocationCancelled("Worker reached its deadline before terminal publication")
            receipt = receipt_model(
                job_id=request.job_id,
                invocation_id=request.invocation_id,
                handle=envelope.handle,
                intent_sha256=intent_digest(envelope.intent),
                binding_sha256=binding.key,
                worker_key=envelope.intent.worker_key,
                outcome=WorkerSucceeded[TaskResult](result=result),
                ended_at=ended_at,
            )
            validate_receipt(receipt, envelope)
            payload = receipt.model_dump_json().encode()
            records.publish(terminal_path, payload)
            return hashlib.sha256(payload).hexdigest()
        except BaseException as primary:
            if guarded.uncertain or not isinstance(primary, Exception):
                raise
            try:
                receipt = receipt_model(
                    job_id=request.job_id,
                    invocation_id=request.invocation_id,
                    handle=envelope.handle,
                    intent_sha256=intent_digest(envelope.intent),
                    binding_sha256=binding.key,
                    worker_key=envelope.intent.worker_key,
                    outcome=WorkerStopped(
                        state="cancelled" if isinstance(primary, InvocationCancelled) else "failed",
                        detail=f"{type(primary).__name__}: {primary}"[:4096],
                    ),
                    ended_at=now(),
                )
                validate_receipt(receipt, envelope)
                records.publish(terminal_path, receipt.model_dump_json().encode())
            finally:
                reporting_error = sys.exception()
                if reporting_error is not None and reporting_error is not primary:
                    primary.add_note(f"Worker terminal reporting also failed: {reporting_error}")
                    raise primary from reporting_error
            raise
