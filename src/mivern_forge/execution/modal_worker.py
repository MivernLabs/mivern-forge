"""Host injected operations or pipelines on a mounted Volume v1 workspace.

This module imports no provider SDK. Volume persistence and the application registry
are injected; container-local SQLite is discarded only after result verification.
"""

from __future__ import annotations

import hashlib
import sys
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Generic

from pydantic import JsonValue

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
from mivern_forge.execution.authored import (
    AuthoredDocument,
    AuthoredInvocation,
    AuthoredPipelineAdapter,
    AuthoredResult,
)
from mivern_forge.execution.invocations import (
    InvocationCancelled,
    InvocationContext,
    LogEntry,
    RequestT,
    ResultT,
    specialize_model,
)
from mivern_forge.execution.mounted_paths import MountedNamespace
from mivern_forge.execution.pipelines import (
    MAX_PIPELINE_BINDING_BYTES,
    MAX_PIPELINE_BYTES,
    PipelineInvocation,
    PipelineResult,
    PipelineTaskAdapter,
)
from mivern_forge.execution.tasks import (
    OperationTaskAdapter,
    ParametersT,
    TaskInvocation,
    TaskResult,
)
from mivern_forge.pipeline.artifacts import (
    ArtifactDraft,
    ArtifactIdentity,
    ArtifactRef,
    ContractRegistry,
    Producer,
)
from mivern_forge.pipeline.authoring import Pipeline
from mivern_forge.pipeline.checkpoint_publication import CheckpointLimits
from mivern_forge.pipeline.operations import OperationRegistry
from mivern_forge.pipeline.runner import LocalRunner
from mivern_forge.pipeline.storage import PublicationLimits
from mivern_forge.storage.modal_volume import ModalVolumeArtifactStore, VolumeIO


def _parse_envelope(payload: str, request_model: type[RequestT]) -> WorkerEnvelope[RequestT]:
    model = specialize_model(WorkerEnvelope[RequestT], request_model)
    return model.model_validate_json(payload)


def _validate_workspace(binding: ModalBinding, namespace: MountedNamespace) -> None:
    namespace.validate_workspace(binding.workspace)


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
        *,
        limits: PublicationLimits | None = None,
    ) -> ArtifactRef:
        self.guarded.ensure_writable()
        try:
            return super().publish(
                draft, source, producer, lineage, attempt_id, output, limits=limits
            )
        except BaseException:
            # Publication includes direct mounted writes before its first Volume commit.
            self.guarded.uncertain = True
            raise


class _MountedRecords:
    def __init__(
        self, binding: ModalBinding, volume: GuardedVolumeIO, namespace: MountedNamespace
    ) -> None:
        self.binding = binding
        self.volume = volume
        self.namespace = namespace

    def path(self, relative: str) -> Path:
        mount = Path(self.binding.workspace.mount_path)
        path = mount / relative
        return self.namespace.resolve(path)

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


@dataclass(frozen=True)
class _MountedWorker(Generic[RequestT, ResultT]):
    worker_key: str
    worker: Callable[[RequestT, InvocationContext], ResultT]
    verify_result: Callable[[RequestT, ResultT], object]


def _run_mounted_invocation(
    envelope_json: str,
    *,
    binding: ModalBinding,
    registry: OperationRegistry,
    request_model: type[RequestT],
    result_model: type[ResultT],
    base_dir: Callable[[RequestT], str],
    make_worker: Callable[[LocalRunner], _MountedWorker[RequestT, ResultT]],
    volume: VolumeIO,
    admit_request: Callable[[RequestT], None],
    checkpoint_limits: CheckpointLimits | None,
    clock: Callable[[], datetime] | None,
    namespace: MountedNamespace | None,
) -> str:
    binding = ModalBinding.model_validate_json(binding.model_dump_json())
    if len(envelope_json.encode("utf-8")) > binding.limits.max_control_bytes:
        raise ValueError("Worker envelope exceeds its byte bound")
    receipt_model = specialize_model(WorkerReceipt[ResultT], result_model)
    success_model = specialize_model(WorkerSucceeded[ResultT], result_model)
    envelope = _parse_envelope(envelope_json, request_model)
    if envelope.binding != binding:
        raise ValueError("Worker binding does not match the fixed application binding")
    request = envelope.intent.request
    base = Path(base_dir(request))
    if not base.is_relative_to(Path(binding.workspace.resource_root)):
        raise ValueError("Task base directory is outside the mounted resource namespace")
    now = clock or (lambda: datetime.now(UTC))
    namespace = namespace or MountedNamespace(binding.workspace.mount_path)
    guarded = GuardedVolumeIO(volume, after_reload=lambda: _validate_workspace(binding, namespace))
    records = _MountedRecords(binding, guarded, namespace)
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
        if local.is_relative_to(namespace.root):
            raise ValueError("Worker control SQLite must be outside the mounted Volume")
        store = _GuardedArtifactStore(binding, registry, guarded)
        runner = LocalRunner(local, registry, store, checkpoint_limits=checkpoint_limits)
        adapter = make_worker(runner)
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
                outcome=success_model(result=result),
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


def run_mounted_task(
    envelope_json: str,
    *,
    binding: ModalBinding,
    registry: OperationRegistry,
    operation_name: str,
    parameters_model: type[ParametersT],
    volume: VolumeIO,
    admit_request: Callable[[TaskInvocation[ParametersT]], None],
    checkpoint_limits: CheckpointLimits | None = None,
    clock: Callable[[], datetime] | None = None,
) -> str:
    """Execute one admitted operation with the shared mounted ownership lifecycle.

    Application admission must cover parameter paths. Resources and inputs must
    already exist in the mounted namespace; no paths or references are rewritten.
    """

    def make_worker(runner: LocalRunner) -> _MountedWorker[TaskInvocation[ParametersT], TaskResult]:
        adapter = OperationTaskAdapter(
            operation_name=operation_name,
            parameters_model=parameters_model,
            registry=registry,
            runner=runner,
        )
        return _MountedWorker(adapter.worker_key, adapter.worker, adapter.verify_result)

    return _run_mounted_invocation(
        envelope_json,
        binding=binding,
        registry=registry,
        request_model=specialize_model(TaskInvocation[ParametersT], parameters_model),
        result_model=TaskResult,
        base_dir=lambda request: request.base_dir,
        make_worker=make_worker,
        volume=volume,
        admit_request=admit_request,
        checkpoint_limits=checkpoint_limits,
        clock=clock,
        namespace=None,
    )


def run_mounted_pipeline(
    envelope_json: str,
    *,
    binding: ModalBinding,
    registry: OperationRegistry,
    operation_names: Sequence[str],
    profile_key: str,
    volume: VolumeIO,
    admit_request: Callable[[PipelineInvocation], None],
    checkpoint_limits: CheckpointLimits | None = None,
    clock: Callable[[], datetime] | None = None,
    namespace: MountedNamespace | None = None,
) -> str:
    """Plan, execute or verify one complete pipeline against mounted artifact bodies.

    SQLite stays temporary and local. Durable claims prohibit automatic replay;
    terminal worker evidence does not establish provider application quiescence.
    """
    if binding.limits.max_control_bytes != MAX_PIPELINE_BYTES:
        raise ValueError("Mounted pipeline host requires the full 1 MiB control-record allocation")
    if len(binding.model_dump_json(warnings="error").encode("utf-8")) > MAX_PIPELINE_BINDING_BYTES:
        raise ValueError("Mounted pipeline binding exceeds its 32 KiB metadata allocation")

    def make_worker(runner: LocalRunner) -> _MountedWorker[PipelineInvocation, PipelineResult]:
        adapter = PipelineTaskAdapter(
            registry=registry,
            operation_names=operation_names,
            runner=runner,
            profile_key=profile_key,
            resolve_base_dir=namespace.resolve if namespace is not None else None,
        )
        return _MountedWorker(adapter.worker_key, adapter.worker, adapter.validate_receipt)

    return _run_mounted_invocation(
        envelope_json,
        binding=binding,
        registry=registry,
        request_model=PipelineInvocation,
        result_model=PipelineResult,
        base_dir=lambda request: request.action.document.base_dir,
        make_worker=make_worker,
        volume=volume,
        admit_request=admit_request,
        checkpoint_limits=checkpoint_limits,
        clock=clock,
        namespace=namespace,
    )


def run_mounted_authored_pipeline(
    envelope_json: str,
    *,
    binding: ModalBinding,
    profile_key: str,
    code_sha256: str,
    load_pipeline: Callable[[dict[str, JsonValue], Path], Pipeline],
    admit_document: Callable[[AuthoredDocument], None],
    volume: VolumeIO,
    checkpoint_limits: CheckpointLimits | None = None,
    clock: Callable[[], datetime] | None = None,
    namespace: MountedNamespace | None = None,
) -> str:
    """Compile an admitted frontend document within the shared mounted claim/receipt lifecycle.

    The trusted application must admit every code reference and resource parameter
    before importing or resolving it. No source transfer, remote import discovery,
    laptop resource binding or independent storage lifecycle is introduced.
    """
    if binding.limits.max_control_bytes != MAX_PIPELINE_BYTES:
        raise ValueError("Mounted pipeline host requires the full 1 MiB control-record allocation")
    if len(binding.model_dump_json(warnings="error").encode("utf-8")) > MAX_PIPELINE_BINDING_BYTES:
        raise ValueError("Mounted pipeline binding exceeds its 32 KiB metadata allocation")

    def make_worker(runner: LocalRunner) -> _MountedWorker[AuthoredInvocation, AuthoredResult]:
        adapter = AuthoredPipelineAdapter(
            runner=runner,
            profile_key=profile_key,
            code_sha256=code_sha256,
            load_pipeline=load_pipeline,
            admit_document=admit_document,
            resolve_base_dir=namespace.resolve if namespace is not None else None,
        )
        return _MountedWorker(adapter.worker_key, adapter.worker, adapter.verify_result)

    def admit_request(request: AuthoredInvocation) -> None:
        document = AuthoredDocument.model_validate_json(request.action.document.model_dump_json())
        admit_document(document)
        if document != request.action.document:
            raise ValueError("Application admission mutated the authored document")

    return _run_mounted_invocation(
        envelope_json,
        binding=binding,
        registry=OperationRegistry(ContractRegistry()),
        request_model=AuthoredInvocation,
        result_model=AuthoredResult,
        base_dir=lambda request: request.action.document.base_dir,
        make_worker=make_worker,
        volume=volume,
        admit_request=admit_request,
        checkpoint_limits=checkpoint_limits,
        clock=clock,
        namespace=namespace,
    )
