"""Authored mounted-volume operations; no SDK, provider, model or corpus access."""

from __future__ import annotations

import json
import os
import stat
import subprocess
import sys
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pydantic import BaseModel

from mivern_forge.execution._modal_contracts import (
    AppEvidence,
    AppIdentity,
    ModalBinding,
    ModalLimits,
    MountedWorkspace,
    WorkerEnvelope,
    WorkerReceipt,
    WorkerSucceeded,
    control_relative_path,
    stable_handle,
)
from mivern_forge.execution.invocations import (
    InvocationCancelled,
    InvocationController,
    InvocationIntent,
)
from mivern_forge.execution.modal import ModalInvocationProvider
from mivern_forge.execution.modal_worker import run_mounted_task
from mivern_forge.execution.tasks import OperationTaskAdapter, TaskInvocation, TaskResult
from mivern_forge.pipeline.artifacts import (
    ArtifactDraft,
    ArtifactManifest,
    ArtifactRef,
    ContractRegistry,
    Record,
    digest,
)
from mivern_forge.pipeline.operations import (
    BoundParameters,
    Operation,
    OperationRegistry,
    Port,
    TaskContext,
)
from mivern_forge.pipeline.runner import LocalRunner
from mivern_forge.storage.modal_volume import ModalVolumeArtifactStore

NOW = datetime(2026, 10, 27, tzinfo=UTC)


def test_modal_core_imports_without_sdk_domain_or_network(tmp_path: Path) -> None:
    root = Path(__file__).resolve().parents[1]
    process = subprocess.run(
        [
            sys.executable,
            "-I",
            str(root / "tests/fixtures/forge/import_modal_core_isolated.py"),
            str(root / "src"),
        ],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=20,
        check=True,
    )
    assert process.stdout.strip() == "SDK-free Forge Modal imports verified"


class Params(Record):
    multiplier: int = 2


class FixtureVolume:
    def __init__(self) -> None:
        self.commits = 0
        self.reloads = 0
        self.fail_at: int | None = None

    def commit(self) -> None:
        self.commits += 1
        if self.commits == self.fail_at:
            raise OSError("uncertain fixture commit")

    def reload(self) -> None:
        self.reloads += 1


def bind(raw: BaseModel, base: Path) -> BoundParameters:
    if not isinstance(raw, Params):
        raise TypeError("Expected Params")
    return BoundParameters(raw, raw.model_dump(mode="json"))


def validate_payload(root: Path, manifest: ArtifactManifest) -> None:
    if {payload.path for payload in manifest.payloads} != {"value.json"}:
        raise ValueError("Expected value.json")
    payload = json.loads((root / "value.json").read_bytes())
    if type(payload) is not int:
        raise ValueError("Expected an integer")


def make_registry(executions: list[str]) -> OperationRegistry:
    registry = OperationRegistry(ContractRegistry())
    registry.contracts.register("fixture.integer/v1", validate_payload)

    def emit(context: TaskContext, raw: BaseModel) -> dict[str, ArtifactDraft]:
        if not isinstance(raw, Params):
            raise TypeError("Expected Params")
        executions.append("execute")
        value = 6
        if context.inputs:
            value = json.loads((context.inputs["input"] / "value.json").read_bytes())
        context.check_cancelled()
        context.log("Writing authored fixture integer")
        output = context.workdir / "output"
        output.mkdir()
        (output / "value.json").write_text(str(value * raw.multiplier))
        return {
            "output": ArtifactDraft(
                kind="dataset",
                contract="fixture.integer/v1",
                files={"value.json": "application/json"},
            )
        }

    for name, inputs in (
        ("fixture.prepare@1", {}),
        ("fixture.report@1", {"input": Port(kind="dataset", contract="fixture.integer/v1")}),
    ):
        registry.register(
            Operation(
                name=name,
                parameters=Params,
                bind=bind,
                execute=emit,
                inputs=inputs,
                outputs={"output": Port(kind="dataset", contract="fixture.integer/v1")},
                code_sha256="a" * 64,
                environment_sha256="b" * 64,
                replay_safe=True,
                default_cache="reuse",
            )
        )
    return registry


@dataclass
class Case:
    binding: ModalBinding
    volume: FixtureVolume
    registry: OperationRegistry
    adapter: OperationTaskAdapter[Params]
    envelope: WorkerEnvelope[TaskInvocation[Params]]
    executions: list[str]

    def execute(self) -> str:
        return run_mounted_task(
            self.envelope.model_dump_json(),
            binding=self.binding,
            registry=self.registry,
            operation_name=self.adapter.operation_name,
            parameters_model=Params,
            volume=self.volume,
            admit_request=lambda request: None,
            clock=lambda: NOW,
        )

    def receipt(self) -> WorkerReceipt[TaskResult]:
        path = control_relative_path(self.binding.workspace, self.envelope.handle, "terminal.json")
        return WorkerReceipt[TaskResult].model_validate_json(
            (Path(self.binding.workspace.mount_path) / path).read_bytes()
        )


@pytest.fixture
def case(tmp_path: Path) -> Case:
    mount = tmp_path / "volume"
    resources = mount / "resources"
    resources.mkdir(parents=True)
    executions: list[str] = []
    registry = make_registry(executions)
    volume = FixtureVolume()
    store = ModalVolumeArtifactStore(
        mount / "artifacts", registry.contracts, volume, volume_version=1
    )
    adapter = OperationTaskAdapter(
        operation_name="fixture.prepare@1",
        parameters_model=Params,
        registry=registry,
        runner=LocalRunner(tmp_path / "preparation", registry, store),
    )
    binding = ModalBinding(
        workspace=MountedWorkspace(
            volume_name="existing-fixture",
            environment_name="tests",
            mount_path=str(mount),
            resource_root=str(resources),
            artifact_root=str(mount / "artifacts"),
            receipt_root=str(mount / "receipts"),
        ),
        limits=ModalLimits(
            cpu=1.0,
            memory_mb=1024,
            timeout_seconds=60,
            startup_timeout_seconds=30,
            rpc_timeout_seconds=5.0,
        ),
        entrypoint_identity="c" * 64,
        image_identity="d" * 64,
        worker_key=adapter.worker_key,
    )
    request = adapter.prepare(
        Params(),
        job_id="1" * 32,
        invocation_id="2" * 32,
        run_id="mounted",
        base_dir=resources,
        inputs={},
    )
    intent_model = InvocationIntent[TaskInvocation[Params]]
    intent = intent_model(
        job_id=request.job_id,
        invocation_id=request.invocation_id,
        worker_key=adapter.worker_key,
        request=request,
        request_sha256=digest(request.model_dump(mode="json")),
        created_at=NOW,
        deadline=NOW + timedelta(seconds=60),
    )
    envelope_model = WorkerEnvelope[TaskInvocation[Params]]
    envelope = envelope_model(
        intent=intent,
        binding=binding,
        handle=stable_handle(intent, binding, provider_id="fixture-modal"),
    )
    return Case(binding, volume, registry, adapter, envelope, executions)


def test_worker_executes_and_reattaches_without_reexecution(case: Case) -> None:
    pin = case.execute()
    receipt = case.receipt()
    assert isinstance(receipt.outcome, WorkerSucceeded)
    assert receipt.outcome.result.task_key == case.envelope.intent.request.spec.key
    assert case.execute() == pin
    assert len(case.executions) == 1
    assert not list(Path(case.binding.workspace.mount_path).rglob("*.sqlite"))
    root, _ = case.adapter.runner.store.read(receipt.outcome.result.outputs["output"])
    assert (root / "value.json").read_text() == "12"


def test_second_operation_consumes_committed_mounted_artifact(case: Case, tmp_path: Path) -> None:
    case.execute()
    first = case.receipt().outcome
    assert isinstance(first, WorkerSucceeded)
    adapter = OperationTaskAdapter(
        operation_name="fixture.report@1",
        parameters_model=Params,
        registry=case.registry,
        runner=LocalRunner(
            tmp_path / "report-preparation", case.registry, case.adapter.runner.store
        ),
    )
    request = adapter.prepare(
        Params(multiplier=3),
        job_id="3" * 32,
        invocation_id="4" * 32,
        run_id="report",
        base_dir=Path(case.binding.workspace.resource_root),
        inputs={"input": first.result.outputs["output"]},
    )
    intent_model = InvocationIntent[TaskInvocation[Params]]
    intent = intent_model(
        job_id=request.job_id,
        invocation_id=request.invocation_id,
        worker_key=adapter.worker_key,
        request=request,
        request_sha256=digest(request.model_dump(mode="json")),
        created_at=NOW,
        deadline=NOW + timedelta(seconds=60),
    )
    binding = case.binding.model_copy(update={"worker_key": adapter.worker_key})
    envelope = WorkerEnvelope[TaskInvocation[Params]](
        intent=intent,
        binding=binding,
        handle=stable_handle(intent, binding, provider_id="fixture-modal"),
    )
    report_case = Case(binding, case.volume, case.registry, adapter, envelope, case.executions)
    report_case.execute()
    outcome = report_case.receipt().outcome
    assert isinstance(outcome, WorkerSucceeded)
    root, _ = adapter.runner.store.read(outcome.result.outputs["output"])
    assert (root / "value.json").read_text() == "36"
    assert len(case.executions) == 2


def test_uncertain_started_commit_prevents_execution_and_final_flush(case: Case) -> None:
    case.volume.fail_at = 1
    with pytest.raises(OSError, match="uncertain fixture commit"):
        case.execute()
    assert case.executions == []
    assert case.volume.commits == 1
    with pytest.raises(ValueError, match="reexecution refused"):
        case.execute()
    assert case.volume.commits == 1


def test_binding_mismatch_rejects_before_writes(case: Case) -> None:
    case.binding = case.binding.model_copy(update={"image_identity": "e" * 64})
    with pytest.raises(ValueError, match="binding"):
        case.execute()
    assert case.volume.commits == case.volume.reloads == 0


def test_expired_request_records_cancellation_without_execution(case: Case) -> None:
    from mivern_forge.execution.invocations import InvocationCancelled

    with pytest.raises(InvocationCancelled):
        run_mounted_task(
            case.envelope.model_dump_json(),
            binding=case.binding,
            registry=case.registry,
            operation_name=case.adapter.operation_name,
            parameters_model=Params,
            volume=case.volume,
            admit_request=lambda request: None,
            clock=lambda: NOW + timedelta(minutes=2),
        )
    assert case.receipt().outcome.state == "cancelled"
    assert case.executions == []


class MountedFixtureTransport:
    """A local fixture transport; it exercises the actual worker, not Modal."""

    def __init__(self, case: Case) -> None:
        self.case = case
        self.binding = case.binding
        self.state = 3
        self.tasks = 1
        self.stop_acknowledged = False
        self.submissions = 0

    def submit(
        self,
        envelope_json: str,
        *,
        app_started: Callable[[AppIdentity], None],
        call_submitted: Callable[[str], None],
    ) -> None:
        self.submissions += 1
        app_started(AppIdentity(app_id="ap-fixture", volume_id="vo-fixture"))
        call_submitted("fc-fixture")
        run_mounted_task(
            envelope_json,
            binding=self.binding,
            registry=self.case.registry,
            operation_name=self.case.adapter.operation_name,
            parameters_model=Params,
            volume=self.case.volume,
            admit_request=lambda request: None,
            clock=lambda: NOW,
        )

    def observe_app(self, app_id: str) -> AppEvidence:
        return AppEvidence(
            app_id=app_id, present=True, lifecycle_state=self.state, task_count=self.tasks
        )

    def stop_app(self, app_id: str) -> None:
        assert app_id == "ap-fixture"
        self.stop_acknowledged = True
        if self.state != 5:
            self.state = 4

    def cancel_call(self, call_id: str) -> None:
        assert call_id == "fc-fixture"

    def read_control(self, volume_id: str, path: str, *, max_bytes: int) -> bytes | None:
        assert volume_id == "vo-fixture"
        try:
            with (Path(self.binding.workspace.mount_path) / path).open("rb") as stream:
                payload = stream.read(max_bytes + 1)
        except FileNotFoundError:
            return None
        if len(payload) > max_bytes:
            raise ValueError("Fixture control byte cap exceeded")
        return payload


def test_controller_requires_quiescence_after_actual_worker_receipt(
    case: Case, tmp_path: Path
) -> None:
    transport = MountedFixtureTransport(case)
    provider = ModalInvocationProvider(
        tmp_path / "provider",
        request_model=case.adapter.request_model,
        result_model=TaskResult,
        worker_key=case.adapter.worker_key,
        transport=transport,
    )
    controller = InvocationController(
        tmp_path / "controller",
        provider,
        case.adapter.request_model,
        TaskResult,
        worker_key=case.adapter.worker_key,
        clock=lambda: NOW,
    )
    request = case.envelope.intent.request
    queued = controller.submit(request, deadline=NOW + timedelta(minutes=1))
    assert queued.outcome.state == "pending"
    assert controller.reconcile().outcome.state != "succeeded"
    assert transport.stop_acknowledged
    with pytest.raises(ValueError, match="successful result"):
        controller.result()
    transport.state, transport.tasks = 5, 0
    status = controller.reconcile()
    assert status.outcome.state == "succeeded"
    result = controller.result()
    assert result.task_key == request.spec.key
    assert controller.logs().entries
    assert controller.submit(request, deadline=NOW + timedelta(minutes=1)).handle == queued.handle
    assert transport.submissions == len(case.executions) == 1


def test_partial_artifact_manifest_write_has_no_final_flush(
    case: Case, monkeypatch: pytest.MonkeyPatch
) -> None:
    original = os.fsync
    partial: Path | None = None

    def fail_manifest_sync(descriptor: int) -> None:
        nonlocal partial
        if stat.S_ISREG(os.fstat(descriptor).st_mode):
            manifests = list(Path(case.binding.workspace.artifact_root).rglob("artifact.json"))
            if manifests:
                partial = manifests[0]
                raise OSError("partial mounted manifest write")
        original(descriptor)

    monkeypatch.setattr(os, "fsync", fail_manifest_sync)
    with pytest.raises(OSError, match="partial mounted manifest"):
        case.execute()
    assert partial is not None and partial.exists()
    # Started receipt, operation log and payload commit precede the manifest write.
    assert case.volume.commits == 3
    terminal = control_relative_path(case.binding.workspace, case.envelope.handle, "terminal.json")
    assert not (Path(case.binding.workspace.mount_path) / terminal).exists()


def test_reload_cannot_redirect_artifact_namespace(
    case: Case, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    outside = tmp_path / "outside"
    outside.mkdir()

    def reload() -> None:
        case.volume.reloads += 1
        Path(case.binding.workspace.artifact_root).symlink_to(outside, target_is_directory=True)

    monkeypatch.setattr(case.volume, "reload", reload)
    with pytest.raises(ValueError, match="symlinks"):
        case.execute()
    assert case.executions == []
    assert list(outside.iterdir()) == []
    assert case.volume.commits == 0


def test_deadline_crossing_before_terminal_is_cancelled(
    case: Case, monkeypatch: pytest.MonkeyPatch
) -> None:
    original = OperationTaskAdapter.verify_result
    terminal_reads = 0
    verified = False

    def verify(
        adapter: OperationTaskAdapter[Params],
        request: TaskInvocation[Params],
        result: TaskResult,
    ) -> dict[str, ArtifactRef]:
        nonlocal verified
        outputs = original(adapter, request, result)
        verified = True
        return outputs

    def clock() -> datetime:
        nonlocal terminal_reads
        if not verified:
            return NOW
        terminal_reads += 1
        seconds = 59 if terminal_reads == 1 else 61
        return NOW + timedelta(seconds=seconds)

    monkeypatch.setattr(OperationTaskAdapter, "verify_result", verify)
    with pytest.raises(InvocationCancelled, match="before terminal"):
        run_mounted_task(
            case.envelope.model_dump_json(),
            binding=case.binding,
            registry=case.registry,
            operation_name=case.adapter.operation_name,
            parameters_model=Params,
            volume=case.volume,
            admit_request=lambda request: None,
            clock=clock,
        )
    assert case.receipt().outcome.state == "cancelled"
