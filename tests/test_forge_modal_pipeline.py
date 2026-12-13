"""Mounted pipeline lifecycle against authored commit/reload backing storage."""

from __future__ import annotations

import hashlib
import json
import shutil
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from forge_backed_volume import BackedVolume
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
    log_relative_path,
    stable_handle,
)
from mivern_forge.execution.invocations import (
    Active,
    InvocationController,
    InvocationIntent,
)
from mivern_forge.execution.modal import ModalInvocationProvider
from mivern_forge.execution.modal_worker import run_mounted_pipeline
from mivern_forge.execution.pipelines import (
    MAX_PIPELINE_BINDING_BYTES,
    MAX_PIPELINE_BYTES,
    MAX_PIPELINE_PAYLOAD_BYTES,
    ExecutedPipeline,
    ExecutePipeline,
    PipelineDocument,
    PipelineInvocation,
    PipelineResult,
    PipelineTaskAdapter,
    PlanPipeline,
    PreparedPipeline,
    VerifiedPipeline,
    VerifyPipeline,
)
from mivern_forge.pipeline.artifacts import (
    ArtifactDraft,
    ArtifactManifest,
    ArtifactRef,
    ContractRegistry,
    Record,
    digest,
)
from mivern_forge.pipeline.checkpoint_publication import CheckpointLimits
from mivern_forge.pipeline.operations import (
    BoundParameters,
    Operation,
    OperationRegistry,
    Port,
    TaskContext,
)
from mivern_forge.pipeline.planning import PipelineSpec, StepSpec
from mivern_forge.pipeline.runner import LocalRunner
from mivern_forge.storage.modal_volume import ModalVolumeArtifactStore

NOW = datetime(2026, 10, 27, tzinfo=UTC)
NAMES = ("fixture.emit@1", "fixture.consume@1")
LIMITS = CheckpointLimits(max_generations=2, max_payload_bytes=1024, max_files=2)


class Params(Record):
    value: int = 3
    checkpoint: bool = False
    fail: bool = False


@dataclass(frozen=True)
class Case:
    binding: ModalBinding
    registry: OperationRegistry
    volume: BackedVolume
    document: PipelineDocument
    adapter: PipelineTaskAdapter
    executions: list[str]

    def envelope(
        self, action: PlanPipeline | ExecutePipeline | VerifyPipeline, sequence: int
    ) -> WorkerEnvelope[PipelineInvocation]:
        request = PipelineInvocation(
            job_id="1" * 32, invocation_id=f"{sequence:032x}", action=action
        )
        intent = InvocationIntent[PipelineInvocation](
            job_id=request.job_id,
            invocation_id=request.invocation_id,
            worker_key=self.adapter.worker_key,
            request=request,
            request_sha256=digest(request.model_dump(mode="json")),
            created_at=NOW,
            deadline=NOW + timedelta(minutes=5),
        )
        return WorkerEnvelope[PipelineInvocation](
            intent=intent,
            handle=stable_handle(intent, self.binding, provider_id="modal:fixture"),
            binding=self.binding,
        )

    def run(self, envelope: WorkerEnvelope[PipelineInvocation]) -> str:
        return run_mounted_pipeline(
            envelope.model_dump_json(),
            binding=self.binding,
            registry=self.registry,
            operation_names=NAMES,
            profile_key="cpu",
            volume=self.volume,
            admit_request=lambda request: None,
            checkpoint_limits=LIMITS,
            clock=lambda: NOW,
        )

    def receipt(
        self, envelope: WorkerEnvelope[PipelineInvocation]
    ) -> WorkerReceipt[PipelineResult]:
        relative = control_relative_path(self.binding.workspace, envelope.handle, "terminal.json")
        return WorkerReceipt[PipelineResult].model_validate_json(
            (self.volume.mount / relative).read_bytes()
        )

    def call(
        self, action: PlanPipeline | ExecutePipeline | VerifyPipeline, sequence: int
    ) -> tuple[WorkerEnvelope[PipelineInvocation], PipelineResult]:
        envelope = self.envelope(action, sequence)
        self.run(envelope)
        receipt = self.receipt(envelope)
        assert isinstance(receipt.outcome, WorkerSucceeded)
        result = receipt.outcome.result
        return envelope, self.adapter.validate_receipt(envelope.intent.request, result)

    def prepare(self, document: PipelineDocument | None = None) -> PreparedPipeline:
        _, result = self.call(PlanPipeline(document=document or self.document), 1)
        assert isinstance(result.outcome, PreparedPipeline)
        return result.outcome


@pytest.fixture
def case(tmp_path: Path) -> Case:
    mount = tmp_path / "mounted"
    resources = mount / "resources"
    resources.mkdir(parents=True)
    volume = BackedVolume(mount, tmp_path / "durable")
    executions: list[str] = []
    registry = OperationRegistry(ContractRegistry())

    def validate(root: Path, manifest: ArtifactManifest) -> None:
        if {item.path for item in manifest.payloads} != {"value.txt"}:
            raise ValueError("Expected value.txt")
        int((root / "value.txt").read_text())

    registry.contracts.register("fixture.integer/v1", validate)

    def bind(raw: BaseModel, base: Path) -> BoundParameters:
        params = Params.model_validate(raw.model_dump())
        return BoundParameters(params, params.model_dump(mode="json"))

    def execute(context: TaskContext, raw: BaseModel) -> dict[str, ArtifactDraft]:
        params = Params.model_validate(raw.model_dump())
        executions.append("consume" if context.inputs else "emit")
        output = context.workdir / "output"
        output.mkdir()
        value = params.value
        if context.inputs:
            value += int((context.inputs["input"] / "value.txt").read_text())
        (output / "value.txt").write_text(str(value))
        draft = ArtifactDraft(
            kind="dataset", contract="fixture.integer/v1", files={"value.txt": "text/plain"}
        )
        if params.checkpoint:
            assert context.checkpoints is not None
            published = context.checkpoints.publish(
                draft.model_copy(update={"kind": "checkpoint"}), output
            )
            context.log(
                "checkpoint_snapshot "
                + json.dumps(
                    {
                        "source_root": str(published.source_root),
                        "ref": published.ref.model_dump(mode="json"),
                    }
                )
            )
        if params.fail:
            raise ValueError("authored worker interruption")
        return {"output": draft}

    for name, inputs in (
        (NAMES[0], {}),
        (NAMES[1], {"input": Port(kind="dataset", contract="fixture.integer/v1")}),
    ):
        registry.register(
            Operation(
                name=name,
                parameters=Params,
                bind=bind,
                execute=execute,
                inputs=inputs,
                outputs={"output": Port(kind="dataset", contract="fixture.integer/v1")},
                code_sha256="a" * 64,
                environment_sha256="b" * 64,
            )
        )
    store = ModalVolumeArtifactStore(
        mount / "artifacts", registry.contracts, volume, volume_version=1
    )
    adapter = PipelineTaskAdapter(
        registry=registry,
        operation_names=NAMES,
        profile_key="cpu",
        runner=LocalRunner(tmp_path / "controller-only", registry, store, checkpoint_limits=LIMITS),
    )
    binding = ModalBinding(
        workspace=MountedWorkspace(
            volume_name="fixture",
            environment_name="main",
            mount_path=str(mount),
            resource_root=str(resources),
            artifact_root=str(store.root),
            receipt_root=str(mount / "receipts"),
        ),
        limits=ModalLimits(
            cpu=1.0,
            memory_mb=512,
            timeout_seconds=300,
            startup_timeout_seconds=30,
            rpc_timeout_seconds=5.0,
        ),
        entrypoint_identity="c" * 64,
        image_identity="d" * 64,
        worker_key=adapter.worker_key,
    )
    document = PipelineDocument(
        spec=PipelineSpec(
            apiVersion="mivern.pipeline/v1",
            kind="Pipeline",
            name="Mounted fixture",
            steps={
                "emit": StepSpec(operation=NAMES[0], params={"value": 3}),
                "consume": StepSpec(
                    operation=NAMES[1], params={"value": 4}, inputs={"input": "step://emit/output"}
                ),
            },
        ),
        base_dir=str(resources),
        run_id="mounted-run",
    )
    return Case(binding, registry, volume, document, adapter, executions)


def test_mounted_plan_execute_verify_and_bad_body(case: Case) -> None:
    prepared = case.prepare()
    assert case.executions == []
    assert not case.adapter.runner.state.path.exists()
    envelope, result = case.call(ExecutePipeline(document=case.document, expected=prepared), 2)
    assert isinstance(result.outcome, ExecutedPipeline)
    executed = result.outcome
    assert case.executions == ["emit", "consume"]
    assert (
        case.run(envelope)
        == hashlib.sha256(case.receipt(envelope).model_dump_json().encode()).hexdigest()
    )
    assert case.executions == ["emit", "consume"]
    case.volume.reload()
    _, verified = case.call(
        VerifyPipeline(document=case.document, expected=prepared, execution=executed), 3
    )
    assert isinstance(verified.outcome, VerifiedPipeline)
    assert not list(case.volume.mount.rglob("*.sqlite"))
    ref = executed.steps["consume"].outputs["output"]
    payload = case.volume.mount / "artifacts" / ref.path / "payload/value.txt"
    assert payload.read_text() == "7"
    payload.write_text("bad")
    case.volume.commit()
    bad = case.envelope(
        VerifyPipeline(document=case.document, expected=prepared, execution=executed), 4
    )
    with pytest.raises(ValueError, match="digest/size mismatch"):
        case.run(bad)
    assert case.receipt(bad).outcome.state == "failed"


def test_prepared_followups_fit_complete_modal_records_with_headroom(case: Case) -> None:
    document = case.document.model_copy(
        update={"spec": case.document.spec.model_copy(update={"name": "n" * 900000})}, deep=True
    )
    prepared = case.prepare(document)
    execute = case.envelope(ExecutePipeline(document=document, expected=prepared), 2)
    assert len(execute.intent.request.model_dump_json().encode()) < MAX_PIPELINE_PAYLOAD_BYTES
    assert len(execute.model_dump_json().encode()) < MAX_PIPELINE_BYTES
    case.run(execute)
    receipt = case.receipt(execute)
    assert isinstance(receipt.outcome, WorkerSucceeded)
    assert len(receipt.model_dump_json().encode()) < MAX_PIPELINE_BYTES
    executed = receipt.outcome.result.outcome
    assert isinstance(executed, ExecutedPipeline)
    verify = case.envelope(
        VerifyPipeline(document=document, expected=prepared, execution=executed), 3
    )
    assert len(verify.intent.request.model_dump_json().encode()) < MAX_PIPELINE_PAYLOAD_BYTES
    assert len(verify.model_dump_json().encode()) < MAX_PIPELINE_BYTES
    case.run(verify)
    assert case.receipt(verify).outcome.state == "succeeded"


@pytest.mark.parametrize("allocation", ["control", "binding"])
def test_pipeline_control_allocations_reject_before_mounted_state(
    case: Case, allocation: str
) -> None:
    binding = case.binding
    if allocation == "control":
        binding = binding.model_copy(
            update={"limits": binding.limits.model_copy(update={"max_control_bytes": 65536})}
        )
        expected = "full 1 MiB"
    else:
        binding = binding.model_copy(
            update={
                "workspace": binding.workspace.model_copy(
                    update={
                        "resource_root": binding.workspace.mount_path
                        + "/"
                        + "r" * MAX_PIPELINE_BINDING_BYTES
                    }
                )
            }
        )
        expected = "32 KiB metadata"
    envelope = case.envelope(PlanPipeline(document=case.document), 1)
    commits = case.volume.commits
    with pytest.raises(ValueError, match=expected):
        run_mounted_pipeline(
            envelope.model_dump_json(),
            binding=binding,
            registry=case.registry,
            operation_names=NAMES,
            profile_key="cpu",
            volume=case.volume,
            admit_request=lambda request: None,
            checkpoint_limits=LIMITS,
            clock=lambda: NOW,
        )
    assert case.volume.commits == commits
    assert not Path(binding.workspace.receipt_root).exists()
    assert case.executions == []


def test_checkpoint_and_completed_step_survive_failed_host(case: Case) -> None:
    document = case.document.model_copy(deep=True)
    document.spec.steps["consume"] = StepSpec(
        operation=NAMES[1],
        params={"checkpoint": True, "fail": True},
        inputs={"input": "step://emit/output"},
    )
    prepared = case.prepare(document)
    envelope = case.envelope(ExecutePipeline(document=document, expected=prepared), 2)
    with pytest.raises(ValueError, match="authored worker interruption"):
        case.run(envelope)
    assert case.receipt(envelope).outcome.state == "failed"
    shutil.rmtree(case.volume.mount)
    shutil.copytree(case.volume.backing, case.volume.mount)
    first = json.loads(
        (
            case.volume.mount / log_relative_path(case.binding.workspace, envelope.handle, 1)
        ).read_text()
    )
    assert first["message"].startswith("pipeline_step_completed ")
    second = json.loads(
        (
            case.volume.mount / log_relative_path(case.binding.workspace, envelope.handle, 2)
        ).read_text()
    )
    snapshot = json.loads(second["message"].removeprefix("checkpoint_snapshot "))
    ref = ArtifactRef.model_validate(snapshot["ref"])
    assert snapshot["source_root"] == case.binding.workspace.artifact_root
    root, _ = case.adapter.runner.store.read(ref)
    assert (root / "value.txt").read_text() == "6"
    assert not list(case.volume.backing.rglob("*.sqlite"))
    before = list(case.executions)
    case.run(envelope)
    assert case.executions == before


def test_uncertain_started_commit_blocks_reentry(case: Case) -> None:
    envelope = case.envelope(PlanPipeline(document=case.document), 1)
    case.volume.fail_after_commit = True
    with pytest.raises(OSError, match="uncertain fixture"):
        case.run(envelope)
    with pytest.raises(ValueError, match="reexecution refused"):
        case.run(envelope)
    assert case.executions == []


class FixtureTransport:
    def __init__(self, case: Case) -> None:
        self.case = case
        self.binding = case.binding
        self.state = 3
        self.tasks = 1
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
        self.case.run(WorkerEnvelope[PipelineInvocation].model_validate_json(envelope_json))

    def observe_app(self, app_id: str) -> AppEvidence:
        return AppEvidence(
            app_id=app_id, present=True, lifecycle_state=self.state, task_count=self.tasks
        )

    def stop_app(self, app_id: str) -> None:
        self.state = 4

    def cancel_call(self, call_id: str) -> None:
        pass

    def read_control(self, volume_id: str, path: str, *, max_bytes: int) -> bytes | None:
        try:
            with (self.case.volume.mount / path).open("rb") as stream:
                payload = stream.read(max_bytes + 1)
        except FileNotFoundError:
            return None
        if len(payload) > max_bytes:
            raise ValueError("Fixture control byte cap exceeded")
        return payload


def test_fresh_controller_requires_separate_quiescence_evidence(case: Case, tmp_path: Path) -> None:
    transport = FixtureTransport(case)

    def controller() -> InvocationController[PipelineInvocation, PipelineResult]:
        provider = ModalInvocationProvider(
            tmp_path / "provider",
            request_model=PipelineInvocation,
            result_model=PipelineResult,
            worker_key=case.adapter.worker_key,
            transport=transport,
        )
        return InvocationController(
            tmp_path / "controller",
            provider,
            PipelineInvocation,
            PipelineResult,
            worker_key=case.adapter.worker_key,
            clock=lambda: NOW,
        )

    original = controller()
    request = PipelineInvocation(
        job_id="1" * 32, invocation_id="2" * 32, action=PlanPipeline(document=case.document)
    )
    original.submit(request, deadline=NOW + timedelta(minutes=5))
    reattached = controller()
    assert isinstance(reattached.reconcile().outcome, Active)
    with pytest.raises(ValueError, match="successful result"):
        reattached.result()
    transport.state, transport.tasks = 5, 0
    assert reattached.reconcile().outcome.state == "succeeded"
    result = reattached.result()
    case.adapter.validate_receipt(request, result)
    assert transport.submissions == 1
