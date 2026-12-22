"""Authored documents compile only inside an admitted, guarded mounted host."""

from __future__ import annotations

import copy
import hashlib
import json
import shutil
import subprocess
import sys
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pydantic import JsonValue

from mivern_forge.config import load_pipeline_document
from mivern_forge.execution import authored
from mivern_forge.execution._modal_contracts import (
    ModalBinding,
    ModalLimits,
    MountedWorkspace,
    WorkerEnvelope,
    WorkerReceipt,
    WorkerSucceeded,
    control_relative_path,
    stable_handle,
)
from mivern_forge.execution.authored import (
    AuthoredDocument,
    AuthoredInvocation,
    AuthoredPipelineAdapter,
    AuthoredResult,
    ExecuteAuthoredPipeline,
    ExecutedAuthoredPipeline,
    PlanAuthoredPipeline,
    PreparedAuthoredPipeline,
    VerifiedAuthoredPipeline,
    VerifyAuthoredPipeline,
    authored_worker_key,
    validate_authored_result,
)
from mivern_forge.execution.invocations import InvocationContext, InvocationIntent
from mivern_forge.execution.modal_worker import run_mounted_authored_pipeline
from mivern_forge.execution.pipelines import MAX_PIPELINE_PAYLOAD_BYTES, PreparedPipeline
from mivern_forge.pipeline import identity_code
from mivern_forge.pipeline.artifacts import ContractRegistry, digest
from mivern_forge.pipeline.authoring import Pipeline
from mivern_forge.pipeline.operations import OperationRegistry
from mivern_forge.pipeline.runner import LocalRunner

NOW = datetime(2026, 10, 28, tzinfo=UTC)
PROFILE = "authored-cpu"
CODE = """from pandas import DataFrame

def count(frame: DataFrame) -> int:
    return len(frame)

def count_text(text: str) -> int:
    return len(text)
"""


class BackedVolume:
    def __init__(self, mount: Path, backing: Path) -> None:
        self.mount = mount
        self.backing = backing
        self.commits = 0
        self.fail_on_commit: int | None = None
        self.commit()

    def commit(self) -> None:
        if self.backing.exists():
            shutil.rmtree(self.backing)
        shutil.copytree(self.mount, self.backing)
        self.commits += 1
        if self.fail_on_commit == self.commits:
            raise OSError("commit persisted but response was lost")

    def reload(self) -> None:
        if self.mount.exists():
            shutil.rmtree(self.mount)
        shutil.copytree(self.backing, self.mount)


@dataclass(frozen=True)
class Case:
    document: AuthoredDocument
    binding: ModalBinding
    volume: BackedVolume
    code: Path
    code_sha256: str
    events: list[str]

    def admit(self, document: AuthoredDocument) -> None:
        self.events.append("admit")
        if document.base_dir != self.binding.workspace.resource_root:
            raise ValueError("Unadmitted resource namespace")
        steps = document.data.get("steps")
        if not isinstance(steps, dict):
            raise ValueError("Missing steps")
        for step in steps.values():
            if not isinstance(step, dict):
                raise ValueError("Malformed step")
            operation = step.get("operation")
            if isinstance(operation, dict):
                if operation.get("python") not in {
                    f"{self.code}:count",
                    f"{self.code}:count_text",
                }:
                    raise ValueError("Unadmitted application code reference")
            elif operation != "tables.read_csv":
                raise ValueError("Unadmitted adapter operation")
            if operation == "tables.read_csv":
                inputs = step.get("inputs")
                if not isinstance(inputs, dict) or inputs.get("path") != "rows.csv":
                    raise ValueError("Unadmitted source parameter")

    def load(self, data: dict[str, JsonValue], base: Path) -> Pipeline:
        self.events.append("load")
        if hashlib.sha256(self.code.read_bytes()).hexdigest() != self.code_sha256:
            raise ValueError("Packaged code no longer matches the trusted code pin")
        return load_pipeline_document(data, base_dir=base)

    def adapter(self, workspace: Path) -> AuthoredPipelineAdapter:
        registry = OperationRegistry(ContractRegistry())
        return AuthoredPipelineAdapter(
            runner=LocalRunner(workspace, registry),
            profile_key=PROFILE,
            code_sha256=self.code_sha256,
            load_pipeline=self.load,
            admit_document=self.admit,
        )

    def envelope(
        self,
        action: PlanAuthoredPipeline | ExecuteAuthoredPipeline | VerifyAuthoredPipeline,
        sequence: int,
    ) -> WorkerEnvelope[AuthoredInvocation]:
        request = AuthoredInvocation(
            job_id="1" * 32, invocation_id=f"{sequence:032x}", action=action
        )
        intent = InvocationIntent[AuthoredInvocation](
            job_id=request.job_id,
            invocation_id=request.invocation_id,
            request=request,
            request_sha256=digest(request.model_dump(mode="json")),
            worker_key=self.binding.worker_key,
            created_at=NOW,
            deadline=NOW + timedelta(minutes=5),
        )
        return WorkerEnvelope[AuthoredInvocation](
            intent=intent,
            binding=self.binding,
            handle=stable_handle(intent, self.binding, provider_id="modal:authored-fixture"),
        )

    def run(self, envelope: WorkerEnvelope[AuthoredInvocation]) -> str:
        return run_mounted_authored_pipeline(
            envelope.model_dump_json(),
            binding=self.binding,
            profile_key=PROFILE,
            code_sha256=self.code_sha256,
            load_pipeline=self.load,
            admit_document=self.admit,
            volume=self.volume,
            clock=lambda: NOW,
        )

    def call(
        self,
        action: PlanAuthoredPipeline | ExecuteAuthoredPipeline | VerifyAuthoredPipeline,
        sequence: int,
    ) -> tuple[WorkerEnvelope[AuthoredInvocation], AuthoredResult]:
        envelope = self.envelope(action, sequence)
        expected_hash = self.run(envelope)
        path = self.volume.mount / control_relative_path(
            self.binding.workspace, envelope.handle, "terminal.json"
        )
        assert hashlib.sha256(path.read_bytes()).hexdigest() == expected_hash
        receipt = WorkerReceipt[AuthoredResult].model_validate_json(path.read_bytes())
        assert isinstance(receipt.outcome, WorkerSucceeded)
        result = validate_authored_result(
            envelope.intent.request,
            receipt.outcome.result,
            worker_key=self.binding.worker_key,
            profile_key=PROFILE,
        )
        return envelope, result

    def prepare(self) -> PreparedAuthoredPipeline:
        _, result = self.call(PlanAuthoredPipeline(document=self.document), 1)
        assert isinstance(result.outcome, PreparedAuthoredPipeline)
        return result.outcome


@pytest.fixture
def case(tmp_path: Path) -> Case:
    mount = tmp_path / "mount"
    resources = mount / "resources"
    resources.mkdir(parents=True)
    (resources / "rows.csv").write_text("query,positive\none,first\ntwo,second\n")
    code = tmp_path / "packaged.py"
    code.write_text(CODE)
    code_sha256 = hashlib.sha256(code.read_bytes()).hexdigest()
    worker_key = authored_worker_key(profile_key=PROFILE, code_sha256=code_sha256)
    binding = ModalBinding(
        workspace=MountedWorkspace(
            volume_name="authored-fixture",
            environment_name="main",
            mount_path=str(mount),
            resource_root=str(resources),
            artifact_root=str(mount / "artifacts"),
            receipt_root=str(mount / "receipts"),
        ),
        limits=ModalLimits(
            cpu=1.0,
            memory_mb=512,
            timeout_seconds=300,
            startup_timeout_seconds=30,
            rpc_timeout_seconds=5.0,
        ),
        worker_key=worker_key,
        entrypoint_identity="e" * 64,
        image_identity="f" * 64,
    )
    document = AuthoredDocument(
        data={
            "apiVersion": "mivern.forge/v1",
            "kind": "Pipeline",
            "name": "Mounted authored fixture",
            "adapters": {"tables": {"type": "pandas"}},
            "steps": {
                "read": {"operation": "tables.read_csv", "inputs": {"path": "rows.csv"}},
                "count": {
                    "operation": {"python": f"{code}:count"},
                    "inputs": {"frame": "step://read/result"},
                },
            },
        },
        base_dir=str(resources),
        run_id="authored-run",
    )
    return Case(document, binding, BackedVolume(mount, tmp_path / "backing"), code, code_sha256, [])


def test_remote_authored_plan_execute_verify_survives_mount_replacement(case: Case) -> None:
    prepared = case.prepare()
    assert prepared.authored_sha256 == case.document.key
    assert prepared.worker_key == case.binding.worker_key
    assert case.events[:3] == ["admit", "admit", "load"]
    shutil.rmtree(case.volume.mount)
    _, executed = case.call(ExecuteAuthoredPipeline(document=case.document, expected=prepared), 2)
    assert isinstance(executed.outcome, ExecutedAuthoredPipeline)
    completion = executed.outcome.execution.steps["count"]
    ref = completion.outputs["result"]
    value = case.volume.backing / "artifacts" / ref.path / "payload" / "value.json"
    assert json.loads(value.read_bytes()) == 2
    shutil.rmtree(case.volume.mount)
    _, verified = case.call(
        VerifyAuthoredPipeline(
            document=case.document, expected=prepared, execution=executed.outcome
        ),
        3,
    )
    assert isinstance(verified.outcome, VerifiedAuthoredPipeline)
    assert verified.outcome.verification.execution_sha256 == digest(
        executed.outcome.execution.model_dump(mode="json")
    )


def test_hosted_run_goes_on_without_the_start_time_of_the_process(
    case: Case, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A container may not say when Python started. That only stops reuse, which is local."""
    monkeypatch.setattr(identity_code, "process_started_ns", lambda: None)
    prepared = case.prepare()
    _, executed = case.call(ExecuteAuthoredPipeline(document=case.document, expected=prepared), 2)
    assert isinstance(executed.outcome, ExecutedAuthoredPipeline)
    monkeypatch.undo()
    _, verified = case.call(
        VerifyAuthoredPipeline(
            document=case.document, expected=prepared, execution=executed.outcome
        ),
        3,
    )
    assert isinstance(verified.outcome, VerifiedAuthoredPipeline)


def test_prepared_replay_safe_matches_the_plan(case: Case) -> None:
    prepared = case.prepare().preparation
    steps = prepared.snapshot["steps"]
    assert isinstance(steps, dict) and isinstance(steps["count"], dict)
    assert steps["count"]["replay_safe"] is False
    document = prepared.model_dump()
    document["steps"] = tuple({**step, "replay_safe": True} for step in document["steps"])
    content = {**prepared.admission_content(), "steps": document["steps"]}
    document["admission_sha256"] = digest(json.loads(json.dumps(content, default=list)))
    with pytest.raises(ValueError, match="do not match the complete plan snapshot"):
        PreparedPipeline.model_validate(document)


def test_receipt_validation_never_loads_application_or_opens_resources(
    case: Case, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    envelope, result = case.call(PlanAuthoredPipeline(document=case.document), 1)
    adapter = case.adapter(tmp_path / "controller")
    shutil.rmtree(case.volume.mount)
    case.code.unlink()

    def denied(*args: object, **kwargs: object) -> None:
        raise AssertionError("Controller attempted code/resource I/O")

    monkeypatch.setattr(Path, "open", denied)
    assert adapter.verify_result(envelope.intent.request, result) == result


def test_changed_original_document_rejected_even_when_lowered_graph_is_identical(
    case: Case,
) -> None:
    prepared = case.prepare()
    changed_data = copy.deepcopy(case.document.data)
    changed_data["executor"] = {"type": "local", "concurrency": 1}
    changed = AuthoredDocument(
        data=changed_data, base_dir=case.document.base_dir, run_id=case.document.run_id
    )
    assert changed.key != case.document.key
    envelope = case.envelope(ExecuteAuthoredPipeline(document=changed, expected=prepared), 2)
    with pytest.raises(ValueError, match="exact document"):
        case.run(envelope)
    assert not (case.volume.mount / "artifacts").exists()


def test_mutated_packaged_code_rejected_before_import(case: Case) -> None:
    prepared = case.prepare()
    case.code.write_text(CODE + "\nraise AssertionError('must not import')\n")
    with pytest.raises(ValueError, match="trusted code pin"):
        case.run(
            case.envelope(ExecuteAuthoredPipeline(document=case.document, expected=prepared), 2)
        )
    assert not (case.volume.mount / "artifacts").exists()


def test_corrupt_remote_output_rejected_by_verify_worker(case: Case) -> None:
    prepared = case.prepare()
    _, executed = case.call(ExecuteAuthoredPipeline(document=case.document, expected=prepared), 2)
    assert isinstance(executed.outcome, ExecutedAuthoredPipeline)
    ref = executed.outcome.execution.steps["count"].outputs["result"]
    (case.volume.backing / "artifacts" / ref.path / "payload" / "value.json").write_text("999")
    with pytest.raises(ValueError):
        case.run(
            case.envelope(
                VerifyAuthoredPipeline(
                    document=case.document, expected=prepared, execution=executed.outcome
                ),
                3,
            )
        )


@pytest.mark.parametrize("commit_offset", [1, 2])
def test_shared_uncertainty_guard_prevents_terminal_flush_and_reexecution(
    case: Case, commit_offset: int
) -> None:
    prepared = case.prepare()
    envelope = case.envelope(ExecuteAuthoredPipeline(document=case.document, expected=prepared), 2)
    case.volume.fail_on_commit = case.volume.commits + commit_offset
    with pytest.raises(OSError, match="response was lost"):
        case.run(envelope)
    terminal = case.volume.backing / control_relative_path(
        case.binding.workspace, envelope.handle, "terminal.json"
    )
    assert not terminal.exists()
    snapshot = {
        path.relative_to(case.volume.backing).as_posix(): path.read_bytes()
        for path in case.volume.backing.rglob("*")
        if path.is_file()
    }
    commits = case.volume.commits
    with pytest.raises(ValueError, match="reexecution refused"):
        case.run(envelope)
    assert case.volume.commits == commits
    assert snapshot == {
        path.relative_to(case.volume.backing).as_posix(): path.read_bytes()
        for path in case.volume.backing.rglob("*")
        if path.is_file()
    }


def test_finished_claim_returns_same_receipt_without_loading_or_execution(case: Case) -> None:
    prepared = case.prepare()
    envelope = case.envelope(ExecuteAuthoredPipeline(document=case.document, expected=prepared), 2)
    receipt_hash = case.run(envelope)
    case.events.clear()
    assert case.run(envelope) == receipt_hash
    assert case.events == ["admit"]


def test_oversized_followup_rejected_before_acceptance(case: Case) -> None:
    document = AuthoredDocument(
        data={
            "apiVersion": "mivern.forge/v1",
            "kind": "Pipeline",
            "name": "Capacity",
            "steps": {
                "count": {
                    "operation": {"python": f"{case.code}:count_text"},
                    "inputs": {"text": "x" * 250_000},
                }
            },
        },
        base_dir=case.document.base_dir,
        run_id="capacity-run",
    )
    with pytest.raises(ValueError, match="follow-up request/result capacity"):
        case.call(PlanAuthoredPipeline(document=document), 1)
    assert not (case.volume.mount / "artifacts").exists()


@pytest.mark.parametrize("package", ["pipeline", "compute"])
def test_worker_key_covers_the_modules_a_worker_loads(
    monkeypatch: pytest.MonkeyPatch, package: str
) -> None:
    hashed: set[str] = set()

    def record(*paths: Path) -> str:
        hashed.update(path.name for path in paths if path.parent.name == package)
        return "0" * 64

    monkeypatch.setattr(authored, "code_identity", record)
    authored_worker_key(profile_key=PROFILE, code_sha256="0" * 64)
    # A new process, because other tests load modules that a worker does not.
    script = (
        "import sys, mivern_forge.execution.modal_worker\n"
        f"names = [n for n in sys.modules if n.startswith('mivern_forge.{package}.')]\n"
        "print(*(name.rpartition('.')[2] for name in names))"
    )
    loaded = subprocess.run(
        [sys.executable, "-c", script], check=True, capture_output=True, text=True, timeout=60
    )
    assert {f"{name}.py" for name in loaded.stdout.split()} <= hashed


def test_preplan_identity_requires_no_source_bodies_and_binds_code_profile_and_limits(
    case: Case,
) -> None:
    shutil.rmtree(case.volume.mount)
    assert (
        authored_worker_key(profile_key=PROFILE, code_sha256=case.code_sha256)
        == case.binding.worker_key
    )
    assert (
        authored_worker_key(profile_key="other", code_sha256=case.code_sha256)
        != case.binding.worker_key
    )
    assert authored_worker_key(profile_key=PROFILE, code_sha256="0" * 64) != case.binding.worker_key
    with pytest.raises(ValueError, match="SHA-256"):
        authored_worker_key(profile_key=PROFILE, code_sha256="untrusted")


def test_direct_adapter_admits_before_loading_and_refuses_admission_mutation(
    case: Case, tmp_path: Path
) -> None:
    adapter = case.adapter(tmp_path / "direct")
    envelope = case.envelope(PlanAuthoredPipeline(document=case.document), 1)

    def mutate(document: AuthoredDocument) -> None:
        document.data["name"] = "silently changed"

    adapter.admit_document = mutate
    with pytest.raises(ValueError, match="admission mutated"):
        adapter.worker(
            envelope.intent.request,
            InvocationContext(log=lambda message: None, check_cancelled=lambda: None),
        )
    assert not case.events


def test_mounted_admission_cannot_mutate_the_accepted_intent(case: Case) -> None:
    envelope = case.envelope(PlanAuthoredPipeline(document=case.document), 1)

    def mutate(document: AuthoredDocument) -> None:
        document.data["name"] = "changed before claim"

    commits = case.volume.commits
    with pytest.raises(ValueError, match="admission mutated"):
        run_mounted_authored_pipeline(
            envelope.model_dump_json(),
            binding=case.binding,
            profile_key=PROFILE,
            code_sha256=case.code_sha256,
            load_pipeline=case.load,
            admit_document=mutate,
            volume=case.volume,
            clock=lambda: NOW,
        )
    assert case.volume.commits == commits
    assert not (case.volume.mount / "receipts").exists()


def test_receipt_rejects_foreign_ids_host_and_wrong_inner_task_key(case: Case) -> None:
    prepared = case.prepare()
    envelope, result = case.call(
        ExecuteAuthoredPipeline(document=case.document, expected=prepared), 2
    )
    assert isinstance(result.outcome, ExecutedAuthoredPipeline)
    foreign = result.model_copy(update={"invocation_id": "e" * 32})
    with pytest.raises(ValueError, match="does not belong"):
        validate_authored_result(
            envelope.intent.request, foreign, worker_key=case.binding.worker_key
        )
    with pytest.raises(ValueError, match="document or host"):
        validate_authored_result(envelope.intent.request, result, worker_key="another-host")
    execution = result.outcome.execution.model_copy(deep=True)
    execution.steps["count"] = execution.steps["count"].model_copy(update={"task_key": "e" * 64})
    forged = result.model_copy(
        update={"outcome": result.outcome.model_copy(update={"execution": execution})}
    )
    with pytest.raises(ValueError, match="task key"):
        validate_authored_result(
            envelope.intent.request, forged, worker_key=case.binding.worker_key
        )


def test_public_records_are_bounded_before_mount_io(
    case: Case, monkeypatch: pytest.MonkeyPatch
) -> None:
    envelope = case.envelope(PlanAuthoredPipeline(document=case.document), 1)

    def denied() -> None:
        raise AssertionError("Unexpected Volume access")

    monkeypatch.setattr(case.volume, "reload", denied)
    with pytest.raises(ValueError, match="byte bound"):
        run_mounted_authored_pipeline(
            " " * (1024 * 1024 + 1),
            binding=case.binding,
            profile_key=PROFILE,
            code_sha256=case.code_sha256,
            load_pipeline=case.load,
            admit_document=case.admit,
            volume=case.volume,
        )
    assert len(envelope.model_dump_json().encode()) < MAX_PIPELINE_PAYLOAD_BYTES


def test_authored_host_imports_without_embed_ml_or_provider_sdks() -> None:
    script = """import importlib.abc
import sys
class Block(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] in {'mivern_embed','torch','transformers','sentence_transformers','datasets','pandas','pyarrow','modal','modal_proto'}:
            raise AssertionError('Forbidden import: ' + fullname)
sys.meta_path.insert(0, Block())
from mivern_forge.execution.authored import AuthoredDocument, validate_authored_result
from mivern_forge.execution.modal_worker import run_mounted_authored_pipeline
"""
    completed = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True)
    assert completed.returncode == 0, completed.stderr
