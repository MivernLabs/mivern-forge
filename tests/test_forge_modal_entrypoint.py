from __future__ import annotations

import hashlib
import json
import shutil
import sys
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import ModuleType

import pytest

from mivern_forge.execution import modal_entrypoint
from mivern_forge.execution._modal_contracts import (
    ModalMountedVolumeAdmission,
    MountedVolumeAccess,
    WorkerEnvelope,
    WorkerReceipt,
    WorkerSucceeded,
    control_relative_path,
    stable_handle,
)
from mivern_forge.execution.authored import (
    AuthoredDocument,
    AuthoredInvocation,
    AuthoredResult,
    ExecuteAuthoredPipeline,
    ExecutedAuthoredPipeline,
    PlanAuthoredPipeline,
    PreparedAuthoredPipeline,
    VerifiedAuthoredPipeline,
    VerifyAuthoredPipeline,
)
from mivern_forge.execution.invocations import InvocationIntent
from mivern_forge.execution.modal_profile import ModalProfile
from mivern_forge.pipeline.artifacts import ContractRegistry, canonical_bytes, digest
from mivern_forge.pipeline.storage import FileArtifactStore
from mivern_forge.pipeline.values import register_value_contracts


def profile(tmp_path: Path) -> ModalProfile:
    mount = tmp_path / "mount"
    return ModalProfile.model_validate_json(
        canonical_bytes(
            {
                "image": "ghcr.io/example/forge@sha256:" + "a" * 64,
                "volume": {
                    "name": "existing",
                    "id": "vo-fixture",
                    "environment": "main",
                    "mount_path": str(mount),
                },
                "paths": {
                    "resources": str(mount / "resources"),
                    "artifacts": str(mount / "artifacts"),
                    "receipts": str(mount / "receipts"),
                    "base_dir": str(mount / "resources" / "project"),
                },
                "resources": {
                    "cpu": 1.0,
                    "memory_mb": 512,
                    "timeout_seconds": 60,
                    "startup_timeout_seconds": 30,
                    "rpc_timeout_seconds": 2.0,
                },
            }
        )
    )


def envelope(
    selected: ModalProfile,
    *,
    action: PlanAuthoredPipeline | ExecuteAuthoredPipeline | VerifyAuthoredPipeline | None = None,
    sequence: int = 1,
) -> WorkerEnvelope[AuthoredInvocation]:
    now = datetime.now(UTC)
    deadline = now + timedelta(minutes=30)
    if action is None:
        action = PlanAuthoredPipeline(
            document=AuthoredDocument(
                base_dir=selected.paths.base_dir,
                run_id="example",
                data={
                    "apiVersion": "mivern.forge/v1",
                    "kind": "Pipeline",
                    "name": "fixture",
                    "executor": {
                        "type": "modal",
                        "profile": selected.model_dump(mode="json"),
                        "deadline": deadline.isoformat(),
                    },
                    "steps": {"source": {"operation": {"python": "packaged:emit"}}},
                },
            )
        )
    else:
        deadline = selected.admit_configuration(action.document.data)
    request = AuthoredInvocation(job_id="1" * 32, invocation_id=f"{sequence:032x}", action=action)
    binding = selected.binding
    intent = InvocationIntent[AuthoredInvocation](
        job_id=request.job_id,
        invocation_id=request.invocation_id,
        request=request,
        request_sha256=digest(request.model_dump(mode="json")),
        worker_key=binding.worker_key,
        created_at=now,
        deadline=deadline,
    )
    return WorkerEnvelope[AuthoredInvocation](
        intent=intent,
        binding=binding,
        handle=stable_handle(intent, binding, provider_id="modal:entrypoint-fixture"),
    )


def fixed_environment(monkeypatch: pytest.MonkeyPatch, selected: ModalProfile) -> None:
    monkeypatch.setenv(
        modal_entrypoint.MODAL_PROFILE_ENV,
        canonical_bytes(selected.model_dump(mode="json")).decode("utf-8"),
    )


def fake_sdk(
    monkeypatch: pytest.MonkeyPatch,
    *,
    local: bool = False,
    call_id: str | None = "fc-current",
) -> list[str]:
    events: list[str] = []
    module = ModuleType("modal")

    class Volume:
        @staticmethod
        def from_id(volume_id: str) -> object:
            events.append(volume_id)
            return object()

    monkeypatch.setattr(module, "Volume", Volume, raising=False)
    monkeypatch.setattr(module, "is_local", lambda: local, raising=False)
    monkeypatch.setattr(module, "current_function_call_id", lambda: call_id, raising=False)
    monkeypatch.setitem(sys.modules, "modal", module)
    return events


def test_missing_or_noncanonical_profile_never_reaches_sdk(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(modal_entrypoint.MODAL_PROFILE_ENV, raising=False)
    monkeypatch.setitem(sys.modules, "modal", None)
    with pytest.raises(ValueError, match="bounded fixed"):
        modal_entrypoint.run_profiled_pipeline("{}")
    monkeypatch.setenv(modal_entrypoint.MODAL_PROFILE_ENV, " " * (32 * 1024 + 1))
    with pytest.raises(ValueError, match="bounded fixed"):
        modal_entrypoint.run_profiled_pipeline("{}")


def test_noncanonical_profile_is_rejected_before_sdk(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    selected = profile(tmp_path)
    monkeypatch.setitem(sys.modules, "modal", None)
    monkeypatch.setenv(modal_entrypoint.MODAL_PROFILE_ENV, selected.model_dump_json(indent=2))
    with pytest.raises(ValueError, match="canonical JSON"):
        modal_entrypoint.run_profiled_pipeline("{}")


@pytest.mark.parametrize("local,call_id", [(True, "fc-current"), (False, None), (False, "")])
def test_profile_environment_is_not_local_volume_authority(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, local: bool, call_id: str | None
) -> None:
    selected = profile(tmp_path)
    fixed_environment(monkeypatch, selected)
    events = fake_sdk(monkeypatch, local=local, call_id=call_id)
    with pytest.raises(RuntimeError, match="active Modal function"):
        modal_entrypoint.run_profiled_pipeline(envelope(selected).model_dump_json())
    assert events == []
    assert not Path(selected.volume.mount_path).exists()


def test_foreign_binding_rejected_before_volume_lookup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    selected = profile(tmp_path)
    other = ModalProfile.model_validate_json(
        canonical_bytes(
            {
                **selected.model_dump(mode="json"),
                "image": "ghcr.io/example/other@sha256:" + "b" * 64,
            }
        )
    )
    fixed_environment(monkeypatch, selected)
    events = fake_sdk(monkeypatch)
    with pytest.raises(ValueError, match="binding"):
        modal_entrypoint.run_profiled_pipeline(envelope(other).model_dump_json())
    assert events == []


def test_original_document_deadline_cannot_be_changed_by_intent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    selected = profile(tmp_path)
    accepted = envelope(selected)
    intent = accepted.intent.model_copy(
        update={"deadline": accepted.intent.deadline + timedelta(seconds=1)}
    )
    altered = WorkerEnvelope[AuthoredInvocation](
        intent=intent,
        binding=accepted.binding,
        handle=stable_handle(intent, accepted.binding, provider_id=accepted.handle.provider_id),
    )
    fixed_environment(monkeypatch, selected)
    events = fake_sdk(monkeypatch)
    with pytest.raises(ValueError, match="immutable invocation deadline"):
        modal_entrypoint.run_profiled_pipeline(altered.model_dump_json())
    assert events == []


def test_foreign_document_base_rejects_before_volume_lookup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    selected = profile(tmp_path)
    original = envelope(selected)
    document = original.intent.request.action.document.model_copy(update={"base_dir": "/outside"})
    accepted = envelope(selected, action=PlanAuthoredPipeline(document=document))
    fixed_environment(monkeypatch, selected)
    events = fake_sdk(monkeypatch)
    with pytest.raises(ValueError, match="document base_dir"):
        modal_entrypoint.run_profiled_pipeline(accepted.model_dump_json())
    assert events == []


class BackedVolume:
    def __init__(self, mount: Path, backing: Path) -> None:
        self.mount = mount
        self.backing = backing
        self.commits = 0
        self.reloads = 0
        self.commit()

    def commit(self) -> None:
        if self.backing.exists():
            shutil.rmtree(self.backing)
        shutil.copytree(self.mount, self.backing)
        self.commits += 1

    def reload(self) -> None:
        if self.mount.exists():
            shutil.rmtree(self.mount)
        shutil.copytree(self.backing, self.mount)
        self.reloads += 1


@pytest.mark.parametrize("mount_alias", [False, True])
def test_fixed_worker_plans_executes_and_verifies_on_durable_backing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mount_alias: bool
) -> None:
    selected = profile(tmp_path)
    code = tmp_path / "image_code.py"
    code.write_text(
        "def emit(value: int) -> int:\n    return value * 2\n\ndef plus(value: int) -> int:\n    return value + 3\n"
    )
    selected = ModalProfile.model_validate_json(
        canonical_bytes(
            {
                **selected.model_dump(mode="json"),
                "python_references": [f"{code}:emit", f"{code}:plus"],
            }
        )
    )
    mount = Path(selected.volume.mount_path)
    if mount_alias:
        physical = tmp_path / "physical-volume"
        physical.mkdir()
        mount.symlink_to(physical, target_is_directory=True)

        def expected_root(volume_id: str) -> Path:
            assert volume_id == selected.volume.id
            return physical

        monkeypatch.setattr(modal_entrypoint, "modal_volume_root", expected_root, raising=False)
    Path(selected.paths.base_dir).mkdir(parents=True)
    backing = BackedVolume(mount.resolve(), tmp_path / "durable")
    fixed_environment(monkeypatch, selected)
    events = fake_sdk(monkeypatch)

    class MountedIO:
        def __init__(
            self,
            volume: object,
            *,
            timeout: float,
            expected_volume_id: str,
            admit_network: ModalMountedVolumeAdmission,
        ) -> None:
            assert timeout == selected.resources.rpc_timeout_seconds
            assert expected_volume_id == selected.volume.id
            self.admit = admit_network

        def commit(self) -> None:
            self.admit(MountedVolumeAccess(action="commit", volume_id=selected.volume.id))
            backing.commit()

        def reload(self) -> None:
            self.admit(MountedVolumeAccess(action="reload", volume_id=selected.volume.id))
            backing.reload()

    monkeypatch.setattr(modal_entrypoint, "ModalMountedVolumeIO", MountedIO)
    initial = envelope(selected)
    document = initial.intent.request.action.document
    document.data["steps"] = {
        "source": {"operation": {"python": f"{code}:emit"}, "inputs": {"value": 4}},
        "consumer": {
            "operation": {"python": f"{code}:plus"},
            "inputs": {"value": "step://source/result"},
        },
    }

    def run(
        action: PlanAuthoredPipeline | ExecuteAuthoredPipeline | VerifyAuthoredPipeline,
        sequence: int,
    ) -> AuthoredResult:
        accepted = envelope(selected, action=action, sequence=sequence)
        receipt_hash = modal_entrypoint.run_profiled_pipeline(accepted.model_dump_json())
        receipt_path = backing.backing / control_relative_path(
            selected.workspace, accepted.handle, "terminal.json"
        )
        content = receipt_path.read_bytes()
        assert hashlib.sha256(content).hexdigest() == receipt_hash
        receipt = WorkerReceipt[AuthoredResult].model_validate_json(content)
        receipt.validate_envelope(accepted)
        assert isinstance(receipt.outcome, WorkerSucceeded)
        return receipt.outcome.result

    prepared = run(PlanAuthoredPipeline(document=document), 1).outcome
    assert isinstance(prepared, PreparedAuthoredPipeline)
    executed = run(ExecuteAuthoredPipeline(document=document, expected=prepared), 2).outcome
    assert isinstance(executed, ExecutedAuthoredPipeline)
    assert set(executed.execution.steps) == {"source", "consumer"}
    verified = run(
        VerifyAuthoredPipeline(document=document, expected=prepared, execution=executed), 3
    ).outcome
    assert isinstance(verified, VerifiedAuthoredPipeline)
    assert backing.reloads >= 3
    assert events == ["vo-fixture"] * 3
    shutil.rmtree(backing.mount)
    fresh = tmp_path / "fresh-reader"
    shutil.copytree(backing.backing, fresh)
    contracts = ContractRegistry()
    register_value_contracts(contracts)
    store = FileArtifactStore(
        fresh / Path(selected.paths.artifacts).relative_to(selected.volume.mount_path), contracts
    )
    ref = executed.execution.steps["consumer"].outputs["result"]
    root, manifest = store.read(ref)
    assert manifest.kind == "value"
    assert json.loads((root / "value.json").read_bytes()) == 11


def test_mounted_admission_is_scoped_and_survives_original_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    selected = profile(tmp_path)
    fixed_environment(monkeypatch, selected)
    fake_sdk(monkeypatch)
    admitted: list[Callable[[MountedVolumeAccess], datetime]] = []

    class MountedIO:
        def __init__(
            self,
            volume: object,
            *,
            timeout: float,
            expected_volume_id: str,
            admit_network: ModalMountedVolumeAdmission,
        ) -> None:
            admitted.append(admit_network)

    monkeypatch.setattr(modal_entrypoint, "ModalMountedVolumeIO", MountedIO)

    def host(*args: object, **kwargs: object) -> str:
        return "fixture-host"

    monkeypatch.setattr(modal_entrypoint, "run_mounted_authored_pipeline", host)
    accepted = envelope(selected)
    old_deadline = datetime.now(UTC) - timedelta(minutes=1)
    accepted.intent.request.action.document.data["executor"] = {
        "type": "modal",
        "profile": selected.model_dump(mode="json"),
        "deadline": old_deadline.isoformat(),
    }
    intent = accepted.intent.model_copy(
        update={
            "deadline": old_deadline,
            "created_at": old_deadline - timedelta(minutes=2),
            "request_sha256": digest(accepted.intent.request.model_dump(mode="json")),
        }
    )
    accepted = WorkerEnvelope[AuthoredInvocation](
        intent=intent,
        binding=accepted.binding,
        handle=stable_handle(intent, accepted.binding, provider_id=accepted.handle.provider_id),
    )
    assert modal_entrypoint.run_profiled_pipeline(accepted.model_dump_json()) == "fixture-host"
    assert admitted[0](
        MountedVolumeAccess(action="commit", volume_id=selected.volume.id)
    ) > datetime.now(UTC)
    with pytest.raises(ValueError, match="exact configured"):
        admitted[0](MountedVolumeAccess(action="commit", volume_id="vo-foreign"))
