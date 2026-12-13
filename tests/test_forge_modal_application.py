from __future__ import annotations

import copy
import fcntl
import os
import shutil
import subprocess
import sys
import time
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

import pytest
from pydantic import JsonValue

from mivern_forge.adapters.execution import configured_modal
from mivern_forge.adapters.execution.configured_modal import ConfiguredModalExecutor
from mivern_forge.adapters.execution.modal import ModalExecutor
from mivern_forge.config import load_pipeline_document
from mivern_forge.execution import modal_application
from mivern_forge.execution._modal_contracts import (
    AppAccess,
    AppEvidence,
    AppIdentity,
    CancelAccess,
    ControlReadAccess,
    ModalBinding,
    ModalNetworkAction,
    SubmitAccess,
    WorkerEnvelope,
    control_relative_path,
    log_relative_path,
)
from mivern_forge.execution._modal_sdk import ModalLiveExecutionDisabled
from mivern_forge.execution.authored import AuthoredInvocation, ExecuteAuthoredPipeline
from mivern_forge.execution.invocations import LogEntry, Stopped
from mivern_forge.execution.modal import ModalInvocationProvider
from mivern_forge.execution.modal_application import open_profiled_executor
from mivern_forge.execution.modal_entrypoint import MODAL_PROFILE_ENV
from mivern_forge.execution.modal_profile import ModalProfile
from mivern_forge.execution.modal_worker import run_mounted_authored_pipeline
from mivern_forge.execution.pipelines import STEP_COMPLETED_PREFIX
from mivern_forge.pipeline.artifacts import ArtifactManifest, ArtifactRef, canonical_bytes
from mivern_forge.pipeline.authoring import Pipeline
from mivern_forge.pipeline.verification import StepCompletion

NOW = datetime(2026, 10, 29, 12, tzinfo=UTC)
DEADLINE = NOW + timedelta(minutes=10)


@contextmanager
def _backing_lock(backing: Path) -> Iterator[None]:
    with backing.with_name(backing.name + ".lock").open("a+b") as stream:
        fcntl.flock(stream.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(stream.fileno(), fcntl.LOCK_UN)


def profile_document(tmp_path: Path) -> tuple[ModalProfile, dict[str, JsonValue]]:
    mount = tmp_path / "volume"
    profile = ModalProfile.model_validate_json(
        canonical_bytes(
            {
                "image": "ghcr.io/example/forge@sha256:" + "a" * 64,
                "volume": {
                    "name": "fixture",
                    "id": "vo-fixture",
                    "environment": "main",
                    "mount_path": str(mount),
                },
                "paths": {
                    "resources": str(mount / "resources"),
                    "artifacts": str(mount / "artifacts"),
                    "receipts": str(mount / "receipts"),
                    "base_dir": str(mount / "resources/project"),
                },
                "resources": {
                    "cpu": 1.0,
                    "memory_mb": 512,
                    "timeout_seconds": 60,
                    "startup_timeout_seconds": 20,
                    "rpc_timeout_seconds": 10.0,
                },
            }
        )
    )
    document: dict[str, JsonValue] = {
        "apiVersion": "mivern.forge/v1",
        "kind": "Pipeline",
        "name": "modal-yaml",
        "executor": {
            "type": "modal",
            "profile": profile.model_dump(mode="json"),
            "deadline": DEADLINE.isoformat(),
        },
        "adapters": {"tables": {"type": "pandas"}},
        "steps": {
            "left": {"operation": "tables.read_csv", "inputs": {"path": "left.csv"}},
            "right": {"operation": "tables.read_csv", "inputs": {"path": "right.csv"}},
            "merged": {
                "operation": "tables.concat",
                "inputs": {"left": "step://left/result", "right": "step://right/result"},
            },
        },
    }
    return profile, document


class BackedVolume:
    def __init__(self, profile: ModalProfile, backing: Path) -> None:
        self.mount = Path(profile.volume.mount_path)
        self.backing = backing
        if backing.exists():
            self.reload()
            return
        base = Path(profile.paths.base_dir)
        base.mkdir(parents=True)
        (base / "left.csv").write_text("value\n1\n2\n")
        (base / "right.csv").write_text("value\n3\n4\n")
        self.commit()

    def commit(self) -> None:
        with _backing_lock(self.backing):
            if self.backing.exists():
                shutil.rmtree(self.backing)
            shutil.copytree(self.mount, self.backing)

    def reload(self) -> None:
        with _backing_lock(self.backing):
            if self.mount.exists():
                shutil.rmtree(self.mount)
            shutil.copytree(self.backing, self.mount)


class Transport:
    def __init__(
        self,
        harness: Harness,
        binding: ModalBinding,
        *,
        admit_network: Callable[[ModalNetworkAction], datetime],
        clock: Callable[[], datetime],
    ) -> None:
        self.harness = harness
        self.binding = binding
        self.admit = admit_network
        self.clock = clock
        self.app_id = f"ap-phase{len(harness.transports)}"
        self.call_id = f"fc-phase{len(harness.transports)}"
        self.quiet = False
        self.missing = False
        self.submissions = 0
        self.envelope: WorkerEnvelope[AuthoredInvocation] | None = None

    def submit(
        self,
        envelope_json: str,
        *,
        app_started: Callable[[AppIdentity], None],
        call_submitted: Callable[[str], None],
    ) -> None:
        self.admit(SubmitAccess(envelope_json=envelope_json))
        self.submissions += 1
        self.envelope = WorkerEnvelope[AuthoredInvocation].model_validate_json(envelope_json)
        app_started(AppIdentity(app_id=self.app_id, volume_id=self.harness.profile.volume.id))
        self.admit(SubmitAccess(envelope_json=envelope_json))
        call_submitted(self.call_id)
        if self.harness.lose_submission:
            raise TimeoutError("acceptance response lost")
        if self.harness.interrupt_execute and isinstance(
            self.envelope.intent.request.action, ExecuteAuthoredPipeline
        ):
            self.harness.interrupt_execute = False
            _kill_entered_host(self.harness, self.envelope)
            return
        run_mounted_authored_pipeline(
            envelope_json,
            binding=self.binding,
            profile_key=self.harness.profile.key,
            code_sha256=self.harness.profile.code_sha256,
            load_pipeline=self.harness.profile.load_pipeline,
            admit_document=self.harness.profile.admit_document,
            volume=self.harness.volume,
            clock=self.clock,
        )

    def observe_app(self, app_id: str) -> AppEvidence:
        self.admit(AppAccess(action="observe", app_id=app_id))
        remote = self._remote(app_id)
        return AppEvidence(
            app_id=app_id,
            present=not remote.missing,
            lifecycle_state=None if remote.missing else 5 if remote.quiet else 2,
            task_count=0 if remote.quiet or remote.missing else 1,
        )

    def _remote(self, app_id: str) -> Transport:
        for transport in self.harness.transports:
            if transport.app_id == app_id and transport.envelope is not None:
                return transport
        raise ValueError("Unknown fixture app")

    def stop_app(self, app_id: str) -> None:
        self.admit(AppAccess(action="stop", app_id=app_id))
        self._remote(app_id).quiet = True

    def cancel_call(self, call_id: str) -> None:
        self.admit(CancelAccess(call_id=call_id))

    def read_control(self, volume_id: str, path: str, *, max_bytes: int) -> bytes | None:
        self.admit(ControlReadAccess(volume_id=volume_id, path=path, max_bytes=max_bytes))
        try:
            with (self.harness.volume.backing / path).open("rb") as stream:
                value = stream.read(max_bytes + 1)
        except FileNotFoundError:
            return None
        if len(value) > max_bytes:
            raise ValueError("Oversized control fixture")
        return value


class Harness:
    def __init__(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.profile, self.document = profile_document(tmp_path)
        self.volume = BackedVolume(self.profile, tmp_path / "backing")
        self.transports: list[Transport] = []
        self.now = NOW
        self.lose_submission = False
        self.interrupt_execute = False
        self.killed_returncode: int | None = None
        self.workspace = tmp_path / "laptop"

        def transport(
            binding: ModalBinding,
            *,
            image_factory: Callable[[], object],
            entrypoint: Callable[[str], str],
            function_environment: Mapping[str, str],
            expected_volume_id: str,
            admit_network: Callable[[ModalNetworkAction], datetime],
            clock: Callable[[], datetime],
        ) -> Transport:
            # The network fake never invokes image_factory or the SDK entrypoint.
            assert expected_volume_id == self.profile.volume.id
            assert (
                function_environment[MODAL_PROFILE_ENV]
                == canonical_bytes(self.profile.model_dump(mode="json")).decode()
            )
            value = Transport(self, binding, admit_network=admit_network, clock=clock)
            self.transports.append(value)
            return value

        monkeypatch.setattr(modal_application, "ModalSdkTransport", transport)

    def executor(self, *, allow: bool = True, deadline: datetime = DEADLINE) -> ModalExecutor:
        return open_profiled_executor(
            self.profile,
            document=self.document,
            deadline=deadline,
            workspace=self.workspace,
            allow_launch=allow,
            clock=lambda: self.now,
        )

    def pipeline(self, *, allow: bool = True) -> Pipeline:
        return Pipeline(
            "modal-yaml", (), document=self.document, executor=self.executor(allow=allow)
        )


def _mounted_child(profile_json: str, envelope_json: str, backing: str) -> None:
    profile = ModalProfile.model_validate_json(profile_json)
    run_mounted_authored_pipeline(
        envelope_json,
        binding=profile.binding,
        profile_key=profile.key,
        code_sha256=profile.code_sha256,
        load_pipeline=profile.load_pipeline,
        admit_document=profile.admit_document,
        volume=BackedVolume(profile, Path(backing)),
        clock=lambda: NOW,
    )


def _committed_messages(
    harness: Harness, envelope: WorkerEnvelope[AuthoredInvocation]
) -> list[str]:
    messages: list[str] = []
    with _backing_lock(harness.volume.backing):
        for sequence in range(1, 11):
            path = harness.volume.backing / log_relative_path(
                envelope.binding.workspace, envelope.handle, sequence
            )
            try:
                payload = path.read_bytes()
            except FileNotFoundError:
                break
            messages.append(LogEntry.model_validate_json(payload).message)
    return messages


def _kill_entered_host(harness: Harness, envelope: WorkerEnvelope[AuthoredInvocation]) -> None:
    script = (
        "import runpy, sys; namespace = runpy.run_path(sys.argv[1]); "
        "namespace['_mounted_child'](*sys.argv[2:])"
    )
    with TemporaryDirectory(prefix="worker-private-", dir=harness.workspace.parent) as temporary:
        process = subprocess.Popen(
            [
                sys.executable,
                "-B",
                "-c",
                script,
                str(Path(__file__).resolve()),
                harness.profile.model_dump_json(),
                envelope.model_dump_json(),
                str(harness.volume.backing),
            ],
            env={**os.environ, "TMPDIR": temporary},
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
        )
        entered = False
        try:
            until = time.monotonic() + 10
            while time.monotonic() < until and process.poll() is None:
                if "recovery_wait_entered 7" in _committed_messages(harness, envelope):
                    entered = True
                    break
                time.sleep(0.02)
        finally:
            if process.poll() is None:
                process.kill()
            _, errors = process.communicate(timeout=3)
            harness.killed_returncode = process.returncode
        assert entered, errors.decode(errors="replace")
        assert process.returncode is not None and process.returncode < 0


def _recovery_harness(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Harness:
    harness = Harness(tmp_path, monkeypatch)
    code = tmp_path / "image" / "functions.py"
    code.parent.mkdir()
    shutil.copyfile(
        Path(__file__).resolve().parents[1] / "examples/execution/modal-recovery/functions.py",
        code,
    )
    profile_data = harness.profile.model_dump(mode="json")
    profile_data["python_references"] = [f"{code}:{name}" for name in ("emit", "wait", "finish")]
    harness.profile = ModalProfile.model_validate_json(canonical_bytes(profile_data))
    harness.document["executor"] = {
        "type": "modal",
        "profile": harness.profile.model_dump(mode="json"),
        "deadline": DEADLINE.isoformat(),
    }
    harness.document.pop("adapters")
    harness.document["steps"] = {
        "emit": {"operation": {"python": f"{code}:emit"}, "inputs": {"value": 7}},
        "wait": {
            "operation": {"python": f"{code}:wait"},
            "inputs": {"value": "step://emit/result", "seconds": 90},
        },
    }
    return harness


@pytest.mark.parametrize("corrupt", [False, True])
def test_killed_worker_reattaches_without_replay_and_recovers_selected_artifact(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, corrupt: bool
) -> None:
    harness = _recovery_harness(tmp_path, monkeypatch)
    harness.interrupt_execute = True
    original = harness.executor()
    original.client.max_polls = 1
    with pytest.raises(TimeoutError, match="bounded polling"):
        Pipeline("interrupted", (), document=harness.document, executor=original).run(
            harness.workspace
        )
    execution = next(
        value
        for value in harness.transports
        if value.envelope is not None
        and isinstance(value.envelope.intent.request.action, ExecuteAuthoredPipeline)
    )
    envelope = execution.envelope
    assert envelope is not None
    assert harness.killed_returncode is not None and harness.killed_returncode < 0
    assert not (
        harness.volume.backing
        / control_relative_path(envelope.binding.workspace, envelope.handle, "terminal.json")
    ).exists()
    completions = [
        StepCompletion.model_validate_json(message.removeprefix(STEP_COMPLETED_PREFIX))
        for message in _committed_messages(harness, envelope)
        if message.startswith(STEP_COMPLETED_PREFIX)
    ]
    assert [value.step for value in completions] == ["emit"]
    selected = completions[0].outputs["result"]
    selected_payload = (
        harness.volume.backing
        / Path(harness.profile.paths.artifacts).relative_to(harness.volume.mount)
        / selected.path
        / "payload"
        / "value.json"
    )
    assert selected_payload.read_bytes() == b"7"
    assert len(list(harness.volume.backing.rglob("artifact.json"))) == 1
    before = selected_payload.read_bytes()
    shutil.rmtree(harness.volume.mount)
    restored = harness.executor(allow=False)
    controller = restored.client.controller_factory(envelope.intent.request)
    assert controller is not original.client.controller_factory(envelope.intent.request)
    provider = controller.provider
    assert isinstance(provider, ModalInvocationProvider)
    owned = provider.owned_invocation(
        job_id=envelope.intent.job_id, invocation_id=envelope.intent.invocation_id
    )
    assert owned is not None and owned.app is not None
    assert owned.app.app_id == execution.app_id
    assert owned.call_id == execution.call_id
    assert controller.reconcile().outcome.state == "running"
    execution.missing = True
    assert controller.reconcile().outcome.state == "unknown"
    execution.missing = False
    execution.quiet = True
    assert controller.reconcile().outcome.state == "unknown"
    with pytest.raises(ValueError, match="successful result"):
        controller.result()
    with pytest.raises(RuntimeError, match="unknown"):
        Pipeline("reattach", (), document=harness.document, executor=restored).run(
            harness.workspace
        )
    assert sum(value.submissions for value in harness.transports) == 2
    cancelled = controller.cancel()
    assert isinstance(cancelled.outcome, Stopped)
    assert cancelled.outcome.state == "cancelled" and cancelled.outcome.quiescent
    with pytest.raises(ValueError, match="successful result"):
        controller.result()
    assert sum(value.submissions for value in harness.transports) == 2
    assert not harness.volume.mount.exists()
    durable_before = {
        str(path.relative_to(harness.volume.backing)): path.read_bytes()
        for path in harness.volume.backing.rglob("*")
        if path.is_file()
    }
    with pytest.raises(ValueError, match="reexecution refused"):
        _mounted_child(
            harness.profile.model_dump_json(),
            envelope.model_dump_json(),
            str(harness.volume.backing),
        )
    assert {
        str(path.relative_to(harness.volume.backing)): path.read_bytes()
        for path in harness.volume.backing.rglob("*")
        if path.is_file()
    } == durable_before

    recovery_document = copy.deepcopy(harness.document)
    recovery_document["name"] = "explicit-recovery"
    code_reference = harness.profile.python_references[2]
    recovery_document["steps"] = {
        "finish": {
            "operation": {"python": code_reference},
            "inputs": {"value": {"artifact": selected.model_dump(mode="json")}},
        }
    }
    if corrupt:
        selected_payload.write_bytes(b"9")
    executor = open_profiled_executor(
        harness.profile,
        document=recovery_document,
        deadline=DEADLINE,
        workspace=harness.workspace,
        allow_launch=True,
        run_id="explicit-recovery",
        clock=lambda: NOW,
    )
    recovery = Pipeline("recovery", (), document=recovery_document, executor=executor)
    if corrupt:
        with pytest.raises(ValueError, match="[Cc]hecksum|[Dd]igest|SHA|[Pp]ayload"):
            recovery.run(harness.workspace, run_id="explicit-recovery")
        assert sum(value.submissions for value in harness.transports) == 3
        assert all(
            "recovery_finish 7" not in _committed_messages(harness, value.envelope)
            for value in harness.transports
            if value.envelope is not None
        )
    else:
        result = recovery.run(harness.workspace, run_id="explicit-recovery")
        assert result.status == "succeeded"
        ref: ArtifactRef = result["finish"].ref
        payload = (
            harness.volume.backing
            / Path(harness.profile.paths.artifacts).relative_to(harness.volume.mount)
            / ref.path
            / "payload"
            / "value.json"
        )
        assert payload.read_bytes() == b"8"
        manifest = ArtifactManifest.model_validate_json(
            (payload.parent.parent / "artifact.json").read_bytes()
        )
        assert manifest.lineage == (selected.identity(),)
        assert selected_payload.read_bytes() == before
        assert sum(value.submissions for value in harness.transports) == 5
        assert all(value.quiet for value in harness.transports if value.submissions)
    final = controller.status()
    assert final is not None and isinstance(final.outcome, Stopped)
    assert final.outcome.state == "cancelled"


@pytest.mark.parametrize(
    ("parameter", "value", "message"),
    [
        ("seconds", 0, "between 1 and 120 seconds"),
        ("seconds", 121, "between 1 and 120 seconds"),
        ("value", -1, "between 0 and 1000"),
        ("value", 1001, "between 0 and 1000"),
    ],
)
def test_recovery_wait_rejects_invalid_bounds_before_waiting(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    parameter: str,
    value: int,
    message: str,
) -> None:
    harness = _recovery_harness(tmp_path, monkeypatch)
    steps = harness.document["steps"]
    assert isinstance(steps, dict)
    wait = steps["wait"]
    assert isinstance(wait, dict)
    inputs = wait["inputs"]
    assert isinstance(inputs, dict)
    inputs[parameter] = value
    with pytest.raises(ValueError, match=message):
        harness.pipeline().run(harness.workspace)
    assert all(
        not any(
            message.startswith("recovery_wait_entered ")
            for message in _committed_messages(harness, transport.envelope)
        )
        for transport in harness.transports
        if transport.envelope is not None
    )


def test_builtin_yamls_execute_through_real_provider_and_mounted_host(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    harness = Harness(tmp_path, monkeypatch)
    result = harness.pipeline().run(harness.workspace)
    assert result.status == "succeeded"
    assert set(result.outputs) == {"left", "right", "merged"}
    assert len(harness.transports) == 3
    assert all(value.submissions == 1 and value.quiet for value in harness.transports)
    with pytest.raises(ValueError, match="Remote artifacts"):
        _ = result["merged"].value
    shutil.rmtree(harness.volume.mount)
    reentered = harness.pipeline(allow=False).run(harness.workspace)
    assert reentered.as_dict() == result.as_dict()
    assert sum(value.submissions for value in harness.transports) == 3
    assert not harness.volume.mount.exists()


def test_no_authority_creates_no_selection_or_dispatch_claim(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    harness = Harness(tmp_path, monkeypatch)
    with pytest.raises(ModalLiveExecutionDisabled, match="--allow-modal"):
        harness.executor(allow=False)
    assert not harness.workspace.exists()
    assert not harness.transports


def test_original_deadline_is_not_replaced_on_reattachment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    harness = Harness(tmp_path, monkeypatch)
    harness.executor()
    harness.document["executor"] = {
        "type": "modal",
        "profile": harness.profile.model_dump(mode="json"),
        "deadline": (DEADLINE + timedelta(minutes=5)).isoformat(),
    }
    with pytest.raises(ValueError, match="selection changed"):
        harness.executor(deadline=DEADLINE + timedelta(minutes=5))
    assert not harness.transports


def test_controller_state_cannot_be_placed_on_the_mounted_volume(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    harness = Harness(tmp_path, monkeypatch)
    with pytest.raises(ValueError, match="local POSIX"):
        open_profiled_executor(
            harness.profile,
            document=harness.document,
            deadline=DEADLINE,
            workspace=Path(harness.profile.paths.resources) / "controller",
            allow_launch=True,
            clock=lambda: NOW,
        )
    assert not list(harness.volume.mount.rglob("selection.json"))
    assert not harness.transports


def test_lost_acceptance_reattaches_unknown_without_replacement(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    harness = Harness(tmp_path, monkeypatch)
    harness.lose_submission = True
    with pytest.raises(TimeoutError, match="acceptance response lost"):
        harness.pipeline().run(harness.workspace)
    with pytest.raises(RuntimeError, match="unknown"):
        harness.pipeline(allow=False).run(harness.workspace)
    assert sum(value.submissions for value in harness.transports) == 1


def test_expired_authority_still_allows_exact_owned_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    harness = Harness(tmp_path, monkeypatch)
    executor = harness.executor()
    pipeline = Pipeline("modal-yaml", (), document=harness.document, executor=executor)
    executor.plan(pipeline, workspace=harness.workspace)
    transport = harness.transports[0]
    harness.now = DEADLINE + timedelta(hours=1)
    assert transport.admit(AppAccess(action="stop", app_id=transport.app_id)) > harness.now
    assert transport.admit(CancelAccess(call_id=transport.call_id)) > harness.now
    with pytest.raises(ValueError, match="exact owned app"):
        transport.admit(AppAccess(action="stop", app_id="ap-foreign"))
    with pytest.raises(ValueError, match="exact owned call"):
        transport.admit(CancelAccess(call_id="fc-foreign"))
    with pytest.raises(ValueError, match="control namespace"):
        transport.admit(
            ControlReadAccess(
                volume_id=harness.profile.volume.id, path="receipts/foreign.json", max_bytes=100
            )
        )
    assert transport.envelope is not None
    with pytest.raises(ModalLiveExecutionDisabled, match="expired"):
        transport.admit(SubmitAccess(envelope_json=transport.envelope.model_dump_json()))
    with pytest.raises(ModalLiveExecutionDisabled):
        harness.pipeline(allow=False).run(harness.workspace)
    assert sum(value.submissions for value in harness.transports) == 1


def test_authority_is_one_call_and_bound_to_the_exact_loaded_document(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    harness = Harness(tmp_path, monkeypatch)
    pipeline = load_pipeline_document(harness.document, base_dir=tmp_path)
    executor = pipeline.executor
    assert isinstance(executor, ConfiguredModalExecutor)
    executor.authorize_launch(pipeline)
    assert pipeline.document is not None
    changed = copy.deepcopy(pipeline.document)
    changed["name"] = "different"
    pipeline.document = changed
    with pytest.raises(ValueError, match="selection changed"):
        executor.plan(pipeline, workspace=harness.workspace)
    assert not harness.workspace.exists()
    assert not harness.transports


def fixed_clock(monkeypatch: pytest.MonkeyPatch, harness: Harness) -> None:
    def open_executor(
        profile: ModalProfile,
        *,
        document: Mapping[str, JsonValue],
        deadline: datetime,
        workspace: Path,
        allow_launch: bool = False,
        run_id: str | None = None,
    ) -> ModalExecutor:
        return open_profiled_executor(
            profile,
            document=document,
            deadline=deadline,
            workspace=workspace,
            allow_launch=allow_launch,
            run_id=run_id,
            clock=lambda: harness.now,
        )

    monkeypatch.setattr(configured_modal, "open_profiled_executor", open_executor)


def test_launch_authority_is_consumed_after_one_api_call(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    harness = Harness(tmp_path, monkeypatch)
    fixed_clock(monkeypatch, harness)
    pipeline = load_pipeline_document(harness.document, base_dir=tmp_path)
    executor = pipeline.executor
    assert isinstance(executor, ConfiguredModalExecutor)
    executor.authorize_launch(pipeline)
    pipeline.plan(harness.workspace)
    with pytest.raises(ModalLiveExecutionDisabled):
        pipeline.run(harness.workspace)
    assert sum(value.submissions for value in harness.transports) == 1
    executor.authorize_launch(pipeline)
    assert pipeline.run(harness.workspace).status == "succeeded"
    assert sum(value.submissions for value in harness.transports) == 3
