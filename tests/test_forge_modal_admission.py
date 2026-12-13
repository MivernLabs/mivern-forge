"""Conditional admission with injected SDK boundaries; no provider or SDK imports."""

from __future__ import annotations

import asyncio
import importlib
import json
import socket
from collections.abc import AsyncIterator, Awaitable, Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import get_ident
from types import SimpleNamespace
from typing import Literal, TypeVar
from unittest.mock import Mock

import pytest
from pydantic import TypeAdapter, ValidationError

from mivern_forge.execution import _modal_sdk as boundary
from mivern_forge.execution._modal_contracts import (
    AppAccess,
    AppEvidence,
    AppIdentity,
    CancelAccess,
    ControlReadAccess,
    ModalBinding,
    ModalInvocationOwnership,
    ModalLimits,
    ModalNetworkAction,
    MountedVolumeAccess,
    MountedWorkspace,
    SubmitAccess,
)
from mivern_forge.execution._persistence import DurableFiles
from mivern_forge.execution.invocations import (
    InvocationController,
    InvocationIntent,
    InvocationRecord,
    ProviderHandle,
)
from mivern_forge.execution.modal import ModalInvocationProvider
from mivern_forge.pipeline.artifacts import digest

_ResultT = TypeVar("_ResultT")
_APP = AppIdentity(app_id="ap-owned", volume_id="vo-owned")


def _trusted_worker(envelope_json: str) -> str:
    return envelope_json


@dataclass
class Clock:
    now: datetime = datetime(2030, 1, 1, tzinfo=UTC)

    def __call__(self) -> datetime:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds)


@pytest.fixture(autouse=True)
def forbid_sdk_imports(monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest) -> None:
    if (
        "shared_runner" in request.fixturenames
        and request.getfixturevalue("shared_runner") == "sdk"
    ):
        return
    original = importlib.import_module

    def import_module(name: str, package: str | None = None) -> object:
        if name.split(".", 1)[0] in {"modal", "modal_proto"}:
            pytest.fail("Admission tests must not import the optional SDK")
        return original(name, package)

    monkeypatch.setattr(importlib, "import_module", import_module)


@pytest.fixture
def binding() -> ModalBinding:
    return ModalBinding(
        workspace=MountedWorkspace(
            volume_name="fixture",
            environment_name="fixture",
            mount_path="/workspace",
            resource_root="/workspace/resources",
            artifact_root="/workspace/artifacts",
            receipt_root="/workspace/receipts",
        ),
        limits=ModalLimits(
            cpu=1.0,
            memory_mb=512,
            timeout_seconds=60,
            startup_timeout_seconds=30,
            rpc_timeout_seconds=2.0,
        ),
        entrypoint_identity="a" * 64,
        image_identity="b" * 64,
        worker_key="fixture/v1",
    )


def _run(operation: Callable[[], Awaitable[_ResultT]]) -> _ResultT:
    async def execute() -> _ResultT:
        return await operation()

    return asyncio.run(execute())


def _forbidden(*args: object, **kwargs: object) -> None:
    pytest.fail("Unadmitted operation reached the SDK boundary")


def _envelope(clock: Clock, *, seconds: float = 120.0) -> str:
    # Full concrete request/handle validation belongs to the application callback.
    return json.dumps({"intent": {"deadline": (clock() + timedelta(seconds=seconds)).isoformat()}})


def _submit(transport: boundary.ModalSdkTransport, envelope: str) -> None:
    transport.submit(envelope, app_started=lambda value: None, call_submitted=lambda value: None)


def _inject_submission(
    monkeypatch: pytest.MonkeyPatch,
    clock: Clock,
    *,
    expire_at: str = "",
    elapsed: float = 3.0,
) -> list[str]:
    events: list[str] = []

    def event(name: str) -> None:
        events.append(name)
        if name == expire_at:
            clock.advance(elapsed)

    class Volume:
        object_id = "vo-owned"

        async def hydrate(self) -> None:
            event("hydrate")

    class App:
        app_id = "ap-owned"

        @asynccontextmanager
        async def run(self, *, detach: bool, environment_name: str) -> AsyncIterator[None]:
            assert detach and environment_name == "fixture"
            event("app")
            try:
                yield
            finally:
                event("exit")

    class Worker:
        async def spawn(self, payload: str) -> object:
            event("spawn")
            return SimpleNamespace(object_id="fc-owned")

    def compose(
        binding: ModalBinding, image: object, entrypoint: Callable[[str], str]
    ) -> boundary._Composition:
        event("compose")
        return boundary._Composition(app=App(), volume=Volume(), worker=Worker())

    monkeypatch.setattr(boundary._SdkBoundary, "require_sdk", lambda: None)
    monkeypatch.setattr(boundary._SdkBoundary, "compose", compose)
    monkeypatch.setattr(boundary._SdkBoundary, "run", _run)
    monkeypatch.setattr(
        boundary._SdkBoundary,
        "synchronizer",
        lambda: SimpleNamespace(_translate_in=lambda value: value),
    )
    return events


@pytest.mark.parametrize(
    "kind", ["submit", "observe", "stop", "cancel", "read", "commit", "reload"]
)
def test_default_denial_precedes_boundary_and_payload_validation(
    kind: str, binding: ModalBinding, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(boundary._SdkBoundary, "run", _forbidden)
    monkeypatch.setattr(boundary._SdkBoundary, "require_sdk", _forbidden)
    transport = boundary.ModalSdkTransport(binding, image=object(), entrypoint=_trusted_worker)
    mounted = boundary.ModalMountedVolumeIO(object(), timeout=1.0)
    with pytest.raises(boundary.ModalLiveExecutionDisabled):
        if kind == "submit":
            _submit(transport, "{}")
        elif kind == "observe":
            transport.observe_app("invalid")
        elif kind == "stop":
            transport.stop_app("invalid")
        elif kind == "cancel":
            transport.cancel_call("invalid")
        elif kind == "read":
            transport.read_control("invalid", "../invalid", max_bytes=-1)
        elif kind == "commit":
            mounted.commit()
        else:
            mounted.reload()


def test_construction_and_composition_never_request_admission(
    binding: ModalBinding, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = Clock()
    events = _inject_submission(monkeypatch, clock)
    transport = boundary.ModalSdkTransport(
        binding,
        image=object(),
        entrypoint=_trusted_worker,
        admit_network=Mock(side_effect=_forbidden),
    )
    boundary.ModalMountedVolumeIO(object(), timeout=1.0, admit_network=Mock(side_effect=_forbidden))
    assert events == []
    transport.compose()
    assert events == ["compose"]


def test_submission_admits_each_stage_and_cannot_repeat(
    binding: ModalBinding, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = Clock()
    events = _inject_submission(monkeypatch, clock)
    admitted_stages: set[tuple[str, ...]] = set()
    payload = _envelope(clock)

    def admit(action: ModalNetworkAction) -> datetime:
        assert isinstance(action, SubmitAccess) and action.envelope_json == payload
        admitted_stages.add(tuple(events))
        return clock() + timedelta(seconds=30)

    transport = boundary.ModalSdkTransport(
        binding, image=object(), entrypoint=_trusted_worker, admit_network=admit, clock=clock
    )
    _submit(transport, payload)
    assert events == ["compose", "hydrate", "app", "spawn", "exit"]
    assert admitted_stages == {
        (),
        ("compose",),
        ("compose", "hydrate"),
        ("compose", "hydrate", "app"),
    }
    with pytest.raises(ValueError, match="already claimed"):
        _submit(transport, payload)
    assert events.count("spawn") == 1


@pytest.mark.parametrize(
    ("stage", "expected"),
    [
        ("compose", ["compose"]),
        ("hydrate", ["compose", "hydrate"]),
        ("app", ["compose", "hydrate", "app", "exit"]),
    ],
)
def test_rpc_envelope_expiry_stops_later_stages_without_renewal(
    stage: str,
    expected: list[str],
    binding: ModalBinding,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = Clock()
    events = _inject_submission(monkeypatch, clock, expire_at=stage)
    transport = boundary.ModalSdkTransport(
        binding,
        image=object(),
        entrypoint=_trusted_worker,
        admit_network=lambda action: clock() + timedelta(seconds=30),
        clock=clock,
    )
    with pytest.raises(TimeoutError):
        _submit(transport, _envelope(clock))
    assert events == expected
    with pytest.raises(ValueError, match="already claimed"):
        _submit(transport, _envelope(clock))


def test_expiry_during_app_callback_retains_identity_and_prevents_spawn(
    binding: ModalBinding, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = Clock()
    events = _inject_submission(monkeypatch, clock)
    identities: list[AppIdentity] = []
    transport = boundary.ModalSdkTransport(
        binding,
        image=object(),
        entrypoint=_trusted_worker,
        admit_network=lambda action: clock() + timedelta(seconds=30),
        clock=clock,
    )

    def app_started(identity: AppIdentity) -> None:
        identities.append(identity)
        clock.advance(3)

    with pytest.raises(TimeoutError):
        transport.submit(_envelope(clock), app_started=app_started, call_submitted=_forbidden)
    assert identities == [_APP]
    assert events == ["compose", "hydrate", "app", "exit"]


@pytest.mark.parametrize("expire_at", ["", "hydrate"])
def test_fixed_execution_window_is_rechecked_without_mutating_binding(
    expire_at: str, binding: ModalBinding, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = Clock()
    binding = binding.model_copy(
        update={"limits": binding.limits.model_copy(update={"rpc_timeout_seconds": 10.0})}
    )
    events = _inject_submission(monkeypatch, clock, expire_at=expire_at, elapsed=4)
    transport = boundary.ModalSdkTransport(
        binding,
        image=object(),
        entrypoint=_trusted_worker,
        admit_network=lambda action: clock() + timedelta(seconds=30),
        clock=clock,
    )
    with pytest.raises(TimeoutError, match="insufficient remaining"):
        _submit(transport, _envelope(clock, seconds=93 if expire_at else 89))
    assert events == (["compose", "hydrate"] if expire_at else [])
    assert transport.binding == binding


@pytest.mark.parametrize("case", ["expired", "naive", "boolean", "oversized", "bad_deadline"])
def test_invalid_submission_authority_or_envelope_precedes_sdk(
    case: str, binding: ModalBinding, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = Clock()
    monkeypatch.setattr(boundary._SdkBoundary, "require_sdk", _forbidden)
    deadline: object = clock() + timedelta(seconds=30)
    payload = _envelope(clock)
    if case == "expired":
        deadline = clock()
    elif case == "naive":
        deadline = clock().replace(tzinfo=None)
    elif case == "boolean":
        deadline = True
    elif case == "oversized":
        payload = "x" * (binding.limits.max_control_bytes + 1)
    else:
        payload = '{"intent":{"deadline":"not-a-date"}}'
    transport = boundary.ModalSdkTransport(
        binding,
        image=object(),
        entrypoint=_trusted_worker,
        admit_network=Mock(return_value=deadline),
        clock=clock,
    )
    with pytest.raises((ValueError, TimeoutError)):
        _submit(transport, payload)


def test_async_admission_is_rejected_without_running_coroutine(
    binding: ModalBinding, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = Clock()
    monkeypatch.setattr(boundary._SdkBoundary, "require_sdk", _forbidden)

    async def admit(action: ModalNetworkAction) -> datetime:
        pytest.fail("An asynchronous admission callback must never be awaited")

    transport = boundary.ModalSdkTransport(
        binding,
        image=object(),
        entrypoint=_trusted_worker,
        admit_network=Mock(side_effect=admit),
        clock=clock,
    )
    with pytest.raises(TypeError, match="synchronous"):
        _submit(transport, _envelope(clock))


def test_admission_failure_permanently_claims_submission(
    binding: ModalBinding, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = Clock()
    monkeypatch.setattr(boundary._SdkBoundary, "require_sdk", _forbidden)
    admission = Mock(side_effect=PermissionError("No spending permit"))
    transport = boundary.ModalSdkTransport(
        binding,
        image=object(),
        entrypoint=_trusted_worker,
        admit_network=admission,
        clock=clock,
    )
    with pytest.raises(PermissionError, match="spending permit"):
        _submit(transport, _envelope(clock))
    with pytest.raises(ValueError, match="already claimed"):
        _submit(transport, _envelope(clock))
    assert admission.call_count == 1


def test_owned_operations_can_continue_after_spending_expiry(
    binding: ModalBinding, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = Clock()
    spent_until = clock() - timedelta(seconds=1)
    accesses: list[ModalNetworkAction] = []
    observed: list[tuple[str, float]] = []

    def admit(action: ModalNetworkAction) -> datetime:
        accesses.append(action)
        return spent_until if isinstance(action, SubmitAccess) else clock() + timedelta(seconds=1)

    async def client() -> object:
        return object()

    async def observe(
        client: object,
        app_id: str,
        environment: str,
        *,
        timeout: float,
        remaining: Callable[[], float] | None = None,
    ) -> AppEvidence:
        observed.append(("observe", timeout))
        assert remaining is not None and remaining() == timeout
        return AppEvidence(app_id=app_id, present=True, lifecycle_state=5, task_count=0)

    async def stop(client: object, app_id: str, *, timeout: float) -> None:
        observed.append(("stop", timeout))

    async def cancel(client: object, call_id: str, *, timeout: float) -> None:
        observed.append(("cancel", timeout))

    async def read(
        client: object, volume_id: str, path: str, *, max_bytes: int, timeout: float
    ) -> bytes:
        observed.append(("read", timeout))
        return b"ok"

    monkeypatch.setattr(boundary._SdkBoundary, "run", _run)
    monkeypatch.setattr(boundary._SdkBoundary, "client", client)
    monkeypatch.setattr(boundary, "_observe_app", observe)
    monkeypatch.setattr(boundary, "_stop_app", stop)
    monkeypatch.setattr(boundary, "_cancel_call", cancel)
    monkeypatch.setattr(boundary, "_read_control", read)
    transport = boundary.ModalSdkTransport(
        binding, image=object(), entrypoint=_trusted_worker, admit_network=admit, clock=clock
    )
    with pytest.raises(TimeoutError):
        _submit(transport, _envelope(clock))
    assert transport.observe_app("ap-owned").quiet
    transport.cancel_call("fc-owned")
    transport.stop_app("ap-owned")
    assert transport.read_control("vo-owned", "receipts/terminal.json", max_bytes=3) == b"ok"
    assert accesses[1:] == [
        AppAccess(action="observe", app_id="ap-owned"),
        CancelAccess(call_id="fc-owned"),
        AppAccess(action="stop", app_id="ap-owned"),
        ControlReadAccess(volume_id="vo-owned", path="receipts/terminal.json", max_bytes=3),
    ]
    assert observed == [("observe", 1.0), ("cancel", 1.0), ("stop", 1.0), ("read", 1.0)]


def test_owned_deadline_includes_shared_loop_delay_and_client_acquisition(
    binding: ModalBinding, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = Clock()

    def delayed_run(operation: Callable[[], Awaitable[_ResultT]]) -> _ResultT:
        clock.advance(1)
        return _run(operation)

    async def client() -> object:
        clock.advance(2)
        return object()

    monkeypatch.setattr(boundary._SdkBoundary, "run", delayed_run)
    monkeypatch.setattr(boundary._SdkBoundary, "client", client)
    monkeypatch.setattr(boundary, "_stop_app", _forbidden)
    transport = boundary.ModalSdkTransport(
        binding,
        image=object(),
        entrypoint=_trusted_worker,
        admit_network=lambda action: clock() + timedelta(seconds=30),
        clock=clock,
    )
    with pytest.raises(TimeoutError):
        transport.stop_app("ap-owned")


@pytest.mark.parametrize("action", ["commit", "reload"])
def test_mounted_io_has_separate_admission_and_actual_volume_identity(
    action: Literal["commit", "reload"], monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = Clock()
    accesses: list[MountedVolumeAccess] = []

    def admit(access: MountedVolumeAccess) -> datetime:
        accesses.append(access)
        return clock() + timedelta(seconds=1)

    async def mounted(
        volume: object, *, expected_volume_id: str | None = None
    ) -> boundary._MountedVolume:
        return boundary._MountedVolume(object(), "vo-foreign", asyncio.Lock())

    monkeypatch.setattr(boundary._SdkBoundary, "run", _run)
    monkeypatch.setattr(boundary._SdkBoundary, "mounted_volume", mounted)
    monkeypatch.setattr(boundary._SdkBoundary, "rpc", _forbidden)
    adapter = boundary.ModalMountedVolumeIO(
        SimpleNamespace(object_id="vo-owned"), timeout=2.0, admit_network=admit, clock=clock
    )
    with pytest.raises(ValueError, match="identity changed"):
        getattr(adapter, action)()
    assert accesses == [MountedVolumeAccess(action=action, volume_id="vo-owned")]


@pytest.mark.parametrize("action", ["commit", "reload"])
def test_mounted_public_dispatch_uses_admitted_deadline_and_identity(
    action: Literal["commit", "reload"], monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = Clock()
    volume = SimpleNamespace(object_id="vo-owned")
    accesses: list[MountedVolumeAccess] = []
    timeouts: list[float] = []

    def admit(access: MountedVolumeAccess) -> datetime:
        accesses.append(access)
        return clock() + timedelta(seconds=1)

    async def operation(
        actual_volume: object,
        *,
        timeout: float,
        expected_volume_id: str | None = None,
        remaining: Callable[[], float] | None = None,
    ) -> None:
        assert actual_volume is volume and expected_volume_id == "vo-owned"
        assert remaining is not None
        timeouts.append(timeout)
        clock.advance(0.5)
        assert remaining() == 0.5

    monkeypatch.setattr(boundary._SdkBoundary, "run", _run)
    monkeypatch.setattr(
        boundary, "_commit_mounted" if action == "commit" else "_reload_mounted", operation
    )
    adapter = boundary.ModalMountedVolumeIO(volume, timeout=2.0, admit_network=admit, clock=clock)
    getattr(adapter, action)()
    assert accesses == [MountedVolumeAccess(action=action, volume_id="vo-owned")]
    assert timeouts == [1.0]


@pytest.mark.parametrize("resolved_id", ["vo-owned", "vo-foreign"])
def test_lazy_mounted_volume_admitted_before_hydration_and_checked_before_reload(
    resolved_id: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = Clock()
    events: list[str] = []

    class LazyVolume:
        hydrated = False
        client = object()

        @property
        def object_id(self) -> str:
            if not self.hydrated:
                raise AttributeError("Lazy Volume has no resolved ID")
            return resolved_id

        async def hydrate(self) -> None:
            assert events == ["admit"]
            events.append("hydrate")
            clock.advance(0.25)
            self.hydrated = True

        async def _get_lock(self) -> asyncio.Lock:
            return asyncio.Lock()

    def admit(access: MountedVolumeAccess) -> datetime:
        assert access == MountedVolumeAccess(action="reload", volume_id="vo-owned")
        events.append("admit")
        return clock() + timedelta(seconds=1)

    async def reload(client: object, volume_id: str, *, timeout: float) -> None:
        assert volume_id == "vo-owned" and timeout == 0.75
        events.append("reload")

    monkeypatch.setattr(boundary._SdkBoundary, "run", _run)
    monkeypatch.setattr(
        boundary._SdkBoundary,
        "synchronizer",
        lambda: SimpleNamespace(_translate_in=lambda value: value),
    )
    monkeypatch.setattr(boundary, "_reload_volume", reload)
    adapter = boundary.ModalMountedVolumeIO(
        LazyVolume(),
        timeout=2.0,
        expected_volume_id="vo-owned",
        admit_network=admit,
        clock=clock,
    )
    if resolved_id == "vo-foreign":
        with pytest.raises(ValueError, match="identity changed"):
            adapter.reload()
        assert events == ["admit", "hydrate"]
    else:
        adapter.reload()
        assert events == ["admit", "hydrate", "reload"]


@pytest.mark.parametrize("blocked", [False, True])
def test_lazy_mounted_hydration_cannot_outlive_its_admitted_deadline(
    blocked: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = Clock()

    class LazyVolume:
        hydrated = False
        client = object()

        @property
        def object_id(self) -> str:
            if not self.hydrated:
                raise AttributeError("Lazy Volume has no resolved ID")
            return "vo-owned"

        async def hydrate(self) -> None:
            if blocked:
                await asyncio.Event().wait()
            clock.advance(2)
            self.hydrated = True

        async def _get_lock(self) -> asyncio.Lock:
            return asyncio.Lock()

    monkeypatch.setattr(boundary._SdkBoundary, "run", _run)
    monkeypatch.setattr(
        boundary._SdkBoundary,
        "synchronizer",
        lambda: SimpleNamespace(_translate_in=lambda value: value),
    )
    monkeypatch.setattr(boundary, "_reload_volume", _forbidden)
    adapter = boundary.ModalMountedVolumeIO(
        LazyVolume(),
        timeout=2.0,
        expected_volume_id="vo-owned",
        admit_network=lambda access: clock() + timedelta(seconds=0.01 if blocked else 1),
        clock=clock,
    )
    with pytest.raises(TimeoutError):
        adapter.reload()


@pytest.mark.parametrize("disabled", [False, True])
def test_lazy_mounted_identity_is_not_read_before_admission(
    disabled: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = Clock()

    class LazyVolume:
        @property
        def object_id(self) -> str:
            pytest.fail("A declared-ID capability must admit before inspecting the handle")

    monkeypatch.setattr(boundary._SdkBoundary, "run", _forbidden)
    adapter = boundary.ModalMountedVolumeIO(
        LazyVolume(),
        timeout=2.0,
        expected_volume_id="vo-owned",
        admit_network=None if disabled else lambda access: clock(),
        clock=clock,
    )
    error = boundary.ModalLiveExecutionDisabled if disabled else TimeoutError
    with pytest.raises(error):
        adapter.reload()
    with pytest.raises(ValueError, match="invalid vo object ID"):
        boundary.ModalMountedVolumeIO(LazyVolume(), timeout=2.0, expected_volume_id="invalid")


def test_action_models_are_discriminated_strict_and_frozen() -> None:
    adapter: TypeAdapter[ModalNetworkAction] = TypeAdapter(ModalNetworkAction)
    access = adapter.validate_python({"kind": "app", "action": "stop", "app_id": "ap-owned"})
    assert access == AppAccess(action="stop", app_id="ap-owned")
    assert isinstance(access, AppAccess)
    with pytest.raises(ValidationError):
        access.kind = "app"
    with pytest.raises(ValidationError):
        adapter.validate_python({"kind": "app", "action": "launch", "app_id": "ap-owned"})
    with pytest.raises(ValidationError):
        ControlReadAccess(volume_id="vo-owned", path="../foreign", max_bytes=1)
    with pytest.raises(ValidationError):
        ControlReadAccess(volume_id="vo-owned", path="receipts/terminal.json", max_bytes=True)


class Request(InvocationRecord):
    number: int


class Result(InvocationRecord):
    number: int


class JournalTransport:
    def __init__(self, binding: ModalBinding) -> None:
        self.binding = binding
        self.inspect: Callable[[], None] = lambda: None

    def submit(
        self,
        envelope_json: str,
        *,
        app_started: Callable[[AppIdentity], None],
        call_submitted: Callable[[str], None],
    ) -> None:
        self.inspect()
        app_started(_APP)
        self.inspect()
        call_submitted("fc-owned")

    def observe_app(self, app_id: str) -> AppEvidence:
        raise AssertionError("Projection must not inspect the provider")

    def cancel_call(self, call_id: str) -> None:
        raise AssertionError("Projection must not cancel")

    def stop_app(self, app_id: str) -> None:
        raise AssertionError("Projection must not stop")

    def read_control(self, volume_id: str, path: str, *, max_bytes: int) -> bytes | None:
        raise AssertionError("Projection must not read a Volume")


def _provider(root: Path, binding: ModalBinding) -> ModalInvocationProvider[Request, Result]:
    return ModalInvocationProvider(
        root,
        request_model=Request,
        result_model=Result,
        worker_key=binding.worker_key,
        transport=JournalTransport(binding),
    )


def _intent(binding: ModalBinding) -> InvocationIntent[Request]:
    clock = Clock()
    request = Request(job_id="1" * 32, invocation_id="2" * 32, number=7)
    return InvocationIntent[Request](
        job_id=request.job_id,
        invocation_id=request.invocation_id,
        worker_key=binding.worker_key,
        request=request,
        request_sha256=digest(request.model_dump(mode="json")),
        created_at=clock(),
        deadline=clock() + timedelta(seconds=120),
    )


def test_projection_is_absent_without_creating_workspace(
    binding: ModalBinding, tmp_path: Path
) -> None:
    root = tmp_path / "absent"
    provider = _provider(root, binding)
    assert provider.owned_invocation(job_id="1" * 32, invocation_id="2" * 32) is None
    assert not root.exists()


def test_projection_inside_submission_and_atomic_read_after_restart(
    binding: ModalBinding, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    transport = JournalTransport(binding)
    provider = ModalInvocationProvider(
        tmp_path,
        request_model=Request,
        result_model=Result,
        worker_key=binding.worker_key,
        transport=transport,
    )
    intent = _intent(binding)
    snapshots: list[ModalInvocationOwnership[Request]] = []

    def inspect() -> None:
        owned = provider.owned_invocation(job_id=intent.job_id, invocation_id=intent.invocation_id)
        assert owned is not None
        snapshots.append(owned)

    transport.inspect = inspect
    provider.submit(intent, lambda handle: None)
    assert len(snapshots) == 2
    assert snapshots[0].launch_claimed and snapshots[0].app is None
    assert snapshots[1].app == _APP and snapshots[1].call_id is None
    restarted = _provider(tmp_path, binding)
    journal = tmp_path / f"{intent.job_id}-{intent.invocation_id}" / "journal.json"
    original = journal.read_bytes()
    reads: list[str] = []
    original_read = DurableFiles.read

    def read(files: DurableFiles, name: str) -> bytes | None:
        reads.append(name)
        return original_read(files, name)

    monkeypatch.setattr(DurableFiles, "read", read)
    monkeypatch.setattr(DurableFiles, "lock", _forbidden)
    monkeypatch.setattr(DurableFiles, "write", _forbidden)
    owned = restarted.owned_invocation(job_id=intent.job_id, invocation_id=intent.invocation_id)
    assert owned is not None
    assert (
        owned.envelope.intent == intent
        and owned.envelope.handle.provider_id == restarted.provider_id
    )
    assert owned.app == _APP and owned.call_id == "fc-owned" and owned.launch_claimed
    assert reads == ["journal.json"]
    assert journal.read_bytes() == original


def test_projection_rejects_foreign_root_and_requested_identity(
    binding: ModalBinding, tmp_path: Path
) -> None:
    intent = _intent(binding)
    provider = _provider(tmp_path / "first", binding)
    foreign = _provider(tmp_path / "second", binding)
    provider.submit(intent, lambda handle: None)
    foreign.submit(intent, lambda handle: None)
    relative = Path(f"{intent.job_id}-{intent.invocation_id}") / "journal.json"
    journal = provider.root / relative
    journal.write_bytes((foreign.root / relative).read_bytes())
    with pytest.raises(ValueError, match="different intent or placement"):
        provider.owned_invocation(job_id=intent.job_id, invocation_id=intent.invocation_id)
    target = provider.root / f"{'3' * 32}-{intent.invocation_id}" / "journal.json"
    target.parent.mkdir()
    target.write_bytes(journal.read_bytes())
    with pytest.raises(ValueError, match="requested invocation"):
        provider.owned_invocation(job_id="3" * 32, invocation_id=intent.invocation_id)


def test_projection_bounds_reads_and_rejects_invalid_path_identifiers(
    binding: ModalBinding, tmp_path: Path
) -> None:
    provider = _provider(tmp_path, binding)
    with pytest.raises(ValidationError):
        provider.owned_invocation(job_id="../escape", invocation_id="2" * 32)
    journal = tmp_path / f"{'1' * 32}-{'2' * 32}" / "journal.json"
    journal.parent.mkdir()
    journal.write_bytes(b"x" * (binding.limits.max_control_bytes + 1))
    with pytest.raises(ValueError, match="byte bound"):
        provider.owned_invocation(job_id="1" * 32, invocation_id="2" * 32)


@pytest.mark.parametrize("shared_runner", ["injected", "sdk"])
def test_sdk_callbacks_run_on_loop_thread_while_controller_accepts_on_submit_thread(
    shared_runner: Literal["injected", "sdk"],
    binding: ModalBinding,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sdk_runner = boundary._SdkBoundary.run
    if shared_runner == "sdk":
        pytest.importorskip("modal")
        monkeypatch.setattr(socket, "getaddrinfo", _forbidden)
        monkeypatch.setattr(socket.socket, "connect", _forbidden)
    clock = Clock()
    events = _inject_submission(monkeypatch, clock)
    submitting_thread = get_ident()
    loop_threads: set[int] = set()
    accepting_threads: list[int] = []
    late_apps: list[Callable[[AppIdentity], None]] = []
    late_calls: list[Callable[[str], None]] = []
    original_submit = boundary._SdkBoundary.submit

    async def submit(
        composition: boundary._Composition,
        binding: ModalBinding,
        envelope_json: str,
        *,
        app_started: Callable[[AppIdentity], None],
        call_submitted: Callable[[str], None],
        admission: Callable[[], float] | None = None,
    ) -> None:
        assert asyncio.get_running_loop().is_running()
        loop_threads.add(get_ident())
        late_apps.append(app_started)
        late_calls.append(call_submitted)
        await original_submit(
            composition,
            binding,
            envelope_json,
            app_started=app_started,
            call_submitted=call_submitted,
            admission=admission,
        )

    def admit(action: ModalNetworkAction) -> datetime:
        owned = provider.owned_invocation(job_id="1" * 32, invocation_id="2" * 32)
        assert owned is not None and owned.launch_claimed
        assert isinstance(action, SubmitAccess)
        assert owned.envelope.model_dump_json() == action.envelope_json
        return clock() + timedelta(seconds=30)

    transport = boundary.ModalSdkTransport(
        binding, image=object(), entrypoint=_trusted_worker, admit_network=admit, clock=clock
    )
    provider = ModalInvocationProvider(
        tmp_path / "provider",
        request_model=Request,
        result_model=Result,
        worker_key=binding.worker_key,
        transport=transport,
    )
    controller = InvocationController(
        tmp_path / "controller",
        provider,
        Request,
        Result,
        worker_key=binding.worker_key,
        clock=clock,
    )
    original_accept = provider._accept

    def accept(callback: Callable[[ProviderHandle], None], handle: ProviderHandle) -> None:
        accepting_threads.append(get_ident())
        original_accept(callback, handle)

    monkeypatch.setattr(provider, "_accept", accept)
    monkeypatch.setattr(boundary._SdkBoundary, "submit", submit)
    with ThreadPoolExecutor(max_workers=1) as loop:

        def shared_run(operation: Callable[[], Awaitable[_ResultT]]) -> _ResultT:
            return loop.submit(_run, operation).result(timeout=5)

        monkeypatch.setattr(
            boundary._SdkBoundary, "run", sdk_runner if shared_runner == "sdk" else shared_run
        )
        status = controller.submit(
            _intent(binding).request, deadline=clock() + timedelta(seconds=120)
        )
        assert status.handle is not None
        assert accepting_threads == [submitting_thread]
        assert len(loop_threads) == 1 and submitting_thread not in loop_threads
        if shared_runner == "sdk":

            async def sdk_thread_id() -> int:
                return get_ident()

            assert loop_threads == {sdk_runner(sdk_thread_id)}
        owned = provider.owned_invocation(job_id="1" * 32, invocation_id="2" * 32)
        assert owned is not None and owned.app == _APP and owned.call_id == "fc-owned"
        assert owned.envelope.handle == status.handle
        with pytest.raises(ValueError, match="closed"):
            loop.submit(late_apps[0], _APP).result(timeout=5)
        with pytest.raises(ValueError, match="closed"):
            loop.submit(late_calls[0], "fc-replacement").result(timeout=5)
    assert events == ["compose", "hydrate", "app", "spawn", "exit"]


def test_concurrent_internal_callbacks_cannot_replace_owned_ids(
    binding: ModalBinding, tmp_path: Path
) -> None:
    errors: list[ValueError] = []

    class ConcurrentTransport(JournalTransport):
        def submit(
            self,
            envelope_json: str,
            *,
            app_started: Callable[[AppIdentity], None],
            call_submitted: Callable[[str], None],
        ) -> None:
            app_started(_APP)
            with ThreadPoolExecutor(max_workers=3) as workers:
                calls = [
                    workers.submit(call_submitted, "fc-first"),
                    workers.submit(call_submitted, "fc-second"),
                    workers.submit(
                        app_started, AppIdentity(app_id="ap-replacement", volume_id="vo-owned")
                    ),
                ]
                for call in calls:
                    try:
                        call.result(timeout=5)
                    except ValueError as error:
                        errors.append(error)

    provider = ModalInvocationProvider(
        tmp_path,
        request_model=Request,
        result_model=Result,
        worker_key=binding.worker_key,
        transport=ConcurrentTransport(binding),
    )
    provider.submit(_intent(binding), lambda handle: None)
    owned = provider.owned_invocation(job_id="1" * 32, invocation_id="2" * 32)
    assert owned is not None and owned.app == _APP
    assert owned.call_id in {"fc-first", "fc-second"}
    assert len(errors) == 2 and all("immutable" in str(error) for error in errors)


def test_changed_journal_is_not_overwritten_by_callback_or_error_reporting(
    binding: ModalBinding, tmp_path: Path
) -> None:
    journal = tmp_path / f"{'1' * 32}-{'2' * 32}" / "journal.json"
    changed: list[bytes] = []

    class ChangedTransport(JournalTransport):
        def submit(
            self,
            envelope_json: str,
            *,
            app_started: Callable[[AppIdentity], None],
            call_submitted: Callable[[str], None],
        ) -> None:
            payload = json.loads(journal.read_bytes())
            payload["last_error"] = "Unexpected external history change"
            encoded = json.dumps(payload).encode()
            changed.append(encoded)
            journal.write_bytes(encoded)
            app_started(_APP)

    provider = ModalInvocationProvider(
        tmp_path,
        request_model=Request,
        result_model=Result,
        worker_key=binding.worker_key,
        transport=ChangedTransport(binding),
    )
    with pytest.raises(ValueError, match="lost journal ownership"):
        provider.submit(_intent(binding), lambda handle: None)
    assert journal.read_bytes() == changed[0]
    assert provider.owned_invocation(job_id="1" * 32, invocation_id="2" * 32) is not None
