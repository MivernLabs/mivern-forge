"""Fixed-profile SDK composition and pre-launch ownership, without live calls."""

from __future__ import annotations

import asyncio
import importlib
import json
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import TypeVar

import pytest

from mivern_forge.execution import _modal_sdk as boundary
from mivern_forge.execution._modal_contracts import (
    AppAccess,
    AppIdentity,
    ModalBinding,
    ModalLimits,
    ModalNetworkAction,
    MountedWorkspace,
)

_ResultT = TypeVar("_ResultT")


def _trusted_worker(envelope_json: str) -> str:
    return envelope_json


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


def _forbidden(*args: object, **kwargs: object) -> None:
    pytest.fail("Unadmitted operation reached the SDK or image factory")


def _run(operation: Callable[[], Awaitable[_ResultT]]) -> _ResultT:
    async def execute() -> _ResultT:
        return await operation()

    return asyncio.run(execute())


def test_image_source_is_exclusive_and_constructor_never_imports_sdk(
    binding: ModalBinding, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(importlib, "import_module", _forbidden)
    monkeypatch.setattr(boundary._SdkBoundary, "require_sdk", _forbidden)
    with pytest.raises(ValueError, match="exactly one"):
        boundary.ModalSdkTransport(binding, entrypoint=_trusted_worker)
    with pytest.raises(ValueError, match="exactly one"):
        boundary.ModalSdkTransport(
            binding, image=object(), image_factory=object, entrypoint=_trusted_worker
        )
    boundary.ModalSdkTransport(
        binding,
        image_factory=object,
        entrypoint=_trusted_worker,
        function_environment={"FORGE_PROFILE": "{}"},
        expected_volume_id="vo-owned",
    )


@pytest.mark.parametrize("method", ["submit", "observe_app", "stop_app", "cancel_call"])
def test_default_denial_precedes_lazy_factory_and_sdk_access(
    method: str, binding: ModalBinding, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(boundary._SdkBoundary, "require_sdk", _forbidden)
    monkeypatch.setattr(boundary._SdkBoundary, "run", _forbidden)
    transport = boundary.ModalSdkTransport(
        binding, image_factory=_forbidden, entrypoint=_trusted_worker
    )
    with pytest.raises(boundary.ModalLiveExecutionDisabled):
        if method == "submit":
            transport.submit(
                "{}", app_started=lambda value: None, call_submitted=lambda value: None
            )
        else:
            getattr(transport, method)("fc-owned" if method == "cancel_call" else "ap-owned")


def test_application_denial_precedes_image_factory_and_sdk(
    binding: ModalBinding, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(boundary._SdkBoundary, "require_sdk", _forbidden)
    now = datetime(2030, 1, 1, tzinfo=UTC)
    denied = PermissionError("not allocated")

    def admit(action: ModalNetworkAction) -> datetime:
        raise denied

    transport = boundary.ModalSdkTransport(
        binding,
        image_factory=_forbidden,
        entrypoint=_trusted_worker,
        admit_network=admit,
        clock=lambda: now,
    )
    envelope = json.dumps({"intent": {"deadline": (now + timedelta(minutes=5)).isoformat()}})
    with pytest.raises(PermissionError) as caught:
        transport.submit(
            envelope, app_started=lambda value: None, call_submitted=lambda value: None
        )
    assert caught.value is denied


def test_composition_defers_factory_and_copies_profile_for_each_boundary_call(
    binding: ModalBinding, monkeypatch: pytest.MonkeyPatch
) -> None:
    events: list[str] = []
    environments: list[dict[str, str]] = []
    original = {"FORGE_PROFILE": '{"version":1}'}
    image = object()

    def factory() -> object:
        events.append("factory")
        return image

    def compose(
        actual_binding: ModalBinding,
        actual_image: object,
        entrypoint: Callable[[str], str],
        *,
        function_environment: Mapping[str, str] | None = None,
    ) -> boundary._Composition:
        assert actual_binding == binding and actual_image is image and entrypoint is _trusted_worker
        assert isinstance(function_environment, dict)
        events.append("compose")
        environments.append(function_environment.copy())
        function_environment["FORGE_PROFILE"] = "mutated boundary copy"
        return boundary._Composition(app=object(), volume=object(), worker=object())

    monkeypatch.setattr(boundary._SdkBoundary, "require_sdk", lambda: events.append("sdk"))
    monkeypatch.setattr(boundary._SdkBoundary, "compose", compose)
    transport = boundary.ModalSdkTransport(
        binding,
        image_factory=factory,
        entrypoint=_trusted_worker,
        function_environment=original,
    )
    assert events == []
    original["FORGE_PROFILE"] = "mutated caller copy"
    transport.compose()
    transport.compose()
    assert events == ["sdk", "factory", "compose", "sdk", "factory", "compose"]
    assert environments == [{"FORGE_PROFILE": '{"version":1}'}] * 2


def test_factory_exception_is_preserved_without_fallback(
    binding: ModalBinding, monkeypatch: pytest.MonkeyPatch
) -> None:
    primary = RuntimeError("cannot compose selected image")

    def factory() -> object:
        raise primary

    monkeypatch.setattr(boundary._SdkBoundary, "require_sdk", lambda: None)
    monkeypatch.setattr(boundary._SdkBoundary, "compose", _forbidden)
    transport = boundary.ModalSdkTransport(
        binding, image_factory=factory, entrypoint=_trusted_worker
    )
    with pytest.raises(RuntimeError) as caught:
        transport.compose()
    assert caught.value is primary


def test_admitted_owned_cleanup_never_composes_image(
    binding: ModalBinding, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = datetime(2030, 1, 1, tzinfo=UTC)
    events: list[str] = []
    client = object()

    def admit(action: ModalNetworkAction) -> datetime:
        assert action == AppAccess(action="stop", app_id="ap-owned")
        events.append("admit")
        return now + timedelta(seconds=10)

    async def get_client() -> object:
        events.append("client")
        return client

    async def stop(actual_client: object, app_id: str, *, timeout: float) -> None:
        assert actual_client is client and app_id == "ap-owned" and timeout == 2.0
        events.append("stop")

    monkeypatch.setattr(boundary._SdkBoundary, "require_sdk", _forbidden)
    monkeypatch.setattr(boundary._SdkBoundary, "run", _run)
    monkeypatch.setattr(boundary._SdkBoundary, "client", get_client)
    monkeypatch.setattr(boundary, "_stop_app", stop)
    transport = boundary.ModalSdkTransport(
        binding,
        image_factory=_forbidden,
        entrypoint=_trusted_worker,
        admit_network=admit,
        clock=lambda: now,
    )
    transport.stop_app("ap-owned")
    assert events == ["admit", "client", "stop"]


@pytest.mark.parametrize(
    "environment",
    [
        {"": "value"},
        {"NOT-AN-ENV-NAME": "value"},
        {"FORGE_PROFILE": "nul\x00value"},
        {"FORGE_PROFILE": "x" * (128 * 1024)},
        {"FORGE_PROFILE": "é" * (80 * 1024)},
        {"FORGE_PROFILE": "\n" * (80 * 1024)},
        {"FIRST": "a" * (80 * 1024), "SECOND": "b" * (80 * 1024)},
    ],
)
def test_function_environment_rejects_invalid_or_aggregate_oversized_metadata(
    environment: dict[str, str], binding: ModalBinding, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(boundary._SdkBoundary, "require_sdk", _forbidden)
    with pytest.raises(ValueError):
        boundary.ModalSdkTransport(
            binding, image=object(), entrypoint=_trusted_worker, function_environment=environment
        )


def test_function_environment_accepts_exact_128_kib_canonical_json_boundary(
    binding: ModalBinding,
) -> None:
    environment = {"A": "x" * (128 * 1024 - len('{"A":""}'))}
    assert len(json.dumps(environment, separators=(",", ":")).encode()) == 128 * 1024
    boundary.ModalSdkTransport(
        binding, image=object(), entrypoint=_trusted_worker, function_environment=environment
    )


def test_function_environment_allows_json_escaping_for_bounded_32_kib_profile(
    binding: ModalBinding,
) -> None:
    profile = json.dumps({"value": "\\" * 16000}, separators=(",", ":"))
    assert len(profile.encode()) < 32 * 1024
    environment = {"FORGE_PROFILE": profile}
    assert len(json.dumps(environment, separators=(",", ":")).encode()) > 32 * 1024
    boundary.ModalSdkTransport(
        binding, image=object(), entrypoint=_trusted_worker, function_environment=environment
    )


@pytest.mark.parametrize("volume_id", ["", "other-owned", "vo-owned/path", "vo-\nowned"])
def test_expected_volume_id_is_validated_before_any_optional_import(
    volume_id: str, binding: ModalBinding, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(boundary._SdkBoundary, "require_sdk", _forbidden)
    with pytest.raises(ValueError, match="object ID"):
        boundary.ModalSdkTransport(
            binding, image=object(), entrypoint=_trusted_worker, expected_volume_id=volume_id
        )


def test_actual_sdk_composes_digest_image_profile_without_hydration_or_source_upload(
    binding: ModalBinding, monkeypatch: pytest.MonkeyPatch
) -> None:
    modal = pytest.importorskip("modal")
    from modal._functions import _Function
    from modal._object import _Object
    from modal._utils.function_utils import FunctionSourceInfo
    from modal.app import _App
    from modal.secret import _Secret

    monkeypatch.setattr(_Object, "hydrate", _forbidden)
    monkeypatch.setattr(_App, "run", _forbidden)
    settings: dict[str, object] = {}
    environments: list[dict[str, str | None]] = []
    original_function: Callable[..., object] = _Function._from_local
    original_secret: Callable[..., object] = _Secret.from_dict

    def capture_function(*args: object, **kwargs: object) -> object:
        settings.update(kwargs)
        settings["info"] = args[0]
        return original_function(*args, **kwargs)

    def capture_secret(values: dict[str, str | None], **kwargs: object) -> object:
        environments.append(values.copy())
        return original_secret(values, **kwargs)

    monkeypatch.setattr(_Function, "_from_local", staticmethod(capture_function))
    monkeypatch.setattr(_Secret, "from_dict", staticmethod(capture_secret))
    profile = {"FORGE_PROFILE": '{"version":1}'}
    transport = boundary.ModalSdkTransport(
        binding,
        image_factory=lambda: modal.Image.from_registry("example/image@sha256:" + "c" * 64),
        entrypoint=_trusted_worker,
        function_environment=profile,
        expected_volume_id="vo-owned",
    )
    composed = transport.compose()
    translate = boundary._SdkBoundary.synchronizer()._translate_in
    assert environments == [profile]
    assert settings["include_source"] is False
    assert isinstance(settings["info"], FunctionSourceInfo)
    assert settings["info"].is_serialized() is False
    assert translate(composed.app).app_id is None
    assert translate(composed.worker)._raw_f is _trusted_worker
    assert translate(composed.volume)._name == "fixture"


@pytest.mark.parametrize("actual_id", ["vo-owned", "vo-foreign"])
def test_submit_checks_named_volume_identity_before_app_start(
    actual_id: str, binding: ModalBinding, monkeypatch: pytest.MonkeyPatch
) -> None:
    events: list[str] = []
    now = datetime(2030, 1, 1, tzinfo=UTC)

    class Volume:
        object_id = actual_id

        async def hydrate(self) -> None:
            events.append("hydrate")

    class App:
        app_id = "ap-owned"

        @asynccontextmanager
        async def run(self, *, detach: bool, environment_name: str) -> AsyncIterator[None]:
            assert detach and environment_name == "fixture"
            events.append("app")
            yield
            events.append("exit")

    class Worker:
        async def spawn(self, payload: str) -> object:
            events.append("spawn")
            return SimpleNamespace(object_id="fc-owned")

    def compose(
        actual_binding: ModalBinding, image: object, entrypoint: Callable[[str], str]
    ) -> boundary._Composition:
        return boundary._Composition(app=App(), volume=Volume(), worker=Worker())

    def admit(action: ModalNetworkAction) -> datetime:
        events.append("admit")
        return now + timedelta(seconds=30)

    def accepted_app(identity: AppIdentity) -> None:
        assert identity == AppIdentity(app_id="ap-owned", volume_id="vo-owned")
        events.append("app_recorded")

    monkeypatch.setattr(boundary._SdkBoundary, "require_sdk", lambda: None)
    monkeypatch.setattr(boundary._SdkBoundary, "compose", compose)
    monkeypatch.setattr(boundary._SdkBoundary, "run", _run)
    monkeypatch.setattr(
        boundary._SdkBoundary,
        "synchronizer",
        lambda: SimpleNamespace(_translate_in=lambda value: value),
    )
    transport = boundary.ModalSdkTransport(
        binding,
        image_factory=object,
        entrypoint=_trusted_worker,
        expected_volume_id="vo-owned",
        admit_network=admit,
        clock=lambda: now,
    )
    envelope = json.dumps({"intent": {"deadline": (now + timedelta(minutes=5)).isoformat()}})

    def submit() -> None:
        transport.submit(
            envelope,
            app_started=accepted_app,
            call_submitted=lambda value: events.append("call_recorded"),
        )

    if actual_id == "vo-foreign":
        with pytest.raises(ValueError, match="Named Volume identity"):
            submit()
        assert events == ["admit", "admit", "admit", "hydrate"]
    else:
        submit()
        assert events == [
            "admit",
            "admit",
            "admit",
            "hydrate",
            "admit",
            "app",
            "app_recorded",
            "admit",
            "spawn",
            "call_recorded",
            "exit",
        ]
