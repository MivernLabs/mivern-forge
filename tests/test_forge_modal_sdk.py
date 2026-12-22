"""Offline SDK composition and RPC contracts; no real client or hydration."""

from __future__ import annotations

import asyncio
import importlib
import math
import subprocess
import sys
import warnings
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, cast
from uuid import UUID

import pytest

from mivern_forge.execution import _modal_sdk as boundary
from mivern_forge.execution._modal_contracts import (
    MAX_CONTROL_BYTES,
    AppIdentity,
    ModalBinding,
    ModalLimits,
    ModalTransport,
    MountedWorkspace,
)

if TYPE_CHECKING:
    pass


def _trusted_worker(envelope_json: str) -> str:
    return envelope_json


@pytest.fixture
def binding() -> ModalBinding:
    return ModalBinding(
        workspace=MountedWorkspace(
            volume_name="forge-fixture",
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


@dataclass(frozen=True)
class _RpcCall:
    method: str
    request: object
    retry: object
    timeout: float
    loop: asyncio.AbstractEventLoop


class _Stub:
    def __init__(self, **responses: object) -> None:
        self.responses = responses
        self.calls: list[_RpcCall] = []
        self.lock: asyncio.Lock | None = None

    def __getattr__(self, method: str) -> Callable[..., object]:
        async def call(
            request: object,
            *,
            retry: object,
            timeout: float,
            metadata: list[tuple[str, str]],
        ) -> object:
            if self.lock is not None:
                assert self.lock.locked()
            values = dict(metadata)
            assert UUID(values["x-idempotency-key"]).version == 4
            assert values["x-retry-attempt"] == values["x-throttle-retry-attempt"] == "0"
            self.calls.append(_RpcCall(method, request, retry, timeout, asyncio.get_running_loop()))
            response = self.responses[method]
            if isinstance(response, BaseException):
                raise response
            return response

        return call


class _Mounted:
    object_id = "vo-owned"

    def __init__(self, stub: _Stub) -> None:
        self.client = SimpleNamespace(_stub=stub)
        self.lock: asyncio.Lock | None = None

    async def _get_lock(self) -> asyncio.Lock:
        if self.lock is None:
            self.lock = asyncio.Lock()
            self.client._stub.lock = self.lock
        return self.lock


def _client(stub: _Stub) -> object:
    return SimpleNamespace(_stub=stub)


def test_raw_reload_supplies_server_metadata_through_the_actual_sdk_wrapper(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pytest.importorskip("modal")
    api = pytest.importorskip("modal_proto.api_pb2")
    from google.protobuf.empty_pb2 import Empty
    from grpclib.client import Channel, UnaryUnaryMethod
    from grpclib.const import Status
    from grpclib.exceptions import GRPCError
    from modal._grpc_client import UnaryUnaryWrapper
    from modal.client import _Client
    from modal.exception import InternalAPIWarning

    received: list[dict[str, str]] = []

    async def exercise() -> None:
        channel = Channel("127.0.0.1", port=1)
        client = _Client("http://unused", api.CLIENT_TYPE_CLIENT, None)

        async def local_channel(server_url: str) -> Channel:
            assert server_url == "http://unused"
            return channel

        async def require_metadata(
            method: object,
            request: object,
            *,
            timeout: float | None = None,
            metadata: list[tuple[str, str]] | None = None,
        ) -> Empty:
            values = dict(metadata or [])
            if "x-idempotency-key" not in values:
                raise GRPCError(
                    Status.INVALID_ARGUMENT, "failed to retrieve x-idempotency-key from metadata"
                )
            assert isinstance(request, api.VolumeReloadRequest)
            assert request.volume_id == "vo-owned" and timeout == 1.25
            assert UUID(values["x-idempotency-key"]).version == 4
            assert values["x-retry-attempt"] == "0"
            assert values["x-throttle-retry-attempt"] == "0"
            assert math.isfinite(float(values["x-modal-timestamp"]))
            received.append(values)
            return Empty()

        monkeypatch.setattr(client, "_get_channel", local_channel)
        monkeypatch.setattr(client, "_call_unary", require_metadata)
        method = UnaryUnaryMethod(channel, "/VolumeReload", api.VolumeReloadRequest, Empty)
        wrapped = UnaryUnaryWrapper(method, client, "http://unused")
        monkeypatch.setattr(client, "_control_plane_stub", SimpleNamespace(VolumeReload=wrapped))
        try:
            with warnings.catch_warnings(action="error", category=InternalAPIWarning):
                await boundary._reload_volume(client, "vo-owned", timeout=1.25)
                await boundary._reload_volume(client, "vo-owned", timeout=1.25)
        finally:
            channel.close()

    asyncio.run(exercise())
    assert len(received) == 2
    assert received[0]["x-idempotency-key"] != received[1]["x-idempotency-key"]


def test_real_sdk_compose_never_hydrates_or_runs(
    binding: ModalBinding,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    modal = pytest.importorskip("modal")
    from modal._functions import _Function
    from modal._image import _Image
    from modal._object import _Object
    from modal.app import _App

    def forbidden(*args: object, **kwargs: object) -> None:
        pytest.fail("Offline composition attempted provider I/O")

    monkeypatch.setattr(_Object, "hydrate", forbidden)
    monkeypatch.setattr(_App, "run", forbidden)
    original: Callable[..., object] = _Function._from_local
    settings: dict[str, object] = {}

    def capture(*args: object, **kwargs: object) -> object:
        settings.update(kwargs)
        return original(*args, **kwargs)

    monkeypatch.setattr(_Function, "_from_local", staticmethod(capture))
    image = modal.Image.debian_slim(python_version="3.11")
    transport: ModalTransport = boundary.ModalSdkTransport(
        binding,
        image=image,
        entrypoint=_trusted_worker,
    )
    assert transport.binding == binding
    assert isinstance(transport, boundary.ModalSdkTransport)
    composed = transport.compose()
    synchronizer = boundary._SdkBoundary.synchronizer()
    translate = synchronizer._translate_in
    app = translate(composed.app)
    worker = translate(composed.worker)
    volume = translate(composed.volume)
    assert app.app_id is None
    assert app._local_state.include_source_default is False
    assert settings["include_source"] is False
    assert worker._raw_f is _trusted_worker
    assert worker._spec.image is translate(image)
    assert worker._spec.volumes == {binding.workspace.mount_path: volume}
    assert isinstance(worker._spec.image, _Image)
    assert volume._name == binding.workspace.volume_name
    assert volume._load_context_overrides.environment_name == "fixture"
    assert {
        key: settings[key]
        for key in (
            "cpu",
            "memory",
            "timeout",
            "startup_timeout",
            "retries",
            "single_use_containers",
            "max_containers",
            "min_containers",
            "buffer_containers",
        )
    } == {
        "cpu": 1.0,
        "memory": 512,
        "timeout": 60,
        "startup_timeout": 30,
        "retries": 0,
        "single_use_containers": True,
        "max_containers": 1,
        "min_containers": 0,
        "buffer_containers": 0,
    }


def test_real_sdk_dockerfile_and_context_factories_offline(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pytest.importorskip("modal")
    from modal import _image
    from modal._image import DockerfileSpec, _Image
    from modal._load_context import LoadContext
    from modal._resolver import Resolver
    from modal.client import _Client
    from modal.mount import _Mount
    from modal_proto import api_pb2

    dockerfile = tmp_path / "Dockerfile"
    dockerfile.write_text("FROM python:3.11-slim\nCOPY included.txt /app/included.txt\n")
    (tmp_path / "included.txt").write_text("bounded fixture")
    (tmp_path / "excluded.txt").write_text("excluded fixture")
    base = _Image.debian_slim(python_version="3.11")
    client = _Client("http://unused", api_pb2.CLIENT_TYPE_CLIENT, None)
    version = "2026.10"
    specs: list[DockerfileSpec] = []
    contexts: list[object] = []

    def capture(**kwargs: object) -> _Image:
        factory = kwargs["dockerfile_function"]
        assert callable(factory)
        spec = factory(version)
        assert isinstance(spec, DockerfileSpec)
        specs.append(spec)
        context = kwargs.get("context_mount_function")
        if context is not None:
            assert callable(context)
            mount = context(version)
            if mount is not None:
                contexts.append(mount)
        return base

    async def builder_version(context: LoadContext) -> str:
        return version

    async def resolve_locally(image: _Image, context: LoadContext) -> None:
        assert image is base
        image._hydrate("im-offline", client, None)

    async def load_recipe(image: _Image) -> None:
        load = image._load
        assert load is not None
        # Recipe construction needs only the resolver's final image load.
        resolver = cast(Resolver, SimpleNamespace(load=resolve_locally))
        await load(image, resolver, LoadContext.empty(), None)

    monkeypatch.setattr(_Image, "_from_args", staticmethod(capture))
    monkeypatch.setattr(_image, "_resolve_image_builder_version", builder_version)
    image = _Image.from_dockerfile(dockerfile, context_dir=tmp_path, ignore=[])
    assert specs == []
    asyncio.run(load_recipe(image))
    assert [spec.commands for spec in specs] == [
        ["FROM python:3.11-slim"],
        ["FROM base", "COPY included.txt /app/included.txt", ""],
    ]

    assert len(contexts) == 1
    mount = contexts[0]
    assert isinstance(mount, _Mount)
    paths = [remote for entry in mount.entries for _, remote in entry.get_files_to_upload()]
    assert [str(path) for path in paths] == ["/included.txt"]


@pytest.mark.parametrize(
    "method", ["submit", "read_control", "observe_app", "stop_app", "cancel_call"]
)
def test_all_public_network_methods_gate_before_sdk_import(
    binding: ModalBinding,
    monkeypatch: pytest.MonkeyPatch,
    method: str,
) -> None:
    transport = boundary.ModalSdkTransport(binding, image=object(), entrypoint=_trusted_worker)

    def forbidden(*args: object, **kwargs: object) -> None:
        pytest.fail("Live gate was checked after an import or SDK operation")

    monkeypatch.setattr(importlib, "import_module", forbidden)
    monkeypatch.setattr(boundary._SdkBoundary, "run", forbidden)
    with pytest.raises(boundary.ModalLiveExecutionDisabled):
        if method == "submit":
            transport.submit(
                "{}", app_started=lambda value: None, call_submitted=lambda value: None
            )
        elif method == "read_control":
            transport.read_control("vo-owned", "receipt.json", max_bytes=10)
        else:
            getattr(transport, method)("ap-owned" if method != "cancel_call" else "fc-owned")


@pytest.mark.parametrize("method", ["commit", "reload"])
def test_volume_io_gate_precedes_import_and_shared_loop(
    monkeypatch: pytest.MonkeyPatch,
    method: str,
) -> None:
    adapter = boundary.ModalMountedVolumeIO(object(), timeout=1.0)

    def forbidden(*args: object, **kwargs: object) -> None:
        pytest.fail("Disabled VolumeIO reached SDK code")

    monkeypatch.setattr(importlib, "import_module", forbidden)
    monkeypatch.setattr(boundary._SdkBoundary, "run", forbidden)
    with pytest.raises(boundary.ModalLiveExecutionDisabled):
        getattr(adapter, method)()


def test_missing_sdk_has_explicit_error(
    binding: ModalBinding,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    transport = boundary.ModalSdkTransport(binding, image=object(), entrypoint=_trusted_worker)

    def missing(name: str) -> object:
        raise ModuleNotFoundError("No module named modal", name="modal")

    monkeypatch.setattr(importlib, "import_module", missing)
    with pytest.raises(RuntimeError, match="optional Modal SDK") as caught:
        transport.compose()
    assert isinstance(caught.value.__cause__, ModuleNotFoundError)


@pytest.mark.parametrize("payload", [b"", b"abc"])
def test_raw_control_read_is_capped_inline_and_complete(payload: bytes) -> None:
    api = pytest.importorskip("modal_proto.api_pb2")
    stub = _Stub(
        VolumeGetFile=api.VolumeGetFileResponse(
            data=payload,
            size=len(payload),
            len=len(payload),
            start=0,
        )
    )
    assert (
        asyncio.run(
            boundary._read_control(
                _client(stub),
                "vo-owned",
                "receipts/file.json",
                max_bytes=3,
                timeout=1.25,
            )
        )
        == payload
    )
    call = stub.calls[0]
    assert call.retry is None and call.timeout == 1.25
    assert isinstance(call.request, api.VolumeGetFileRequest)
    assert call.request.volume_id == "vo-owned"
    assert call.request.path == "receipts/file.json"
    assert call.request.start == 0 and call.request.len == 4


@pytest.mark.parametrize(
    "fields",
    [
        {},
        {"data_blob_id": "bl-forbidden", "size": 3, "len": 3},
        {"data": b"abcd", "size": 4, "len": 4},
        {"data": b"a", "size": 4, "len": 1},
        {"data": b"a", "size": 1, "len": 1, "start": 1},
        {"data": b"a", "size": 1, "len": 2},
        {"data": b"a", "size": 2, "len": 1},
    ],
)
def test_raw_control_rejects_missing_blob_oversize_and_inconsistent_evidence(
    fields: dict[str, object],
) -> None:
    api = pytest.importorskip("modal_proto.api_pb2")
    stub = _Stub(VolumeGetFile=api.VolumeGetFileResponse(**fields))
    with pytest.raises(ValueError):
        asyncio.run(
            boundary._read_control(
                _client(stub),
                "vo-owned",
                "receipt.json",
                max_bytes=3,
                timeout=1.0,
            )
        )


def test_raw_control_missing_is_none_and_other_failures_propagate() -> None:
    modal = pytest.importorskip("modal")
    for error, missing in [
        (modal.exception.NotFoundError("missing"), True),
        (OSError("lost"), False),
    ]:
        stub = _Stub(VolumeGetFile=error)
        operation = boundary._read_control(
            _client(stub),
            "vo-owned",
            "receipt.json",
            max_bytes=3,
            timeout=1.0,
        )
        if missing:
            assert asyncio.run(operation) is None
        else:
            with pytest.raises(OSError, match="lost"):
                asyncio.run(operation)
        assert len(stub.calls) == 1


@pytest.mark.parametrize("max_bytes", [-1, True, MAX_CONTROL_BYTES + 1])
def test_control_invalid_limits_never_reach_rpc(max_bytes: int) -> None:
    pytest.importorskip("modal")
    stub = _Stub()
    with pytest.raises(ValueError):
        asyncio.run(
            boundary._read_control(
                _client(stub),
                "vo-owned",
                "receipt.json",
                max_bytes=max_bytes,
                timeout=1.0,
            )
        )
    assert stub.calls == []


@pytest.mark.parametrize("path", ["", ".", "/receipt.json", "../receipt.json", "a//b", "a\\b"])
def test_control_invalid_paths_never_reach_rpc(path: str) -> None:
    pytest.importorskip("modal")
    stub = _Stub()
    with pytest.raises(ValueError):
        asyncio.run(
            boundary._read_control(
                _client(stub),
                "vo-owned",
                path,
                max_bytes=3,
                timeout=1.0,
            )
        )
    assert stub.calls == []


@pytest.mark.parametrize(("state", "tasks", "quiet"), [(5, 0, True), (4, 0, False), (5, 1, False)])
def test_exact_app_lifecycle_and_inventory(state: int, tasks: int, quiet: bool) -> None:
    api = pytest.importorskip("modal_proto.api_pb2")
    stub = _Stub(
        AppGetLifecycle=api.AppGetLifecycleResponse(lifecycle=api.AppLifecycle(app_state=state)),
        TaskList=api.TaskListResponse(
            tasks=[api.TaskStats(app_id="ap-owned", task_id="ta-owned")] * tasks
        ),
    )
    result = asyncio.run(boundary._observe_app(_client(stub), "ap-owned", "fixture", timeout=1.0))
    assert result.quiet is quiet
    assert result.lifecycle_state == state and result.task_count == tasks
    assert len(stub.calls) == 2
    lifecycle, inventory = stub.calls
    assert isinstance(lifecycle.request, api.AppGetLifecycleRequest)
    assert lifecycle.request.app_id == "ap-owned"
    assert isinstance(inventory.request, api.TaskListRequest)
    assert (
        inventory.request.app_id == "ap-owned" and inventory.request.environment_name == "fixture"
    )
    assert all(call.retry is None and call.timeout == 1.0 for call in stub.calls)


@pytest.mark.parametrize(
    "case",
    ["absent", "unspecified", "unknown", "foreign", "missing_id", "duplicate", "bad_inventory"],
)
def test_missing_or_malformed_app_evidence_never_proves_quiet(case: str) -> None:
    api = pytest.importorskip("modal_proto.api_pb2")
    lifecycle = api.AppGetLifecycleResponse(lifecycle=api.AppLifecycle(app_state=5))
    tasks: object = api.TaskListResponse()
    if case == "absent":
        lifecycle = api.AppGetLifecycleResponse()
    elif case in {"unspecified", "unknown"}:
        lifecycle.lifecycle.app_state = 0 if case == "unspecified" else 999
    elif case == "bad_inventory":
        tasks = object()
    else:
        task = api.TaskStats(
            app_id="ap-foreign" if case == "foreign" else "ap-owned", task_id="ta-owned"
        )
        if case == "missing_id":
            task.task_id = ""
        tasks = api.TaskListResponse(tasks=[task, task] if case == "duplicate" else [task])
    stub = _Stub(AppGetLifecycle=lifecycle, TaskList=tasks)
    with pytest.raises((ValueError, TypeError)):
        asyncio.run(boundary._observe_app(_client(stub), "ap-owned", "fixture", timeout=1.0))


def test_app_not_found_is_absence_without_inventory_guess() -> None:
    modal = pytest.importorskip("modal")
    stub = _Stub(AppGetLifecycle=modal.exception.NotFoundError("missing"))
    evidence = asyncio.run(boundary._observe_app(_client(stub), "ap-owned", "fixture", timeout=1.0))
    assert not evidence.present and not evidence.quiet
    assert evidence.lifecycle_state is None
    assert len(stub.calls) == 1


@pytest.mark.parametrize("method", ["stop", "cancel"])
def test_stop_and_cancel_use_owned_ids_and_explicit_raw_timeouts(method: str) -> None:
    api = pytest.importorskip("modal_proto.api_pb2")
    from google.protobuf.empty_pb2 import Empty

    stub = _Stub(AppStop=Empty(), FunctionCallCancel=Empty())
    if method == "stop":
        asyncio.run(boundary._stop_app(_client(stub), "ap-owned", timeout=1.5))
        request = stub.calls[0].request
        assert isinstance(request, api.AppStopRequest)
        assert request.app_id == "ap-owned" and request.source == api.APP_STOP_SOURCE_PYTHON_CLIENT
    else:
        asyncio.run(boundary._cancel_call(_client(stub), "fc-owned", timeout=1.5))
        request = stub.calls[0].request
        assert isinstance(request, api.FunctionCallCancelRequest)
        assert request.function_call_id == "fc-owned" and request.terminate_containers
    assert len(stub.calls) == 1
    assert stub.calls[0].retry is None and stub.calls[0].timeout == 1.5


@pytest.mark.parametrize("skip_reload", [False, True])
def test_mounted_commit_reuses_shared_loop_lock_and_conditional_reload(skip_reload: bool) -> None:
    api = pytest.importorskip("modal_proto.api_pb2")
    from google.protobuf.empty_pb2 import Empty

    stub = _Stub(
        VolumeCommit=api.VolumeCommitResponse(skip_reload=skip_reload), VolumeReload=Empty()
    )
    adapter = boundary.ModalMountedVolumeIO(_Mounted(stub), timeout=1.0)
    adapter._commit()
    adapter._reload()
    assert [call.method for call in stub.calls] == (
        ["VolumeCommit", "VolumeReload"]
        if skip_reload
        else ["VolumeCommit", "VolumeReload", "VolumeReload"]
    )
    assert len({call.loop for call in stub.calls}) == 1
    assert all(call.retry is None and call.timeout == 1.0 for call in stub.calls)
    for call in stub.calls:
        request = call.request
        assert isinstance(request, (api.VolumeCommitRequest, api.VolumeReloadRequest))
        assert request.volume_id == "vo-owned"


def test_submit_callbacks_persist_app_and_volume_before_spawn(binding: ModalBinding) -> None:
    pytest.importorskip("modal")
    events: list[object] = []

    class Volume:
        object_id = "vo-owned"

        async def hydrate(self) -> None:
            events.append("hydrate")

    class App:
        app_id = "ap-owned"

        @asynccontextmanager
        async def run(self, *, detach: bool, environment_name: str) -> AsyncIterator[None]:
            assert detach is True and environment_name == "fixture"
            events.append("enter")
            yield
            events.append("exit")

    class Worker:
        async def spawn(self, envelope_json: str) -> object:
            assert envelope_json == "{}"
            assert events[-1] == AppIdentity(app_id="ap-owned", volume_id="vo-owned")
            events.append("spawn")
            return SimpleNamespace(object_id="fc-owned")

    composed = boundary._Composition(App(), Volume(), Worker())
    boundary._SdkBoundary.run(
        lambda: boundary._SdkBoundary.submit(
            composed,
            binding,
            "{}",
            app_started=events.append,
            call_submitted=events.append,
        )
    )
    assert events == [
        "hydrate",
        "enter",
        AppIdentity(app_id="ap-owned", volume_id="vo-owned"),
        "spawn",
        "fc-owned",
        "exit",
    ]


@pytest.mark.parametrize("failure", ["app_callback", "spawn", "call_callback", "bad_call_id"])
def test_submission_failure_never_retries_or_invents_identity(
    binding: ModalBinding,
    failure: str,
) -> None:
    pytest.importorskip("modal")
    events: list[str] = []

    class Volume:
        object_id = "vo-owned"

        async def hydrate(self) -> None:
            events.append("hydrate")

    class App:
        app_id = "ap-owned"

        @asynccontextmanager
        async def run(self, *, detach: bool, environment_name: str) -> AsyncIterator[None]:
            events.append("enter")
            try:
                yield
            finally:
                events.append("exit")

    class Worker:
        async def spawn(self, envelope_json: str) -> object:
            events.append("spawn")
            if failure == "spawn":
                raise ConnectionError("unknown spawn response")
            return SimpleNamespace(object_id="invalid" if failure == "bad_call_id" else "fc-owned")

    def app_started(identity: AppIdentity) -> None:
        events.append("app_callback")
        if failure == "app_callback":
            raise OSError("journal failure")

    def call_submitted(call_id: str) -> None:
        events.append("call_callback")
        if failure == "call_callback":
            raise OSError("journal failure")

    with pytest.raises((OSError, ValueError)):
        boundary._SdkBoundary.run(
            lambda: boundary._SdkBoundary.submit(
                boundary._Composition(App(), Volume(), Worker()),
                binding,
                "{}",
                app_started=app_started,
                call_submitted=call_submitted,
            )
        )
    assert events.count("spawn") == (0 if failure == "app_callback" else 1)
    assert events.count("app_callback") == 1
    assert events.count("call_callback") == (1 if failure == "call_callback" else 0)
    assert events[-1] == "exit"


def test_async_identity_callback_is_rejected() -> None:
    async def invalid(value: str) -> None:
        raise AssertionError("An asynchronous callback must never be awaited")

    with pytest.raises(TypeError, match="synchronous"):
        boundary._synchronous_callback(invalid, "ap-owned")


@pytest.mark.parametrize("known_app", [False, True])
@pytest.mark.parametrize("timeout", [False, True])
@pytest.mark.parametrize("reporting_failure", [False, True])
def test_startup_failure_records_only_known_app_and_preserves_primary(
    binding: ModalBinding,
    known_app: bool,
    timeout: bool,
    reporting_failure: bool,
) -> None:
    pytest.importorskip("modal")
    events: list[object] = []
    primary = ConnectionError("App setup failed before yielding")
    reporting_error = KeyboardInterrupt("App journal write interrupted")
    binding = binding.model_copy(
        update={"limits": binding.limits.model_copy(update={"rpc_timeout_seconds": 0.01})}
    )

    class Volume:
        object_id = "vo-owned"

        async def hydrate(self) -> None:
            events.append("hydrate")

    class App:
        app_id: str | None = None

        @asynccontextmanager
        async def run(self, *, detach: bool, environment_name: str) -> AsyncIterator[None]:
            events.append("setup")
            self.app_id = "ap-owned" if known_app else None
            try:
                if timeout:
                    await asyncio.Event().wait()
                raise primary
                yield
            finally:
                # Modal retains its public app_id after failed setup.
                events.append("setup_exit")

    class Worker:
        async def spawn(self, envelope_json: str) -> object:
            pytest.fail("Failed setup must not spawn work")

    def app_started(identity: AppIdentity) -> None:
        assert events[-1] == "setup_exit"
        events.append(identity)
        if reporting_failure:
            raise reporting_error

    with pytest.raises(TimeoutError if timeout else ConnectionError) as caught:
        asyncio.run(
            boundary._SdkBoundary.submit(
                boundary._Composition(App(), Volume(), Worker()),
                binding,
                "{}",
                app_started=app_started,
                call_submitted=lambda value: pytest.fail("No call was submitted"),
            )
        )
    if not timeout:
        assert caught.value is primary
    expected: list[object] = ["hydrate", "setup", "setup_exit"]
    if known_app:
        expected.append(AppIdentity(app_id="ap-owned", volume_id="vo-owned"))
    assert events == expected
    if known_app and reporting_failure:
        assert caught.value.__cause__ is reporting_error
        assert any("reporting also failed" in note for note in caught.value.__notes__)


@pytest.mark.parametrize("operation", ["read", "lifecycle", "stop", "cancel", "commit", "reload"])
def test_raw_operations_reject_wrong_response_types(operation: str) -> None:
    pytest.importorskip("modal")
    stub = _Stub(
        VolumeGetFile=object(),
        AppGetLifecycle=object(),
        AppStop=object(),
        FunctionCallCancel=object(),
        VolumeCommit=object(),
        VolumeReload=object(),
    )
    with pytest.raises(TypeError, match="invalid"):
        if operation == "read":
            asyncio.run(
                boundary._read_control(
                    _client(stub),
                    "vo-owned",
                    "receipt.json",
                    max_bytes=3,
                    timeout=1.0,
                )
            )
        elif operation == "lifecycle":
            asyncio.run(boundary._observe_app(_client(stub), "ap-owned", "fixture", timeout=1.0))
        elif operation == "stop":
            asyncio.run(boundary._stop_app(_client(stub), "ap-owned", timeout=1.0))
        elif operation == "cancel":
            asyncio.run(boundary._cancel_call(_client(stub), "fc-owned", timeout=1.0))
        elif operation == "commit":
            boundary.ModalMountedVolumeIO(_Mounted(stub), timeout=1.0)._commit()
        else:
            boundary.ModalMountedVolumeIO(_Mounted(stub), timeout=1.0)._reload()
    assert len(stub.calls) == 1


def test_cooperative_outer_deadline_covers_client_acquisition(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def client() -> object:
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    async def operation(client: object) -> None:
        pytest.fail("Deadline expired before client acquisition")

    monkeypatch.setattr(boundary._SdkBoundary, "client", client)
    with pytest.raises(TimeoutError):
        asyncio.run(boundary._with_client(operation, timeout=0.001))


def test_import_requires_no_optional_sdk() -> None:
    script = """
import importlib.abc, sys
class RejectSdk(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] in {'modal', 'modal_proto'}:
            raise AssertionError('optional SDK imported: ' + fullname)
sys.meta_path.insert(0, RejectSdk())
from mivern_forge.execution._modal_sdk import ModalSdkTransport, ModalMountedVolumeIO
assert not {'modal', 'modal_proto'} & sys.modules.keys()
"""
    subprocess.run(
        [sys.executable, "-B", "-c", script], check=True, timeout=15, capture_output=True
    )
