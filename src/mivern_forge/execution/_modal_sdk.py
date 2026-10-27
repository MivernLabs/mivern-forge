"""Optional Modal SDK boundary; live execution is deliberately disabled.

The private RPC routines accept injected clients for offline contract checks.
Their deadlines are cooperative and do not establish a hard wall-clock bound.
"""

from __future__ import annotations

import asyncio
import importlib
import inspect
import math
import re
import sys
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, TypeVar, cast

from mivern_forge.execution._modal_contracts import (
    MAX_CONTROL_BYTES,
    AppEvidence,
    AppIdentity,
    ModalBinding,
)

_ResultT = TypeVar("_ResultT")


class ModalLiveExecutionDisabled(RuntimeError):
    """This provider has no authorized live execution path."""


def _require_live_execution() -> None:
    raise ModalLiveExecutionDisabled("Forge Modal live execution is disabled")


def _positive_timeout(timeout: float) -> None:
    if not math.isfinite(timeout) or timeout <= 0:
        raise ValueError("RPC timeout must be positive and finite")


def _object_id(value: object, prefix: str) -> str:
    if not isinstance(value, str) or re.fullmatch(rf"{prefix}-[A-Za-z0-9_-]+", value) is None:
        raise ValueError(f"Modal returned an invalid {prefix} object ID")
    return value


def _control_path(path: str) -> None:
    from pathlib import PurePosixPath

    parsed = PurePosixPath(path)
    if (
        not path
        or path == "."
        or parsed.is_absolute()
        or str(parsed) != path
        or ".." in parsed.parts
        or "\\" in path
    ):
        raise ValueError("Control paths must be normalized relative POSIX paths")


@dataclass(frozen=True)
class _Composition:
    app: object
    volume: object
    worker: object


@dataclass(frozen=True)
class _MountedVolume:
    client: object
    volume_id: str
    lock: asyncio.Lock


class _SdkBoundary:
    """Contain dynamic SDK calls and optional imports at the external boundary."""

    @staticmethod
    def synchronizer() -> Any:
        # Synchronicity's private translation API has no type annotations.
        return importlib.import_module("modal._utils.async_utils").synchronizer

    @staticmethod
    def require_sdk() -> None:
        try:
            importlib.import_module("modal")
            importlib.import_module("modal_proto.api_pb2")
        except ModuleNotFoundError as error:
            raise RuntimeError("Modal support requires the optional Modal SDK") from error

    @staticmethod
    def compose(
        binding: ModalBinding, image: object, entrypoint: Callable[[str], str]
    ) -> _Composition:
        modal = importlib.import_module("modal")
        if not isinstance(image, modal.Image):
            raise TypeError("Modal composition requires an SDK Image")
        workspace, limits = binding.workspace, binding.limits
        volume = modal.Volume.from_name(
            workspace.volume_name,
            create_if_missing=False,
            version=1,
            environment_name=workspace.environment_name,
        )
        app = modal.App(f"forge-{binding.key[:16]}", include_source=False)
        worker = app.function(
            image=image,
            volumes={workspace.mount_path: volume},
            cpu=limits.cpu,
            memory=limits.memory_mb,
            timeout=limits.timeout_seconds,
            startup_timeout=limits.startup_timeout_seconds,
            retries=0,
            single_use_containers=True,
            max_containers=1,
            min_containers=0,
            buffer_containers=0,
        )(entrypoint)
        return _Composition(app=app, volume=volume, worker=worker)

    @staticmethod
    async def submit(
        composition: _Composition,
        binding: ModalBinding,
        envelope_json: str,
        *,
        app_started: Callable[[AppIdentity], None],
        call_submitted: Callable[[str], None],
    ) -> None:
        synchronizer = _SdkBoundary.synchronizer()
        volume = synchronizer._translate_in(composition.volume)
        app = synchronizer._translate_in(composition.app)
        worker = synchronizer._translate_in(composition.worker)
        async with asyncio.timeout(binding.limits.rpc_timeout_seconds):
            await volume.hydrate()
            volume_id = _object_id(volume.object_id, "vo")
            async with app.run(detach=True, environment_name=binding.workspace.environment_name):
                identity = AppIdentity(app_id=_object_id(app.app_id, "ap"), volume_id=volume_id)
                _synchronous_callback(app_started, identity)
                call = await worker.spawn(envelope_json)
                _synchronous_callback(call_submitted, _object_id(call.object_id, "fc"))

    @staticmethod
    async def mounted_volume(volume: object) -> _MountedVolume:
        synchronizer = _SdkBoundary.synchronizer()
        mounted = synchronizer._translate_in(volume)
        volume_id = _object_id(mounted.object_id, "vo")
        lock = await mounted._get_lock()
        if not isinstance(lock, asyncio.Lock):
            raise TypeError("Modal mounted volume has no SDK operation lock")
        return _MountedVolume(client=mounted.client, volume_id=volume_id, lock=lock)

    @staticmethod
    async def client() -> object:
        from modal.client import _Client

        return await _Client.from_env()

    @staticmethod
    def run(operation: Callable[[], Awaitable[_ResultT]]) -> _ResultT:
        from modal._utils.async_utils import synchronizer

        # The SDK synchronizer preserves the result type while translating handles
        # and scheduling the coroutine on the SDK's existing shared loop.
        wrapped = cast(Callable[[], _ResultT], synchronizer.create_blocking(operation))
        return wrapped()

    @staticmethod
    async def rpc(client: object, method: str, request: object, *, timeout: float) -> object:
        _positive_timeout(timeout)
        stub = getattr(client, "stub", None)
        call = getattr(stub, method, None)
        if not callable(call):
            raise TypeError(f"Modal client lacks {method}")
        response: object = await call(request, retry=None, timeout=timeout)
        return response


def _synchronous_callback(callback: Callable[[_ResultT], object], value: _ResultT) -> None:
    result: object = callback(value)
    if inspect.isawaitable(result):
        if inspect.iscoroutine(result):
            result.close()
        raise TypeError("Modal identity callbacks must be synchronous")
    if result is not None:
        raise TypeError("Modal identity callbacks must return None")


async def _read_control(
    client: object,
    volume_id: str,
    path: str,
    *,
    max_bytes: int,
    timeout: float,
) -> bytes | None:
    from modal.exception import NotFoundError
    from modal_proto import api_pb2

    _object_id(volume_id, "vo")
    _control_path(path)
    if type(max_bytes) is not int or not 0 <= max_bytes <= MAX_CONTROL_BYTES:
        raise ValueError("Control byte limit must be a bounded nonnegative integer")
    request = api_pb2.VolumeGetFileRequest(
        volume_id=volume_id, path=path, start=0, len=max_bytes + 1
    )
    try:
        response = await _SdkBoundary.rpc(client, "VolumeGetFile", request, timeout=timeout)
    except NotFoundError:
        return None
    if not isinstance(response, api_pb2.VolumeGetFileResponse):
        raise TypeError("Modal returned an invalid control file response")
    if response.WhichOneof("data_oneof") != "data":
        raise ValueError("Control files require inline bytes, without a blob download")
    if response.size < 0 or response.size > max_bytes or len(response.data) > max_bytes:
        raise ValueError("Control file exceeds its byte limit")
    if response.start != 0 or response.len != len(response.data) or response.size != response.len:
        raise ValueError("Control file range and length evidence do not match")
    return response.data


async def _observe_app(
    client: object, app_id: str, environment_name: str, *, timeout: float
) -> AppEvidence:
    from modal.exception import NotFoundError
    from modal_proto import api_pb2

    _object_id(app_id, "ap")
    try:
        lifecycle = await _SdkBoundary.rpc(
            client,
            "AppGetLifecycle",
            api_pb2.AppGetLifecycleRequest(app_id=app_id),
            timeout=timeout,
        )
    except NotFoundError:
        return AppEvidence(app_id=app_id, present=False, lifecycle_state=None, task_count=0)
    if not isinstance(lifecycle, api_pb2.AppGetLifecycleResponse):
        raise TypeError("Modal returned an invalid app lifecycle response")
    if not lifecycle.HasField("lifecycle") or lifecycle.lifecycle.app_state == 0:
        raise ValueError("Modal app lifecycle evidence is missing")
    api_pb2.AppState.Name(lifecycle.lifecycle.app_state)
    tasks = await _SdkBoundary.rpc(
        client,
        "TaskList",
        api_pb2.TaskListRequest(app_id=app_id, environment_name=environment_name),
        timeout=timeout,
    )
    if not isinstance(tasks, api_pb2.TaskListResponse):
        raise TypeError("Modal returned an invalid task inventory response")
    task_ids: list[str] = []
    for task in tasks.tasks:
        if task.app_id != app_id or not task.task_id.startswith("ta-"):
            raise ValueError("Modal task inventory does not belong to the requested app")
        if task.task_id in task_ids:
            raise ValueError("Modal task inventory contains duplicate task IDs")
        task_ids.append(task.task_id)
    return AppEvidence(
        app_id=app_id,
        present=True,
        lifecycle_state=lifecycle.lifecycle.app_state,
        task_count=len(task_ids),
    )


async def _stop_app(client: object, app_id: str, *, timeout: float) -> None:
    from google.protobuf.empty_pb2 import Empty
    from modal_proto import api_pb2

    _object_id(app_id, "ap")
    response = await _SdkBoundary.rpc(
        client,
        "AppStop",
        api_pb2.AppStopRequest(app_id=app_id, source=api_pb2.APP_STOP_SOURCE_PYTHON_CLIENT),
        timeout=timeout,
    )
    if not isinstance(response, Empty):
        raise TypeError("Modal returned an invalid app stop response")


async def _cancel_call(client: object, call_id: str, *, timeout: float) -> None:
    from google.protobuf.empty_pb2 import Empty
    from modal_proto import api_pb2

    _object_id(call_id, "fc")
    response = await _SdkBoundary.rpc(
        client,
        "FunctionCallCancel",
        api_pb2.FunctionCallCancelRequest(function_call_id=call_id, terminate_containers=True),
        timeout=timeout,
    )
    if not isinstance(response, Empty):
        raise TypeError("Modal returned an invalid function cancellation response")


async def _with_client(
    operation: Callable[[object], Awaitable[_ResultT]], *, timeout: float
) -> _ResultT:
    _positive_timeout(timeout)
    async with asyncio.timeout(timeout):
        return await operation(await _SdkBoundary.client())


async def _reload_volume(client: object, volume_id: str, *, timeout: float) -> None:
    from google.protobuf.empty_pb2 import Empty
    from modal_proto import api_pb2

    response = await _SdkBoundary.rpc(
        client, "VolumeReload", api_pb2.VolumeReloadRequest(volume_id=volume_id), timeout=timeout
    )
    if not isinstance(response, Empty):
        raise TypeError("Modal returned an invalid volume reload response")


async def _commit_mounted(volume: object, *, timeout: float) -> None:
    from modal_proto import api_pb2

    _positive_timeout(timeout)
    async with asyncio.timeout(timeout):
        mounted = await _SdkBoundary.mounted_volume(volume)
        async with mounted.lock:
            response = await _SdkBoundary.rpc(
                mounted.client,
                "VolumeCommit",
                api_pb2.VolumeCommitRequest(volume_id=mounted.volume_id),
                timeout=timeout,
            )
            if not isinstance(response, api_pb2.VolumeCommitResponse):
                raise TypeError("Modal returned an invalid volume commit response")
            if not response.skip_reload:
                await _reload_volume(mounted.client, mounted.volume_id, timeout=timeout)


async def _reload_mounted(volume: object, *, timeout: float) -> None:
    _positive_timeout(timeout)
    async with asyncio.timeout(timeout):
        mounted = await _SdkBoundary.mounted_volume(volume)
        async with mounted.lock:
            await _reload_volume(mounted.client, mounted.volume_id, timeout=timeout)


class ModalMountedVolumeIO:
    """Gated VolumeIO adapter for an existing mounted SDK Volume handle."""

    def __init__(self, volume: object, *, timeout: float) -> None:
        _positive_timeout(timeout)
        self._volume = volume
        self._timeout = timeout

    def commit(self) -> None:
        _require_live_execution()
        self._commit()

    def reload(self) -> None:
        _require_live_execution()
        self._reload()

    def _commit(self) -> None:
        _SdkBoundary.run(lambda: _commit_mounted(self._volume, timeout=self._timeout))

    def _reload(self) -> None:
        _SdkBoundary.run(lambda: _reload_mounted(self._volume, timeout=self._timeout))


class ModalSdkTransport:
    """Compose one trusted worker locally; refuse every live operation."""

    def __init__(
        self, binding: ModalBinding, *, image: object, entrypoint: Callable[[str], str]
    ) -> None:
        if (
            not inspect.isfunction(entrypoint)
            or entrypoint.__qualname__ != entrypoint.__name__
            or entrypoint.__module__ == "__main__"
        ):
            raise ValueError("Modal worker entrypoint must be a trusted module-level function")
        module = sys.modules.get(entrypoint.__module__)
        if getattr(module, entrypoint.__name__, None) is not entrypoint:
            raise ValueError("Modal worker entrypoint is not importable by its fixed identity")
        if inspect.iscoroutinefunction(entrypoint) or inspect.isgeneratorfunction(entrypoint):
            raise ValueError("Modal worker entrypoint must be a synchronous function")
        self._binding = binding
        self._image = image
        self._entrypoint = entrypoint

    @property
    def binding(self) -> ModalBinding:
        return self._binding

    def compose(self) -> _Composition:
        _SdkBoundary.require_sdk()
        return _SdkBoundary.compose(self.binding, self._image, self._entrypoint)

    def submit(
        self,
        envelope_json: str,
        *,
        app_started: Callable[[AppIdentity], None],
        call_submitted: Callable[[str], None],
    ) -> None:
        _require_live_execution()
        composition = self.compose()
        _SdkBoundary.run(
            lambda: _SdkBoundary.submit(
                composition,
                self.binding,
                envelope_json,
                app_started=app_started,
                call_submitted=call_submitted,
            )
        )

    def observe_app(self, app_id: str) -> AppEvidence:
        _require_live_execution()
        return _SdkBoundary.run(
            lambda: _with_client(
                lambda client: _observe_app(
                    client,
                    app_id,
                    self.binding.workspace.environment_name,
                    timeout=self.binding.limits.rpc_timeout_seconds,
                ),
                timeout=self.binding.limits.rpc_timeout_seconds,
            )
        )

    def cancel_call(self, call_id: str) -> None:
        _require_live_execution()
        _SdkBoundary.run(
            lambda: _with_client(
                lambda client: _cancel_call(
                    client,
                    call_id,
                    timeout=self.binding.limits.rpc_timeout_seconds,
                ),
                timeout=self.binding.limits.rpc_timeout_seconds,
            )
        )

    def stop_app(self, app_id: str) -> None:
        _require_live_execution()
        _SdkBoundary.run(
            lambda: _with_client(
                lambda client: _stop_app(
                    client, app_id, timeout=self.binding.limits.rpc_timeout_seconds
                ),
                timeout=self.binding.limits.rpc_timeout_seconds,
            )
        )

    def read_control(self, volume_id: str, path: str, *, max_bytes: int) -> bytes | None:
        _require_live_execution()
        return _SdkBoundary.run(
            lambda: _with_client(
                lambda client: _read_control(
                    client,
                    volume_id,
                    path,
                    max_bytes=max_bytes,
                    timeout=self.binding.limits.rpc_timeout_seconds,
                ),
                timeout=self.binding.limits.rpc_timeout_seconds,
            )
        )
