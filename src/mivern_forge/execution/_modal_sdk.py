"""Optional Modal SDK boundary; network operations require application admission.

The private RPC routines accept injected clients for offline contract checks.
Their deadlines are cooperative and do not establish a hard wall-clock bound.
Admission gates Forge's explicit calls. SDK 1.5.5 can independently commit mounted
writes during container teardown, including after an explicit commit failed.
"""

from __future__ import annotations

import asyncio
import importlib
import inspect
import json
import math
import re
import sys
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from threading import Lock
from typing import Any, Literal, Never, TypeVar, cast
from uuid import uuid4

from mivern_forge.execution._modal_contracts import (
    MAX_CONTROL_BYTES,
    AppAccess,
    AppEvidence,
    AppIdentity,
    CancelAccess,
    ControlReadAccess,
    ModalBinding,
    ModalMountedVolumeAdmission,
    ModalNetworkAction,
    ModalNetworkAdmission,
    MountedVolumeAccess,
    SubmitAccess,
)

_ResultT = TypeVar("_ResultT")
_AccessT = TypeVar("_AccessT")
_MAX_FUNCTION_ENVIRONMENT_BYTES = 128 * 1024


def _function_environment(values: Mapping[str, str] | None) -> dict[str, str] | None:
    """Copy bounded nonsecret function metadata without importing the SDK."""
    if values is None:
        return None
    if not isinstance(values, Mapping):
        raise TypeError("Function environment must be a string mapping")
    copied: dict[str, str] = {}
    encoded_bytes = 2
    for key, value in values.items():
        if not isinstance(key, str) or not isinstance(value, str):
            raise ValueError("Function environment requires string keys and values")
        if len(key) + len(value) > _MAX_FUNCTION_ENVIRONMENT_BYTES:
            raise ValueError("Function environment exceeds its 128 KiB metadata bound")
        if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", key) is None:
            raise ValueError("Function environment requires valid environment variable names")
        if "\x00" in value:
            raise ValueError("Function environment requires NUL-free string values")
        encoded_bytes += len(json.dumps(key, ensure_ascii=False).encode("utf-8"))
        encoded_bytes += len(json.dumps(value, ensure_ascii=False).encode("utf-8"))
        encoded_bytes += 2 if copied else 1
        if encoded_bytes > _MAX_FUNCTION_ENVIRONMENT_BYTES:
            raise ValueError("Function environment exceeds its 128 KiB metadata bound")
        copied[key] = value
    return copied


class ModalLiveExecutionDisabled(RuntimeError):
    """This provider has no authorized live execution path."""


def _require_live_execution() -> Never:
    raise ModalLiveExecutionDisabled("Forge Modal live execution is disabled")


def _aware_datetime(value: object) -> datetime:
    if inspect.isawaitable(value):
        if inspect.iscoroutine(value):
            value.close()
        raise TypeError("Modal admission callbacks must be synchronous")
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise ValueError("Modal admission deadlines and clocks require aware datetimes")
    return value


def _remaining(deadline: datetime, clock: Callable[[], datetime]) -> float:
    remaining = (deadline - _aware_datetime(clock())).total_seconds()
    if remaining <= 0:
        raise TimeoutError("Modal network admission deadline expired")
    return remaining


def _admitted_deadline(
    admission: Callable[[_AccessT], datetime] | None,
    action: _AccessT,
    *,
    clock: Callable[[], datetime],
    timeout: float,
) -> datetime:
    if admission is None:
        _require_live_execution()
    started = _aware_datetime(clock())
    deadline = min(_aware_datetime(admission(action)), started + timedelta(seconds=timeout))
    _remaining(deadline, clock)
    return deadline


def _invocation_deadline(envelope_json: str, *, max_bytes: int) -> datetime:
    if len(envelope_json.encode("utf-8")) > max_bytes:
        raise ValueError("Worker envelope exceeds its byte bound")
    # Concrete request and ownership validation belong to application admission.
    # This boundary independently enforces the invocation's absolute time bound.
    envelope: object = json.loads(envelope_json)
    if not isinstance(envelope, dict):
        raise ValueError("Worker envelope must be an object")
    intent = envelope.get("intent")
    if not isinstance(intent, dict) or not isinstance(intent.get("deadline"), str):
        raise ValueError("Worker envelope requires an absolute invocation deadline")
    return _aware_datetime(datetime.fromisoformat(intent["deadline"]))


def _execution_window(
    binding: ModalBinding, deadline: datetime, clock: Callable[[], datetime]
) -> None:
    remaining = _remaining(deadline, clock)
    required = binding.limits.startup_timeout_seconds + binding.limits.timeout_seconds
    if remaining < required:
        raise TimeoutError("Invocation has insufficient remaining startup and execution time")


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
        binding: ModalBinding,
        image: object,
        entrypoint: Callable[[str], str],
        *,
        function_environment: Mapping[str, str] | None = None,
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
        environment_options = (
            {"env": dict(function_environment)} if function_environment is not None else {}
        )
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
            **environment_options,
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
        admission: Callable[[], float] | None = None,
        expected_volume_id: str | None = None,
    ) -> None:
        synchronizer = _SdkBoundary.synchronizer()
        volume = synchronizer._translate_in(composition.volume)
        app = synchronizer._translate_in(composition.app)
        worker = synchronizer._translate_in(composition.worker)
        volume_id: str | None = None
        startup_entered = False
        app_callback_attempted = False
        try:
            async with asyncio.timeout(binding.limits.rpc_timeout_seconds) as deadline:

                def admit_stage() -> None:
                    if admission is not None:
                        timeout = admission()
                        _positive_timeout(timeout)
                        deadline.reschedule(asyncio.get_running_loop().time() + timeout)

                admit_stage()
                await volume.hydrate()
                volume_id = _object_id(volume.object_id, "vo")
                if expected_volume_id is not None and volume_id != expected_volume_id:
                    raise ValueError(
                        "Named Volume identity differs from the admitted existing Volume"
                    )
                admit_stage()
                startup_entered = True
                async with app.run(
                    detach=True, environment_name=binding.workspace.environment_name
                ):
                    app_callback_attempted = True
                    identity = AppIdentity(app_id=_object_id(app.app_id, "ap"), volume_id=volume_id)
                    _synchronous_callback(app_started, identity)
                    admit_stage()
                    call = await worker.spawn(envelope_json)
                    _synchronous_callback(call_submitted, _object_id(call.object_id, "fc"))
        except BaseException as primary:
            if startup_entered and not app_callback_attempted and volume_id is not None:
                try:
                    # SDK 1.5.5 retains its public app_id after failed setup.
                    # Record this exact ownership evidence, without retrying setup.
                    app_id = app.app_id
                    if app_id is not None:
                        identity = AppIdentity(app_id=_object_id(app_id, "ap"), volume_id=volume_id)
                        _synchronous_callback(app_started, identity)
                except BaseException as reporting_error:
                    primary.add_note(f"App ownership reporting also failed: {reporting_error}")
                    raise primary from reporting_error
            raise

    @staticmethod
    async def mounted_volume(
        volume: object, *, expected_volume_id: str | None = None
    ) -> _MountedVolume:
        synchronizer = _SdkBoundary.synchronizer()
        mounted = synchronizer._translate_in(volume)
        try:
            object_id = mounted.object_id
        except AttributeError:
            if expected_volume_id is None:
                raise ValueError("Lazy mounted Volume requires an admitted expected ID") from None
            # The caller's admitted timeout already covers SDK hydration and locking.
            await mounted.hydrate()
            object_id = mounted.object_id
        volume_id = _object_id(object_id, "vo")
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
        # Disabling the SDK retry wrapper also removes its first-attempt headers.
        # Mutating Volume RPCs still require them; this remains one bounded call.
        metadata = [
            ("x-idempotency-key", str(uuid4())),
            ("x-retry-attempt", "0"),
            ("x-throttle-retry-attempt", "0"),
            ("x-modal-timestamp", str(datetime.now(UTC).timestamp())),
        ]
        response: object = await call(request, retry=None, timeout=timeout, metadata=metadata)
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
    client: object,
    app_id: str,
    environment_name: str,
    *,
    timeout: float,
    remaining: Callable[[], float] | None = None,
) -> AppEvidence:
    from modal.exception import NotFoundError
    from modal_proto import api_pb2

    _object_id(app_id, "ap")
    try:
        lifecycle = await _SdkBoundary.rpc(
            client,
            "AppGetLifecycle",
            api_pb2.AppGetLifecycleRequest(app_id=app_id),
            timeout=remaining() if remaining is not None else timeout,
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
        timeout=remaining() if remaining is not None else timeout,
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


async def _commit_mounted(
    volume: object,
    *,
    timeout: float,
    expected_volume_id: str | None = None,
    remaining: Callable[[], float] | None = None,
) -> None:
    _positive_timeout(timeout)
    async with asyncio.timeout(timeout):
        mounted = await _SdkBoundary.mounted_volume(volume, expected_volume_id=expected_volume_id)
        if expected_volume_id is not None and mounted.volume_id != expected_volume_id:
            raise ValueError("Mounted Volume identity changed after admission")
        async with mounted.lock:
            from modal_proto import api_pb2

            response = await _SdkBoundary.rpc(
                mounted.client,
                "VolumeCommit",
                api_pb2.VolumeCommitRequest(volume_id=mounted.volume_id),
                timeout=remaining() if remaining is not None else timeout,
            )
            if not isinstance(response, api_pb2.VolumeCommitResponse):
                raise TypeError("Modal returned an invalid volume commit response")
            if not response.skip_reload:
                await _reload_volume(
                    mounted.client,
                    mounted.volume_id,
                    timeout=remaining() if remaining is not None else timeout,
                )


async def _reload_mounted(
    volume: object,
    *,
    timeout: float,
    expected_volume_id: str | None = None,
    remaining: Callable[[], float] | None = None,
) -> None:
    _positive_timeout(timeout)
    async with asyncio.timeout(timeout):
        mounted = await _SdkBoundary.mounted_volume(volume, expected_volume_id=expected_volume_id)
        if expected_volume_id is not None and mounted.volume_id != expected_volume_id:
            raise ValueError("Mounted Volume identity changed after admission")
        async with mounted.lock:
            await _reload_volume(
                mounted.client,
                mounted.volume_id,
                timeout=remaining() if remaining is not None else timeout,
            )


class ModalMountedVolumeIO:
    """Admit bounded explicit I/O on one fixed existing mounted Volume.

    A lazy ``Volume.from_id`` requires ``expected_volume_id``. Admission checks
    that declared ID before SDK access; hydration shares the operation deadline,
    and the resolved ID must match before any commit/reload request. Without an
    expected ID, the supplied handle must already expose its hydrated identity.
    SDK 1.5.5's normal mounts enable teardown commits with no public opt-out. An
    application uncertainty latch cannot stop those implicit commits; unpublished
    bytes must never become completion evidence solely because they are visible.
    """

    def __init__(
        self,
        volume: object,
        *,
        timeout: float,
        expected_volume_id: str | None = None,
        admit_network: ModalMountedVolumeAdmission | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        _positive_timeout(timeout)
        self._volume = volume
        self._timeout = timeout
        self._expected_volume_id = (
            _object_id(expected_volume_id, "vo") if expected_volume_id is not None else None
        )
        self._admit_network = admit_network
        self._clock = clock or (lambda: datetime.now(UTC))

    def commit(self) -> None:
        self._operate("commit")

    def reload(self) -> None:
        self._operate("reload")

    def _operate(self, action: Literal["commit", "reload"]) -> None:
        if self._admit_network is None:
            _require_live_execution()
        volume_id = self._expected_volume_id
        if volume_id is None:
            volume_id = _object_id(getattr(self._volume, "object_id", None), "vo")
        access = MountedVolumeAccess(action=action, volume_id=volume_id)
        deadline = _admitted_deadline(
            self._admit_network, access, clock=self._clock, timeout=self._timeout
        )
        operation = _commit_mounted if action == "commit" else _reload_mounted
        _SdkBoundary.run(
            lambda: operation(
                self._volume,
                timeout=_remaining(deadline, self._clock),
                expected_volume_id=volume_id,
                remaining=lambda: _remaining(deadline, self._clock),
            )
        )

    def _commit(self) -> None:
        _SdkBoundary.run(lambda: _commit_mounted(self._volume, timeout=self._timeout))

    def _reload(self) -> None:
        _SdkBoundary.run(lambda: _reload_mounted(self._volume, timeout=self._timeout))


class ModalSdkTransport:
    """Compose locally; require trusted admission for each network operation.

    Admission owns exact request, handle, binding and journal checks. Its absolute
    deadline grants one bounded operation, not permission to retry a submission.
    Owned cleanup can be admitted independently of expired spending authority.
    An image factory defers optional SDK composition until ``compose()``; owned
    cleanup never invokes it. Function environment values are copied nonsecret
    metadata with an aggregate 128 KiB canonical JSON limit.
    """

    def __init__(
        self,
        binding: ModalBinding,
        *,
        image: object | None = None,
        image_factory: Callable[[], object] | None = None,
        entrypoint: Callable[[str], str],
        function_environment: Mapping[str, str] | None = None,
        expected_volume_id: str | None = None,
        admit_network: ModalNetworkAdmission | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        if (image is None) == (image_factory is None):
            raise ValueError("Modal transport requires exactly one image or image factory")
        if image_factory is not None and not callable(image_factory):
            raise TypeError("Modal image factory must be callable")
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
        self._image_factory = image_factory
        self._function_environment = _function_environment(function_environment)
        self._expected_volume_id = (
            _object_id(expected_volume_id, "vo") if expected_volume_id is not None else None
        )
        self._entrypoint = entrypoint
        self._admit_network = admit_network
        self._clock = clock or (lambda: datetime.now(UTC))
        self._submission_claim = Lock()

    @property
    def binding(self) -> ModalBinding:
        return self._binding

    def compose(self) -> _Composition:
        _SdkBoundary.require_sdk()
        image = self._image_factory() if self._image_factory is not None else self._image
        if self._function_environment is None:
            return _SdkBoundary.compose(self.binding, image, self._entrypoint)
        return _SdkBoundary.compose(
            self.binding,
            image,
            self._entrypoint,
            function_environment=self._function_environment.copy(),
        )

    def submit(
        self,
        envelope_json: str,
        *,
        app_started: Callable[[AppIdentity], None],
        call_submitted: Callable[[str], None],
    ) -> None:
        if self._admit_network is None:
            _require_live_execution()
        # Never release: an exception cannot establish that provider acceptance failed.
        if not self._submission_claim.acquire(blocking=False):
            raise ValueError("Modal transport submission was already claimed; reconcile ownership")
        invocation_deadline = _invocation_deadline(
            envelope_json, max_bytes=self.binding.limits.max_control_bytes
        )
        access = SubmitAccess(envelope_json=envelope_json)
        deadline = min(
            invocation_deadline,
            _admitted_deadline(
                self._admit_network,
                access,
                clock=self._clock,
                timeout=self.binding.limits.rpc_timeout_seconds,
            ),
        )

        def admission() -> float:
            nonlocal deadline
            deadline = min(
                deadline,
                _admitted_deadline(
                    self._admit_network,
                    access,
                    clock=self._clock,
                    timeout=self.binding.limits.rpc_timeout_seconds,
                ),
            )
            _execution_window(self.binding, invocation_deadline, self._clock)
            return _remaining(deadline, self._clock)

        _execution_window(self.binding, invocation_deadline, self._clock)
        composition = self.compose()
        admission()
        if self._expected_volume_id is None:
            _SdkBoundary.run(
                lambda: _SdkBoundary.submit(
                    composition,
                    self.binding,
                    envelope_json,
                    app_started=app_started,
                    call_submitted=call_submitted,
                    admission=admission,
                )
            )
            return
        _SdkBoundary.run(
            lambda: _SdkBoundary.submit(
                composition,
                self.binding,
                envelope_json,
                app_started=app_started,
                call_submitted=call_submitted,
                admission=admission,
                expected_volume_id=self._expected_volume_id,
            )
        )

    def observe_app(self, app_id: str) -> AppEvidence:
        if self._admit_network is None:
            _require_live_execution()
        return self._owned_operation(
            AppAccess(action="observe", app_id=app_id),
            lambda client, remaining: _observe_app(
                client,
                app_id,
                self.binding.workspace.environment_name,
                timeout=remaining(),
                remaining=remaining,
            ),
        )

    def cancel_call(self, call_id: str) -> None:
        if self._admit_network is None:
            _require_live_execution()
        self._owned_operation(
            CancelAccess(call_id=call_id),
            lambda client, remaining: _cancel_call(client, call_id, timeout=remaining()),
        )

    def stop_app(self, app_id: str) -> None:
        if self._admit_network is None:
            _require_live_execution()
        self._owned_operation(
            AppAccess(action="stop", app_id=app_id),
            lambda client, remaining: _stop_app(client, app_id, timeout=remaining()),
        )

    def read_control(self, volume_id: str, path: str, *, max_bytes: int) -> bytes | None:
        if self._admit_network is None:
            _require_live_execution()
        if max_bytes > self.binding.limits.max_control_bytes:
            raise ValueError("Control read exceeds the binding byte limit")
        return self._owned_operation(
            ControlReadAccess(volume_id=volume_id, path=path, max_bytes=max_bytes),
            lambda client, remaining: _read_control(
                client, volume_id, path, max_bytes=max_bytes, timeout=remaining()
            ),
        )

    def _owned_operation(
        self,
        access: ModalNetworkAction,
        operation: Callable[[object, Callable[[], float]], Awaitable[_ResultT]],
    ) -> _ResultT:
        deadline = _admitted_deadline(
            self._admit_network,
            access,
            clock=self._clock,
            timeout=self.binding.limits.rpc_timeout_seconds,
        )
        return _SdkBoundary.run(
            lambda: _with_client(
                lambda client: operation(client, lambda: _remaining(deadline, self._clock)),
                timeout=_remaining(deadline, self._clock),
            )
        )
