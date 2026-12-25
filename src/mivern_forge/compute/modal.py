"""Run one Forge attempt in a detached Modal app."""

from __future__ import annotations

import asyncio
import inspect
import json
import subprocess
import sys
from collections import Counter
from collections.abc import AsyncGenerator, Callable, Iterator, Mapping
from contextlib import aclosing, contextmanager, suppress
from datetime import UTC, datetime, timedelta
from importlib.util import module_from_spec, spec_from_file_location
from io import BytesIO
from math import floor
from pathlib import Path
from socket import gaierror
from ssl import SSLError
from tempfile import TemporaryDirectory
from threading import Lock
from typing import TYPE_CHECKING

from pydantic import JsonValue

from mivern_forge.compute.modal_limits import (
    FINISH_MARGIN_SECONDS,
    check_modal_request,
    modal_gpu,
)
from mivern_forge.compute.modal_upload import upload_in_process
from mivern_forge.compute.profile import ModalProfile
from mivern_forge.compute.records import StartMarker
from mivern_forge.compute.remote import (
    FORGE_FOLDER,
    Content,
    JobStatus,
    ProviderRefused,
    ProviderUnavailable,
    RemoteJob,
    SaveId,
)
from mivern_forge.pipeline.artifacts import relative_path

if TYPE_CHECKING:
    import modal

APP_KIND = "modal-app"
CALL_KIND = "modal-call"
_APP_PREFIX = "forge-"
_MARKER_DICT = "forge-start-markers"
_JOB_FOLDER = "/forge-job"
_VOLUME_MOUNT = "/forge-volume"
_CONTAINER_LIST_TIMEOUT = 10
_BOOTSTRAP_LOCK = Lock()


def _lost_connection() -> tuple[type[Exception], ...]:
    from aiohttp import ClientError
    from grpclib.exceptions import StreamTerminatedError
    from h2.exceptions import ProtocolError
    from modal import exception as sdk

    # Python's own ConnectionError and TimeoutError are not parents of the SDK's. The SDK does not
    # translate the network errors of a stream.
    python_errors = (ConnectionError, TimeoutError, gaierror, SSLError)
    library_errors = (ClientError, StreamTerminatedError, ProtocolError)
    sdk_errors = (sdk.ConnectionError, sdk.TimeoutError, sdk.InternalError, sdk.ServiceError)
    return (*python_errors, *library_errors, *sdk_errors)


def _connection_closed(error: AttributeError) -> bool:
    """Recognize how grpclib fails on a closed connection. The SDK raises it after its retries."""
    return error.name in ("_transport", "_write_appdata")


@contextmanager
def _provider_call(*also: type[Exception]) -> Iterator[None]:
    """Report a lost connection as ``ProviderUnavailable``, and the errors in ``also`` too.

    A refusal, such as one of an expired login, leaves as ``ProviderRefused``. The caller handles
    InvalidError and NotFoundError.
    """
    from modal.exception import Error, InvalidError, NotFoundError

    try:
        yield
    except (*_lost_connection(), *also) as error:
        raise ProviderUnavailable("Modal did not confirm the operation") from error
    except (InvalidError, NotFoundError):
        raise
    except Error as error:
        raise ProviderRefused(
            f"Modal refused the operation. {error or type(error).__name__}"
        ) from error
    except AttributeError as error:
        if not _connection_closed(error):
            raise
        raise ProviderUnavailable("The connection to Modal closed") from error


def read_call_log(
    call_id: str, write: Callable[[bytes], None], *, watching: Callable[[], bool] | None
) -> None:
    """Read one call's log. Following uses the controller's state as its stop signal."""
    from modal.exception import InvalidError, NotFoundError

    try:
        asyncio.run(_read_call_log(call_id, write, watching=watching))
    except (InvalidError, NotFoundError) as error:
        raise ValueError(f"Cannot read the log of Modal call {call_id}. {error}") from error


async def _read_call_log(
    call_id: str, write: Callable[[bytes], None], *, watching: Callable[[], bool] | None
) -> None:
    import modal

    logs = modal.FunctionCall.from_id(call_id).logs

    async def fetch(since: datetime | None = None) -> AsyncGenerator[modal.types.LogEntry, None]:
        with _provider_call():
            async with aclosing(logs.fetch.aio(since=since)) as records:
                async for entry in records:
                    yield entry

    if watching is None:
        async with aclosing(fetch()) as records:
            async for entry in records:
                write(entry.message.encode("utf-8"))
        return

    # SDK 1.7.0 can leave an in-flight iterator behind when cancelling logs.stream().
    # Poll this same call with the public fetch cursor so an idle RPC can be cancelled.
    closing = asyncio.Event()

    async def snapshots() -> None:
        cursor: datetime | None = None
        seen: Counter[tuple[str, str, tuple[str, ...]]] = Counter()
        while True:
            final = closing.is_set()
            remaining = seen.copy()
            # Ask for a small overlap so the rounded timestamp of the last entry is included.
            since = cursor - timedelta(microseconds=1) if cursor is not None else None
            async with aclosing(fetch(since)) as records:
                async for entry in records:
                    if cursor is not None and entry.timestamp < cursor:
                        continue
                    if cursor != entry.timestamp:
                        cursor = entry.timestamp
                        seen.clear()
                        remaining.clear()
                    key = (entry.message, entry.source, tuple(entry.context_ids))
                    if remaining[key]:
                        remaining[key] -= 1
                    else:
                        seen[key] += 1
                        write(entry.message.encode("utf-8"))
            if final:
                return
            with suppress(TimeoutError):
                await asyncio.wait_for(closing.wait(), timeout=1)

    reader = asyncio.create_task(snapshots())
    try:
        while True:
            done, _ = await asyncio.wait({reader}, timeout=1)
            if done:
                await reader
                return
            if not watching():
                closing.set()
                # Allow the in-flight fetch and a final read to deliver the remaining entries.
                done, _ = await asyncio.wait({reader}, timeout=1.5)
                if done:
                    await reader
                return
    finally:
        reader.cancel()
        await asyncio.gather(reader, return_exceptions=True)


class ModalVolume:
    """A version 2 Volume, resolved by name in the profile's environment."""

    kind = "modal-volume"
    settle_seconds = 30.0

    def __init__(self, profile: ModalProfile) -> None:
        self._profile = profile
        self._volume: modal.Volume | None = None

    def _open(self) -> modal.Volume:
        import modal
        from modal.exception import InvalidError, NotFoundError

        if self._volume is None:
            try:
                with _provider_call():
                    volume = modal.Volume.from_name(
                        self._profile.volume, environment_name=self._profile.environment, version=2
                    ).hydrate()
            except NotFoundError as error:
                raise ValueError(
                    f"Modal Volume {self._profile.volume!r} does not exist in the selected environment"
                ) from error
            except InvalidError as error:
                raise ValueError(str(error)) from error
            self._volume = volume
        return self._volume

    @property
    def identity(self) -> Mapping[str, JsonValue]:
        return {
            "environment": self._profile.environment,
            "volume": self._profile.volume,
            "id": self._open().object_id,
            "root": "/",
        }

    def list(self, path: str) -> dict[str, int]:
        return _list(self._open(), path)

    def read(self, path: str) -> bytes | None:
        return _read(self._open(), path)

    def upload(self, files: Mapping[str, Content], *, overwrite: bool = False) -> None:
        upload_files(self._open(), files, overwrite=overwrite)

    def download(self, path: str, target: Path) -> None:
        from modal.exception import ExecutionError

        path = relative_path(path)
        volume = self._open()
        root = target.resolve()
        for name in self.list(path):
            destination = root / name.removeprefix(f"{path}/")
            if not destination.resolve().is_relative_to(root) or destination.is_symlink():
                raise ValueError(f"The download path leaves {root}")
            destination.parent.mkdir(parents=True, exist_ok=True)
            with TemporaryDirectory(dir=destination.parent) as scratch:
                temporary = Path(scratch) / "download"
                with _provider_call(ExecutionError), temporary.open("wb") as output:
                    for chunk in volume.read_file(name):
                        output.write(chunk)
                temporary.replace(destination)

    def remove(self, path: str, *, recursive: bool = False) -> None:
        from modal.exception import ConflictError, InvalidError, NotFoundError

        path = relative_path(path)
        volume = self._open()
        try:
            with _provider_call(ConflictError), suppress(FileNotFoundError, NotFoundError):
                volume.remove_file(path, recursive=recursive)
        except InvalidError as error:
            raise ValueError(str(error)) from error


def _list(volume: modal.Volume, path: str) -> dict[str, int]:
    from modal.exception import NotFoundError
    from modal.types import FileEntryType

    path = relative_path(path)
    with _provider_call(OSError):
        try:
            entries = volume.listdir(path, recursive=True)
        except (FileNotFoundError, NotFoundError):
            return {}
    return {
        name: entry.size
        for entry in entries
        if entry.type == FileEntryType.FILE
        and (name := relative_path(entry.path.removeprefix("/"))).startswith(f"{path}/")
    }


def _read(volume: modal.Volume, path: str) -> bytes | None:
    from modal.exception import ExecutionError

    path = relative_path(path)
    try:
        # The SDK raises ExecutionError when the storage of the blocks answers with an error.
        with _provider_call(ExecutionError):
            return b"".join(volume.read_file(path))
    except FileNotFoundError:
        return None


def upload_files(
    volume: modal.Volume, files: Mapping[str, Content], *, overwrite: bool = False
) -> None:
    from modal.exception import ConflictError, ExecutionError, InvalidError

    if not files:
        return
    for path in files:
        relative_path(path)
    try:
        # RuntimeError says that blocks are still missing after the SDK sent them.
        unsaved = _provider_call(ExecutionError, RuntimeError, ConflictError)
        with unsaved, volume.batch_upload(force=overwrite) as batch:
            for path, source in files.items():
                if isinstance(source, bytes):
                    batch.put_file(BytesIO(source), path)
                else:
                    batch.put_file(source, path)
    except InvalidError as error:
        if not overwrite and "already exists" in str(error).lower():
            raise FileExistsError(str(error)) from error
        raise ValueError(str(error)) from error


class _ModalWorkerFiles:
    mount = Path(_VOLUME_MOUNT)

    def __init__(self, volume_id: str) -> None:
        import modal

        self._volume_id = volume_id
        self._volume = modal.Volume.from_id(volume_id)

    def reload(self) -> None:
        with _provider_call():
            self._volume.reload()

    def upload(self, files: Mapping[str, Content], check: Callable[[], None] | None = None) -> None:
        if check is None:
            upload_files(self._volume, files)
        else:
            upload_in_process(self._volume_id, files, check)

    def read(self, path: str) -> bytes | None:
        return _read(self._volume, path)

    def list(self, path: str) -> dict[str, int]:
        return _list(self._volume, path)


class _ModalStartMarkers:
    def __init__(self, environment: str | None, *, create: bool = False) -> None:
        import modal

        self._dict = modal.Dict.from_name(
            _MARKER_DICT, environment_name=environment, create_if_missing=create
        )

    def read(self, execution_key: str) -> StartMarker | None:
        from modal.exception import NotFoundError

        try:
            with _provider_call():
                value: object = self._dict.get(execution_key)
        except NotFoundError:
            return None
        if value is None:
            return None
        if not isinstance(value, str):
            raise ValueError("The Modal start marker is not a JSON string")
        return StartMarker.model_validate_json(value)

    def claim(self, execution_key: str, marker: StartMarker) -> StartMarker | None:
        with _provider_call():
            inserted = self._dict.put(execution_key, marker.model_dump_json(), skip_if_exists=True)
        return marker if inserted else self.read(execution_key)


def _run_in_container(
    task: str, volume_id: str, environment_name: str | None, forge_path: str
) -> None:
    import os
    import sys
    from datetime import UTC, datetime

    sys.path.insert(0, forge_path)
    # The function takes no pickled arguments, which also stops its container from reading a Dict.
    os.environ["MODAL_ALLOW_PICKLE"] = "1"

    import modal

    from mivern_forge.compute.modal import _ModalStartMarkers, _ModalWorkerFiles
    from mivern_forge.compute.remote_worker import run_attempt

    call_id = modal.current_function_call_id()
    if call_id is None:
        raise RuntimeError("The Forge worker needs a Modal function call ID")
    environment = {key: value for key, value in os.environ.items() if not key.startswith("MODAL_")}
    run_attempt(
        task,
        _ModalWorkerFiles(volume_id),
        _ModalStartMarkers(environment_name, create=True),
        call_id,
        clock=lambda: datetime.now(UTC),
        environment=environment,
    )


def _stage_job(job: RemoteJob, folder: Path) -> Path:
    for name, content in job.files.items():
        path = folder / "job" / relative_path(name)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)

    # Modal imports the bootstrap as a standalone module, before the job imports Forge.
    entrypoint = folder / "forge_modal_entrypoint.py"
    entrypoint.write_text(inspect.getsource(_run_in_container), encoding="utf-8")
    return entrypoint


class ModalProvider:
    """Submit and recover a single Modal app and function call per attempt."""

    name = "modal"
    job_kind = CALL_KIND

    def __init__(self, profile: ModalProfile) -> None:
        self._profile = profile
        self.files = ModalVolume(profile)

    def submit(self, job: RemoteJob, save_id: SaveId) -> None:
        import modal
        from modal.exception import ExecutionError, InvalidError, NotFoundError

        checked = check_modal_request(job.request, self._profile)
        request = checked.request
        if request is None:
            problems = ", ".join(f"{field}: {reason}" for field, reason in checked.reasons)
            raise ValueError(problems)
        assert request.image is not None
        seconds = min(
            job.limits.max_duration + FINISH_MARGIN_SECONDS,
            (job.limits.deadline - datetime.now(UTC)).total_seconds(),
        )
        if seconds < 1:
            raise ValueError("The Modal attempt has less than one second left before its deadline")

        environment = self._profile.environment
        volume = self.files._open()
        secret_name = self._profile.registry_secret
        secret = (
            None
            if secret_name is None
            else modal.Secret.from_name(secret_name, environment_name=environment)
        )
        app = modal.App(f"{_APP_PREFIX}{job.execution_key}", include_source=False)
        with TemporaryDirectory(prefix="forge-modal-") as scratch:
            folder = Path(scratch)
            entrypoint = _stage_job(job, folder)
            image = (
                modal.Image.from_registry(request.image, secret=secret)
                .add_local_dir(folder / "job", _JOB_FOLDER, ignore=[])
                .add_local_file(entrypoint, f"/root/{entrypoint.name}")
            )
            spec = spec_from_file_location(entrypoint.stem, entrypoint)
            assert spec is not None and spec.loader is not None
            module = module_from_spec(spec)
            spec.loader.exec_module(module)
            with _BOOTSTRAP_LOCK:
                # Modal inspects the defining module when it registers the function.
                previous = sys.modules.get(entrypoint.stem)
                sys.modules[entrypoint.stem] = module
                try:
                    function = app.function(
                        image=image,
                        gpu=modal_gpu(request),
                        cpu=request.cpu,
                        memory=request.memory,
                        ephemeral_disk=None
                        if request.local_disk is None
                        else request.local_disk * 1024,
                        region=None if request.placement is None else request.placement.region,
                        nonpreemptible=not request.preemptible,
                        timeout=floor(seconds),
                        retries=0,
                        single_use_containers=True,
                        max_containers=1,
                        volumes={_VOLUME_MOUNT: volume.with_mount_options(read_only=True)},
                        allow_pickle=False,
                    )(module._run_in_container)
                finally:
                    if previous is None:
                        del sys.modules[entrypoint.stem]
                    else:
                        sys.modules[entrypoint.stem] = previous
            app_ready, interrupted, call = False, False, None
            running = app.run(detach=True, environment_name=environment)
            try:
                with _provider_call(ExecutionError), running:
                    app_ready = True
                    try:
                        assert app.app_id is not None
                        save_id(APP_KIND, app.app_id)
                        call = function.spawn(
                            job.task, volume.object_id, environment, f"{_JOB_FOLDER}/{FORGE_FOLDER}"
                        )
                        save_id(CALL_KIND, call.object_id)
                    except KeyboardInterrupt:
                        # App.run disconnects the client and can consume an interrupt.
                        interrupted = True
                        raise
            except ProviderUnavailable as error:
                if app_ready:
                    raise
                raise ConnectionError(
                    "Modal did not answer while it prepared the app, so no job started"
                ) from error
            except (InvalidError, NotFoundError) as error:
                raise ProviderRefused(f"Modal refused the job. {error}") from error
            if interrupted:
                raise KeyboardInterrupt
            if call is None:  # App.run can also consume a lost connection.
                raise ProviderUnavailable("Modal did not confirm the function call")

    def lookup(self, execution_key: str) -> tuple[str, ...]:
        marker = _ModalStartMarkers(self._profile.environment).read(execution_key)
        return () if marker is None else (marker.provider_job_id,)

    def status(self, ids: Mapping[str, str], cancel_requested: bool) -> JobStatus:
        import modal
        from modal.exception import (
            Error,
            ExecutionError,
            FunctionTimeoutError,
            InternalFailure,
            NotFoundError,
            OutputExpiredError,
            RemoteError,
        )
        from modal.types import AppState

        app_id, call_id = ids.get(APP_KIND), ids.get(CALL_KIND)
        if app_id is None or (call_id is None and not cancel_requested):
            return JobStatus("unknown", "Modal attempt IDs are incomplete")
        with _provider_call():
            try:
                app = modal.App.lookup(app_id)
            except NotFoundError:
                return JobStatus("unknown", "Modal did not find the attempt app")
            if cancel_requested:
                return (
                    JobStatus("cancelled", "stopped")
                    if self._ended(app, app_id)
                    else JobStatus("cancelling", "The Modal app is still active")
                )

            assert call_id is not None
            call = modal.FunctionCall.from_id(call_id)
            try:
                call.get(timeout=0)
            except FunctionTimeoutError:
                result = JobStatus("timed_out", "FunctionTimeoutError")
            except OutputExpiredError:
                result = JobStatus("exited", "OutputExpiredError", result_lost=True)
            except TimeoutError:
                info = app.info(refresh=True)
                if info.lifecycle.state != AppState.STOPPED:
                    name = info.description
                    if not name.startswith(_APP_PREFIX):
                        return JobStatus("unknown", "The Modal app has no Forge execution key")
                    started = call_id in self.lookup(name.removeprefix(_APP_PREFIX))
                    return JobStatus(
                        "running" if started else "queued", "The Modal call has no output"
                    )
                result = JobStatus("exited", "The Modal app stopped before the call had an output")
            except NotFoundError:
                return JobStatus("unknown", "Modal did not find the function call")
            except (InternalFailure, RemoteError, ExecutionError) as error:
                result = JobStatus("exited", type(error).__name__)
            except _lost_connection():
                raise
            except Error:
                raise
            except Exception as error:  # Modal raises what a container start raised.
                if isinstance(error, AttributeError) and _connection_closed(error):
                    raise
                result = JobStatus("exited", type(error).__name__)
            else:
                result = JobStatus("exited", "success", succeeded=True)

            if self._ended(app, app_id):
                return result
            # An older container can still upload its receipt after another one settled the call.
            if _container_count(app_id, self._profile.environment) == 0:
                app.stop()
                if self._ended(app, app_id):
                    return result
            return JobStatus("running", "The Modal app is still active")

    def _ended(self, app: modal.App, app_id: str) -> bool:
        from modal.types import AppState

        return (
            app.info(refresh=True).lifecycle.state == AppState.STOPPED
            and _container_count(app_id, self._profile.environment) == 0
        )

    def cancel(self, ids: Mapping[str, str]) -> None:
        import modal
        from modal.exception import NotFoundError

        app_id, call_id = ids.get(APP_KIND), ids.get(CALL_KIND)
        with _provider_call():
            if app_id is None:
                if call_id is not None:
                    with suppress(NotFoundError):
                        modal.FunctionCall.from_id(call_id).cancel(terminate_containers=True)
                return
            try:
                if call_id is not None:
                    with suppress(NotFoundError):
                        modal.FunctionCall.from_id(call_id).cancel(terminate_containers=True)
            finally:
                with suppress(NotFoundError):
                    modal.App.lookup(app_id).stop()


def _container_count(app_id: str, environment: str | None) -> int:
    # -P keeps a modal.py in the current folder from hiding the SDK.
    command = [sys.executable, "-P", "-m", "modal"]
    command.extend(("container", "list", "--app-id", app_id, "--json"))
    if environment is not None:
        command.extend(("--env", environment))
    try:
        result = subprocess.run(
            command, capture_output=True, check=True, timeout=_CONTAINER_LIST_TIMEOUT
        )
        rows: object = json.loads(result.stdout)
    except (OSError, subprocess.SubprocessError, ValueError) as error:
        raise ProviderUnavailable("Cannot list the Modal app's containers") from error
    if not isinstance(rows, list) or any(
        not isinstance(row, dict)
        or row.get("app_id") != app_id
        or not isinstance(row.get("container_id"), str)
        or not row["container_id"].startswith("ta-")
        for row in rows
    ):
        raise ProviderUnavailable("Modal returned an invalid container list")
    return len(rows)
