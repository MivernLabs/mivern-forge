"""Exercise the Modal SDK against offline responses in its native format."""

from __future__ import annotations

import asyncio
import json
import os
import re
import signal
import socket
import subprocess
import sys
import time
from collections.abc import AsyncIterator, Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from io import StringIO
from pathlib import Path
from socket import gaierror
from ssl import SSLError
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, TypeVar

import pytest
from remote_fakes import FakeProvider
from test_remote_steps import NUMBERS, VALUES, Forge, remote, until, waiting
from test_remote_steps import Project as Runs
from test_remote_worker import IMAGE, Project

from mivern_forge.cli import main
from mivern_forge.cli_logs import write_log_commands
from mivern_forge.cli_output import show_run
from mivern_forge.compute import copies
from mivern_forge.compute.modal import (
    APP_KIND,
    CALL_KIND,
    ModalProvider,
    ModalVolume,
    read_call_log,
)
from mivern_forge.compute.profile import ModalPlacement, ModalProfile
from mivern_forge.compute.records import AttemptIdentity, StartMarker, Topology
from mivern_forge.compute.remote import (
    Note,
    ProviderRefused,
    ProviderUnavailable,
    RemoteJob,
    SaveId,
    StartMarkers,
    WorkerFiles,
)
from mivern_forge.compute.targets import open_profile
from mivern_forge.pipeline.state import Location, StateStore, controller_lock
from mivern_forge.terminal import Terminal
from mivern_forge.workspace import Workspace

if TYPE_CHECKING:
    from modal_proto import api_pb2 as api

Request = TypeVar("Request")
Response = TypeVar("Response")

APP = "ap-" + "a" * 22
CALL = "fc-" + "b" * 22
VOLUME = "vo-" + "c" * 22
KEY = "train-1"
PROFILE = ModalProfile(
    provider="modal",
    volume="files",
    environment="training",
    image=IMAGE,
    placement=ModalPlacement(region="us-east"),
)


class Transport:
    def __init__(self) -> None:
        from modal_proto import api_pb2

        self.api = api_pb2
        self.events: list[str] = []
        self.mounted: set[str] = set()
        self.stub = SimpleNamespace()
        self.containers = 0
        self.key = KEY
        self.app_state = api_pb2.APP_STATE_STOPPED
        self.marker: bytes | None = None
        self.response = api_pb2.FunctionGetOutputsResponse(num_unfinished_inputs=1)
        self.bind("AppGetOrCreate", self.app_lookup)
        self.bind("AppGetInfo", self.app_info)
        self.bind("AppStop", self.app_stop)
        self.bind("FunctionGetOutputs", self.outputs)
        self.bind("FunctionCallCancel", self.cancel)
        self.bind("DictGetOrCreate", self.dict_lookup)
        self.bind("DictGet", self.dict_get)
        self.bind("DictUpdate", self.dict_update)
        self.bind("VolumeGetOrCreate", self.volume_lookup)

    def bind(self, name: str, handler: Callable[[Request], Response]) -> None:
        async def rpc(request: Request, **options: object) -> Response:
            self.events.append(name)
            return handler(request)

        setattr(self.stub, name, rpc)

    def app_metadata(self) -> api.AppHandleMetadata:
        return self.api.AppHandleMetadata(
            description=f"forge-{self.key}",
            lifecycle=self.api.AppLifecycle(app_state=self.app_state),
        )

    def app_lookup(self, request: api.AppGetOrCreateRequest) -> api.AppGetOrCreateResponse:
        assert request.app_name == APP
        return self.api.AppGetOrCreateResponse(app_id=APP, handle_metadata=self.app_metadata())

    def app_info(self, request: api.AppGetInfoRequest) -> api.AppGetInfoResponse:
        assert request.app_id == APP
        return self.api.AppGetInfoResponse(info=self.app_metadata())

    def app_stop(self, request: api.AppStopRequest) -> None:
        assert request.app_id == APP

    def outputs(self, request: api.FunctionGetOutputsRequest) -> api.FunctionGetOutputsResponse:
        assert request.function_call_id == CALL
        assert request.timeout == 0
        assert not request.clear_on_success
        return self.response

    def cancel(self, request: api.FunctionCallCancelRequest) -> None:
        assert request.function_call_id == CALL
        assert request.terminate_containers

    def dict_lookup(self, request: api.DictGetOrCreateRequest) -> api.DictGetOrCreateResponse:
        assert request.deployment_name == "forge-start-markers"
        assert request.environment_name == "training"
        return self.api.DictGetOrCreateResponse(dict_id="di-markers")

    def dict_get(self, request: api.DictGetRequest) -> api.DictGetResponse:
        from modal._serialization import deserialize

        assert request.dict_id == "di-markers"
        assert deserialize(request.key, None) == self.key
        return self.api.DictGetResponse(found=self.marker is not None, value=self.marker)

    def dict_update(self, request: api.DictUpdateRequest) -> api.DictUpdateResponse:
        from modal._serialization import deserialize, serialize

        assert request.dict_id == "di-markers"
        assert request.if_not_exists
        (entry,) = request.updates
        assert deserialize(entry.key, None) == KEY
        if self.marker is not None:
            return self.api.DictUpdateResponse(created=False)
        marker = StartMarker.model_validate_json(deserialize(entry.value, None))
        self.marker = serialize(marker.model_dump_json())
        return self.api.DictUpdateResponse(created=True)

    def volume_lookup(self, request: api.VolumeGetOrCreateRequest) -> api.VolumeGetOrCreateResponse:
        assert request.deployment_name == "files"
        assert request.environment_name == "training"
        assert request.version == self.api.VOLUME_FS_VERSION_V2
        assert not request.object_creation_type
        return self.api.VolumeGetOrCreateResponse(
            volume_id=VOLUME,
            metadata=self.api.VolumeMetadata(version=self.api.VOLUME_FS_VERSION_V2),
        )

    def list_containers(
        self, command: Sequence[str], *, check: bool, capture_output: bool, timeout: float
    ) -> subprocess.CompletedProcess[bytes]:
        assert list(command) == [
            sys.executable,
            "-P",
            "-m",
            "modal",
            "container",
            "list",
            "--app-id",
            APP,
            "--json",
            "--env",
            "training",
        ]
        assert check and capture_output and timeout > 0
        self.events.append("container list")
        rows = [{"app_id": APP, "container_id": f"ta-{i}"} for i in range(self.containers)]
        return subprocess.CompletedProcess(command, 0, json.dumps(rows).encode())


@pytest.fixture
def transport(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Transport:
    config = tmp_path / "modal-config"
    config.touch()
    monkeypatch.setenv("MODAL_CONFIG_PATH", str(config))
    monkeypatch.delenv("MODAL_TOKEN_ID", raising=False)
    monkeypatch.delenv("MODAL_TOKEN_SECRET", raising=False)
    pytest.importorskip("modal")

    from modal.client import _Client

    fake = Transport()
    client = _Client("http://invalid", fake.api.CLIENT_TYPE_CLIENT, None)
    monkeypatch.setattr(client, "_control_plane_stub", fake.stub)

    async def from_env(cls: type[_Client]) -> _Client:
        return client

    async def no_network(*args: object, **kwargs: object) -> None:
        pytest.fail("The Modal SDK tried to open a connection")

    monkeypatch.setattr(_Client, "from_env", classmethod(from_env))
    monkeypatch.setattr(_Client, "_get_channel", no_network)
    monkeypatch.setattr(
        "mivern_forge.compute.modal.subprocess",
        SimpleNamespace(run=fake.list_containers, SubprocessError=subprocess.SubprocessError),
    )
    return fake


@pytest.fixture
def project(tmp_path: Path) -> Iterator[Project]:
    case = Project(tmp_path)
    try:
        yield case
    finally:
        case.provider.close()


def _job(
    project: Project, *, gpu: bool = False, sized: bool = True, **settings: object
) -> RemoteJob:
    request: dict[str, object] = {"device_type": "cpu"}
    if gpu:
        request = {"gpus_per_node": 2, "device_type": "h100"}
    if sized:
        request |= {"cpu": 2.5, "memory": 512, "local_disk": 3}
    request |= settings
    project.write("train_job.py", "def train() -> int:\n    return 1\n")
    step = project.step("train", "train_job.py")
    launch = project.launch(step, None, **request)
    launch = replace(launch, attempt=launch.attempt.model_copy(update={"execution_key": KEY}))
    return project.build(launch, margin=30)


def _bind_submission(transport: Transport) -> None:
    from modal_proto import api_pb2 as a

    def app_create(request: api.AppCreateRequest) -> api.AppCreateResponse:
        assert request.description == f"forge-{transport.key}"
        assert request.environment_name == "training"
        assert request.app_state == a.APP_STATE_DETACHED
        return a.AppCreateResponse(app_id=APP)

    def app_publish(request: api.AppPublishRequest) -> api.AppPublishResponse:
        assert request.app_id == APP and request.app_state == a.APP_STATE_DETACHED
        assert list(request.function_ids.values()) == ["fu-worker"]
        return a.AppPublishResponse()

    def mount_create(request: api.MountGetOrCreateRequest) -> api.MountGetOrCreateResponse:
        transport.mounted.update(file.filename for file in request.files)
        return a.MountGetOrCreateResponse(mount_id="mo-sent")

    transport.bind("AppCreate", app_create)
    transport.bind("AppPublish", app_publish)
    transport.bind("AppHeartbeat", lambda request: None)
    transport.bind("AppClientDisconnect", lambda request: None)
    transport.bind(
        "EnvironmentGetOrCreate",
        lambda request: a.EnvironmentGetOrCreateResponse(
            environment_id="en-training",
            metadata=a.EnvironmentMetadata(
                name="training", settings=a.EnvironmentSettings(image_builder_version="2026.10")
            ),
        ),
    )
    transport.bind(
        "ImageGetOrCreate",
        lambda request: a.ImageGetOrCreateResponse(
            image_id="im-worker",
            result=a.GenericResult(status=a.GenericResult.GENERIC_STATUS_SUCCESS),
        ),
    )
    transport.bind("MountGetOrCreate", mount_create)
    transport.bind(
        "MountBatchedCheckExistence", lambda request: a.MountBatchedCheckExistenceResponse()
    )
    transport.bind("MountPutFile", lambda request: a.MountPutFileResponse(exists=True))
    transport.bind(
        "FunctionPrecreate", lambda request: a.FunctionPrecreateResponse(function_id="fu-worker")
    )


@pytest.mark.parametrize("error_name", ["InvalidError", "NotFoundError"])
def test_spawn_error_after_call_allocation_keeps_the_app(
    transport: Transport, project: Project, error_name: str
) -> None:
    from modal._serialization import serialize
    from modal.exception import InvalidError, NotFoundError
    from modal_proto import api_pb2 as a

    _bind_submission(transport)
    error_type = {"InvalidError": InvalidError, "NotFoundError": NotFoundError}[error_name]

    def define(request: api.FunctionCreateRequest) -> api.FunctionCreateResponse:
        return _created(request.function)

    def put_inputs(request: api.FunctionPutInputsRequest) -> api.FunctionPutInputsResponse:
        assert request.function_call_id == CALL
        transport.marker = serialize(_marker().model_dump_json())
        raise error_type("The second request failed")

    transport.bind("FunctionCreate", define)
    transport.bind("FunctionMap", lambda request: a.FunctionMapResponse(function_call_id=CALL))
    transport.bind("FunctionPutInputs", put_inputs)
    provider = ModalProvider(PROFILE)
    ids: dict[str, str] = {}
    with pytest.raises(ProviderRefused, match="The second request failed"):
        provider.submit(_job(project), ids.__setitem__, print)
    assert ids == {APP_KIND: APP}
    assert "AppStop" not in transport.events
    assert provider.lookup(KEY) == (CALL,)


def _created(function: api.Function) -> api.FunctionCreateResponse:
    from modal_proto import api_pb2 as a

    function_data = a.FunctionData()
    function_data.ranked_functions.add(function=function)
    return a.FunctionCreateResponse(
        function_id="fu-worker",
        function_data=function_data,
        handle_metadata=a.FunctionHandleMetadata(
            function_name=function.function_name,
            max_object_size_bytes=2 * 1024 * 1024,
            max_async_object_size_bytes=2 * 1024 * 1024,
            supported_input_formats=[a.DATA_FORMAT_CBOR],
            supported_output_formats=[a.DATA_FORMAT_CBOR],
        ),
    )


@pytest.mark.parametrize("ending", ["saved", "lost", "interrupted", "near_deadline"])
def test_g6_ids_saved_before_wait(transport: Transport, project: Project, ending: str) -> None:
    import modal
    from modal._serialization import deserialize_data_format, serialize
    from modal.exception import ConnectionError
    from modal_proto import api_pb2 as a

    _bind_submission(transport)
    gpu = ending != "near_deadline"
    provider = ModalProvider(PROFILE.model_copy(update={"preemptible": gpu}))
    job = _job(project, gpu=gpu)
    if ending == "near_deadline":
        job = replace(
            job,
            limits=job.limits.model_copy(
                update={"deadline": datetime.now(UTC) + timedelta(seconds=20)}
            ),
        )
    ids: dict[str, str] = {}

    def save_id(kind: str, value: str) -> None:
        transport.events.append(kind)
        ids[kind] = value
        if ending == "interrupted" and kind == APP_KIND:
            raise KeyboardInterrupt

    def define(request: api.FunctionCreateRequest) -> api.FunctionCreateResponse:
        function = request.function
        assert function.module_name == "forge_modal_entrypoint"
        assert function.definition_type == a.Function.DEFINITION_TYPE_FILE
        assert function.resources.milli_cpu == 2500
        assert function.resources.memory_mb == 512
        assert function.resources.ephemeral_disk_mb == 3072
        if gpu:
            assert function.resources.gpu_config.count == 2
            assert function.resources.gpu_config.gpu_type == "H100!"
        else:
            assert function.resources.gpu_config.count == 0
        assert function.scheduler_placement.nonpreemptible == (not gpu)
        assert function.retry_policy.retries == 0
        assert function.single_use_containers and function.autoscaler_settings.max_containers == 1
        if ending == "near_deadline":
            assert 1 <= function.timeout_secs < 20
        else:
            assert function.timeout_secs == 90
        assert list(function.scheduler_placement.regions) == ["us-east"]
        assert not function.allow_pickle
        (mount,) = function.volume_mounts
        assert mount.volume_id == VOLUME and mount.mount_path == "/forge-volume" and mount.read_only
        return _created(function)

    def spawn(request: api.FunctionMapRequest) -> api.FunctionMapResponse:
        assert ids == {APP_KIND: APP}
        assert request.function_id == "fu-worker"
        (item,) = request.pipelined_inputs
        assert item.input.data_format == a.DATA_FORMAT_CBOR
        args, kwargs = deserialize_data_format(item.input.args, item.input.data_format, None)
        assert tuple(args) == (job.task, VOLUME, "training", "/forge-job/forge")
        assert not kwargs
        if ending == "lost":
            transport.marker = serialize(_marker().model_dump_json())
            raise ConnectionError("the call was accepted but the reply was lost")
        return a.FunctionMapResponse(
            function_call_id=CALL, pipelined_inputs=[a.FunctionPutInputsResponseItem()]
        )

    transport.bind("FunctionCreate", define)
    transport.bind("FunctionMap", spawn)
    if ending == "lost":
        # With its output on, the SDK swallows a lost connection of a detached app.
        with modal.enable_output(), pytest.raises(ProviderUnavailable):
            provider.submit(job, save_id, print)
        assert ids == {APP_KIND: APP}
        assert ModalProvider(PROFILE).lookup(KEY) == (CALL,)
        assert transport.events.count("FunctionMap") == 1
        return
    if ending == "interrupted":
        with pytest.raises(KeyboardInterrupt):
            provider.submit(job, save_id, print)
        assert ids == {APP_KIND: APP}
        return
    provider.submit(job, save_id, print)
    assert ids == {APP_KIND: APP, CALL_KIND: CALL}
    assert transport.events.count("FunctionMap") == 1
    assert transport.events.index(CALL_KIND) < transport.events.index("AppClientDisconnect")
    assert "FunctionGetOutputs" not in transport.events
    assert {
        "/root/forge_modal_entrypoint.py",
        "/forge-job/code/train_job.py",
        "/forge-job/forge/mivern_forge/compute/modal.py",
    } <= transport.mounted
    assert all(
        path == "/root/forge_modal_entrypoint.py" or path.startswith("/forge-job/")
        for path in transport.mounted
    )
    transport.app_state = a.APP_STATE_DETACHED
    assert ModalProvider(PROFILE).status(ids, False).status == "queued"


def _submitted(
    transport: Transport, job: RemoteJob
) -> tuple[api.Function, api.FunctionPrecreateRequest, tuple[object, ...]]:
    """Return the function that Modal gets for a job, and the arguments of its call."""
    from modal._serialization import deserialize_data_format
    from modal_proto import api_pb2 as a

    functions: list[api.Function] = []
    announced: list[api.FunctionPrecreateRequest] = []
    calls: list[tuple[object, ...]] = []

    def precreate(request: api.FunctionPrecreateRequest) -> api.FunctionPrecreateResponse:
        announced.append(request)
        return a.FunctionPrecreateResponse(function_id="fu-worker")

    def create(request: api.FunctionCreateRequest) -> api.FunctionCreateResponse:
        functions.append(request.function)
        return _created(request.function)

    def spawn(request: api.FunctionMapRequest) -> api.FunctionMapResponse:
        (item,) = request.pipelined_inputs
        args, kwargs = deserialize_data_format(item.input.args, item.input.data_format, None)
        assert not kwargs
        calls.append(tuple(args))
        return a.FunctionMapResponse(
            function_call_id=CALL, pipelined_inputs=[a.FunctionPutInputsResponseItem()]
        )

    _bind_submission(transport)
    transport.bind("FunctionPrecreate", precreate)
    transport.bind("FunctionCreate", create)
    transport.bind("FunctionMap", spawn)
    ModalProvider(PROFILE).submit(job, lambda kind, value: None, print)
    ((function,), (request,), (call,)) = functions, announced, calls
    return function, request, call


def test_several_nodes_are_one_cluster(transport: Transport, project: Project) -> None:
    """A step on one node sends what it sent before Forge could ask for several nodes."""
    one = _job(project, gpu=True, gpus_per_node=8)
    two = replace(one, request=one.request.model_copy(update={"nodes": 2}))
    function, announced, call = _submitted(transport, one)
    assert function._experimental_group_size == 0 and not function.i6pn_enabled
    assert function.autoscaler_settings.max_containers == 1
    assert call == (one.task, VOLUME, "training", "/forge-job/forge")

    cluster, announced_cluster, cluster_call = _submitted(transport, two)
    assert cluster._experimental_group_size == 2 and cluster.i6pn_enabled
    assert cluster.autoscaler_settings.max_containers == 2
    assert cluster.resources.gpu_config.count == 8
    assert cluster_call == call and announced_cluster == announced
    for changed in (function, cluster):
        changed.ClearField("_experimental_group_size")
        changed.ClearField("i6pn_enabled")
        changed.ClearField("autoscaler_settings")
        changed.ClearField("concurrency_limit")
    assert cluster == function


@pytest.mark.parametrize("rank", [0, 1])
def test_worker_gets_the_topology_of_its_cluster(
    transport: Transport, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, rank: int
) -> None:
    from modal import _cluster
    from modal._runtime.execution_context import _set_current_context_ids
    from modal_proto import api_pb2 as a

    from mivern_forge.compute import remote_worker
    from mivern_forge.compute.modal import _run_in_container

    def cluster_get(request: api.ClusterGetRequest) -> api.ClusterGetResponse:
        assert request.cluster_id == "cu-one"
        return a.ClusterGetResponse(
            cluster=a.ClusterStats(cluster_id="cu-one", task_ids=["ta-main", "ta-other"])
        )

    seen: list[Topology | None] = []

    def capture(*arguments: object, topology: Topology | None, **options: object) -> None:
        seen.append(topology)

    monkeypatch.setattr(remote_worker, "run_attempt", capture)
    monkeypatch.setattr(sys, "path", sys.path.copy())
    monkeypatch.setenv("MODAL_ALLOW_PICKLE", "0")
    transport.bind("ClusterGet", cluster_get)
    context = _cluster.ClusterContext(
        rank=rank,
        cluster_id="cu-one",
        container_ips=["fdaa::1", "fdaa::2"],
        container_ipv4_ips=["10.100.0.1", "10.100.0.2"],
        fabric_ids=[],
    )
    monkeypatch.setattr(_cluster, "current_cluster_context", context)
    reset = _set_current_context_ids(["in-dry"], [CALL], ["attempt-dry"])
    try:
        _run_in_container("task", VOLUME, "training", str(tmp_path))
    finally:
        reset()
    assert seen == [
        Topology(
            rank=rank,
            addresses=("fdaa::1", "fdaa::2"),
            cluster_id="cu-one",
            container_ids=("ta-main", "ta-other"),
        )
    ]


def test_request_without_sizes_leaves_them_to_modal(transport: Transport, project: Project) -> None:
    from modal.exception import ServiceError
    from modal_proto import api_pb2 as a

    _bind_submission(transport)
    secrets: list[str] = []

    def secret(request: api.SecretGetOrCreateRequest) -> api.SecretGetOrCreateResponse:
        secrets.append(request.deployment_name)
        keys = ["REGISTRY_PASSWORD", "REGISTRY_USERNAME"]
        return a.SecretGetOrCreateResponse(
            secret_id="st-registry", metadata=a.SecretMetadata(name="registry", keys=keys)
        )

    def define(request: api.FunctionCreateRequest) -> api.FunctionCreateResponse:
        resources = request.function.resources
        assert (resources.milli_cpu, resources.memory_mb, resources.ephemeral_disk_mb) == (0, 0, 0)
        assert not request.function.scheduler_placement.regions
        assert not request.function.secret_ids
        raise ServiceError("stop here")

    transport.bind("SecretGetOrCreate", secret)
    transport.bind("FunctionCreate", define)
    profile = PROFILE.model_copy(update={"placement": None, "registry_secret": "registry"})
    with pytest.raises(ConnectionError, match="no job started"):
        ModalProvider(profile).submit(_job(project, sized=False), lambda kind, value: None, print)
    assert secrets == ["registry"] and "FunctionCreate" in transport.events


def _marker() -> StartMarker:
    return StartMarker(
        run_id="run",
        step="train",
        result_key="a" * 64,
        generation="first",
        started_at=datetime.now(UTC),
        provider_job_id=CALL,
    )


def test_g7_lost_submit_response(transport: Transport) -> None:
    from modal._serialization import serialize
    from modal.exception import ServiceError

    provider = ModalProvider(PROFILE)
    assert provider.status({APP_KIND: APP}, False).status == "unknown"
    assert provider.lookup(KEY) == ()
    transport.marker = serialize(_marker().model_dump_json())
    assert ModalProvider(PROFILE).lookup(KEY) == (CALL,)

    def lost(request: api.DictGetRequest) -> api.DictGetResponse:
        raise ServiceError("no response")

    transport.bind("DictGet", lost)
    with pytest.raises(ProviderUnavailable):
        provider.lookup(KEY)
    assert "FunctionMap" not in transport.events


@pytest.mark.parametrize("kind", ["connection", "stream", "http", "timeout"])
def test_lost_connection_is_no_failure(transport: Transport, kind: str) -> None:
    from aiohttp import ServerDisconnectedError
    from grpclib.exceptions import StreamTerminatedError
    from modal import exception

    error = {
        "connection": exception.ConnectionError("no network"),
        "stream": StreamTerminatedError("reset"),
        "http": ServerDisconnectedError(),
        "timeout": exception.TimeoutError("no answer"),
    }[kind]

    def lost(request: object) -> None:
        raise error

    transport.bind("AppGetInfo", lost)
    with pytest.raises(ProviderUnavailable):
        ModalProvider(PROFILE).status({APP_KIND: APP}, True)


@pytest.mark.parametrize(
    "error", [ImportError("no module"), OSError("no space"), RuntimeError("crash loop"), None]
)
def test_container_that_fails_at_its_start(transport: Transport, error: Exception | None) -> None:
    from modal._serialization import serialize
    from modal_proto import api_pb2 as a

    status = a.GenericResult.GENERIC_STATUS_INTERNAL_FAILURE
    if error is not None:
        status = a.GenericResult.GENERIC_STATUS_FAILURE
    data = b"" if error is None else serialize(error)
    result = a.GenericResult(status=status, exception="failed", data=data)
    transport.response = a.FunctionGetOutputsResponse(
        outputs=[a.FunctionGetOutputsItem(result=result)]
    )
    found = ModalProvider(PROFILE).status({APP_KIND: APP, CALL_KIND: CALL}, False)
    assert (found.status, found.succeeded) == ("exited", False)


def test_refused_login_is_no_ending(transport: Transport) -> None:
    from modal.exception import AuthError

    def refuse(request: object) -> None:
        raise AuthError("the token is not valid")

    transport.bind("FunctionGetOutputs", refuse)
    with pytest.raises(RuntimeError, match="the token is not valid"):
        ModalProvider(PROFILE).status({APP_KIND: APP, CALL_KIND: CALL}, False)


@pytest.mark.parametrize("name", ["_transport", "_write_appdata"])
def test_closed_connection_does_not_stop_a_queued_app(transport: Transport, name: str) -> None:
    transport.app_state = transport.api.APP_STATE_DETACHED

    def closed(request: object) -> None:
        raise AttributeError("the connection is closed", name=name)

    transport.bind("FunctionGetOutputs", closed)
    with pytest.raises(ProviderUnavailable):
        ModalProvider(PROFILE).status({APP_KIND: APP, CALL_KIND: CALL}, False)
    assert "AppStop" not in transport.events


@pytest.mark.parametrize("kind", ["dns", "tls", "protocol"])
def test_lost_connection_during_an_image_build(
    transport: Transport, project: Project, kind: str
) -> None:
    from h2.exceptions import ProtocolError
    from modal_proto import api_pb2 as a

    error = {"dns": gaierror("no address"), "tls": SSLError("bad"), "protocol": ProtocolError()}

    async def join(request: object, **options: object) -> AsyncIterator[object]:
        raise error[kind]
        yield

    _bind_submission(transport)
    transport.bind("ImageGetOrCreate", lambda request: a.ImageGetOrCreateResponse(image_id="im-1"))
    transport.stub.ImageJoinStreaming = SimpleNamespace(unary_stream=join)
    ids: dict[str, str] = {}
    with pytest.raises(ConnectionError, match="no job started"):
        ModalProvider(PROFILE).submit(_job(project), ids.__setitem__, print)
    assert ids == {} and "FunctionMap" not in transport.events


def test_app_that_stopped_without_an_output(transport: Transport) -> None:
    from modal.exception import NotFoundError

    provider, ids = ModalProvider(PROFILE), {APP_KIND: APP, CALL_KIND: CALL}
    transport.containers = 1
    assert provider.status(ids, False).status == "running"
    transport.containers = 0
    found = provider.status(ids, False)
    assert (found.status, found.succeeded) == ("exited", False)
    assert "AppStop" not in transport.events

    def missing(request: object) -> None:
        raise NotFoundError("no such app")

    transport.bind("AppGetOrCreate", missing)
    provider.cancel(ids)
    assert provider.status(ids, True).status == "unknown"
    transport.bind("FunctionCallCancel", missing)
    provider.cancel({CALL_KIND: CALL})


def test_g9_provider_restart_follows_replay_rule(transport: Transport) -> None:
    from mivern_forge.compute.modal import _ModalStartMarkers

    transport.app_state = transport.api.APP_STATE_DETACHED
    first = _marker()
    assert _ModalStartMarkers("training", create=True).claim(KEY, first) == first
    second = first.model_copy(
        update={"generation": "second", "started_at": first.started_at + timedelta(seconds=5)}
    )
    assert _ModalStartMarkers("training", create=True).claim(KEY, second) == first
    assert (
        ModalProvider(PROFILE).status({APP_KIND: APP, CALL_KIND: CALL}, False).status == "running"
    )


@pytest.mark.parametrize("ending", ["success", "failure", "timeout", "expired"])
def test_g11_attempt_limits(transport: Transport, ending: str) -> None:
    from modal._serialization import serialize_data_format
    from modal_proto import api_pb2 as a

    ids = {APP_KIND: APP, CALL_KIND: CALL}
    provider = ModalProvider(PROFILE)

    if ending == "expired":
        transport.response = a.FunctionGetOutputsResponse(num_unfinished_inputs=0)
    else:
        states = {
            "success": a.GenericResult.GENERIC_STATUS_SUCCESS,
            "failure": a.GenericResult.GENERIC_STATUS_FAILURE,
            "timeout": a.GenericResult.GENERIC_STATUS_TIMEOUT,
        }
        transport.response = a.FunctionGetOutputsResponse(
            outputs=[
                a.FunctionGetOutputsItem(
                    data_format=a.DATA_FORMAT_CBOR,
                    result=a.GenericResult(
                        status=states[ending],
                        data=serialize_data_format(None, a.DATA_FORMAT_CBOR),
                    ),
                ),
            ],
        )

    transport.app_state = a.APP_STATE_DETACHED
    transport.containers = 1
    assert provider.status(ids, False).status == "running"
    assert "AppStop" not in transport.events
    transport.containers = 0
    assert provider.status(ids, False).status == "running"
    assert "AppStop" in transport.events
    transport.events.clear()
    # The app stops only after the adapter asks for it.
    transport.app_state = a.APP_STATE_DETACHED

    def stop(request: api.AppStopRequest) -> None:
        transport.app_state = a.APP_STATE_STOPPED

    transport.bind("AppStop", stop)
    result = provider.status(ids, False)
    assert result.status == ("timed_out" if ending == "timeout" else "exited")
    assert result.result_lost == (ending == "expired")
    assert result.succeeded == (ending == "success")
    assert transport.events[-4:] == [
        "container list",
        "AppStop",
        "AppGetInfo",
        "container list",
    ]

    provider.cancel(ids)
    assert transport.events[-3:] == ["FunctionCallCancel", "AppGetOrCreate", "AppStop"]
    transport.containers = 1
    assert provider.status(ids, True).status == "cancelling"
    transport.containers = 0
    assert provider.status(ids, True).status == "cancelled"

    provider.cancel({APP_KIND: APP})
    assert transport.events[-2:] == ["AppGetOrCreate", "AppStop"]
    assert provider.status({APP_KIND: APP}, True).status == "cancelled"


def test_g13_worker_access_confined(transport: Transport) -> None:
    from modal.exception import AlreadyExistsError, ConflictError, ExecutionError, InvalidError
    from modal_proto import api_pb2 as a

    from mivern_forge.compute.modal import _ModalWorkerFiles

    files = _ModalWorkerFiles(VOLUME)
    seen: list[str] = []

    def volume_by_id(request: api.VolumeGetByIdRequest) -> api.VolumeGetByIdResponse:
        assert request.volume_id == VOLUME
        return a.VolumeGetByIdResponse(
            volume_id=VOLUME,
            metadata=a.VolumeMetadata(version=a.VOLUME_FS_VERSION_V2),
        )

    def reload(request: api.VolumeReloadRequest) -> None:
        assert request.volume_id == VOLUME

    failure: Exception | None = None

    def put(request: api.VolumePutFiles2Request) -> api.VolumePutFiles2Response:
        assert request.volume_id == VOLUME
        assert request.disallow_overwrite_existing_files
        (file,) = request.files
        seen.append(file.path)
        assert file.size == 5
        if failure is not None:
            raise failure
        return a.VolumePutFiles2Response()

    transport.bind("VolumeGetById", volume_by_id)
    transport.bind("VolumeReload", reload)
    transport.bind("VolumePutFiles2", put)
    files.reload()
    files.upload({"attempts/key/gen-first/log.txt": b"hello"})
    for error in (InvalidError('path "log.txt" already exists'), AlreadyExistsError("exists")):
        failure = error
        with pytest.raises(FileExistsError):
            files.upload({"attempts/key/gen-first/log.txt": b"hello"})
    for unsaved in (ExecutionError("status 502"), ConflictError("aborted")):
        failure = unsaved
        with pytest.raises(ProviderUnavailable):
            files.upload({"attempts/key/gen-first/log.txt": b"hello"})
    failure = InvalidError("file exceeds limit")
    with pytest.raises(ValueError, match="file exceeds limit"):
        files.upload({"attempts/key/gen-first/log.txt": b"hello"})
    assert seen == ["attempts/key/gen-first/log.txt"] * 6


def test_checkpoint_upload_keeps_the_worker_mount_loaded(
    transport: Transport, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from modal_proto import api_pb2 as a

    from mivern_forge.compute.modal import _ModalWorkerFiles

    transport.bind(
        "VolumeGetById",
        lambda request: a.VolumeGetByIdResponse(
            volume_id=VOLUME, metadata=a.VolumeMetadata(version=a.VOLUME_FS_VERSION_V2)
        ),
    )
    transport.bind("VolumeReload", lambda request: None)
    monkeypatch.setattr(_ModalWorkerFiles, "mount", tmp_path)
    monkeypatch.setattr("mivern_forge.compute.modal.upload_in_process", lambda *args: None)
    monkeypatch.setattr("mivern_forge.compute.modal.upload_files", lambda *args: None)
    (tmp_path / "file").write_bytes(b"data")
    files = _ModalWorkerFiles(VOLUME)
    files.fetch(("file",))
    files.upload({"checkpoint": b"checkpoint"}, check=lambda: None)
    files.fetch(("file",))
    assert transport.events.count("VolumeReload") == 1
    files.upload({"output": b"output"})
    files.fetch(("file",))
    assert transport.events.count("VolumeReload") == 2


@pytest.mark.parametrize("mount_loop", [True, False])
def test_worker_fetch_reports_a_symlink_loop_as_a_file_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mount_loop: bool
) -> None:
    from mivern_forge.compute.modal import _ModalWorkerFiles

    files = object.__new__(_ModalWorkerFiles)
    files._loaded = True
    loop = tmp_path / "loop"
    loop.symlink_to(loop.name)
    monkeypatch.setattr(_ModalWorkerFiles, "mount", loop if mount_loop else tmp_path)
    with pytest.raises(OSError, match="[Ll]oop"):
        files.fetch(("loop",))


def test_worker_fetch_preserves_a_lost_reload_response(transport: Transport) -> None:
    from modal.exception import ConnectionError
    from modal_proto import api_pb2 as a

    from mivern_forge.compute.modal import _ModalWorkerFiles

    def lost_reload(request: api.VolumeReloadRequest) -> None:
        raise ConnectionError("The reload had no answer")

    transport.bind(
        "VolumeGetById",
        lambda request: a.VolumeGetByIdResponse(
            volume_id=VOLUME, metadata=a.VolumeMetadata(version=a.VOLUME_FS_VERSION_V2)
        ),
    )
    transport.bind("VolumeReload", lost_reload)
    with pytest.raises(ProviderUnavailable, match="Modal did not confirm"):
        _ModalWorkerFiles(VOLUME).fetch(("file",))
    assert transport.events[-1] == "VolumeReload"


def test_volume_identity_and_listing(transport: Transport, tmp_path: Path) -> None:
    from modal.exception import ExecutionError, NotFoundError
    from modal_proto import api_pb2 as a

    volume = ModalProvider(PROFILE).files
    assert volume.settle_seconds == 30
    assert volume.identity == {
        "environment": "training",
        "volume": "files",
        "id": VOLUME,
        "root": "/",
    }

    async def list_files(
        request: api.VolumeListFiles2Request,
    ) -> AsyncIterator[api.VolumeListFiles2Response]:
        assert request.volume_id == VOLUME and request.recursive
        if request.path == "absent":
            raise NotFoundError("no such directory")
        assert request.path == "outputs"
        yield a.VolumeListFiles2Response(
            entries=[
                a.FileEntry(path="/outputs/empty", type=a.FileEntry.FILE, size=0),
                a.FileEntry(path="/outputs/link", type=a.FileEntry.SYMLINK, size=3),
            ]
        )

    def read(request: api.VolumeGetFile2Request) -> api.VolumeGetFile2Response:
        assert request.volume_id == VOLUME
        if request.path == "absent":
            raise NotFoundError("no such file")
        assert request.path == "outputs/empty"
        return a.VolumeGetFile2Response(len=0)

    transport.stub.VolumeListFiles2 = SimpleNamespace(unary_stream=list_files)
    transport.bind("VolumeGetFile2", read)
    assert volume.list("absent") == {}
    assert volume.list("outputs") == {"outputs/empty": 0}
    assert volume.read("absent") is None
    assert volume.read("outputs/empty") == b""
    volume.download("outputs", tmp_path / "target")
    assert [file.name for file in (tmp_path / "target").iterdir()] == ["empty"]
    assert (tmp_path / "target/empty").read_bytes() == b""

    def broken(request: api.VolumeGetFile2Request) -> api.VolumeGetFile2Response:
        raise ExecutionError("Request failed with status 502")

    async def no_network(
        request: api.VolumeListFiles2Request,
    ) -> AsyncIterator[api.VolumeListFiles2Response]:
        raise socket.gaierror("cannot resolve the name")
        yield

    transport.bind("VolumeGetFile2", broken)
    with pytest.raises(ProviderUnavailable):
        volume.read("outputs/empty")
    with pytest.raises(ProviderUnavailable):
        volume.download("outputs", tmp_path / "again")
    transport.stub.VolumeListFiles2 = SimpleNamespace(unary_stream=no_network)
    with pytest.raises(ProviderUnavailable):
        volume.list("outputs")


def test_remove_from_a_volume(transport: Transport) -> None:
    """One request takes a whole folder, and a path that is gone already is no error."""
    from google.protobuf.empty_pb2 import Empty
    from modal.exception import ConflictError, ExecutionError, InvalidError, NotFoundError

    volume = ModalProvider(PROFILE).files
    requests = []

    def remove(request: api.VolumeRemoveFile2Request) -> Empty:
        requests.append((request.volume_id, request.path, request.recursive))
        if request.path == "absent":
            raise NotFoundError("no such file")
        return Empty()

    transport.bind("VolumeRemoveFile2", remove)
    volume.remove("a/checkpoint.json")
    volume.remove("a", recursive=True)
    volume.remove("absent", recursive=True)
    assert requests == [
        (VOLUME, "a/checkpoint.json", False),
        (VOLUME, "a", True),
        (VOLUME, "absent", True),
    ]
    for path in ("", "/", "/a", "../a", "a/../b"):
        with pytest.raises(ValueError, match="normalized relative"):
            volume.remove(path, recursive=True)
    assert len(requests) == 3

    def failing(problem: Exception) -> Callable[[api.VolumeRemoveFile2Request], Empty]:
        def fail(request: api.VolumeRemoveFile2Request) -> Empty:
            raise problem

        return fail

    for problem, raised in (
        (ConnectionError("lost"), ProviderUnavailable),
        (ConflictError("another change"), ProviderUnavailable),
        (ExecutionError("refused"), ProviderRefused),
        (InvalidError("not a file"), ValueError),
    ):
        transport.bind("VolumeRemoveFile2", failing(problem))
        with pytest.raises(raised):
            volume.remove("a")


def test_download_stays_in_its_folder(
    transport: Transport, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    volume = ModalProvider(PROFILE).files
    (tmp_path / "elsewhere").mkdir()
    (tmp_path / "target").mkdir()
    (tmp_path / "target/folder").symlink_to(tmp_path / "elsewhere")
    monkeypatch.setattr(volume, "list", lambda path: {f"{path}/folder/file": 1})
    with pytest.raises(ValueError, match="leaves"):
        volume.download("outputs", tmp_path / "target")


@pytest.mark.parametrize("version", [None, 1])
def test_submit_requires_existing_v2_volume(
    transport: Transport, project: Project, version: int | None
) -> None:
    from modal.exception import NotFoundError
    from modal_proto import api_pb2 as a

    def bad_volume(request: api.VolumeGetOrCreateRequest) -> api.VolumeGetOrCreateResponse:
        assert request.environment_name == "training" and not request.object_creation_type
        if version is None:
            raise NotFoundError("volume not found")
        return a.VolumeGetOrCreateResponse(
            volume_id=VOLUME,
            metadata=a.VolumeMetadata(version=a.VOLUME_FS_VERSION_V1),
        )

    transport.bind("VolumeGetOrCreate", bad_volume)
    ids: dict[str, str] = {}
    with pytest.raises(ValueError, match="does not exist|version v1"):
        ModalProvider(PROFILE).submit(_job(project), ids.__setitem__, print)
    assert ids == {}
    assert transport.events == ["VolumeGetOrCreate"]


def test_g13_worker_bootstrap_filters_step_environment(
    transport: Transport, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from modal._runtime.execution_context import _set_current_context_ids

    from mivern_forge.compute import remote_worker
    from mivern_forge.compute.modal import _run_in_container

    forge_path = str(tmp_path / "forge")
    monkeypatch.setattr(sys, "path", sys.path.copy())
    monkeypatch.setenv("MODAL_TEST_CREDENTIAL", "synthetic")
    monkeypatch.setenv("TRAINER_SETTING", "from the image")
    # A function with allow_pickle=False turns the setting off in its container.
    monkeypatch.setenv("MODAL_ALLOW_PICKLE", "0")
    first = _marker()
    second = first.model_copy(update={"generation": "second"})
    seen: list[str] = []

    def capture(
        task: str,
        files: WorkerFiles,
        markers: StartMarkers,
        call_id: str,
        *,
        clock: Callable[[], datetime],
        environment: Mapping[str, str],
        topology: Topology | None,
    ) -> None:
        assert task == "task" and call_id == CALL
        assert topology is None
        assert sys.path[0] == forge_path
        assert files.mount == Path("/forge-volume")
        assert environment["TRAINER_SETTING"] == "from the image"
        assert not any(name.startswith("MODAL_") for name in environment)
        assert clock().tzinfo is UTC
        assert markers.claim(KEY, first) == first
        assert markers.claim(KEY, second) == first
        seen.append(call_id)

    monkeypatch.setattr(remote_worker, "run_attempt", capture)
    reset = _set_current_context_ids(["in-dry"], [CALL], ["attempt-dry"])
    try:
        _run_in_container("task", VOLUME, "training", forge_path)
    finally:
        reset()
    assert seen == [CALL]


class Server:
    """Answer the SDK like Modal, and run the worker of the one job with the fake provider.

    Forge opens the profile and calls the SDK itself. Only the bytes of the Volume go to a folder.
    """

    def __init__(
        self, transport: Transport, worker: FakeProvider, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        self._transport = transport
        self._worker = worker
        self._job: RemoteJob | None = None
        self.lose_answer = False
        # The variables of each Secret. Only a container of the function gets their values.
        self.secrets: dict[str, dict[str, str]] = {
            "registry": {"REGISTRY_PASSWORD": "synthetic", "REGISTRY_USERNAME": "synthetic"}
        }
        self.created: list[api.Function] = []
        submit = ModalProvider.submit

        def keep_job(provider: ModalProvider, job: RemoteJob, save_id: SaveId, note: Note) -> None:
            self._job, transport.key = job, job.execution_key
            submit(provider, job, save_id, note)

        monkeypatch.setattr(ModalProvider, "submit", keep_job)
        monkeypatch.setattr(ModalVolume, "settle_seconds", 1.0)
        for name in ("list", "read", "upload", "download"):
            call = getattr(worker.files, name)
            monkeypatch.setattr(ModalVolume, name, self._volume_call(call))
        _bind_submission(transport)
        transport.app_state = transport.api.APP_STATE_DETACHED
        transport.bind("SecretGetOrCreate", self._secret)
        transport.bind("FunctionCreate", self._create)
        transport.bind("FunctionMap", self._spawn)
        transport.bind("FunctionGetOutputs", self._outputs)
        transport.bind("FunctionCallCancel", self._cancel)
        transport.bind("DictGet", self._marker)
        transport.bind("AppStop", self._stop)

    @staticmethod
    def _volume_call(call: Callable[..., object]) -> Callable[..., object]:
        return lambda volume, *args, **options: call(*args, **options)

    def _secret(self, request: api.SecretGetOrCreateRequest) -> api.SecretGetOrCreateResponse:
        from modal.exception import NotFoundError
        from modal_proto import api_pb2 as a

        assert request.environment_name == "training"
        assert not request.object_creation_type and not request.env_dict
        name = request.deployment_name
        if name not in self.secrets:
            raise NotFoundError("there is no such thing")
        return a.SecretGetOrCreateResponse(
            secret_id=f"st-{name}", metadata=a.SecretMetadata(name=name, keys=self.secrets[name])
        )

    def _create(self, request: api.FunctionCreateRequest) -> api.FunctionCreateResponse:
        self.created.append(request.function)
        return _created(request.function)

    def _spawn(self, request: api.FunctionMapRequest) -> api.FunctionMapResponse:
        from modal.exception import ConnectionError
        from modal_proto import api_pb2 as a

        assert self._job is not None
        if self.lose_answer:
            # A receipt settles the step without a lookup, so it has to come after the lookup.
            self._worker.change(hold_upload="receipt.json")
        variables = json.loads((self._worker.root / "control.json").read_text())["environment"]
        for secret_id in self.created[-1].secret_ids:
            variables |= self.secrets[secret_id.removeprefix("st-")]
        self._worker.change(environment=variables)
        self._worker.submit(self._job, lambda kind, value: None, print)
        self._transport.containers = 1
        if self.lose_answer:
            raise ConnectionError("the call was accepted but the reply was lost")
        return a.FunctionMapResponse(
            function_call_id=CALL, pipelined_inputs=[a.FunctionPutInputsResponseItem()]
        )

    def _outputs(self, request: api.FunctionGetOutputsRequest) -> api.FunctionGetOutputsResponse:
        from modal._serialization import serialize_data_format
        from modal_proto import api_pb2 as a

        assert request.function_call_id == CALL
        (call,) = self._worker.jobs(self._transport.key)
        if not (self._worker.root / "jobs" / call / "result.json").exists():
            return a.FunctionGetOutputsResponse(num_unfinished_inputs=1)
        self._transport.containers = 0
        result = a.GenericResult(
            status=a.GenericResult.GENERIC_STATUS_SUCCESS,
            data=serialize_data_format(None, a.DATA_FORMAT_CBOR),
        )
        item = a.FunctionGetOutputsItem(result=result, data_format=a.DATA_FORMAT_CBOR)
        return a.FunctionGetOutputsResponse(outputs=[item])

    def _marker(self, request: api.DictGetRequest) -> api.DictGetResponse:
        from modal._serialization import serialize
        from modal_proto import api_pb2 as a

        marker = self._worker.marker(self._transport.key)
        if marker is not None:
            marker = marker.model_copy(update={"provider_job_id": CALL})
            self._worker.change(hold_upload=None)
        value = None if marker is None else serialize(marker.model_dump_json())
        return a.DictGetResponse(found=value is not None, value=value)

    def _cancel(self, request: api.FunctionCallCancelRequest) -> None:
        assert request.function_call_id == CALL and request.terminate_containers
        (call,) = self._worker.jobs(self._transport.key)
        (self._worker.root / "jobs" / call / "cancel").touch()
        self._worker.wait(call)
        self._transport.containers = 0

    def _stop(self, request: api.AppStopRequest) -> None:
        self._transport.app_state = self._transport.api.APP_STATE_STOPPED


def test_run_sends_a_step_to_two_modal_nodes(
    transport: Transport,
    runs: Runs,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    server = Server(transport, runs.provider, monkeypatch)
    runs.provider.gpus(*["A10"] * 4)
    runs.profile(volume="files", environment="training", registry_secret="registry")
    compute = {"nodes": 2, "gpus": 4, "device_type": "a10", "max_duration": 60}
    runs.pipeline(data=NUMBERS, fit={"operation": "total", **VALUES, "compute": compute})
    forge = Forge(runs, capsys)
    assert "on Modal, 2 nodes with 4 a10 GPUs each, at most 1m" in forge.run()
    assert runs.value("fit") == 3
    (function,) = server.created
    assert function._experimental_group_size == 2
    assert function.resources.gpu_config.count == 4
    assert transport.events.count("FunctionMap") == 1
    assert transport.app_state == transport.api.APP_STATE_STOPPED

    workspace = ("--workspace", str(runs.workspace))
    screen = StringIO()
    show_run(Terminal(screen), Workspace(runs.workspace).run("one"), workspace="runs")
    assert "2 nodes with 4 a10 GPUs each" in " ".join(screen.getvalue().split())
    shown = json.loads(forge("show", "one", "--json", *workspace))
    (attempt,) = shown["steps"]["fit"]["attempts"]
    assert (attempt["request"]["nodes"], attempt["request"]["gpus_per_node"]) == (2, 4)
    profile = ("--profile", str(runs.root / "profile.yaml"), "--allow-modal")
    logs = forge("logs", "one", "--step", "fit", "--output", *profile, *workspace)
    assert "[node 1]" not in logs
    folder = Path(runs.result("fit").outputs["result"].path).parents[1]
    path = f"{folder}/nodes/1/log.txt"
    assert f"forge: The log of node 1 is in the Modal Volume at {path}.\n" in logs


_TRACKED = """

def tracked() -> list[int]:
    print("tracking with a key of", len(os.environ["WANDB_API_KEY"]), "characters")
    return [len(os.environ["WANDB_API_KEY"]), len(os.environ["HF_TOKEN"])]
"""


@pytest.mark.parametrize("nodes", [1, 2])
def test_step_gets_the_secrets_and_forge_saves_only_their_names(
    transport: Transport,
    runs: Runs,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    nodes: int,
) -> None:
    server = Server(transport, runs.provider, monkeypatch)
    values = {"WANDB_API_KEY": "synthetic-tracker-value", "HF_TOKEN": "synthetic-hub-value"}
    server.secrets["wandb"] = {"WANDB_API_KEY": values["WANDB_API_KEY"]}
    server.secrets["huggingface"] = {"HF_TOKEN": values["HF_TOKEN"]}
    runs.provider.gpus(*["A10"] * 4)
    runs.profile(volume="files", environment="training", secrets=["wandb", "huggingface"])
    steps = runs.root / "steps.py"
    steps.write_text(steps.read_text() + _TRACKED)
    compute = {"nodes": nodes, "gpus": 4, "device_type": "a10", "max_duration": 60}
    runs.pipeline(fit={"operation": "tracked", "compute": compute})
    forge = Forge(runs, capsys)
    profile = ("--profile", str(runs.root / "profile.yaml"))
    named = "of environment training and with the Modal Secrets wandb, huggingface ("
    assert named in forge("plan", str(runs.root / "x.yaml"), *profile)
    assert "SecretGetOrCreate" not in transport.events

    # Every node has to return, so the step succeeds only if each of them got the variables.
    output = forge.run()
    assert runs.value("fit") == [len(value) for value in values.values()]
    (function,) = server.created
    assert list(function.secret_ids) == ["st-wandb", "st-huggingface"]
    assert function._experimental_group_size == (nodes if nodes > 1 else 0)
    assert transport.events.index("SecretGetOrCreate") < transport.events.index("AppCreate")

    workspace = ("--workspace", str(runs.workspace))
    shown = forge("show", "one", "--all", *workspace)
    assert "Modal Secrets  wandb, huggingface" in shown
    screen = StringIO()
    show_run(Terminal(screen), Workspace(runs.workspace).run("one"), workspace="runs")
    assert "    Modal Secrets  wandb, huggingface\n" in screen.getvalue()
    places = [runs.workspace, runs.provider.root / "volume", runs.provider.root / "jobs"]
    saved = [path for place in places for path in place.rglob("*") if path.is_file()]
    assert any(b"tracking with a key" in path.read_bytes() for path in saved)
    for value in values.values():
        assert value not in output + shown
        assert not [path for path in saved if value.encode() in path.read_bytes()]


_REFUSED = {
    "missing": (
        None,
        "Modal Secret 'wandb' does not exist in the environment 'training'. Create it with "
        "'modal secret create wandb VARIABLE=- --env training'",
    ),
    "empty": ({}, "Modal shows no variables in the Secret 'wandb'"),
    "reserved": ({"PATH": "synthetic"}, "Modal Secret 'wandb' sets PATH, which the worker needs"),
}


@pytest.mark.parametrize("again", ["resume", "retry"])
@pytest.mark.parametrize("problem", _REFUSED)
def test_refused_secret_stops_before_the_first_upload(
    transport: Transport,
    runs: Runs,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    problem: str,
    again: str,
) -> None:
    server = Server(transport, runs.provider, monkeypatch)
    variables, message = _REFUSED[problem]
    if variables is not None:
        server.secrets["wandb"] = variables
    runs.profile(volume="files", environment="training", secrets=["wandb"])
    runs.pipeline(data=NUMBERS, fit=remote("total", **VALUES, replay_safe=True))
    forge = Forge(runs, capsys)
    assert message in forge.run(code=1)
    assert (runs.status(), runs.causes()) == ("failed", [])
    assert transport.events == ["VolumeGetOrCreate", "SecretGetOrCreate"]
    assert not _volume_files(runs)

    server.secrets["wandb"] = {"WANDB_API_KEY": "synthetic"}
    forge.resume() if again == "resume" else forge.retry()
    assert runs.value("fit") == 3 and runs.jobs() == 1


def _volume_files(runs: Runs) -> list[Path]:
    return [path for path in (runs.provider.root / "volume").rglob("*") if path.is_file()]


@pytest.mark.parametrize(
    "variable",
    ["FORGE_PRECISION", "MODAL_TOKEN_ID", "PATH", "PYTHONPATH", "PYTHONHASHSEED", "LD_PRELOAD"],
)
def test_secret_cannot_replace_a_variable_of_the_worker(
    transport: Transport, variable: str
) -> None:
    from modal_proto import api_pb2 as a

    metadata = a.SecretMetadata(name="wandb", keys=["WANDB_API_KEY", variable])
    transport.bind(
        "SecretGetOrCreate",
        lambda request: a.SecretGetOrCreateResponse(secret_id="st-wandb", metadata=metadata),
    )
    target = open_profile(PROFILE.model_copy(update={"secrets": ("wandb",)}))
    assert target.check_start is not None
    with pytest.raises(ValueError, match=f"Modal Secret 'wandb' sets {variable}, which"):
        target.check_start()


def test_secret_lookup_without_an_answer_starts_no_attempt(
    transport: Transport,
    runs: Runs,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    from modal.exception import ConnectionError as Lost

    def lost(request: object) -> None:
        raise Lost("no answer")

    Server(transport, runs.provider, monkeypatch)
    transport.bind("SecretGetOrCreate", lost)
    monkeypatch.setattr(copies, "RETRY_WAITS", (0.0, 0.0))
    runs.profile(volume="files", environment="training", secrets=["wandb"])
    runs.pipeline(data=NUMBERS, fit=remote("total", **VALUES, replay_safe=True))
    assert "The provider does not answer" in Forge(runs, capsys).run(code=1)
    assert (runs.status(), runs.causes()) == ("failed", [])
    assert transport.events == ["VolumeGetOrCreate", *["SecretGetOrCreate"] * 3]
    assert not _volume_files(runs)


@pytest.mark.parametrize("concurrency", [1, 2])
def test_ctrl_c_during_the_secret_lookup_leaves_no_attempt(
    transport: Transport,
    runs: Runs,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    concurrency: int,
) -> None:
    from modal.exception import ConnectionError as Lost

    server = Server(transport, runs.provider, monkeypatch)
    server.secrets["wandb"] = {"WANDB_API_KEY": "synthetic"}
    answer = transport.stub.SecretGetOrCreate

    async def interrupted(request: object, **options: object) -> None:
        os.kill(os.getpid(), signal.SIGINT)
        await asyncio.sleep(1)
        raise Lost("no answer")

    transport.stub.SecretGetOrCreate = interrupted
    runs.profile(volume="files", environment="training", secrets=["wandb"])
    fit = remote("total", **VALUES, replay_safe=True)
    runs.pipeline(concurrency=concurrency, data=NUMBERS, fit=fit)
    forge = Forge(runs, capsys)
    shown = forge.run(code=130)
    assert "go on without Forge" not in shown
    assert runs.causes() == [] and not _volume_files(runs)

    transport.stub.SecretGetOrCreate = answer
    forge.resume()
    assert runs.value("fit") == 3 and runs.causes() == [("first", "succeeded")]


@pytest.fixture
def runs(tmp_path: Path, transport: Transport) -> Iterator[Runs]:
    runs = Runs(tmp_path)
    runs.provider = runs.volume("files")
    runs.profile(
        volume="files",
        environment="training",
        placement={"region": "us-east"},
        preemptible=False,
        registry_secret="registry",
    )
    yield runs
    runs.close()


@pytest.mark.parametrize("lose_answer", [False, True])
def test_run_sends_a_step_to_modal(
    transport: Transport,
    runs: Runs,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    lose_answer: bool,
) -> None:
    server = Server(transport, runs.provider, monkeypatch)
    server.lose_answer = lose_answer
    runs.pipeline(
        data={"operation": "numbers"},
        fit=remote("total", inputs={"values": "step://data/result"}),
        report={"operation": "double", "inputs": {"value": "step://fit/result"}},
    )
    forge = Forge(runs, capsys)
    forge.run()
    assert (runs.value("fit"), runs.value("report")) == (3, 6)
    (attempt,) = runs.attempts()
    assert attempt.adapter == "modal"
    assert attempt.location == {
        "kind": "modal-volume",
        "environment": "training",
        "volume": "files",
        "id": VOLUME,
        "root": "/",
    }
    ids = {str(entry["kind"]): entry["id"] for entry in attempt.provider_ids or ()}
    assert ids == {APP_KIND: APP, CALL_KIND: CALL}
    assert transport.events.count("FunctionMap") == 1
    # The job uses the whole profile, and not only what finds its files again.
    (function,) = server.created
    assert list(function.scheduler_placement.regions) == ["us-east"]
    assert function.scheduler_placement.nonpreemptible
    assert "SecretGetOrCreate" in transport.events
    # The receipt is the last file, so Forge does not leave the app to its time limit.
    assert transport.app_state == transport.api.APP_STATE_STOPPED
    forge.resume()
    assert transport.events.count("FunctionMap") == 1


def test_cli_reports_queued_and_reattaches_to_running_modal_job(
    transport: Transport,
    runs: Runs,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    from modal_proto import api_pb2

    from mivern_forge.compute import remote_follow

    server = Server(transport, runs.provider, monkeypatch)
    runs.pipeline(fit=waiting(runs))
    forge = Forge(runs, capsys)
    started = False

    def marker(request: api.DictGetRequest) -> api.DictGetResponse:
        if started:
            return server._marker(request)
        return api_pb2.DictGetResponse(found=False)

    def interrupt(seconds: float) -> None:
        raise KeyboardInterrupt

    transport.bind("DictGet", marker)
    with monkeypatch.context() as patch:
        patch.setattr(
            remote_follow, "time", SimpleNamespace(monotonic=time.monotonic, sleep=interrupt)
        )
        queued = forge.run(code=130)
    assert "fit  started   on Modal" in queued
    assert queued.index("A new image can take minutes") < queued.index("fit  sent      on Modal\n")
    assert "fit  queued    on Modal" in queued
    assert "fit  running" not in queued
    command = (
        f"forge logs one --step fit --output --follow --workspace {runs.workspace} "
        f"--profile {runs.root / 'profile.yaml'} --allow-modal"
    )
    assert queued.count(command) == 1
    assert "does not permit replay" not in queued

    until(lambda: runs.provider.marker(transport.key) is not None)
    started = True
    polls_left = 2

    def release(seconds: float) -> None:
        nonlocal polls_left
        polls_left -= 1
        if polls_left == 0:
            runs.go()
        elif polls_left < 0:
            time.sleep(seconds)

    with monkeypatch.context() as patch:
        patch.setattr(remote_follow, "_FIRST_POLL_SECONDS", 0)
        patch.setattr(
            remote_follow, "time", SimpleNamespace(monotonic=time.monotonic, sleep=release)
        )
        resumed = forge.resume()
    assert resumed.count(command) == 1
    assert "fit  following" in resumed
    assert resumed.count("fit  running   on Modal") == 1
    # Forge cannot say how long the job ran while it was away.
    assert "fit  done\n" in resumed and "reused" not in resumed
    assert re.search(r"Run one succeeded.*, 1 step done\n", resumed)
    assert resumed.index("fit  running") < resumed.index("fit  done")
    assert transport.events.count("FunctionMap") == 1


@pytest.mark.parametrize("call", ["SecretGetOrCreate", "FunctionCreate"])
@pytest.mark.parametrize("name", ["NotFoundError", "InvalidError"])
def test_refused_job_is_no_crash(
    transport: Transport,
    runs: Runs,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    call: str,
    name: str,
) -> None:
    from modal import exception

    Server(transport, runs.provider, monkeypatch)

    def refuse(request: object) -> None:
        raise getattr(exception, name)("there is no such thing")

    transport.bind(call, refuse)
    runs.pipeline(fit=remote("numbers"))
    message = Forge(runs, capsys).run(code=1)
    assert "Modal refused the job. there is no such thing" in message
    assert runs.causes() == [("first", "failed")]
    assert "FunctionMap" not in transport.events


@pytest.mark.parametrize("name", ["NotFoundError", "InvalidError", "AuthError"])
def test_refused_job_is_a_refusal(transport: Transport, project: Project, name: str) -> None:
    from modal import exception

    _bind_submission(transport)

    def refuse(request: object) -> None:
        raise getattr(exception, name)("there is no such thing")

    transport.bind("FunctionCreate", refuse)
    with pytest.raises(ProviderRefused, match="there is no such thing"):
        ModalProvider(PROFILE).submit(_job(project), lambda kind, value: None, print)


def test_expired_login_leaves_the_job_running(
    transport: Transport,
    runs: Runs,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    from modal.exception import AuthError

    server = Server(transport, runs.provider, monkeypatch)
    runs.pipeline(fit=waiting(runs))
    forge = Forge(runs, capsys)

    def refuse(request: object) -> None:
        raise AuthError("the token has expired")

    transport.bind("FunctionGetOutputs", refuse)
    message = forge.run(code=1)
    assert "the token has expired" in message and "can still run and cost money" in message
    assert APP in message
    (attempt,) = runs.attempts()
    assert (attempt.status, attempt.ended_at, attempt.cancel_reason) == ("unknown", None, None)
    transport.bind("FunctionGetOutputs", server._outputs)
    runs.go()
    forge.resume()
    assert runs.causes() == [("first", "succeeded")]
    assert transport.events.count("FunctionMap") == 1


def test_cancel_stops_the_app_of_a_stopped_forge(
    transport: Transport,
    runs: Runs,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    from mivern_forge.compute import remote_follow

    Server(transport, runs.provider, monkeypatch)
    runs.pipeline(fit=waiting(runs))
    forge = Forge(runs, capsys)

    def stop_forge(seconds: float) -> None:
        until(lambda: runs.ran() == 1)
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        clock = SimpleNamespace(sleep=stop_forge, monotonic=time.monotonic)
        patch.setattr(remote_follow, "time", clock)
        assert "go on without Forge and cost money: fit" in forge.run(code=130)
    assert runs.status() != "cancelled"
    forge.cancel()
    assert runs.status() == "cancelled"
    assert transport.app_state == transport.api.APP_STATE_STOPPED
    assert transport.events.count("FunctionMap") == 1
    assert "FunctionCallCancel" in transport.events


_TRAIN_WITH_CHECKPOINT = """
import os
import time
from pathlib import Path

from mivern_forge import complete_checkpoint


def train(volume: str) -> list[str]:
    folder = os.environ.get("FORGE_RESUME_DIR")
    if folder is not None:
        return [str(Path(folder)), Path(folder, "rank-0").read_text()]
    save = Path(os.environ["FORGE_CHECKPOINT_DIR"], "step-1")
    save.mkdir()
    for rank in (0, 1):
        (save / f"rank-{rank}").write_text(f"weights {rank}")
    complete_checkpoint(save)
    while not list(Path(volume).glob("attempts/*/gen-*/checkpoints/step-1/checkpoint.json")):
        time.sleep(0.02)
    raise ValueError("The loss is not a number")
"""


def test_g12_checkpoint_needs_completion_manifest(
    transport: Transport, project: Project, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The worker sends the files before the record, and a second start reads them in the mount."""
    import modal
    from modal.exception import ExecutionError
    from modal_proto import api_pb2 as a

    from mivern_forge.compute import remote_worker
    from mivern_forge.compute.modal import _ModalStartMarkers, _ModalWorkerFiles, upload_files

    volume = tmp_path / "forge-volume"
    volume.mkdir()
    requests: list[list[str]] = []
    lost: list[str] = []

    async def send_blocks(
        specs: Sequence[Any], missing: Sequence[Any], responses: dict[bytes, bytes], *_: object
    ) -> None:
        # The storage of the blocks answers with a token. Here the token is the content itself.
        for item in missing:
            block = specs[item.file_index].blocks[item.block_index]
            with specs[item.file_index].source() as source:
                source.seek(block.start)
                responses[block.contents_sha256] = source.read(block.end - block.start)

    def put(request: api.VolumePutFiles2Request) -> api.VolumePutFiles2Response:
        assert request.volume_id == VOLUME and request.disallow_overwrite_existing_files
        missing = [
            a.VolumePutFiles2Response.MissingBlock(file_index=i, block_index=j, put_url="block")
            for i, file in enumerate(request.files)
            for j, block in enumerate(file.blocks)
            if not block.put_response
        ]
        if missing:
            return a.VolumePutFiles2Response(missing_blocks=missing)
        # The SDK hashes the files at the same time, so their order in a request can differ.
        requests.append(sorted(file.path for file in request.files))
        for file in request.files:
            target = volume / file.path
            assert not target.exists()
            target.parent.mkdir(parents=True, exist_ok=True)
            hidden = target.with_name(f".{target.name}")
            hidden.write_bytes(b"".join(block.put_response for block in file.blocks))
            hidden.rename(target)
        if not lost:
            lost.append(request.files[0].path)
            raise ExecutionError("status 502")
        return a.VolumePutFiles2Response()

    async def list_files(
        request: api.VolumeListFiles2Request,
    ) -> AsyncIterator[api.VolumeListFiles2Response]:
        paths = [path for path in (volume / request.path).rglob("*") if path.is_file()]
        yield a.VolumeListFiles2Response(
            entries=[
                a.FileEntry(
                    path=f"/{path.relative_to(volume)}",
                    type=a.FileEntry.FILE,
                    size=path.stat().st_size,
                )
                for path in paths
            ]
        )

    metadata = a.VolumeMetadata(version=a.VOLUME_FS_VERSION_V2)
    transport.bind(
        "VolumeGetById",
        lambda request: a.VolumeGetByIdResponse(volume_id=VOLUME, metadata=metadata),
    )
    transport.bind("VolumeReload", lambda request: None)
    transport.bind("VolumePutFiles2", put)
    transport.stub.VolumeListFiles2 = SimpleNamespace(unary_stream=list_files)
    monkeypatch.setattr("modal.volume._put_missing_blocks", send_blocks)
    # The transport of this test exists only in this process, so the upload runs here.
    monkeypatch.setattr(
        "mivern_forge.compute.modal.upload_in_process",
        lambda volume_id, files, check: upload_files(modal.Volume.from_id(volume_id), files),
    )
    monkeypatch.setattr(_ModalWorkerFiles, "mount", volume)
    # The SDK downloads content over HTTP, so the check of a saved record reads the folder.
    monkeypatch.setattr(_ModalWorkerFiles, "read", lambda files, path: (volume / path).read_bytes())

    project.write("train_job.py", _TRAIN_WITH_CHECKPOINT)
    step = project.step("train", "train_job.py", inputs={"volume": str(volume)}, replay_safe=True)
    launch = project.launch(step)
    launch = replace(launch, attempt=launch.attempt.model_copy(update={"execution_key": KEY}))
    job = project.build(launch, margin=30)
    for name, content in job.files.items():
        path = tmp_path / "job" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
    monkeypatch.setattr(remote_worker, "_forge_folder", lambda: tmp_path / "job/forge")

    def start() -> None:
        remote_worker.run_attempt(
            job.task,
            _ModalWorkerFiles(VOLUME),
            _ModalStartMarkers("training", create=True),
            CALL,
            clock=lambda: datetime.now(UTC),
            environment={"PATH": os.environ["PATH"]},
        )

    with pytest.raises(remote_worker.AttemptFailed, match="code-failure"):
        start()
    (record,) = volume.glob("attempts/*/gen-*/checkpoints/step-1/checkpoint.json")
    saved = record.parent.relative_to(volume).as_posix()
    generation = saved.removesuffix("/checkpoints/step-1")
    # The answer to the first upload got lost, and a look at the Volume settled it.
    assert requests == [
        [f"{saved}/files/rank-0", f"{saved}/files/rank-1"],
        [f"{saved}/checkpoint.json"],
        [f"{generation}/log.txt"],
        [f"{generation}/outcome.json"],
    ]
    reloads = transport.events.count("VolumeReload")
    assert reloads == 1  # Modal refuses a reload while the step has a file of the mount open.

    start()
    (receipt,) = volume.glob("attempts/*/gen-*/receipt.json")
    body = json.loads(receipt.read_text())["body"]
    assert body["resumed_from"]["path"] == saved
    assert body["resumed_from"]["location"]["kind"] == project.files.kind
    (output,) = volume.glob("attempts/*/gen-*/outputs/*/payload/*")
    assert json.loads(output.read_text()) == [str(volume / saved / "files"), "weights 0"]


def _saved_log_attempt(tmp_path: Path) -> tuple[StateStore, list[str]]:
    profile = tmp_path / "modal.yaml"
    profile.write_text("provider: modal\nvolume: files\nenvironment: training\n")
    state = StateStore(tmp_path)
    state.initialize()
    state.register("run", "key", {}, ["train"], pipeline="test", source={"profile": str(profile)})
    state.begin_run("run")
    state.start_attempt(
        "run",
        "train",
        "task",
        KEY,
        inputs={},
        store=Location("local", None),
        location=Location(
            "modal-volume",
            json.dumps(
                {
                    "environment": "training",
                    "id": VOLUME,
                    "root": "/",
                    "volume": "files",
                },
                sort_keys=True,
            ),
        ),
        adapter="modal",
    )
    state.save_provider_id(KEY, APP_KIND, APP)
    state.save_provider_id(KEY, CALL_KIND, CALL)
    return state, [
        "logs",
        "run",
        "--workspace",
        str(tmp_path),
        "--step",
        "train",
        "--output",
        "--profile",
        str(profile),
        "--allow-modal",
    ]


def test_logs_follow_modal_call_until_saved_attempt_ends(
    transport: Transport,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from modal_proto import api_pb2 as a

    monkeypatch.setattr("mivern_forge.compute.modal._LOG_POLL_SECONDS", 0.01)
    state, command = _saved_log_attempt(tmp_path)
    path = f"attempts/{KEY}/gen-first/log.txt"
    seen: list[str] = []

    def call_from_id(request: api.FunctionCallFromIdRequest) -> api.FunctionCallFromIdResponse:
        assert request.function_call_id == CALL
        return a.FunctionCallFromIdResponse(
            function_call_id=CALL,
            num_inputs=1,
            metadata=a.FunctionCallHandleMetadata(app_id=APP, function_id="fu-1"),
        )

    timestamp = datetime.now(UTC).replace(microsecond=0) - timedelta(seconds=2)

    def info(request: api.FunctionCallGetInfoRequest) -> api.FunctionCallGetInfoResponse:
        assert request.function_call_id == CALL and request.function_id == "fu-1"
        return a.FunctionCallGetInfoResponse(
            info=a.FunctionCallInfo(total_inputs=1, created_at=timestamp.timestamp() - 1)
        )

    def count(request: api.AppCountLogsRequest) -> api.AppCountLogsResponse:
        assert request.app_id == APP and request.function_call_id == CALL
        response = a.AppCountLogsResponse()
        bucket = response.buckets.add(stdout_logs=3)
        bucket.bucket_start_at.FromDatetime(timestamp)
        return response

    def logs(request: api.AppFetchLogsRequest) -> api.AppFetchLogsResponse:
        assert request.app_id == APP and request.function_call_id == CALL
        first = not seen
        seen.append("fetch")
        line = a.TaskLogs(data="started\n", function_call_id=CALL, timestamp=timestamp.timestamp())
        items = [line]
        if first:
            state.fail_attempt("run", "train", KEY, "failed")
            assert state.finish_run("run", error="failed") == "failed"
        if not first:
            # Identical log entries can share a timestamp. They are distinct from a replay
            # of the initial entry that was already shown on an earlier poll.
            items.extend(
                [
                    line,
                    a.TaskLogs(
                        data="last line\n", function_call_id=CALL, timestamp=timestamp.timestamp()
                    ),
                ]
            )
        return a.AppFetchLogsResponse(batches=[a.TaskLogsBatch(items=items)])

    async def files(
        request: api.VolumeListFiles2Request,
    ) -> AsyncIterator[api.VolumeListFiles2Response]:
        assert request.volume_id == VOLUME and request.path == f"attempts/{KEY}"
        yield a.VolumeListFiles2Response(
            entries=[a.FileEntry(path=f"/{path}", type=a.FileEntry.FILE)]
        )

    transport.bind("FunctionCallFromId", call_from_id)
    transport.bind("FunctionCallGetInfo", info)
    transport.bind("AppCountLogs", count)
    transport.bind("AppFetchLogs", logs)
    transport.stub.VolumeListFiles2 = SimpleNamespace(unary_stream=files)
    with controller_lock(tmp_path, run_id="run"):
        assert main([*command, "--follow"]) == 0
    captured = capsys.readouterr()
    assert captured.out == "started\nstarted\nlast line\n"
    assert "This attempt of step train ended: failed" in captured.err
    assert f"The complete log is in the Modal Volume at {path}" in captured.err
    assert len(seen) == 2
    assert "VolumeGetFile2" not in transport.events


def test_logs_reads_only_the_ended_attempt_volume_log(
    transport: Transport,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    from modal_proto import api_pb2 as a

    state, command = _saved_log_attempt(tmp_path)
    state.fail_attempt("run", "train", KEY, "failed")
    state.finish_run("run", error="failed")
    path = f"attempts/{KEY}/gen-first/log.txt"

    async def files(
        request: api.VolumeListFiles2Request,
    ) -> AsyncIterator[api.VolumeListFiles2Response]:
        assert request.volume_id == VOLUME and request.path == f"attempts/{KEY}"
        yield a.VolumeListFiles2Response(
            entries=[a.FileEntry(path=f"/{path}", type=a.FileEntry.FILE)]
        )

    def read(request: api.VolumeGetFile2Request) -> api.VolumeGetFile2Response:
        assert request.volume_id == VOLUME and request.path == path
        return a.VolumeGetFile2Response(len=0)

    transport.stub.VolumeListFiles2 = SimpleNamespace(unary_stream=files)
    transport.bind("VolumeGetFile2", read)
    assert main(command[:-3]) == 1
    assert "add --profile FILE --allow-modal" in capsys.readouterr().err
    profile = Path(command[-2])
    good = profile.read_text()
    profile.write_text(good.replace("volume: files", "volume: other"))
    assert main(command) == 1
    assert "the profile names the Volume 'other'" in capsys.readouterr().err
    assert transport.events == []
    profile.write_text(good)
    assert main(command) == 0
    assert transport.events == ["VolumeGetOrCreate", "VolumeGetFile2"]


@dataclass
class _CallLog:
    """The log of a call as the SDK gives it, one page or error for each read."""

    pages: list[list[tuple[float, str]] | Exception]
    since: list[datetime | None]
    on_first_read: Callable[[], object] = lambda: None

    def fetch(self, *, since: datetime | None = None) -> Iterator[SimpleNamespace]:
        if not self.since:
            self.on_first_read()
        self.since.append(since)
        page = self.pages.pop(0)
        if isinstance(page, Exception):
            raise page
        for seconds, message in page:
            stamp = _LOG_START + timedelta(seconds=seconds)
            yield SimpleNamespace(timestamp=stamp, message=message, source="stdout", context_ids=[])


_LOG_START = datetime(2026, 1, 1, tzinfo=UTC)


@pytest.fixture
def call_log(monkeypatch: pytest.MonkeyPatch) -> _CallLog:
    import modal

    log = _CallLog([], [])
    monkeypatch.setattr(modal.FunctionCall, "from_id", lambda call: SimpleNamespace(logs=log))
    monkeypatch.setattr("mivern_forge.compute.modal._LOG_POLL_SECONDS", 0.001)
    monkeypatch.setattr("mivern_forge.compute.modal._LOG_RETRY_SECONDS", 0.004)
    return log


def _read_log(log: _CallLog, *, notes: list[str] | None = None) -> str:
    output: list[bytes] = []
    note = (notes if notes is not None else []).append
    # The attempt ends before the last read.
    read_call_log(CALL, output.append, watching=lambda: len(log.pages) > 1, note=note)
    return b"".join(output).decode()


def test_call_log_shows_late_and_equal_entries_once(call_log: _CallLog) -> None:
    call_log.pages = [
        [(0, "a"), (50, "c"), (50, "c")],
        [(0, "a"), (30, "late"), (50, "c"), (50, "c"), (51, "d")],
        [(30, "late"), (50, "c"), (50, "c"), (50, "c"), (51, "d")],
    ]
    assert _read_log(call_log) == "acclatedc"
    window = timedelta(seconds=30)
    assert call_log.since == [
        None,
        _LOG_START + timedelta(seconds=50) - window,
        _LOG_START + timedelta(seconds=51) - window,
    ]


def test_call_log_goes_on_after_lost_connections(call_log: _CallLog) -> None:
    from modal.exception import ResourceExhaustedError, ServiceError

    call_log.pages = [
        ServiceError("gone"),
        [(0, "a")],
        ResourceExhaustedError("too many requests"),
        ServiceError("gone"),
        [(0, "a"), (1, "b")],
    ]
    notes: list[str] = []
    assert _read_log(call_log, notes=notes) == "ab"
    assert notes == ["Modal does not answer. Forge keeps trying"]

    call_log.pages = [[(0, "a")], ServiceError("gone")]
    notes.clear()
    assert _read_log(call_log, notes=notes) == "a"
    assert notes == ["Modal does not answer. The last lines can be missing"]


def test_call_log_ends_on_refusals_and_when_nothing_was_read(call_log: _CallLog) -> None:
    from modal.exception import AuthError, NotFoundError, ServiceError

    for error, reported, message in (
        (AuthError("login expired"), ProviderRefused, "login expired"),
        (NotFoundError("no such call"), ValueError, f"Cannot read the log of Modal call {CALL}"),
    ):
        call_log.pages = [[(0, "a")], error, [(1, "b")]]
        with pytest.raises(reported, match=message):
            _read_log(call_log)
    call_log.pages = [ServiceError("gone"), ServiceError("gone")]
    with pytest.raises(ProviderUnavailable):
        _read_log(call_log)


@pytest.fixture
def volume_logs(monkeypatch: pytest.MonkeyPatch) -> dict[str, bytes]:
    files: dict[str, bytes] = {}
    listed = SimpleNamespace(
        list=lambda root: {path: len(data) for path, data in files.items()}, read=files.get
    )
    monkeypatch.setattr(
        "mivern_forge.cli_logs.open_saved_storage",
        lambda target, location, label: SimpleNamespace(files=listed),
    )
    return files


def test_logs_without_a_controller_shows_the_whole_call_log(
    tmp_path: Path, call_log: _CallLog, volume_logs: object, capsys: pytest.CaptureFixture[str]
) -> None:
    state, command = _saved_log_attempt(tmp_path)
    for options in ([], ["--follow"]):
        call_log.pages = [[(0, "a\n"), (1, "b\n")]]
        assert main([*command, *options]) == 0
        captured = capsys.readouterr()
        assert captured.out == "a\nb\n"
        assert ("No Forge process follows this run" in captured.err) is bool(options)
    run = Workspace(tmp_path).run("run")
    assert run.status == "interrupted"
    stream = StringIO()
    write_log_commands(Terminal(stream, color=False), run, str(tmp_path))
    assert "forge logs run --step train --output --workspace" in stream.getvalue()
    assert "--follow" not in stream.getvalue()


@pytest.mark.parametrize("generations", [0, 2])
def test_logs_name_what_is_left_of_an_ended_job(
    tmp_path: Path,
    call_log: _CallLog,
    volume_logs: dict[str, bytes],
    capsys: pytest.CaptureFixture[str],
    generations: int,
) -> None:
    state, command = _saved_log_attempt(tmp_path)
    paths = [f"attempts/{KEY}/gen-{number}/log.txt" for number in range(generations)]
    volume_logs.update(dict.fromkeys(paths, b"output"))
    volume_logs[f"attempts/{KEY}/gen-0/work/log.txt"] = b"a file of the step"

    def end() -> None:
        state.fail_attempt("run", "train", KEY, "failed")
        assert state.finish_run("run", error="failed") == "failed"

    # The attempt ends during the first read, so one more read follows.
    call_log.on_first_read = end
    call_log.pages = [[(0, "a\n")], [(0, "a\n"), (1, "b\n")]]
    with controller_lock(tmp_path, run_id="run"):
        assert main([*command, "--follow"]) == 0
    captured = capsys.readouterr()
    assert captured.out == "a\nb\n"
    hint = f"modal app logs {APP} --function-call {CALL}"
    for path in paths:
        assert path in captured.err
    assert (hint in captured.err) is not bool(paths)
    assert main(command) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    for path in paths:
        assert path in captured.err
    assert (hint in captured.err) is not bool(paths)


def test_logs_read_only_the_accepted_generation(
    tmp_path: Path,
    call_log: _CallLog,
    volume_logs: dict[str, bytes],
    capsys: pytest.CaptureFixture[str],
) -> None:
    state, command = _saved_log_attempt(tmp_path)
    identity = AttemptIdentity(
        run_id="run", step="train", result_key="0" * 64, execution_key=KEY, generation="second"
    )
    outcome = identity.model_dump(mode="json")
    call_log.on_first_read = lambda: state.fail_attempt(
        "run", "train", KEY, "failed", outcome=outcome
    )
    call_log.pages = [[(0, "a\n")], [(0, "a\n")]]
    volume_logs[f"attempts/{KEY}/gen-first/log.txt"] = b"first\n"
    with controller_lock(tmp_path, run_id="run"):
        assert main([*command, "--follow"]) == 0
    captured = capsys.readouterr()
    assert captured.out == "a\n"
    assert "The saved log.txt is gone" in captured.err
    assert "The complete log" not in captured.err
    volume_logs[f"attempts/{KEY}/gen-second/log.txt"] = b"second\n"
    assert main(command) == 0
    assert capsys.readouterr().out == "second\n"


def test_logs_name_the_logs_of_the_other_nodes(
    tmp_path: Path,
    call_log: _CallLog,
    volume_logs: dict[str, bytes],
    capsys: pytest.CaptureFixture[str],
) -> None:
    state, command = _saved_log_attempt(tmp_path)
    identity = AttemptIdentity(
        run_id="run", step="train", result_key="0" * 64, execution_key=KEY, generation="second"
    )
    outcome = identity.model_dump(mode="json")
    call_log.on_first_read = lambda: state.fail_attempt(
        "run", "train", KEY, "failed", outcome=outcome
    )
    call_log.pages = [[(0, "a\n")], [(0, "a\n"), (1, "[node 1] b\n")]]
    root = f"attempts/{KEY}"
    names = ["nodes/1/log.txt", "nodes/2/log.txt", "nodes/2/report.json", "work/nodes/1/log.txt"]
    volume_logs.update({f"{root}/gen-second/{name}": b"other\n" for name in names})
    volume_logs[f"{root}/gen-first/nodes/3/log.txt"] = b"an older start\n"
    note = (
        "The logs of nodes 1, 2 are in the Modal Volume at "
        f"{root}/gen-second/nodes/<node>/log.txt.\n"
    )
    with controller_lock(tmp_path, run_id="run"):
        assert main([*command, "--follow"]) == 0
    captured = capsys.readouterr()
    assert captured.out == "a\n[node 1] b\n"
    assert "The saved log.txt is gone" in captured.err and f"forge: {note}" in captured.err

    # Node 0 has saved no log, and the others have.
    assert main(command) == 1
    assert note.removesuffix(".\n") in capsys.readouterr().err
    volume_logs[f"{root}/gen-second/log.txt"] = b"main\n"
    assert main(command) == 0
    captured = capsys.readouterr()
    assert (captured.out, captured.err) == ("main\n", f"forge: {note}")


def test_followed_logs_do_not_call_the_log_of_node_0_complete(
    tmp_path: Path,
    call_log: _CallLog,
    volume_logs: dict[str, bytes],
    capsys: pytest.CaptureFixture[str],
) -> None:
    state, command = _saved_log_attempt(tmp_path)
    call_log.on_first_read = lambda: state.fail_attempt("run", "train", KEY, "failed")
    call_log.pages = [[(0, "a\n")], [(0, "a\n")]]
    folder = f"attempts/{KEY}/gen-first"
    volume_logs.update({f"{folder}/{name}": b"a\n" for name in ("log.txt", "nodes/1/log.txt")})
    with controller_lock(tmp_path, run_id="run"):
        assert main([*command, "--follow"]) == 0
    errors = capsys.readouterr().err
    assert f"The log of node 0 is in the Modal Volume at {folder}/log.txt" in errors
    assert f"The log of node 1 is in the Modal Volume at {folder}/nodes/1/log.txt" in errors
    assert "The complete log" not in errors


def test_logs_say_when_the_step_started_another_attempt(
    tmp_path: Path, call_log: _CallLog, volume_logs: object, capsys: pytest.CaptureFixture[str]
) -> None:
    state, command = _saved_log_attempt(tmp_path)

    def start_again() -> None:
        state.fail_attempt("run", "train", KEY, "the machine is gone")
        state.start_attempt(
            "run", "train", "task", "train-2", inputs={}, store=Location("local", '{"path":"."}')
        )

    call_log.on_first_read = start_again
    call_log.pages = [[(0, "a\n")], [(0, "a\n")]]
    with controller_lock(tmp_path, run_id="run"):
        assert main([*command, "--follow"]) == 0
    assert "The step started a new attempt." in capsys.readouterr().err


def test_ctrl_c_during_a_log_request_ends_the_view(
    transport: Transport, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _, command = _saved_log_attempt(tmp_path)

    async def interrupted(request: api.FunctionCallFromIdRequest) -> None:
        os.kill(os.getpid(), signal.SIGINT)
        await asyncio.wait_for(asyncio.Event().wait(), timeout=30)

    transport.stub.FunctionCallFromId = interrupted
    with controller_lock(tmp_path, run_id="run"):
        assert main([*command, "--follow"]) == 130
    captured = capsys.readouterr()
    assert f"The step goes on. → forge cancel run --workspace {tmp_path} stops it" in captured.err
    assert Workspace(tmp_path).run("run").steps["train"].status == "running"


def test_build_locked_image_with_modal_sdk(transport: Transport) -> None:
    from modal_proto import api_pb2 as a

    from mivern_forge.compute.locked_image import UV_IMAGE
    from mivern_forge.compute.modal_image import _build

    _bind_submission(transport)
    commands: list[str] = []

    def create_app(request: api.AppCreateRequest) -> api.AppCreateResponse:
        assert request.description == "forge-image-build"
        assert request.environment_name == "training"
        assert request.app_state == a.APP_STATE_EPHEMERAL
        return a.AppCreateResponse(app_id=APP)

    def create_image(request: api.ImageGetOrCreateRequest) -> api.ImageGetOrCreateResponse:
        commands.extend(request.image.dockerfile_commands)
        assert not request.image.secret_ids
        return a.ImageGetOrCreateResponse(
            image_id="im-built",
            result=a.GenericResult(status=a.GenericResult.GENERIC_STATUS_SUCCESS),
        )

    async def no_output(request: object, **kwargs: object) -> AsyncIterator[object]:
        yield a.TaskLogsBatch(app_done=True)

    transport.bind("AppCreate", create_app)
    transport.bind("AppPublish", lambda request: a.AppPublishResponse())
    transport.bind("ImageGetOrCreate", create_image)
    transport.stub.AppGetLogs = SimpleNamespace(unary_stream=no_output)
    base = f"python:3.12.13-slim-bookworm@sha256:{'a' * 64}"
    assert _build(base, 'lock-version = "1.0"\ncreated-by = "test"\n', "training") == "im-built"
    assert f"FROM {base}" in commands
    assert f"COPY --from={UV_IMAGE} /uv /usr/local/bin/uv" in commands
    # The live builder refused "uv:<version>@sha256:...", a tag beside a digest.
    assert re.fullmatch(r"ghcr\.io/astral-sh/uv@sha256:[a-f0-9]{64}", UV_IMAGE)
    assert "COPY pylock.toml /opt/forge/pylock.toml" in commands
    assert (
        "RUN uv pip install --system --reinstall --no-deps --only-binary :all: "
        "--compile-bytecode -r /opt/forge/pylock.toml"
    ) in commands
    assert transport.mounted == {"/pylock.toml"}
    assert not any("Function" in event for event in transport.events)


def test_submit_uses_the_prebuilt_image(transport: Transport, project: Project) -> None:
    from modal_proto import api_pb2 as a

    from mivern_forge.compute.modal_image import IMAGE_KIND

    _bind_submission(transport)
    image_id = "im-prebuilt"

    def from_id(request: api.ImageFromIdRequest) -> api.ImageFromIdResponse:
        assert request.image_id == image_id
        return a.ImageFromIdResponse(image_id=image_id)

    def define(request: api.FunctionCreateRequest) -> api.FunctionCreateResponse:
        assert request.function.image_id == image_id
        return _created(request.function)

    transport.bind("ImageFromId", from_id)
    transport.bind("FunctionCreate", define)
    transport.bind(
        "FunctionMap",
        lambda request: a.FunctionMapResponse(
            function_call_id=CALL, pipelined_inputs=[a.FunctionPutInputsResponseItem()]
        ),
    )
    job = _job(project)
    job = replace(
        job,
        request=job.request.model_copy(update={"image": "locked:" + "a" * 64}),
        image_id=image_id,
    )
    ids: dict[str, str] = {}
    ModalProvider(PROFILE).submit(job, ids.__setitem__, print)
    assert ids == {APP_KIND: APP, IMAGE_KIND: image_id, CALL_KIND: CALL}
    assert "ImageGetOrCreate" not in transport.events
