"""The files of a worker in R2, with the real wrapper and a loopback server. Nothing reaches R2."""

from __future__ import annotations

import base64
import importlib
import json
import os
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Barrier, Thread
from typing import cast

import pytest
from pydantic import ValidationError
from r2_standin import BUCKET, KEY_ID, SECRET, Fault, R2StandIn, serve_r2
from remote_fakes import FakeFiles
from test_remote_worker import Project

from mivern_forge.compute import r2_objects
from mivern_forge.compute.r2 import R2Location
from mivern_forge.compute.r2_access import WorkerAccess, _sign, sign_worker_access
from mivern_forge.compute.r2_credentials import SECRET_ACCESS_KEY_ENV, ParentKey, SignedKey
from mivern_forge.compute.r2_objects import R2Bucket, R2Objects
from mivern_forge.compute.r2_worker import R2StartMarkers, R2WorkerFiles
from mivern_forge.compute.records import CheckpointRef, Receipt, StartMarker, encode_record
from mivern_forge.compute.remote import (
    FORGE_FOLDER,
    ProviderRefused,
    ProviderUnavailable,
    RemoteTask,
)
from mivern_forge.compute.steps import StepLaunch
from mivern_forge.pipeline.artifacts import ArtifactRef

pytest.importorskip("boto3")

ACCOUNT = "0123456789abcdef0123456789abcdef"
LOCATION = R2Bucket(account=ACCOUNT, bucket=BUCKET, root="training")
PARENT = ParentKey(KEY_ID, SECRET)
PART = 100_000


class R2Project(Project):
    """A project whose workers are processes of this machine with their files in R2."""

    def __init__(self, folder: Path, server: R2StandIn) -> None:
        super().__init__(folder)
        self.server = server
        self.folder = folder
        # The helpers of the base class need only what every file location has.
        self.files = cast(FakeFiles, R2Location(LOCATION, PARENT))

    def task(self, launch: StepLaunch) -> RemoteTask:
        return RemoteTask.model_validate_json(self.build(launch).task)

    def access(self, launch: StepLaunch) -> WorkerAccess:
        return sign_worker_access(self.task(launch), LOCATION, PARENT, now=datetime.now(UTC))

    def prepare(self, launch: StepLaunch) -> Path:
        """Unpack the job of an attempt on its worker."""
        worker = self.folder / "workers" / launch.attempt.execution_key
        job = self.build(launch)
        for name, content in job.files.items():
            path = worker / "job" / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(content)
        (worker / "tmp").mkdir()
        (worker / "task.json").write_text(job.task, encoding="utf-8")
        (worker / "access.json").touch(mode=0o600)
        (worker / "access.json").write_text(self.access(launch).model_dump_json())
        return worker

    def start(self, worker: Path) -> subprocess.CompletedProcess[str]:
        """Run the wrapper to its end."""
        script = Path(__file__).with_name("r2_worker_process.py")
        return subprocess.run(
            (sys.executable, str(script), str(worker), self.server.endpoint, str(PART)),
            cwd=worker / "tmp",
            env={
                "PATH": os.environ["PATH"],
                "TMPDIR": str(worker / "tmp"),
                "PYTHONPATH": str(worker / "job" / FORGE_FOLDER),
            },
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=100,
        )

    def run(self, launch: StepLaunch) -> Receipt:
        ended = self.start(self.prepare(launch))
        assert ended.returncode == 0, ended.stdout
        return self.receipt(launch)


def _input(path: str) -> ArtifactRef:
    return ArtifactRef(
        artifact_id="a" * 64, manifest_sha256="a" * 64, kind="json", contract="x/v1", path=path
    )


@pytest.fixture
def r2(monkeypatch: pytest.MonkeyPatch) -> Iterator[R2StandIn]:
    monkeypatch.setattr(r2_objects, "_PART_BYTES", PART)
    with serve_r2() as server:
        monkeypatch.setattr(R2Bucket, "endpoint", server.endpoint)
        yield server


@pytest.fixture
def project(r2: R2StandIn, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[R2Project]:
    for name in ("HF_TOKEN", "HUGGING_FACE_HUB_TOKEN", SECRET_ACCESS_KEY_ENV):
        monkeypatch.delenv(name, raising=False)
    project = R2Project(tmp_path, r2)
    monkeypatch.syspath_prepend(str(project.root))
    # A test of another file can leave its own helper in this process.
    monkeypatch.delitem(sys.modules, "helper", raising=False)
    before = set(sys.modules)
    importlib.invalidate_caches()
    yield project
    for name in set(sys.modules) - before:
        module = getattr(sys.modules[name], "__file__", None)
        if module is not None and Path(module).is_relative_to(tmp_path):
            del sys.modules[name]


def test_signature_is_the_one_of_cloudflare() -> None:
    """The values are the output of createTempCredentials, run once with Node 26.14 and jose 5.9.6.

    The function is on https://developers.cloudflare.com/r2/examples/authenticate-r2-temp-credentials/.
    The one change is that iat and exp have fixed values. The keys are made up.
    """
    issued = datetime.fromtimestamp(1798000000, UTC)
    signed = _sign(
        R2Bucket(account=ACCOUNT, bucket="forge-files"),
        ParentKey("0a1b2c3d4e5f60718293a4b5c6d7e8f9", "5ec2e7" * 10 + "abcd"),
        ("GetObject", "HeadObject", "ListObjectsV2"),
        ("training/attempts/earlier/", "training/copies/größe/"),
        issued,
        issued + timedelta(hours=1),
    )
    assert signed.access_key_id == "0a1b2c3d4e5f60718293a4b5c6d7e8f9"
    assert signed.secret_access_key == (
        "12f829d4e0fbc4fea1b1f987cc21fd01276b3038935472e4dd4b7afc74a547a0"
    )
    assert signed.session_token == (
        "and0L2V5SmhiR2NpT2lKSVV6STFOaUlzSW5SNWNDSTZJa3BYVkNKOS5leUppZFdOclpYUWlPaUptYjNKblpTMW"
        "1hV3hsY3lJc0ltRmpkR2x2Ym5NaU9sc2lSMlYwVDJKcVpXTjBJaXdpU0dWaFpFOWlhbVZqZENJc0lreHBjM1JQ"
        "WW1wbFkzUnpWaklpWFN3aWNHRjBhSE1pT25zaWNISmxabWw0VUdGMGFITWlPbHNpZEhKaGFXNXBibWN2WVhSMF"
        "pXMXdkSE12WldGeWJHbGxjaThpTENKMGNtRnBibWx1Wnk5amIzQnBaWE12WjNMRHRzT2ZaUzhpWFN3aWIySnFa"
        "V04wVUdGMGFITWlPbHRkZlN3aWMzVmlJam9pTURFeU16UTFOamM0T1dGaVkyUmxaakF4TWpNME5UWTNPRGxoWW"
        "1Oa1pXWWlMQ0pwYzNNaU9pSXdZVEZpTW1NelpEUmxOV1kyTURjeE9ESTVNMkUwWWpWak5tUTNaVGhtT1NJc0lt"
        "RjFaQ0k2SWpBeE1qTTBOVFkzT0RsaFltTmtaV1l3TVRJek5EVTJOemc1WVdKalpHVm1Mbkl5TG1Oc2IzVmtabX"
        "hoY21WemRHOXlZV2RsTG1OdmJTSXNJbWxoZENJNk1UYzVPREF3TURBd01Dd2laWGh3SWpveE56azRNREF6TmpB"
        "d2ZRLkRjTDhTMGRkR0NoNlgzcDJZbGlueWhZT0htSURIczd2d0U4OUpfcTVRUFE="
    )


def _scope(key: SignedKey | None) -> tuple[list[str], list[str], int]:
    assert key is not None
    jwt = base64.b64decode(key.session_token).decode().removeprefix("jwt/")
    claims = json.loads(base64.urlsafe_b64decode(jwt.split(".")[1] + "=="))
    assert claims["paths"]["objectPaths"] == []
    return claims["actions"], claims["paths"]["prefixPaths"], claims["exp"]


def test_keys_cover_the_files_of_the_attempt_only(project: R2Project) -> None:
    first = project.launch(project.step("numbers"))
    assert project.access(first).read is None

    ref = _input("artifacts/aa")
    launch = project.launch(project.reader("total"), {"values": ref})
    chosen = CheckpointRef(
        location=launch.checkpoints.location, path="attempts/old/gen-1/checkpoints/c"
    )
    task = project.task(launch)
    task = task.model_copy(
        update={
            "inputs": {"values": ref, "again": ref},
            "request": task.request.model_copy(update={"resume_checkpoint": chosen}),
            "checkpoints": task.checkpoints.model_copy(update={"earlier_attempts": ("before",)}),
        }
    )
    access = sign_worker_access(task, LOCATION, PARENT, now=datetime.now(UTC))
    ends = int((task.limits.deadline + timedelta(minutes=10)).timestamp())
    reads = ["GetObject", "HeadObject", "ListObjectsV2"]
    assert _scope(access.read) == (
        reads,
        [
            "training/artifacts/aa/",
            "training/attempts/before/",
            "training/attempts/old/gen-1/checkpoints/c/",
        ],
        ends,
    )
    actions, prefixes, expires = _scope(access.write)
    assert (prefixes, expires) == ([f"training/attempts/{launch.attempt.execution_key}/"], ends)
    assert set(actions) - set(reads) == {
        "PutObject",
        "CreateMultipartUpload",
        "UploadPart",
        "CompleteMultipartUpload",
        "AbortMultipartUpload",
    }


def test_keys_have_limits(project: R2Project) -> None:
    task = project.task(project.launch(project.step("numbers")))
    now = task.limits.deadline + timedelta(minutes=10) - timedelta(days=7)
    sign_worker_access(task, LOCATION, PARENT, now=now)
    with pytest.raises(ValueError, match="at most 7 days. Lower max_queue_time or max_duration"):
        sign_worker_access(task, LOCATION, PARENT, now=now - timedelta(seconds=1))

    def reading(count: int) -> RemoteTask:
        refs = {f"i{number}": _input(f"artifacts/{number:064}") for number in range(count)}
        return task.model_copy(update={"inputs": refs})

    sign_worker_access(reading(300), LOCATION, PARENT, now=datetime.now(UTC))
    with pytest.raises(ValueError, match="reads 1000 folders in R2.*Join some of its inputs"):
        sign_worker_access(reading(1000), LOCATION, PARENT, now=datetime.now(UTC))


def test_secrets_stay_out_of_messages(project: R2Project, monkeypatch: pytest.MonkeyPatch) -> None:
    launch = project.launch(project.step("numbers"))
    access = project.access(launch)
    secrets = [SECRET, access.write.secret_access_key, access.write.session_token]
    # The harness and an adapter write the keys on purpose. The key of the user is not among them.
    assert SECRET not in access.model_dump_json()
    shown = [repr(access), str(access), repr(PARENT), project.build(launch).task]
    document = access.model_dump()
    document["write"].pop("session_token")
    for broken in (document, {**document, "write": secrets[1]}):
        with pytest.raises(ValidationError) as error:
            WorkerAccess.model_validate(broken)
        shown.append(str(error.value))
    with pytest.raises(ProviderRefused) as refused:
        R2WorkerFiles(access, project.folder).read("artifacts/other")
    shown.append(str(refused.value))
    with pytest.raises(ProviderRefused) as denied:
        R2Objects(LOCATION, access.write).read("artifacts/other")
    assert denied.value.__cause__ is denied.value.__context__ is None
    shown.append(str(denied.value))
    # Pydantic shortens a value in its message, so look for the start of each secret.
    assert not [text for text in shown for secret in (*secrets, KEY_ID) if secret[:12] in text]

    monkeypatch.setenv(SECRET_ACCESS_KEY_ENV, SECRET)
    project.write(
        "helper.py", f"KEY = '{SECRET}'\n\n\ndef add(a: int, b: int) -> int:\n    return a\n"
    )
    with pytest.raises(ValueError, match=f"helper.py holds the value of {SECRET_ACCESS_KEY_ENV}"):
        project.build(project.launch(project.step("numbers")))


def test_r2_refuses_what_a_key_does_not_cover(project: R2Project, tmp_path: Path) -> None:
    launch = project.launch(project.step("numbers"))
    own = f"attempts/{launch.attempt.execution_key}"
    project.files.upload({f"{own}/a": b"x", f"{own}0/a": b"x", "artifacts/a": b"x"})
    objects = R2Objects(LOCATION, project.access(launch).write)
    assert objects.list(own) == {f"{own}/a": 1}
    assert objects.read(f"{own}/a") == b"x" and objects.read(f"{own}/b") is None
    refused: list[tuple[str, Callable[[], object]]] = [
        ("GetObject", lambda: objects.read("artifacts/a")),
        ("GetObject", lambda: objects.read(f"{own}0/a")),
        ("ListObjectsV2", lambda: objects.list("attempts")),
        ("HeadObject", lambda: objects.download({"artifacts/a": tmp_path / "a"})),
        ("PutObject", lambda: objects.upload({"artifacts/b": b"x"})),
        ("CreateMultipartUpload", lambda: objects.upload({"b": b"x" * (PART + 1)}, overwrite=True)),
        ("DeleteObject", lambda: objects.remove(f"{own}/a")),
    ]
    for action, call in refused:
        with pytest.raises(ProviderRefused, match=f"{action} in bucket '{BUCKET}'.*does not cover"):
            call()
    task = project.task(launch)
    past = task.limits.model_copy(update={"deadline": datetime.now(UTC) - timedelta(minutes=11)})
    task = task.model_copy(update={"limits": past})
    late = sign_worker_access(task, LOCATION, PARENT, now=past.deadline - timedelta(hours=1))
    with pytest.raises(ProviderRefused, match="ExpiredRequest. The credentials have expired"):
        R2Objects(LOCATION, late.write).read(f"{own}/a")


def _marker(launch: StepLaunch, generation: str) -> StartMarker:
    return StartMarker(
        run_id=launch.attempt.run_id,
        step=launch.attempt.step,
        result_key=launch.attempt.result_key,
        generation=generation,
        started_at=datetime.now(UTC),
        provider_job_id="instance-1",
    )


def test_one_start_adds_the_marker(project: R2Project) -> None:
    launch = project.launch(project.step("numbers"))
    access, key = project.access(launch), launch.attempt.execution_key
    path = f"training/attempts/{key}/start.json"
    markers = [_marker(launch, f"g{number}") for number in range(8)]
    found: list[StartMarker | None] = []
    together = Barrier(len(markers))

    def claim(marker: StartMarker) -> None:
        mine = R2StartMarkers(access)
        together.wait(20)
        found.append(mine.claim(key, marker))

    threads = [Thread(target=claim, args=(marker,)) for marker in markers]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(30)
    (winner,) = {marker.generation for marker in found if marker is not None}
    assert len(found) == len(markers) and None not in found
    assert project.server.objects[path].data == encode_record(markers[int(winner[1:])])

    project.server.objects[path] = replace(project.server.objects[path], data=b"{")
    assert R2StartMarkers(access).claim(key, markers[0]) is None


def test_marker_without_an_answer(project: R2Project) -> None:
    launch = project.launch(project.step("numbers"))
    access, key = project.access(launch), launch.attempt.execution_key
    mine, faults = _marker(launch, "g1"), project.server.faults
    faults[:] = [Fault("PutObject")] * 3
    assert R2StartMarkers(access).claim(key, mine) is None
    # R2 keeps the marker, and every answer is lost.
    faults[:] = [Fault("PutObject", "after")] * 3
    assert R2StartMarkers(access).claim(key, mine) == mine
    assert not faults
    faults[:] = [Fault("GetObject")] * 3
    with pytest.raises(ProviderUnavailable):
        R2StartMarkers(access).claim(key, _marker(launch, "g2"))
    assert R2StartMarkers(access).claim(key, _marker(launch, "g2")) == mine


def test_worker_keeps_read_only_copies(project: R2Project) -> None:
    launch = project.launch(
        project.reader("total"),
        {"values": _input("artifacts/a")},
    )
    own = f"attempts/{launch.attempt.execution_key}/log.txt"
    large = bytes(range(256)) * 1000
    project.files.upload({"artifacts/a/x": large, "artifacts/a/y/z": b"", own: b"log"})
    worker = project.folder / "worker"
    (worker / "r2-files").mkdir(parents=True)
    (worker / "r2-files/old").write_text("of an earlier start")
    files = R2WorkerFiles(project.access(launch), worker)
    files.fetch(())
    assert list(files.mount.iterdir()) == []

    paths = ("artifacts/a/x", "artifacts/a/y/z", own)
    files.fetch(paths[:1])
    files.fetch(paths)
    assert [(files.mount / path).read_bytes() for path in paths] == [large, b"", b"log"]
    assert {(files.mount / path).stat().st_mode & 0o777 for path in paths} == {0o444}
    for folder in (files.mount, files.mount / "artifacts/a", files.mount / "artifacts/a/y"):
        with pytest.raises(PermissionError):
            (folder / "new").touch()
    count = len(project.server.requests)
    files.fetch(paths)
    assert len(project.server.requests) == count
    with pytest.raises(FileNotFoundError):
        files.fetch(("artifacts/a/missing",))
    project.server.faults = [Fault("HeadObject", status=503, code="ServiceUnavailable")] * 3
    with pytest.raises(ProviderUnavailable):
        files.fetch(("artifacts/a/new",))
    project.files.upload({"artifacts/a/new": b"x"})
    files.fetch(("artifacts/a/new",))

    class Stop(Exception):
        pass

    def check() -> None:
        raise Stop

    with pytest.raises(Stop):
        files.fetch(paths, check)
    project.files.upload({"artifacts/a/newer": b"x"})
    calls = iter((None, Stop))

    def check_during_the_download() -> None:
        if (stop := next(calls, Stop)) is not None:
            raise stop

    with pytest.raises(Stop):
        files.fetch(("artifacts/a/newer",), check_during_the_download)
    assert next(calls, None) is None and not (files.mount / "artifacts/a/newer").exists()
    with pytest.raises(Stop):
        files.upload({f"{own}.2": b"x"}, check)
    with pytest.raises(FileExistsError):
        files.upload({own: b"other"})


def test_step_on_a_worker_with_r2(project: R2Project) -> None:
    receipt, first = project.input()
    launch = project.launch(
        project.reader("total", extra=4), {"values": receipt.outputs["result"].ref}
    )
    worker = project.prepare(launch)
    # The wrapper sends an upload again whose answer is lost.
    project.server.faults = [Fault("PutObject", "after")]
    ended = project.start(worker)
    assert ended.returncode == 0, ended.stdout
    assert project.value(launch) == 7
    (saved,) = project.receipts(launch)
    names = {path.rpartition("/")[2] for path in project.files.list(saved.directory)}
    assert {"receipt.json", "log.txt", "artifact.json"} <= names
    # The record comes after all files that it describes.
    writes = [key for action, key in project.server.requests if action == "PutObject"]
    assert writes[-1] == f"training/{saved.directory}/receipt.json"

    # The provider starts the instance again after the end. The copies of the first start are there.
    before = dict(project.server.objects)
    again = project.start(worker)
    assert again.returncode == 0 and "has a saved result" in again.stdout
    assert project.server.objects == before
    assert receipt == project.receipt(first)


def test_step_does_not_get_the_keys(project: R2Project) -> None:
    launch = project.launch(project.step("look", inputs={"folder": str(project.shared)}))
    worker = project.prepare(launch)
    ended = project.start(worker)
    assert ended.returncode == 0, ended.stdout
    value = project.value(launch)
    assert isinstance(value, dict) and value["environment"]["FORGE_EXECUTION_KEY"]
    access = WorkerAccess.model_validate_json((worker / "access.json").read_bytes())
    everything = [ended.stdout, json.dumps(value)]
    everything += [
        stored.data.decode(errors="replace") for stored in project.server.objects.values()
    ]
    for secret in (SECRET, KEY_ID, access.write.secret_access_key, access.write.session_token):
        assert not any(secret in text for text in everything)


def test_g13_mistake_with_an_input_stays_on_the_worker(project: R2Project) -> None:
    receipt, _ = project.input()
    before = dict(project.server.objects)
    inputs = {"values": receipt.outputs["result"].ref}

    vandal = project.launch(project.reader("vandal"), inputs)
    project.run(vandal)
    assert project.value(vandal) == ["PermissionError"] * 4

    # This step makes the file writable first, as a step that runs as root can write without that.
    launch = project.launch(project.reader("change_input"), inputs)
    assert project.start(project.prepare(launch)).returncode != 0
    assert project.receipts(launch) == []
    (outcome,) = project.outcomes(launch)
    assert (outcome.outcome_class, outcome.input) == ("input-corrupt", "values")
    assert outcome.message.startswith("Input values failed its check.")

    after = project.server.objects
    assert {key: after[key] for key in before} == before
    own = tuple(f"training/attempts/{run.attempt.execution_key}/" for run in (vandal, launch))
    assert all(key.startswith(own) for key in after.keys() - before.keys())


_TRAINING = """
import os
from pathlib import Path

from mivern_forge.compute.checkpoints import complete_checkpoint


def train() -> int:
    if folder := os.environ.get("FORGE_RESUME_DIR"):
        return Path(folder, "weights").stat().st_size
    save = Path(os.environ["FORGE_CHECKPOINT_DIR"], "one")
    save.mkdir()
    (save / "weights").write_bytes(b"w" * 250_000)
    complete_checkpoint(save)
    raise ValueError("The machine is too small")
"""


def test_second_attempt_resumes_from_the_first(project: R2Project) -> None:
    project.write("training.py", _TRAINING)
    step = project.step("train", "training.py")
    first = project.launch(step)
    assert project.start(project.prepare(first)).returncode != 0
    assert project.classes(first) == ["code-failure"]
    assert project.server.count("CompleteMultipartUpload") == 1

    second = project.launch(step)
    source = second.checkpoints.model_copy(
        update={"earlier_attempts": (first.attempt.execution_key,)}
    )
    second = replace(second, checkpoints=source)
    receipt = project.run(second)
    assert project.value(second) == 250_000
    assert receipt.resumed_from is not None
    assert receipt.resumed_from.path.startswith(f"attempts/{first.attempt.execution_key}/")


def test_damaged_and_missing_inputs(project: R2Project) -> None:
    receipt, _ = project.input()
    ref = receipt.outputs["result"].ref
    (payload,) = project.files.list(f"{ref.path}/payload")
    stored = project.server.objects.pop(f"training/{payload}")

    def outcome() -> tuple[str, str | None]:
        launch = project.launch(project.reader("mark"), {"values": ref})
        assert project.start(project.prepare(launch)).returncode != 0
        (found,) = project.outcomes(launch)
        return found.outcome_class, found.input

    assert outcome() == ("infrastructure-failure", None)
    project.server.objects[f"training/{payload}"] = replace(stored, data=b"[1,3]")
    assert outcome() == ("input-corrupt", "values")


def test_start_without_the_right_to_read_its_input(project: R2Project) -> None:
    receipt, _ = project.input()
    launch = project.launch(project.reader("mark"), {"values": receipt.outputs["result"].ref})
    worker = project.prepare(launch)
    access = project.access(launch)
    wrong = access.model_copy(update={"read": access.write})
    (worker / "access.json").write_text(wrong.model_dump_json())
    started = time.monotonic()
    assert project.start(worker).returncode != 0
    (outcome,) = project.outcomes(launch)
    assert outcome.outcome_class == "infrastructure-failure"
    # A refusal is neither a missing file nor an outage, so nothing repeats the request.
    assert "ProviderRefused" in outcome.message and "does not cover" in outcome.message
    assert time.monotonic() - started < 60
