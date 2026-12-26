"""The supervisor of a rented machine, as the process that Vast.ai starts, on loopback servers."""

from __future__ import annotations

import ast
import hashlib
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import time
import zipfile
from collections.abc import Callable, Iterator, Mapping
from contextlib import suppress
from datetime import timedelta
from pathlib import Path

import pytest
import vast_site
from r2_standin import KEY_ID, SECRET, Fault, R2StandIn
from test_r2_worker import LOCATION, PARENT, R2Project, project, r2  # noqa: F401 - two fixtures
from test_remote_worker import until
from test_vast_worker import full_pipe as full_pipe
from vast_standin import Fault as VastFault
from vast_standin import VastStandIn, serve_vast

from mivern_forge.compute import vast_supervisor
from mivern_forge.compute.r2 import R2Location
from mivern_forge.compute.r2_access import WorkerAccess
from mivern_forge.compute.r2_credentials import SignedKey
from mivern_forge.compute.remote import FORGE_FOLDER, RemoteTask
from mivern_forge.compute.steps import StepLaunch
from mivern_forge.compute.vast_job import (
    SupervisorJob,
    WorkerError,
    _supervisor_source,
    bundle_path,
    error_path,
    pack_bundle,
    supervisor_arguments,
)
from mivern_forge.compute.vast_worker import live_folder

pytest.importorskip("boto3")

CONTAINER_KEY = "c0a7" * 16
FAKE_KEY = "fake-attempt"
SECRET_WORKER = "a-secret-key-of-the-worker"
# A worker in place of the real one, for what only a broken one does.
_FAKE = """
import os, signal, subprocess, sys, time
from pathlib import Path

folder = Path(sys.argv[1])


def main():
    (folder / "worker.pid").write_text(str(os.getpid()))
{body}
"""


class Machine:
    """A rented machine, whose container is one process of this machine and its children."""

    def __init__(self, folder: Path, storage: R2StandIn, vast: VastStandIn) -> None:
        self.r2, self.vast = storage, vast
        self.files = R2Location(LOCATION, PARENT)
        self.tmp = folder / "machine"
        self.folder = self.tmp / "forge-job"
        self.tmp.mkdir()
        site = folder / "site"
        site.mkdir()
        shutil.copyfile(vast_site.__file__, site / "sitecustomize.py")
        self.instance = vast.add_instance("forge-label")
        self.key = FAKE_KEY
        self.job: SupervisorJob | None = None
        self.processes: list[subprocess.Popen[bytes]] = []
        nowhere = "http://127.0.0.1:9"
        self.environment = {
            "PATH": os.pathsep.join((str(Path(sys.executable).parent), "/usr/bin", "/bin")),
            "PYTHONPATH": str(site),
            "TMPDIR": str(self.tmp),
            "CONTAINER_API_KEY": CONTAINER_KEY,
            "CONTAINER_ID": str(self.instance),
            "FORGE_VAST_URL": vast.endpoint,
            vast_site.R2: storage.endpoint,
            # A mistake in a test must not reach Vast.ai.
            "HTTPS_PROXY": nowhere,
            "https_proxy": nowhere,
        }

    def give(self, bundle: bytes, key: str, **settings: object) -> SupervisorJob:
        """Upload a bundle and describe it, as Forge does before it rents the machine."""
        self.key = key
        self.files.upload({bundle_path(key): bundle})
        hour = timedelta(hours=1)
        values: dict[str, object] = {
            "bundle_url": self.files.sign_url("GET", bundle_path(key), hour),
            "bundle_sha256": hashlib.sha256(bundle).hexdigest(),
            "error_url": self.files.sign_url("PUT", error_path(key), hour),
            "start_by": time.time() + 60,
            "deadline": time.time() + 120,
            "max_duration": 60.0,
            "retry_seconds": 0.1,
            **settings,
        }
        self.job = SupervisorJob.model_validate(values)
        self.environment["FORGE_JOB"] = self.job.encoded()
        return self.job

    def give_step(
        self,
        steps: R2Project,
        launch: StepLaunch,
        *,
        key: SignedKey | None = None,
        **settings: object,
    ) -> None:
        job, access = steps.build(launch, margin=5), steps.access(launch)
        if key is not None:
            access = access.model_copy(update={"write": key})
        limits = RemoteTask.model_validate_json(job.task).limits
        times = {
            "start_by": limits.start_by.timestamp(),
            "deadline": limits.deadline.timestamp(),
            "max_duration": limits.max_duration,
        }
        self.give(pack_bundle(job, access), launch.attempt.execution_key, **(times | settings))
        self.access = access

    def give_fake(self, body: str, **settings: object) -> None:
        """Give the machine a worker that runs these lines."""
        lines = "".join(f"    {line}\n" for line in body.splitlines())
        key = SignedKey(
            access_key_id="i" * 32, secret_access_key=SECRET_WORKER, session_token="t" * 40
        )
        access = WorkerAccess(bucket=LOCATION, execution_key=FAKE_KEY, write=key, read=None)
        package = f"{FORGE_FOLDER}/mivern_forge"
        files = {
            f"{package}/__init__.py": b"",
            f"{package}/compute/__init__.py": b"",
            f"{package}/compute/vast_worker.py": _FAKE.format(body=lines).encode(),
        }
        self.give(_pack(files, access), FAKE_KEY, **settings)

    def start(self, stdout: int | None = None) -> subprocess.Popen[bytes]:
        with (self.tmp / "output.txt").open("ab") as output:
            process = subprocess.Popen(
                supervisor_arguments(),
                env=self.environment,
                stdin=subprocess.DEVNULL,
                stdout=output if stdout is None else stdout,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        self.processes.append(process)
        return process

    def end(self) -> None:
        """Kill the supervisor, as the end of its container does."""
        for process in self.processes:
            process.kill()
            process.wait()

    def destroyed(self) -> None:
        """Wait until Vast.ai has no such machine any more."""
        until(lambda: self.instance not in self.vast.instances)

    def run(self) -> str:
        """Run the machine until it is destroyed, and return its output."""
        self.start()
        self.destroyed()
        self.end()
        return self.output

    @property
    def output(self) -> str:
        return (self.tmp / "output.txt").read_text(errors="replace")

    @property
    def error(self) -> WorkerError | None:
        content = self.files.read(error_path(self.key))
        return None if content is None else WorkerError.model_validate_json(content)

    @property
    def message(self) -> str:
        assert self.error is not None, self.output
        assert self.error.instance == str(self.instance)
        return self.error.message

    def worker(self) -> int:
        """Wait for a fake worker, and return the ID of its process."""
        path = self.folder / "worker.pid"
        until(lambda: path.is_file() and path.read_text() != "")
        return int(path.read_text())

    def texts(self) -> str:
        """Return all that somebody without a key can read: every saved file and the output."""
        saved = {
            name: stored.data.decode(errors="replace")
            for name, stored in self.r2.objects.items()
            if not name.endswith("/job.zip")
        }
        return self.output + "".join(saved.values())


def _pack(files: Mapping[str, bytes], access: WorkerAccess) -> bytes:
    from types import SimpleNamespace
    from typing import Any, cast

    return pack_bundle(cast(Any, SimpleNamespace(files=files, task="{}")), access)


def alive(process: int) -> bool:
    try:
        os.kill(process, 0)
    except ProcessLookupError:
        return False
    return True


@pytest.fixture
def machine(tmp_path: Path, r2: R2StandIn) -> Iterator[Machine]:  # noqa: F811 - a fixture
    folder = tmp_path / "vast"
    folder.mkdir()
    with serve_vast() as vast:
        vast.key = CONTAINER_KEY
        machine = Machine(folder, r2, vast)
        try:
            yield machine
        finally:
            machine.end()
            # The end of a container ends its other processes too. Their arguments name the folder.
            subprocess.run(("pkill", "-KILL", "-f", str(machine.folder)))


def test_the_arguments_survive_a_shell_and_old_syntax() -> None:
    arguments = supervisor_arguments()
    assert arguments[:2] == ("python3", "-c")
    assert re.fullmatch(r"[\w ,;.()'+/=]+", arguments[2])
    assert sum(map(len, arguments)) < 4000
    ast.parse(_supervisor_source(), feature_version=(3, 7))


def test_a_step_runs_and_the_machine_ends(project: R2Project, machine: Machine) -> None:  # noqa: F811
    launch = project.launch(project.step("look", inputs={"folder": str(project.shared)}))
    machine.give_step(project, launch)
    machine.run()
    value = project.value(launch)
    assert isinstance(value, dict) and value["environment"]["FORGE_EXECUTION_KEY"]
    hidden = {"CONTAINER_API_KEY", "FORGE_JOB", "FORGE_VAST_URL"}
    assert not hidden & value["environment"].keys()
    assert machine.error is None
    assert (machine.folder.stat().st_mode & 0o777) == 0o700
    assert ((machine.folder / "access.json").stat().st_mode & 0o777) == 0o600

    # The pieces have what the worker printed, without the lines of the supervisor.
    folder = live_folder(launch.attempt.execution_key)
    pieces = sorted(machine.files.list(folder))
    assert [path.rpartition("/")[2] for path in pieces] == ["000001.txt"]
    text = (machine.files.read(pieces[0]) or b"").decode()
    assert "step file loads" in text and "has a saved result" in text
    assert text in machine.output

    assert machine.job is not None and machine.access.read is None
    secrets = [CONTAINER_KEY, SECRET, KEY_ID, machine.job.bundle_url, machine.job.error_url]
    secrets += [machine.job.encoded(), *machine.access.write.model_dump().values()]
    secrets += ["X-Amz-", "CONTAINER_API_KEY", "FORGE_JOB", "FORGE_VAST_URL"]
    texts = machine.texts()
    assert [secret for secret in secrets if secret in texts] == []


def test_a_failed_step_has_its_outcome_and_no_error_file(
    project: R2Project,  # noqa: F811
    machine: Machine,
) -> None:
    launch = project.launch(project.step("fail"))
    machine.give_step(project, launch)
    machine.run()
    assert project.classes(launch) == ["code-failure"]
    assert machine.error is None


def test_a_worker_that_r2_refuses_leaves_the_error_file(
    project: R2Project,  # noqa: F811
    machine: Machine,
) -> None:
    launch = project.launch(project.step("fail"))
    key = project.access(launch).write
    wrong = key.model_copy(update={"secret_access_key": "0" * 64})
    machine.give_step(project, launch, key=wrong)
    machine.run()
    assert project.classes(launch) == []
    assert machine.message == "The worker ended with status 1"
    assert machine.error is not None and "R2 refused" in machine.error.output
    assert key.session_token not in machine.texts()


def test_the_worker_ends_a_step_at_its_limit_before_the_supervisor(
    project: R2Project,  # noqa: F811
    machine: Machine,
) -> None:
    launch = project.launch(project.waiting(), max_duration=9.0)
    # The worker keeps 5 of the 9 seconds for the files.
    machine.give_step(project, launch, grace_seconds=5.0)
    machine.run()
    assert project.classes(launch) == ["timed-out"]
    assert machine.error is None
    assert not any(alive(child) for child in project.children())


@pytest.mark.parametrize("job", [None, "", "no base64!", "bm8ganNvbg==", "W10=", "e30="])
def test_a_missing_or_damaged_job_ends_the_machine(machine: Machine, job: str | None) -> None:
    if job is not None:
        machine.environment["FORGE_JOB"] = job
    output = machine.run()
    assert "The worker did not start." in output
    assert not machine.folder.joinpath("worker.txt").exists()


@pytest.mark.parametrize("name", ["CONTAINER_API_KEY", "CONTAINER_ID"])
def test_a_machine_without_a_key_runs_its_job_and_leaves(machine: Machine, name: str) -> None:
    del machine.environment[name]
    machine.give_fake("print('the job runs', flush=True)\nos._exit(0)")
    assert machine.start().wait(30) == 1
    assert "the job runs" in machine.output
    assert "cannot destroy itself" in machine.output
    assert machine.vast.requests == []


def test_a_full_disk_ends_the_machine(machine: Machine) -> None:
    machine.give_fake("os._exit(0)")
    machine.environment[vast_site.FILE_BYTES] = "0"
    machine.run()
    assert machine.message == f"The worker did not start. {os.strerror(27)}"


def test_a_disk_that_is_full_after_the_download_ends_the_machine(machine: Machine) -> None:
    # The file is larger than the bundle that holds it.
    machine.give_fake("os._exit(0)  " + "#" * 100_000)
    machine.environment[vast_site.FILE_BYTES] = "50000"
    machine.run()
    assert machine.message == f"The worker did not start. {os.strerror(27)}"
    assert (machine.folder / "job.zip").stat().st_size > 0


def _old_pythons() -> list[str]:
    """Return a folder with an older python3 of this machine, such as the one of macOS."""
    command = ("/usr/bin/python3", "-c", "import sys; sys.exit(sys.version_info >= (3, 11))")
    try:
        return ["/usr/bin"] if subprocess.run(command, capture_output=True).returncode == 0 else []
    except OSError:
        return []


@pytest.mark.parametrize("folder", ["", *_old_pythons()])
def test_an_old_python_says_so_and_ends_the_machine(machine: Machine, folder: str) -> None:
    machine.give_fake("os._exit(0)")
    if folder:
        machine.environment["PATH"] = folder
        del machine.environment["PYTHONPATH"]
    else:
        machine.environment[vast_site.PYTHON] = "3.8.10"
    machine.run()
    pattern = r"The worker did not start\. Forge needs Python 3\.11 .* image is 3\.(\d+)\.\d+"
    found = re.fullmatch(pattern, machine.message)
    assert found is not None and int(found[1]) < 11


def test_a_clock_that_is_ahead_ends_the_machine_at_once(machine: Machine) -> None:
    machine.give_fake("os._exit(0)", start_by=time.time() - 3600, deadline=time.time() - 3000)
    machine.run()
    assert "max_queue_time is over by the clock of this machine" in machine.message


def test_a_jump_of_the_clock_ends_no_job(machine: Machine) -> None:
    clock = machine.tmp / "clock"
    clock.write_text("0")
    machine.environment[vast_site.CLOCK] = str(clock)
    machine.give_fake(
        "while not (folder / 'go').exists():\n    time.sleep(0.02)\nos._exit(0)",
        max_duration=60.0,
        grace_seconds=0.5,
    )
    machine.start()
    worker = machine.worker()
    for offset in (7200, -7200):
        clock.write_text(str(offset))
        time.sleep(0.7)
        assert alive(worker)
    (machine.folder / "go").touch()
    machine.destroyed()
    assert machine.error is None


def test_a_clock_that_is_behind_gives_no_more_than_the_limit(machine: Machine) -> None:
    machine.give_fake(
        "time.sleep(600)",
        start_by=time.time() + 9000,
        deadline=time.time() + 9999,
        max_duration=0.5,
        grace_seconds=0.5,
    )
    machine.run()
    assert "did not end in time" in machine.message


@pytest.mark.parametrize(
    ("saved", "expected"),
    [(None, 65), ("940", 5), ("100", 5), ("980", 45), ("2000", 65), ("nonsense", 65), ("", 65)],
)
def test_a_second_start_has_the_time_that_is_left(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, saved: str | None, expected: float
) -> None:
    monkeypatch.setattr(time, "time", lambda: 1000.0)
    path = tmp_path / "started"
    if saved is not None:
        path.write_text(saved)
    job = {"deadline": 1060, "max_duration": 60, "grace_seconds": 5}
    assert vast_supervisor.time_left(job, path) == expected


def test_a_restarted_container_goes_on_with_its_bundle(
    project: R2Project,  # noqa: F811
    machine: Machine,
) -> None:
    launch = project.launch(project.waiting(replay_safe=True))
    machine.give_step(project, launch)
    first = machine.start()
    until(lambda: project.ran() == 1)
    first.kill()
    first.wait()
    (child,) = project.children()
    machine.r2.requests.clear()

    machine.start()
    until(lambda: project.ran() == 2)
    project.go()
    machine.destroyed()
    assert project.value(launch) == 1
    assert not [key for _, key in machine.r2.requests if key.endswith("job.zip")]
    until(lambda: not alive(child))


def test_a_second_start_needs_no_new_copy_and_no_empty_folder(tmp_path: Path) -> None:
    bundle = tmp_path / "job.zip"
    with zipfile.ZipFile(bundle, "w") as content:
        content.writestr("access.json", "{}")
    # A write would fail here, as on a disk that the first start has filled.
    bundle.chmod(0o400)
    digest = hashlib.sha256(bundle.read_bytes()).hexdigest()
    job = {"fetch_seconds": 5, "start_by": time.time() + 5, "bundle_sha256": digest}
    vast_supervisor.fetch(job, bundle)

    # The step can leave a folder that nobody can empty.
    locked = tmp_path / "tmp" / "locked"
    locked.mkdir(parents=True)
    (locked / "file").touch()
    locked.chmod(0o500)
    try:
        vast_supervisor.start(tmp_path).wait()
    finally:
        locked.chmod(0o700)


def test_a_start_after_the_end_only_destroys_the_machine_again(
    project: R2Project,  # noqa: F811
    machine: Machine,
) -> None:
    launch = project.launch(project.waiting())
    project.go()
    machine.give_step(project, launch)
    machine.run()
    machine.vast.instances[machine.instance] = {}
    machine.run()
    assert project.ran() == 1
    assert project.value(launch) == 1
    assert machine.error is None


def test_processes_that_the_worker_leaves_do_not_hold_up_the_end(machine: Machine) -> None:
    machine.give_fake(
        "child = subprocess.Popen(['sleep', '60'], start_new_session=True)\n"
        "(folder / 'child').write_text(str(child.pid))\n"
        "os._exit(0)"
    )
    machine.run()
    child = int((machine.folder / "child").read_text())
    assert alive(child)
    os.kill(child, signal.SIGKILL)
    assert machine.error is None


@pytest.mark.parametrize("ignores", [False, True])
def test_a_worker_that_hangs_is_stopped(machine: Machine, ignores: bool) -> None:
    line = "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n" if ignores else ""
    machine.give_fake(
        f"{line}time.sleep(600)", max_duration=0.5, grace_seconds=0.5, stop_seconds=0.5
    )
    machine.run()
    assert "did not end in time" in machine.message
    assert not alive(machine.worker())


def test_the_supervisor_leaves_the_worker_its_whole_time(machine: Machine) -> None:
    machine.give_fake("time.sleep(1.5)\nos._exit(3)", max_duration=1.0, grace_seconds=3.0)
    machine.run()
    assert machine.error is None


def test_a_broken_worker_says_why_without_a_secret(machine: Machine) -> None:
    machine.give_fake(
        "import json\n"
        "url = 'https://account.r2.example/bucket/key?X-Amz-Signature=5ec2e7'\n"
        "print('first line', 'x' * 9000, file=sys.stderr)\n"
        "print('env', dict(os.environ), file=sys.stderr)\n"
        "print((folder / 'access.json').read_text(), url, file=sys.stderr)\n"
        "raise ModuleNotFoundError(\"No module named 'boto3'\")"
    )
    machine.run()
    assert machine.message == "The worker ended with status 1"
    assert machine.error is not None
    assert "No module named 'boto3'" in machine.error.output
    assert "[removed]" in machine.error.output and "first line" not in machine.error.output
    texts = machine.texts()
    for secret in (SECRET_WORKER, "i" * 32, "t" * 40, "5ec2e7", CONTAINER_KEY, "FORGE_JOB"):
        assert secret not in texts


@pytest.mark.parametrize(
    ("faults", "message"),
    [
        ([Fault("GetObject")] * 2, None),
        ([Fault("GetObject", "after", status=0, code="", cut=100)] * 2, None),
        ([Fault("GetObject", status=503, code="SlowDown")] * 2, None),
        (
            [Fault("GetObject", status=403, code="AccessDenied")],
            "refused to send the job. HTTP 403",
        ),
        ([Fault("GetObject")] * 99, "It did not get the job. RemoteDisconnected"),
    ],
)
def test_a_download_is_repeated_until_it_is_refused_or_too_late(
    machine: Machine, faults: list[Fault], message: str | None
) -> None:
    machine.give_fake("os._exit(0)", fetch_seconds=1.0)
    machine.r2.faults = faults
    machine.run()
    machine.r2.faults = []
    if message is None:
        assert machine.error is None
    else:
        assert message in machine.message


def test_a_bundle_with_other_content_does_not_run(machine: Machine) -> None:
    machine.give_fake("os._exit(0)", fetch_seconds=0.5, bundle_sha256="0" * 64)
    machine.run()
    assert "Its content is damaged" in machine.message
    assert not (machine.folder / "job").exists()


def _stopped(machine: Machine, when: Callable[[], bool]) -> None:
    process = machine.start()
    until(when)
    process.send_signal(signal.SIGTERM)
    sent = time.monotonic()
    machine.destroyed()
    # Docker kills a container 10 seconds after the signal.
    assert time.monotonic() - sent < 9


def test_a_signal_during_the_download_ends_the_machine(machine: Machine) -> None:
    machine.give_fake("os._exit(0)")
    machine.r2.pause = 1.0
    machine.r2.requests.clear()
    _stopped(machine, lambda: bool(machine.r2.requests))
    machine.r2.pause = 0.0
    assert not (machine.folder / "worker.pid").exists()


@pytest.mark.parametrize("ignores", [False, True])
def test_a_signal_reaches_the_worker_and_ends_the_machine(machine: Machine, ignores: bool) -> None:
    line = "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n" if ignores else ""
    machine.give_fake(f"{line}(folder / 'ready').touch()\ntime.sleep(600)")
    _stopped(machine, lambda: (machine.folder / "ready").exists())
    assert machine.message == "Something else stopped the container"
    assert not alive(machine.worker())


def test_a_signal_leaves_little_time_for_the_error_file(machine: Machine) -> None:
    with socket.create_server(("127.0.0.1", 0)) as silent:
        machine.give_fake(
            "(folder / 'ready').touch()\ntime.sleep(600)",
            error_url=f"http://127.0.0.1:{silent.getsockname()[1]}/",
            retry_seconds=10,
        )
        _stopped(machine, lambda: (machine.folder / "ready").exists())
    assert "The error file was not saved. TimeoutError" in machine.output


def test_a_signal_while_the_worker_is_stopped_shortens_its_time(machine: Machine) -> None:
    machine.give_fake(
        "def stop(*_):\n"
        "    (folder / 'told').touch()\n"
        "signal.signal(signal.SIGTERM, stop)\n"
        "while True:\n    time.sleep(1)",
        max_duration=0.2,
        grace_seconds=0.5,
        stop_seconds=600,
    )
    _stopped(machine, lambda: (machine.folder / "told").exists())


def test_a_signal_during_the_error_file_ends_the_machine(machine: Machine) -> None:
    machine.give_fake("os._exit(1)")
    machine.r2.faults = [Fault("PutObject")] * 99
    before = machine.r2.count("PutObject")
    _stopped(machine, lambda: machine.r2.count("PutObject") > before)


def test_a_signal_during_the_end_asks_again_at_once(machine: Machine) -> None:
    machine.give_fake("os._exit(0)")
    machine.vast.faults = [VastFault("destroy", status=429)]
    # The next request would come 5 seconds after the refusal.
    process = machine.start()
    until(lambda: "HTTP 429" in machine.output)
    process.send_signal(signal.SIGTERM)
    sent = time.monotonic()
    machine.destroyed()
    assert time.monotonic() - sent < 3


def test_the_real_worker_saves_its_outcome_after_a_signal(
    project: R2Project,  # noqa: F811
    machine: Machine,
) -> None:
    launch = project.launch(project.waiting())
    machine.give_step(project, launch)
    _stopped(machine, lambda: project.ran() == 1)
    assert project.classes(launch) == ["infrastructure-failure"]
    assert "The provider stopped the worker" in project.outcomes(launch)[0].message
    assert not any(alive(child) for child in project.children())


@pytest.mark.parametrize(
    "fault", [VastFault("destroy"), VastFault("destroy", status=500), VastFault("destroy", "after")]
)
def test_the_supervisor_asks_until_the_machine_is_gone(machine: Machine, fault: VastFault) -> None:
    machine.give_fake("os._exit(0)")
    machine.vast.faults = [fault]
    machine.start()
    until(lambda: machine.vast.count("destroy") >= 2)
    assert machine.instance not in machine.vast.instances


def test_a_key_that_may_not_destroy_stops_the_machine(machine: Machine) -> None:
    machine.give_fake("os._exit(0)")
    machine.vast.faults = [VastFault("destroy", status=403)]
    machine.start()
    until(lambda: machine.vast.count("destroy") >= 2)
    assert machine.vast.count("stop") == 1


def test_an_output_that_nobody_reads_does_not_hold_up_the_end(
    machine: Machine, full_pipe: int
) -> None:
    machine.give_fake("os._exit(1)")
    machine.start(stdout=full_pipe)
    machine.destroyed()
    assert machine.message == "The worker ended with status 1"


def test_an_output_that_nobody_reads_costs_no_live_log(
    project: R2Project,  # noqa: F811
    machine: Machine,
    full_pipe: int,
) -> None:
    launch = project.launch(project.step("look", inputs={"folder": str(project.shared)}))
    machine.give_step(project, launch)
    machine.start(stdout=full_pipe)
    machine.destroyed()
    pieces = machine.files.list(live_folder(launch.attempt.execution_key))
    text = b"".join(machine.files.read(path) or b"" for path in sorted(pieces)).decode()
    assert "step file loads" in text and "has a saved result" in text


def test_a_worker_that_ends_at_once_is_not_missed(tmp_path: Path) -> None:
    with zipfile.ZipFile(tmp_path / "job.zip", "w") as bundle:
        bundle.writestr("access.json", "{}")
    worker = vast_supervisor.start(tmp_path)
    # A new process makes Python collect those whose object is gone.
    until(lambda: b"Z" in subprocess.check_output(("ps", "-o", "stat=", "-p", str(worker.pid))))
    started = time.monotonic()
    problem = vast_supervisor.follow({"stop_seconds": 1}, worker, 30)
    assert problem == "The worker ended with status 1"
    assert time.monotonic() - started < 5


def test_a_request_ends_although_the_library_takes_its_alarm(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def urlopen(*_: object, timeout: float) -> None:
        with suppress(OSError):  # As socket.create_connection with the first address.
            time.sleep(5)
        time.sleep(5)

    monkeypatch.setattr(vast_supervisor, "urlopen", urlopen)
    before = signal.signal(signal.SIGALRM, vast_supervisor.on_signal)
    started = time.monotonic()
    try:
        with pytest.raises(TimeoutError):
            vast_supervisor.request("GET", "http://127.0.0.1:9", 0.2)
    finally:
        signal.signal(signal.SIGALRM, before)
    assert time.monotonic() - started < 3
    assert signal.getitimer(signal.ITIMER_REAL) == (0, 0)


def test_the_messages_of_the_job_hide_its_addresses() -> None:
    job = SupervisorJob(
        bundle_url="https://secret-one", bundle_sha256="0" * 64, error_url="https://secret-two",
        start_by=1.0, deadline=2.0, max_duration=1.0,
    )  # fmt: skip
    assert "secret" not in repr(job)
    assert json.loads(job.model_dump_json())["error_url"] == "https://secret-two"
