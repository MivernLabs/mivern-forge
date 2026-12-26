"""A provider of remote compute that runs on this machine, for tests.

It keeps everything in one folder, so a second Forge process can follow the jobs of the first. Each
job has a supervisor process, which plays the provider, and one process per container. A container
runs the real wrapper with the Forge package that the job brought along.

A request for several nodes gets one container per node, which start as one cluster. As in the probe
on Modal, a killed container ends the whole cluster, and a restart has new IDs. An error on a node
other than 0 ends only that node, and the call shows nothing of it.

    volume/            the file location
    markers/           the start markers
    jobs/<call ID>/    the files, containers and result of one job
    control.json       what a test wants to go wrong
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import sys
import time
import uuid
from collections.abc import Callable, Iterable, Mapping, Sequence
from contextlib import AbstractContextManager, suppress
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Literal
from unittest.mock import patch

from pydantic import JsonValue
from pytest import MonkeyPatch
from remote_file_guard import FileGuard

from mivern_forge.compute import targets
from mivern_forge.compute.local import LocalLaunch, ProcessGroup, process_group
from mivern_forge.compute.modal import ModalVolume
from mivern_forge.compute.profile import ModalProfile
from mivern_forge.compute.provider_rules import _LOCATIONS, require_location_rules
from mivern_forge.compute.records import (
    ComputeRecord,
    StartMarker,
    Topology,
    read_record,
    write_atomic,
    write_record,
)
from mivern_forge.compute.remote import (
    FORGE_FOLDER,
    Content,
    JobStatus,
    Note,
    ProviderRefused,
    ProviderUnavailable,
    RemoteJob,
    RemoteTarget,
    SaveId,
)
from mivern_forge.pipeline.artifacts import relative_path

APP_KIND = "fake-app"
CALL_KIND = "fake-call"
# A supervisor ends its containers and itself after this time, whatever the test does.
_LIFETIME = 120
_POLL = 0.02


class Control(ComputeRecord):
    """What a test wants to go wrong. A change applies to running jobs too."""

    # Calls that get no answer, such as "status", "worker-upload" or "claim".
    silent: tuple[str, ...] = ()
    # Calls that the provider refuses, as after a login expired.
    refused: tuple[str, ...] = ()
    # Lose the answer of ``submit`` before or after the provider has started the job.
    drop_submit: Literal["before-call", "after-call"] | None = None
    # How many seconds a file stays hidden, by the end of its path. None hides it until a change.
    delays: dict[str, float | None] = {}
    # Keep only half of each uploaded file whose path ends like this.
    truncate: str | None = None
    # Save all or the first half of the files of each upload of a worker, and lose the answer.
    lose_upload_answer: Literal["all", "half"] | None = None
    # Remove all but one file of a folder at a request for the whole folder, and lose the answer.
    lose_remove_answer: bool = False
    # Keep an upload of a worker waiting while one of its paths has this text.
    hold_upload: str | None = None
    # A file in the mount of a worker that gives an error to its reader, by the end of its path.
    unreadable: str | None = None
    unmounted_files: bool = False
    worker_list_failures: dict[str, int] = {}
    worker_list_delays: dict[str, float] = {}
    worker_read_failures: dict[str, int] = {}
    hold_fetch: str | None = None
    hidden_from_mount: str | None = None
    # Refuse to upload each file whose path ends like this.
    refuse: str | None = None
    settle_seconds: float | None = 0
    hidden_from_lookup: bool = False
    extra_matches: tuple[str, ...] = ()
    result_lost: bool = False
    # What the clock of a worker shows, in seconds from the real time.
    clock_offset: float = 0
    # Keep a job in the queue.
    hold_start: bool = False
    # Keep a container alive after its wrapper has ended.
    hold_end: bool = False
    # Take the requests to stop a job, and let it go on.
    ignore_cancel: bool = False
    # How often the provider starts a killed container again.
    restarts: int = 0
    # How long the other nodes of a cluster go on after one was killed.
    cluster_end_delay: float = 0
    # The nodes that go on when the provider ends their cluster.
    surviving_nodes: tuple[int, ...] = ()
    # What the wrapper uses for its 5 seconds between two looks and its 30 seconds after a failure.
    look_seconds: float = 0.1
    # The only node of a cluster that ``hold_fetch`` and ``hold_upload`` stop. None stops them all.
    held_node: int | None = None
    failure_wait: float = 1
    # The time limit for each container. The limits of the job apply without it.
    function_timeout: float | None = None
    # Variables that the image sets.
    environment: dict[str, str] = {}


class _Job(ComputeRecord):
    app: str
    execution_key: str
    timeout: float
    nodes: int


class _Result(ComputeRecord):
    status: Literal["succeeded", "failed", "timed_out", "cancelled"]
    detail: str


def _control(root: Path) -> Control:
    return Control.model_validate_json((root / "control.json").read_bytes())


def _answer(root: Path, call: str) -> Control:
    control = _control(root)
    if call in control.silent:
        raise ProviderUnavailable(f"The fake provider does not answer {call}")
    if call in control.refused:
        raise ProviderRefused(f"The fake provider refuses {call}")
    return control


# The start of the name of a file that is still being written. An output can have other dot files.
_UNFINISHED = ".unfinished-"


def _visible(root: Path, control: Control) -> dict[str, Path]:
    """Return the files that have shown up, by their path in the file location."""
    volume = root / "volume"
    found = {}
    for file in sorted(volume.rglob("*")):
        if file.name.startswith(_UNFINISHED) or not file.is_file():
            continue
        path = file.relative_to(volume).as_posix()
        delays = [delay for end, delay in control.delays.items() if path.endswith(end)]
        if all(d is not None and time.time() >= file.stat().st_mtime + d for d in delays):
            found[path] = file
    return found


def _upload(root: Path, control: Control, files: Mapping[str, Content], overwrite: bool) -> None:
    volume = root / "volume"
    for path in files:
        if control.refuse is not None and path.endswith(control.refuse):
            raise ValueError(f"The fake provider refuses {path}")
        if not overwrite and (volume / path).exists():
            raise FileExistsError(path)
    for path, source in files.items():
        content = source if isinstance(source, bytes) else source.read_bytes()
        if control.truncate is not None and path.endswith(control.truncate):
            content = content[: len(content) // 2]
        target = volume / path
        target.parent.mkdir(parents=True, exist_ok=True)
        # Another name first, so that no reader sees half a file.
        temporary = target.parent / f"{_UNFINISHED}{uuid.uuid4().hex}"
        temporary.write_bytes(content)
        if overwrite:
            temporary.replace(target)
        else:
            os.link(temporary, target)
            temporary.unlink()


class FakeFiles:
    """The file location, seen from the Forge machine."""

    kind = "fake-volume"

    def __init__(self, root: Path) -> None:
        self._root = root

    @property
    def identity(self) -> Mapping[str, JsonValue]:
        # The names of a real location, so that Forge can open a saved one again.
        try:
            return {"volume": self._root.name, "id": (self._root / "volume-id").read_text()}
        except FileNotFoundError:
            # A real provider gives no OSError as the cause.
            raise ValueError(f"The fake Volume {self._root.name} does not exist") from None

    @property
    def settle_seconds(self) -> float | None:
        return _control(self._root).settle_seconds

    def list(self, path: str) -> dict[str, int]:
        files = _visible(self._root, _answer(self._root, "list"))
        return {
            name: file.stat().st_size for name, file in files.items() if name.startswith(f"{path}/")
        }

    def read(self, path: str) -> bytes | None:
        file = _visible(self._root, _answer(self._root, "read")).get(path)
        return None if file is None else file.read_bytes()

    def upload(self, files: Mapping[str, Content], *, overwrite: bool = False) -> None:
        _upload(self._root, _answer(self._root, "upload"), files, overwrite)

    def download(self, path: str, target: Path) -> None:
        for name, file in _visible(self._root, _answer(self._root, "download")).items():
            if name.startswith(f"{path}/"):
                copy = target / name.removeprefix(f"{path}/")
                copy.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(file, copy)

    def remove(self, path: str, *, recursive: bool = False) -> None:
        control = _answer(self._root, "remove")
        target = self._root / "volume" / path
        if recursive:
            files = [file for file in sorted(target.rglob("*")) if file.is_file()]
            if control.lose_remove_answer and files:
                # The connection ends in the middle, so some files are gone and others are not.
                for file in files[:-1]:
                    file.unlink()
                raise ProviderUnavailable("The answer to the removal is lost")
            shutil.rmtree(target, ignore_errors=True)
        else:
            target.unlink(missing_ok=True)


def install_fake_location(monkeypatch: MonkeyPatch) -> None:
    modal = require_location_rules(ModalVolume.kind)

    def open_saved(fields: Mapping[str, JsonValue]) -> RemoteTarget:
        profile = ModalProfile.model_validate(
            {
                "provider": "modal",
                "volume": fields["volume"],
                "environment": fields.get("environment"),
            }
        )
        return targets.open_profile(profile)

    monkeypatch.setitem(
        _LOCATIONS,
        FakeFiles.kind,
        replace(modal, open_saved=open_saved, display_label=lambda _: None),
    )


class FakeProvider:
    """The provider, seen from the Forge machine. Any process can open the same folder."""

    name = "fake"
    job_kind = CALL_KIND

    def __init__(self, root: Path) -> None:
        self.root = root.resolve()
        for name in ("volume", "markers", "jobs"):
            (self.root / name).mkdir(parents=True, exist_ok=True)
        if not (self.root / "volume-id").exists():
            (self.root / "volume-id").write_text(f"vo-{uuid.uuid4().hex}")
            self.change()
        self.files = FakeFiles(self.root)
        self._supervisors: list[subprocess.Popen[bytes]] = []

    def change(self, **values: object) -> None:
        """Set what goes wrong from now on. A value that is not given keeps its setting."""
        path = self.root / "control.json"
        old = _control(self.root).model_dump() if path.exists() else {}
        write_atomic(path, Control.model_validate(old | values).model_dump_json().encode())

    def submit(self, job: RemoteJob, save_id: SaveId, note: Note) -> None:
        control = _answer(self.root, "submit")
        app, call = f"ap-{uuid.uuid4().hex}", f"fc-{uuid.uuid4().hex}"
        save_id(APP_KIND, app)
        if control.drop_submit == "before-call":
            raise ProviderUnavailable("The answer to the submit is lost")
        folder = self.root / "jobs" / f".{call}"
        for name, content in job.files.items():
            target = folder / "files" / name
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(content)
        (folder / "requests").mkdir()
        (folder / "containers").mkdir()
        (folder / "task.json").write_text(job.task, encoding="utf-8")
        limits = job.limits
        timeout = min(
            limits.max_duration + limits.finish_margin,
            max(1, (limits.deadline - datetime.now(UTC)).total_seconds()),
        )
        meta = _Job(
            app=app, execution_key=job.execution_key, timeout=timeout, nodes=job.request.nodes
        )
        (folder / "job.json").write_text(meta.model_dump_json())
        folder = folder.rename(self.root / "jobs" / call)
        with (folder / "supervisor.txt").open("wb") as log:
            self._supervisors.append(
                subprocess.Popen(
                    (sys.executable, __file__, "supervise", str(folder)),
                    stdin=subprocess.DEVNULL,
                    stdout=log,
                    stderr=log,
                    start_new_session=True,
                )
            )
        if control.drop_submit == "after-call":
            raise ProviderUnavailable("The answer to the submit is lost")
        save_id(CALL_KIND, call)

    def lookup(self, execution_key: str) -> tuple[str, ...]:
        control = _answer(self.root, "lookup")
        marker = self.marker(execution_key)
        found = () if marker is None or control.hidden_from_lookup else (marker.provider_job_id,)
        return (*found, *control.extra_matches)

    def status(self, ids: Mapping[str, str], cancel_requested: bool) -> JobStatus:
        control = _answer(self.root, "status")
        folder = self._folder(ids) if cancel_requested or CALL_KIND in ids else None
        if folder is None:
            if cancel_requested:
                return JobStatus("cancelled", "The app has no job")
            return JobStatus("unknown", "No job has these IDs")
        try:
            result = _Result.model_validate_json((folder / "result.json").read_bytes())
        except FileNotFoundError:
            if cancel_requested:
                return JobStatus("cancelling", "The app still has a task")
            key = _Job.model_validate_json((folder / "job.json").read_bytes()).execution_key
            started = self.marker(key) is not None
            return JobStatus("running" if started else "queued", "The call has no output")
        if cancel_requested:
            return JobStatus("cancelled", result.detail)
        if result.status == "timed_out":
            return JobStatus("timed_out", result.detail)
        if control.result_lost:
            return JobStatus("exited", "The output has expired", result_lost=True)
        return JobStatus("exited", result.detail, succeeded=result.status == "succeeded")

    def cancel(self, ids: Mapping[str, str]) -> None:
        control = _answer(self.root, "cancel")
        if (folder := self._folder(ids)) is not None and not control.ignore_cancel:
            (folder / "cancel").touch()

    def _folder(self, ids: Mapping[str, str]) -> Path | None:
        if call := ids.get(CALL_KIND):
            folder = self.root / "jobs" / call
            return folder if folder.is_dir() else None
        for path in (self.root / "jobs").glob("fc-*/job.json"):
            if _Job.model_validate_json(path.read_bytes()).app == ids.get(APP_KIND):
                return path.parent
        return None

    # What only a test does.

    def marker(self, execution_key: str) -> StartMarker | None:
        return read_record(self.root / "markers" / f"{execution_key}.json", StartMarker).record

    def jobs(self, execution_key: str) -> list[str]:
        """Return the call ID of every job that was submitted for an attempt."""
        return [
            path.parent.name
            for path in sorted((self.root / "jobs").glob("fc-*/job.json"))
            if _Job.model_validate_json(path.read_bytes()).execution_key == execution_key
        ]

    def gpus(self, *models: str) -> None:
        """Give every container these GPUs."""
        tools = self.root / "bin"
        tools.mkdir()
        lines = "".join(f"echo '{i}, GPU-{i}, NVIDIA {m}'\n" for i, m in enumerate(models))
        (tools / "nvidia-smi").write_text(f"#!/bin/sh\n{lines}")
        (tools / "nvidia-smi").chmod(0o755)
        path = f"{tools}{os.pathsep}{os.environ['PATH']}"
        self.change(environment={"PATH": path})

    def start_again(self, call: str) -> None:
        """Start one more container or cluster, while the others go on."""
        self._request(call, "start")

    def signal(self, call: str, number: signal.Signals, rank: int | None = None) -> None:
        """Send a signal to every wrapper of a job, or to those of one node.

        SIGKILL takes the whole container away.
        """
        self._request(call, number.name if rank is None else f"{number.name}-{rank}")

    def _request(self, call: str, action: str) -> None:
        folder = self.root / "jobs" / call
        if (folder / "result.json").exists():
            raise ValueError("The job has ended")
        (folder / "requests" / f"{time.time_ns()}.{action}").touch()

    def containers(self, call: str) -> int:
        """Return how many containers the job has had."""
        return len(list((self.root / "jobs" / call / "containers").glob("*.txt")))

    def output(self, call: str) -> str:
        """Return what the wrappers of a job printed."""
        folder = self.root / "jobs" / call
        paths = (folder / "supervisor.txt", *sorted((folder / "containers").glob("*.txt")))
        return "\n".join(path.read_text(errors="replace") for path in paths)

    def wait(self, call: str, timeout: float = 60) -> JobStatus:
        """Wait until a job has ended with no container left."""
        deadline = time.monotonic() + timeout
        while not (self.root / "jobs" / call / "result.json").exists():
            if time.monotonic() > deadline:
                raise TimeoutError(f"The job still runs. {self.output(call)}")
            time.sleep(_POLL)
        return self.status({CALL_KIND: call}, False)

    def close(self) -> None:
        """End every job that this process submitted."""
        for path in (self.root / "jobs").glob("fc-*"):
            (path / "cancel").touch()
        for process in self._supervisors:
            try:
                process.wait(timeout=20)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        for violation in (self.root / "jobs").glob("fc-*/containers/*-unfetched.txt"):
            raise AssertionError(violation.read_text())


def _holds(control: Control, text: str | None, paths: Iterable[str]) -> bool:
    """Say whether a call of this container has to wait."""
    node = control.held_node
    if text is None or (node is not None and os.environ.get("FAKE_NODE") != str(node)):
        return False
    return any(text in path for path in paths)


class _WorkerFiles:
    """The file location, seen from a container. ``mount`` is a copy without write permission."""

    def __init__(self, root: Path, mount: Path) -> None:
        self._root = root
        self.mount = mount
        mount.mkdir()
        self._loaded = False
        self._journal = mount.with_name(f"{mount.name}.calls")
        self._written: set[str] = set()
        self._lists: dict[str, int] = {}
        self._reads: dict[str, int] = {}

    def fetch(self, paths: Sequence[str], check: Callable[[], None] | None = None) -> None:
        self._wait_to_fetch(paths, check)
        if paths:
            _answer(self._root, "fetch")
        if not self._loaded:
            control = _answer(self._root, "reload")
            visible = self._visible_files(control)
            self._copy(
                {name: file for name, file in visible.items() if name != control.hidden_from_mount},
                control,
            )
            self._loaded = True
        self._check_readable(paths, check)

    def _record(self, call: str, paths: Iterable[str]) -> None:
        with self._journal.open("a") as journal:
            journal.write(f"{' '.join((call, *paths))}\n")

    def _wait_to_fetch(self, paths: Sequence[str], check: Callable[[], None] | None) -> None:
        self._record("fetch", paths)
        control = _control(self._root)
        while _holds(control, control.hold_fetch, paths):
            (self._root / "fetch-held").touch()
            if check is not None:
                check()
            time.sleep(_POLL)
            control = _control(self._root)
        if check is not None:
            check()

    def _copy(self, files: Mapping[str, Path], control: Control) -> None:
        for folder in (self.mount, *self.mount.rglob("*")):
            if folder.is_dir():
                folder.chmod(0o755)
        for name, file in files.items():
            target = self.mount / name
            target.parent.mkdir(parents=True, exist_ok=True)
            if not target.exists():
                shutil.copyfile(file, target)
        for path in (self.mount, *self.mount.rglob("*")):
            path.chmod(0o555 if path.is_dir() else 0o444)
            if control.unreadable is not None and path.name.endswith(control.unreadable):
                path.chmod(0)

    def _check_readable(self, paths: Sequence[str], check: Callable[[], None] | None) -> None:
        for path in paths:
            with (self.mount / relative_path(path)).open("rb"):
                pass
            if check is not None:
                check()

    def upload(self, files: Mapping[str, Content], check: Callable[[], None] | None = None) -> None:
        self._record("upload", files)
        if check is None:
            self._loaded = False
        control = _answer(self._root, "worker-upload")
        while _holds(control, control.hold_upload, files):
            (self._root / "held").touch()
            if check is not None:
                try:
                    check()
                except BaseException:
                    time.sleep(0.5)  # An upload needs a moment to end.
                    (self._root / "upload-ended").touch()
                    raise
            time.sleep(_POLL)
            control = _control(self._root)
        if control.lose_upload_answer == "half":
            files = dict(list(files.items())[: (len(files) + 1) // 2])
        _upload(self._root, control, files, False)
        self._written.update(files)
        if control.lose_upload_answer is not None:
            raise ProviderUnavailable("The answer to the upload is lost")

    def read(self, path: str) -> bytes | None:
        self._record("read", (path,))
        control = _answer(self._root, "worker-read")
        count = self._reads.get(path, 0)
        self._reads[path] = count + 1
        if count < control.worker_read_failures.get(path, 0):
            raise ProviderUnavailable(f"The fake provider does not answer the read of {path}")
        file = self._visible_files(control).get(path)
        if file is None:
            return None
        try:
            return file.read_bytes()
        except FileNotFoundError:
            return None

    def list(self, path: str) -> dict[str, int]:
        self._record("list", (path,))
        control = _answer(self._root, "worker-list")
        if path in control.worker_list_delays:
            time.sleep(control.worker_list_delays[path])
        count = self._lists.get(path, 0)
        self._lists[path] = count + 1
        if count < control.worker_list_failures.get(path, 0):
            raise ProviderUnavailable(f"The fake provider does not answer the listing of {path}")
        return {
            name: file.stat().st_size
            for name, file in self._visible_files(control).items()
            if name.startswith(f"{path}/")
        }

    def _visible_files(self, control: Control) -> dict[str, Path]:
        # The delays are for other machines, so upload confirmation also sees our own files.
        volume = self._root / "volume"
        return _visible(self._root, control) | {name: volume / name for name in self._written}


class _UnmountedWorkerFiles(_WorkerFiles):
    """Keep only the files requested by a worker and reject bypasses of the file store."""

    def __init__(self, root: Path, local_root: Path) -> None:
        super().__init__(root, local_root)
        self.guard = FileGuard(self.mount)
        self._requested: set[str] = set()
        self.guard.requested.write_text("[]")
        self.guard.install()

    def fetch(self, paths: Sequence[str], check: Callable[[], None] | None = None) -> None:
        self._wait_to_fetch(paths, check)
        if not paths:
            return
        control = _answer(self._root, "fetch")
        names = tuple(relative_path(path) for path in paths)
        self.guard.permit(names)
        self._requested.update(names)
        self.guard.requested.write_text(json.dumps(sorted(self._requested)))
        visible = self._visible_files(control)
        self.guard.copying = True
        try:
            self._copy({name: visible[name] for name in names if name in visible}, control)
        finally:
            self.guard.copying = False
        self._check_readable(paths, check)


class _Markers:
    def __init__(self, root: Path) -> None:
        self._root = root

    def claim(self, execution_key: str, marker: StartMarker) -> StartMarker | None:
        _answer(self._root, "claim")
        path = self._root / "markers" / f"{execution_key}.json"
        try:
            write_record(path, marker, claim=True)
        except FileExistsError:
            return read_record(path, StartMarker).record
        return marker


def _container(job: Path, number: str, nodes: str = "null") -> None:
    """Run the wrapper once, as a function of the provider does."""
    import mivern_forge
    from mivern_forge.compute import remote_worker

    # A process that a shell started in the background ignores this signal, and so do its children.
    signal.signal(signal.SIGINT, signal.default_int_handler)
    root = job.parents[1]
    forge = job / "files" / FORGE_FOLDER
    assert Path(mivern_forge.__file__).is_relative_to(forge), "The worker runs another Forge"

    def clock() -> datetime:
        return datetime.now(UTC) + timedelta(seconds=_control(root).clock_offset)

    topology = None if nodes == "null" else Topology.model_validate_json(nodes)
    if topology is not None:
        patch.object(remote_worker, "_LOOK_SECONDS", _control(root).look_seconds).start()
        patch.object(remote_worker, "_SETTLE_SECONDS", _control(root).failure_wait).start()
    mount = job / "containers" / f"{number}-mount"
    files: _WorkerFiles
    if _control(root).unmounted_files:
        files = _UnmountedWorkerFiles(root, mount)
        guard_script = Path(__file__).with_name("remote_file_guard.py")

        def guarded_group(
            launch: LocalLaunch, directory: Path, environment: Mapping[str, str] | None = None
        ) -> AbstractContextManager[ProcessGroup]:
            index = launch.command.index("-m")
            command = (
                *launch.command[:index],
                str(guard_script),
                str(mount),
                *launch.command[index + 1 :],
            )
            return process_group(
                launch.model_copy(update={"command": command}), directory, environment
            )

        patch.object(remote_worker, "process_group", guarded_group).start()
    else:
        files = _WorkerFiles(root, mount)
    try:
        remote_worker.run_attempt(
            (job / "task.json").read_text(encoding="utf-8"),
            files,
            _Markers(root),
            job.name,
            clock=clock,
            environment={
                name: value for name, value in os.environ.items() if not name.startswith("MODAL_")
            },
            **({} if topology is None else {"topology": topology}),
        )
    finally:
        while _control(root).hold_end:
            time.sleep(_POLL)


def _kill_container(process: subprocess.Popen[bytes]) -> None:
    """End a container with every process in it, like a provider that takes the machine away."""
    if process.poll() is None:
        found: list[int] = []
        new = [process.pid]
        while new:
            # A stopped process starts no other, so the last look finds them all.
            _signal_all(new, signal.SIGSTOP)
            found += new
            table = subprocess.run(
                ("ps", "-A", "-o", "pid=,ppid="), capture_output=True, text=True, check=True
            ).stdout
            pairs = [tuple(map(int, line.split())) for line in table.splitlines()]
            new = [pid for pid, parent in pairs if parent in found and pid not in found]
        _signal_all(found, signal.SIGKILL)
    process.wait()


def _signal_all(pids: list[int], number: signal.Signals) -> None:
    for pid in pids:
        with suppress(ProcessLookupError):
            os.kill(pid, number)


def _start_container(
    job: Path, number: int, control: Control, topology: Topology | None = None
) -> subprocess.Popen[bytes]:
    folder = job / "containers"
    scratch = folder / f"{number}-tmp"
    scratch.mkdir()
    # A container has nothing of the environment of the Forge machine.
    environment = {
        "PATH": os.environ["PATH"],
        "TMPDIR": str(scratch),
        "MODAL_TOKEN_SECRET": "a credential of the fake provider",
        **control.environment,
    }
    search = (str(job / "files" / FORGE_FOLDER), control.environment.get("PYTHONPATH"))
    environment["PYTHONPATH"] = os.pathsep.join(filter(None, search))
    nodes = "null"
    if topology is not None:
        nodes, environment["FAKE_NODE"] = topology.model_dump_json(), str(topology.rank)
    with (folder / f"{number}.txt").open("wb") as log:
        return subprocess.Popen(
            (sys.executable, __file__, "container", str(job), str(number), nodes),
            cwd=scratch,
            env=environment,
            stdin=subprocess.DEVNULL,
            stdout=log,
            stderr=log,
            start_new_session=True,
        )


@dataclass(eq=False)
class _Start:
    """The containers that started together, by their rank."""

    containers: dict[int, subprocess.Popen[bytes]]
    since: float
    # When the provider ends the containers that are left, after one of them was killed.
    ends_at: float | None = None


def _start_nodes(job: Path, first: int, nodes: int, control: Control) -> _Start:
    if nodes == 1:
        return _Start({0: _start_container(job, first, control)}, time.monotonic())
    cluster, ids = f"cu-{uuid.uuid4().hex}", tuple(f"ta-{uuid.uuid4().hex}" for _ in range(nodes))
    addresses = ("::1", *(f"fd00::{rank}" for rank in range(1, nodes)))
    containers = {}
    for rank in range(nodes):
        topology = Topology(rank=rank, addresses=addresses, cluster_id=cluster, container_ids=ids)
        containers[rank] = _start_container(job, first + rank, control, topology)
    return _Start(containers, time.monotonic())


def _supervise(job: Path) -> None:
    """Play the provider for one job until no container is left.

    As on Modal, the first node 0 that returns settles the call, and others can still run.
    """
    root, end = job.parents[1], time.monotonic() + _LIFETIME
    meta = _Job.model_validate_json((job / "job.json").read_bytes())
    running: list[_Start] = []
    result: _Result | None = None
    waiting, started, restarted = 1, 0, 0
    while waiting or running:
        control = _control(root)
        if (job / "cancel").exists() or time.monotonic() > end:
            for start in running:
                for process in start.containers.values():
                    _kill_container(process)
            result = _Result(status="cancelled", detail="The app was stopped")
            break
        for request in sorted((job / "requests").iterdir()):
            action, _, node = request.suffix[1:].partition("-")
            request.unlink()
            if action == "start":
                waiting += 1
                continue
            for start in running:
                for rank, process in start.containers.items():
                    if node not in ("", str(rank)):
                        continue
                    if action == "SIGKILL":
                        _kill_container(process)
                    else:
                        process.send_signal(signal.Signals[action])
        # The provider starts a cluster again only after it has ended the old one.
        ending = any(
            start.ends_at is not None and start.containers.keys() - set(control.surviving_nodes)
            for start in running
        )
        if waiting and not ending and not control.hold_start:
            running.append(_start_nodes(job, started + 1, meta.nodes, control))
            waiting, started = waiting - 1, started + meta.nodes
        for start in list(running):
            now = time.monotonic()
            timed_out = now - start.since > (control.function_timeout or meta.timeout)
            for rank, process in list(start.containers.items()):
                code = process.poll()
                if code is None:
                    if timed_out:
                        result = result or _Result(
                            status="timed_out", detail="FunctionTimeoutError"
                        )
                    elif start.ends_at is None or now < start.ends_at:
                        continue
                    elif rank in control.surviving_nodes:
                        continue
                    _kill_container(process)
                    del start.containers[rank]
                    continue
                del start.containers[rank]
                detail = f"The container ended with status {code}"
                if code < 0 and start.ends_at is None:
                    start.ends_at = now + control.cluster_end_delay
                    if restarted < control.restarts:
                        waiting, restarted = waiting + 1, restarted + 1
                    else:
                        result = result or _Result(status="failed", detail=detail)
                elif code >= 0 and rank == 0:
                    result = result or _Result(
                        status="failed" if code else "succeeded", detail=detail
                    )
            if not start.containers:
                running.remove(start)
        time.sleep(_POLL)
    assert result is not None
    write_atomic(job / "result.json", result.model_dump_json().encode())


if __name__ == "__main__":
    role, folder, *rest = sys.argv[1:]
    if role == "container":
        _container(Path(folder), *rest)
    else:
        _supervise(Path(folder))
