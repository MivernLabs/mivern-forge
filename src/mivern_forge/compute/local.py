"""Start and supervise one command outside the Forge process."""

from __future__ import annotations

import fcntl
import json
import os
import select
import signal
import socket
import stat
import subprocess
import sys
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from importlib.metadata import version
from pathlib import Path
from typing import IO, BinaryIO

from pydantic import Field

from mivern_forge.compute.acceptance import local_file_size, verify_receipt
from mivern_forge.compute.checkpoints import (
    CHECKPOINT_DIR_ENV,
    RESUME_DIR_ENV,
    CheckpointSaver,
    CheckpointUnusable,
    SearchStopped,
    StoreFiles,
    find_checkpoint,
    log_note,
    remove_held_files,
    resume_folder,
)
from mivern_forge.compute.images import image_digest
from mivern_forge.compute.inventory import GPU, probe_machine, visible_gpus
from mivern_forge.compute.records import (
    AttemptIdentity,
    AttemptRecord,
    CheckpointRef,
    CheckpointSource,
    ComputeRecord,
    ComputeRequest,
    Device,
    Outcome,
    OutcomeClass,
    Receipt,
    ReceiptOutput,
    StartMarker,
    StepReport,
    Topology,
    read_record,
    write_record,
)
from mivern_forge.compute.recovery import (
    EXECUTION_KEY_ENV,
    WRAPPER_LOCK,
    Recovery,
    live_group,
    recover_group,
    stop_detached,
)
from mivern_forge.pipeline.artifacts import ArtifactManifest, ArtifactRef, Producer, file_digest
from mivern_forge.pipeline.operations import Port

_MODULE = "mivern_forge.compute"
_SETUP_TIMEOUT = 10
_CLEANUP_TIMEOUT = 5
# How long the wrapper saves the newest checkpoint after a failure of the step, and after Forge has
# stopped. Forge gives a wrapper that it stops 15 seconds in all.
LAST_SAVE_TIMEOUT = 600
_STOPPED_SAVE_TIMEOUT = 5
# The wrapper cannot tell a cancel from a dead Forge. A saved cancel reason takes precedence.
_FORGE_STOPPED = "Forge stopped the local step or exited"


class LiveProcessesError(RuntimeError):
    """The attempt has not ended. Keep its GPUs and call recover_group."""


class LocalLaunch(ComputeRecord):
    attempt: AttemptIdentity
    request: ComputeRequest
    producer: Producer
    outputs: dict[str, Port]
    command: tuple[str, ...] = Field(min_length=1)
    cwd: Path
    device: Device
    # An empty folder in which the command leaves its checkpoints.
    checkpoint_dir: Path
    checkpoints: CheckpointSource
    main_port: int | None = Field(default=None, ge=1, le=65535)
    # Where the command leaves its StepReport, if it writes one.
    report: Path | None = None


@dataclass(frozen=True)
class StepEnding:
    """How the command of a step ended. ``outcome`` is empty if it exited with status 0."""

    outcome: OutcomeClass | None
    message: str = ""
    exit_code: int | None = None


@dataclass(frozen=True)
class ProcessGroup:
    """A process group that is ready to run a command.

    ``gate`` starts the command. ``report`` gets one line when the command has ended.
    """

    pid: int
    gate: IO[bytes]
    report: IO[bytes]

    def start(self, environment: Mapping[str, str] | None = None) -> None:
        """Start the command with these variables besides those of the group."""
        self.gate.write(json.dumps(dict(environment or {})).encode() + b"\n")

    def ending(self) -> StepEnding:
        status = self.report.readline()
        if status == b"E":
            return StepEnding("code-failure", "Cannot start the trainer")
        if not status:
            message = "The local group leader exited without a status"
            return StepEnding("infrastructure-failure", message)
        code = int(status)
        if code:
            ending = f"was killed by signal {-code}" if code < 0 else f"exited with status {code}"
            return StepEnding("code-failure", f"The trainer {ending}", code)
        return StepEnding(None, exit_code=code)


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


class LocalJob:
    """Keep this handle open while Forge owns the running attempt."""

    def __init__(
        self, process: subprocess.Popen[bytes], group: int, control: IO[bytes], output: IO[bytes]
    ) -> None:
        self._process = process
        self.group = group
        self._control = control
        self._output = output
        self._started = False

    @property
    def wrapper_pid(self) -> int:
        return self._process.pid

    def start(self) -> None:
        """Release the command only after recording the group and GPU IDs."""
        if self._started:
            raise ValueError("The local command has already been released")
        self._control.write(b"1")
        self._control.flush()
        self._started = True

    def stop(self) -> None:
        """Close Forge's only write end, which requests immediate group shutdown."""
        self._control.close()

    def wait(self, timeout: float | None = None) -> int:
        """Wait for the end of the wrapper, which closes its output.

        Ctrl-C can arrive here. Inside Popen.wait with a timeout it can leave a lock held, and every
        later wait for the process then hangs.
        """
        if self._process.returncode is not None:
            return self._process.returncode
        if not select.select((self._output,), (), (), timeout)[0]:
            assert timeout is not None
            raise subprocess.TimeoutExpired(self._process.args, timeout)
        return self._process.wait()


def step_environment(
    launch: LocalLaunch,
    base: Mapping[str, str],
    gpus: Sequence[GPU],
    topology: Topology | None = None,
) -> dict[str, str]:
    """Return the variables of the step process. Without a topology, the step has one node."""
    addresses = ("127.0.0.1",) if topology is None else topology.addresses
    environment = dict(base)
    environment[EXECUTION_KEY_ENV] = launch.attempt.execution_key
    environment["CUDA_VISIBLE_DEVICES"] = ",".join(gpu.uuid for gpu in gpus)
    environment.update(
        {
            "FORGE_NODE_RANK": str(0 if topology is None else topology.rank),
            "FORGE_NUM_NODES": str(len(addresses)),
            "FORGE_NODE_ADDRS": ",".join(addresses),  # An IPv6 address has colons.
            "FORGE_MAIN_ADDR": addresses[0],
            "FORGE_PROCS_PER_NODE": str(max(1, launch.device.count)),
            "FORGE_WORLD_SIZE": str(launch.device.world_size),
            CHECKPOINT_DIR_ENV: str(launch.checkpoint_dir),
        }
    )
    environment.pop(RESUME_DIR_ENV, None)  # Only a start that has a checkpoint sets it.
    if launch.main_port is not None:
        environment["FORGE_MAIN_PORT"] = str(launch.main_port)
    else:
        environment.pop("FORGE_MAIN_PORT", None)
    if launch.request.precision is not None:
        environment["FORGE_PRECISION"] = launch.request.precision
    else:
        environment.pop("FORGE_PRECISION", None)
    return environment


@contextmanager
def local_job(root: Path, launch: LocalLaunch, *, gpus: tuple[GPU, ...] = ()) -> Iterator[LocalJob]:
    """Run a request that check_request resolved, on GPUs that the caller reserved.

    Raise LiveProcessesError if a process of the attempt is still alive on exit.
    """
    request = launch.request
    device = launch.device
    if (
        request.nodes != 1
        or request.image is not None
        or request.placement is not None
        or request.preemptible is not None
        or request.max_queue_time is not None
        or len(gpus) != request.gpus_per_node
        or len({gpu.uuid for gpu in gpus}) != len(gpus)
        or device.count != len(gpus)
        or device.world_size != request.world_size
        or device.device_type != (request.device_type or "cpu")
        or any(gpu.device_type != device.device_type for gpu in gpus)
        or (not gpus and device.device_type != "cpu")
    ):
        raise ValueError("The local device allocation must match the resolved request")
    root = root.resolve()
    directory = root / launch.attempt.directory
    if directory.resolve() != directory:
        raise ValueError("Attempt directory must stay in the workspace")
    directory.mkdir(parents=True)
    environment = step_environment(launch, os.environ, gpus)
    # The search for processes of the step must not find the wrapper, which has to save the result.
    del environment[EXECUTION_KEY_ENV]
    process = subprocess.Popen(
        (sys.executable, "-m", _MODULE, str(root)),
        env=environment,
        start_new_session=True,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
    )
    assert process.stdin is not None and process.stdout is not None
    group = None
    with process.stdin as control, process.stdout as ready:
        try:
            control.write(launch.model_dump_json().encode() + b"\n")
            control.flush()
            if not select.select((ready,), (), (), _SETUP_TIMEOUT)[0]:
                raise TimeoutError("Waiting for the local process group")
            line = ready.readline()
            if not line.strip().isdigit():
                raise OSError("The local wrapper exited before reporting its process group")
            group = int(line)
            yield LocalJob(process, group, control, ready)
        finally:
            control.close()
            try:
                process.wait(timeout=_SETUP_TIMEOUT + _CLEANUP_TIMEOUT)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
            finally:
                if process.returncode is not None:  # A second Ctrl-C can end the wait too early.
                    remove_held_files(launch.checkpoint_dir)
                if group is not None:
                    _confirm_end(directory, group, launch.attempt.execution_key)


def _confirm_end(directory: Path, group: int, execution_key: str) -> None:
    """End what a wrapper left that died before it could end the group."""
    if any((directory / name).exists() for name in ("receipt.json", "outcome.json")):
        return  # The wrapper writes these only after the last process has ended.
    recovery = recover_group(group, execution_key)
    if recovery.state == "unknown":
        raise _live_processes(recovery)


def _live_processes(recovery: Recovery) -> LiveProcessesError:
    problem = recovery.reason or "Processes of the step may still run"
    if recovery.pids:
        problem += f". Process IDs: {', '.join(map(str, recovery.pids))}"
    return LiveProcessesError(problem)


@contextmanager
def _no_detached_processes(execution_key: str) -> Iterator[None]:
    """On exit, end the processes of the step that left its process group."""
    try:
        yield
    finally:
        recovery = stop_detached(execution_key)
        if recovery.state == "unknown":
            raise _live_processes(recovery)


@contextmanager
def _log(directory: Path) -> Iterator[BinaryIO | int]:
    try:
        # The wrapper adds its own lines while the step prints.
        log = (directory / "log.txt").open("ab")
    except OSError:
        yield subprocess.DEVNULL
        return
    with log:
        yield log


def _group_main(gate: int, report: int, command: tuple[str, ...]) -> None:
    # The leader stays unreaped until the wrapper finishes signaling its group.
    # The trainer can exit before its descendants do.
    os.write(report, b"R")
    with os.fdopen(gate, "rb") as start:
        line = start.readline()
    if not line.endswith(b"\n"):
        return  # The wrapper closed the gate or died.
    environment = {**os.environ, **json.loads(line)}
    try:
        exit_code = subprocess.call(command, stdin=subprocess.DEVNULL, env=environment)
    except OSError as error:
        print(f"Cannot start the trainer: {error.strerror}", file=sys.stderr, flush=True)
        os.write(report, b"E")
    else:
        os.write(report, str(exit_code).encode() + b"\n")


def _drain_group(leader: subprocess.Popen[bytes]) -> None:
    try:
        _kill_group(leader)
    except (OSError, subprocess.SubprocessError) as error:
        # An outcome record would say that the attempt ended.
        raise LiveProcessesError("Cannot confirm that the local attempt ended") from error


def _kill_group(leader: subprocess.Popen[bytes]) -> None:
    deadline = time.monotonic() + _CLEANUP_TIMEOUT
    while True:
        try:
            os.killpg(leader.pid, signal.SIGKILL)
        except ProcessLookupError:
            break
        except PermissionError:
            if live_group(leader.pid):
                raise
            break
        if not live_group(leader.pid):
            break
        if time.monotonic() >= deadline:
            raise TimeoutError("Local attempt still has live processes")
        time.sleep(0.01)
    leader.wait(timeout=max(0, deadline - time.monotonic()))


def read_report(launch: LocalLaunch) -> StepReport:
    """Return what the step process reported. It is empty if the process did not get that far."""
    if launch.report is None:
        return StepReport()
    try:
        return StepReport.model_validate_json(launch.report.read_bytes())
    except (OSError, ValueError):
        return StepReport()  # The command ended before it could write one.


@contextmanager
def process_group(
    launch: LocalLaunch, directory: Path, environment: Mapping[str, str] | None = None
) -> Iterator[ProcessGroup]:
    """Prepare a new process group for the command. No process of it is alive on exit.

    The command waits for ``ProcessGroup.start`` and prints to ``log.txt`` in ``directory``. Raise
    LiveProcessesError if Forge cannot confirm that the group has ended.
    """
    gate_read, gate_write = os.pipe()
    report_read, report_write = os.pipe()
    with (
        os.fdopen(gate_read, "rb") as gate_reader,
        os.fdopen(gate_write, "wb", buffering=0) as gate,
        os.fdopen(report_read, "rb", buffering=0) as report,
        os.fdopen(report_write, "wb") as report_writer,
        _log(directory) as log,
    ):
        group = subprocess.Popen(
            (
                sys.executable,
                "-m",
                _MODULE,
                "--group",
                str(gate_read),
                str(report_write),
                *launch.command,
            ),
            cwd=launch.cwd,
            env=environment,
            stdin=subprocess.DEVNULL,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
            pass_fds=(gate_read, report_write),
        )
        gate_reader.close()
        report_writer.close()
        try:
            if not select.select((report,), (), (), _SETUP_TIMEOUT)[0] or report.read(1) != b"R":
                raise OSError("The local process group could not start")
            yield ProcessGroup(group.pid, gate, report)
        finally:
            _drain_group(group)


def _forge_stopped(control: BinaryIO) -> bool:
    return bool(select.select((control,), (), (), 0)[0])


def _run_group(
    root: Path,
    launch: LocalLaunch,
    directory: Path,
    control: BinaryIO,
    saver: CheckpointSaver,
) -> tuple[StepEnding, datetime, CheckpointRef | None]:
    """Run the command. Return its ending, its start and the checkpoint that it resumed from."""
    started = datetime.now(UTC)
    key = launch.attempt.execution_key
    with (
        _no_detached_processes(key),
        process_group(launch, directory, {**os.environ, EXECUTION_KEY_ENV: key}) as group,
    ):
        print(group.pid, flush=True)
        if control.read(1) != b"1":
            return StepEnding("infrastructure-failure", _FORGE_STOPPED), started, None
        started = datetime.now(UTC)
        marker = StartMarker(
            run_id=launch.attempt.run_id,
            step=launch.attempt.step,
            result_key=launch.attempt.result_key,
            generation=launch.attempt.generation,
            started_at=started,
            provider_job_id=str(group.pid),
        )
        try:
            write_record(directory.parent / "start.json", marker, claim=True)
        except FileExistsError:
            existing = read_record(directory.parent / "start.json", StartMarker)
            if existing.record is None:
                message = "Cannot read the start marker"
                return StepEnding("infrastructure-failure", message), started, None
            message = "This local attempt already started"
            return StepEnding("replay-refused", message), started, None

        if launch.device.count:
            assigned = visible_gpus(
                probe_machine(directory).gpus, os.environ["CUDA_VISIBLE_DEVICES"]
            )
            if len(assigned) != launch.device.count or any(
                gpu.device_type != launch.device.device_type for gpu in assigned
            ):
                message = "The allocated GPUs changed"
                return StepEnding("infrastructure-failure", message), started, None

        def check() -> None:
            if _forge_stopped(control):
                raise SearchStopped

        try:
            check()
            checkpoint = find_checkpoint(
                root,
                launch.attempt,
                launch.checkpoints,
                launch.request.resume_checkpoint,
                check=check,
                note=log_note(directory),
            )
            check()
        except SearchStopped:
            return StepEnding("infrastructure-failure", _FORGE_STOPPED), started, None
        except CheckpointUnusable as error:
            return StepEnding("code-failure", str(error)), started, None
        environment = {}
        if checkpoint is not None:
            environment[RESUME_DIR_ENV] = str(resume_folder(root, checkpoint))
        start_time = time.monotonic()
        group.start(environment)
        saver.start()
        ready, _, _ = select.select((control, group.report), (), (), launch.request.max_duration)
        if not ready or (
            launch.request.max_duration is not None
            and time.monotonic() - start_time >= launch.request.max_duration
        ):
            message = "The local step reached max_duration"
            return StepEnding("timed-out", message), started, checkpoint
        if control in ready:
            return StepEnding("infrastructure-failure", _FORGE_STOPPED), started, checkpoint
        return group.ending(), started, checkpoint


def _last_save_time(control: BinaryIO) -> Callable[[], float]:
    """Return how much time a last save has left. It gets little once Forge has stopped."""
    end = time.monotonic() + LAST_SAVE_TIMEOUT

    def left() -> float:
        nonlocal end
        if _forge_stopped(control):
            end = min(end, time.monotonic() + _STOPPED_SAVE_TIMEOUT)
        return end - time.monotonic()

    return left


def collect_receipt(
    root: Path,
    launch: LocalLaunch,
    fields: AttemptRecord,
    *,
    resumed_from: CheckpointRef | None = None,
) -> Receipt:
    """Describe the outputs that a command left below ``root``, after a check of each digest."""
    outputs: dict[str, ReceiptOutput] = {}
    for name, port in launch.outputs.items():
        if not name or name in (".", "..") or Path(name).name != name or "\\" in name:
            raise ValueError("Invalid output name")
        path = f"{launch.attempt.directory}/outputs/{name}"
        manifest_path = root / path / "artifact.json"
        if manifest_path.resolve() != manifest_path or not stat.S_ISREG(
            manifest_path.lstat().st_mode
        ):
            raise ValueError("Output manifest must stay in its declared directory")
        manifest_id, _ = file_digest(manifest_path)
        manifest = ArtifactManifest.model_validate_json(manifest_path.read_bytes())
        outputs[name] = ReceiptOutput(
            ref=ArtifactRef(
                path=path,
                artifact_id=manifest_id,
                manifest_sha256=manifest_id,
                kind=port.kind,
                contract=port.contract,
            ),
            manifest=manifest,
        )
    image = launch.request.image
    receipt = Receipt(
        **fields.model_dump(),
        code_sha256=launch.producer.code_sha256,
        image=None if image is None else image_digest(image),
        outputs=outputs,
        resumed_from=resumed_from,
        untraced_files=read_report(launch).untraced_files,
    )
    result = verify_receipt(
        local_file_size(root),
        launch.attempt,
        launch.request,
        receipt,
        outputs=launch.outputs,
        producer=launch.producer,
    )
    if result.state != "accepted":
        raise ValueError(result.reason)
    for output in outputs.values():
        payloads = root / output.ref.path / "payload"
        for item in output.manifest.payloads:
            if file_digest(payloads / item.path) != (item.sha256, item.size_bytes):
                raise ValueError("Output payload differs from its manifest")
    return receipt


def _wrapper_main(root: Path) -> int:
    control = sys.stdin.buffer
    launch = LocalLaunch.model_validate_json(control.readline())
    directory = root / launch.attempt.directory
    with (directory / WRAPPER_LOCK).open("a") as lock:
        # A later Forge process waits for this lock before it reads the records.
        fcntl.flock(lock, fcntl.LOCK_EX)
        return _supervise(root, launch, directory, control)


def invalid_outputs(ending: StepEnding) -> StepEnding:
    message = "The trainer did not produce valid declared outputs"
    return StepEnding("code-failure", message, ending.exit_code)


def failed_outcome(launch: LocalLaunch, fields: AttemptRecord, ending: StepEnding) -> Outcome:
    assert ending.outcome is not None
    # Only a command that ran to its end has an exit code. Its report says why it failed.
    report = StepReport() if ending.exit_code is None else read_report(launch)
    outcome_class = ending.outcome
    if report.input is not None:
        outcome_class = "infrastructure-failure" if report.input_unavailable else "input-corrupt"
    return Outcome(
        **fields.model_dump(),
        outcome_class=outcome_class,
        message=report.message or ending.message,
        exit_code=ending.exit_code,
        input=None if report.input_unavailable else report.input,
    )


def _supervise(root: Path, launch: LocalLaunch, directory: Path, control: BinaryIO) -> int:
    store = StoreFiles(root)
    saver = CheckpointSaver(
        launch.checkpoint_dir,
        store,
        launch.attempt,
        clock=lambda: datetime.now(UTC),
        note=log_note(directory),
        discard=store.discard,
    )
    checkpoint = None
    try:
        ending, started, checkpoint = _run_group(root, launch, directory, control, saver)
    except LiveProcessesError:
        return 1  # Without a record, Forge confirms the end itself and names the processes.
    except (OSError, ValueError, subprocess.SubprocessError, TimeoutError):
        message = "The local wrapper could not supervise the process group"
        ending, started = StepEnding("infrastructure-failure", message), datetime.now(UTC)
    fields = AttemptRecord(
        **launch.attempt.model_dump(),
        device=launch.device,
        started_at=started,
        finished_at=datetime.now(UTC),
        forge_version=version("mivern-forge"),
    )
    if ending.outcome is None:
        saver.pause()
        try:
            receipt = collect_receipt(root, launch, fields, resumed_from=checkpoint)
        except (OSError, ValueError, RuntimeError):
            ending = invalid_outputs(ending)
        else:
            write_record(
                directory / "receipt.json",
                receipt.model_copy(update={"finished_at": datetime.now(UTC)}),
            )
            saver.stop()
            return 0
    saver.finish(_last_save_time(control))
    write_record(directory / "outcome.json", failed_outcome(launch, fields, ending))
    return 1


def main(arguments: Sequence[str]) -> int:
    """Run as the wrapper of an attempt, or as the leader of its process group."""
    if arguments[0] == "--group":
        _group_main(int(arguments[1]), int(arguments[2]), tuple(arguments[3:]))
        return 0
    return _wrapper_main(Path(arguments[0]))
