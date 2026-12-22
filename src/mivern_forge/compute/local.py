"""Start and supervise one command outside the Forge process."""

from __future__ import annotations

import fcntl
import os
import select
import signal
import stat
import subprocess
import sys
import time
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime
from importlib.metadata import version
from pathlib import Path
from typing import IO, BinaryIO

from pydantic import Field

from mivern_forge.compute.acceptance import verify_receipt
from mivern_forge.compute.inventory import GPU, probe_machine, visible_gpus
from mivern_forge.compute.records import (
    AttemptIdentity,
    AttemptRecord,
    ComputeRecord,
    ComputeRequest,
    Device,
    Outcome,
    OutcomeClass,
    Receipt,
    ReceiptOutput,
    StartMarker,
    StepReport,
    read_record,
    write_record,
)
from mivern_forge.compute.recovery import (
    EXECUTION_KEY_ENV,
    WRAPPER_LOCK,
    live_group,
    recover_group,
)
from mivern_forge.pipeline.artifacts import ArtifactManifest, ArtifactRef, Producer, file_digest
from mivern_forge.pipeline.operations import Port

_MODULE = "mivern_forge.compute"
_SETUP_TIMEOUT = 10
_CLEANUP_TIMEOUT = 5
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
    main_port: int | None = Field(default=None, ge=1, le=65535)
    # Where the command leaves its StepReport, if it writes one.
    report: Path | None = None


class LocalJob:
    """Keep this handle open while Forge owns the running attempt."""

    def __init__(self, process: subprocess.Popen[bytes], group: int, control: IO[bytes]) -> None:
        self._process = process
        self.group = group
        self._control = control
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
        return self._process.wait(timeout=timeout)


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
        or request.resume_checkpoint is not None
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
    environment = os.environ.copy()
    environment[EXECUTION_KEY_ENV] = launch.attempt.execution_key
    environment["CUDA_VISIBLE_DEVICES"] = ",".join(gpu.uuid for gpu in gpus)
    environment.update(
        {
            "FORGE_NODE_RANK": "0",
            "FORGE_NUM_NODES": "1",
            "FORGE_NODE_ADDRS": "127.0.0.1",
            "FORGE_MAIN_ADDR": "127.0.0.1",
            "FORGE_PROCS_PER_NODE": str(max(1, device.count)),
            "FORGE_WORLD_SIZE": str(device.world_size),
        }
    )
    if launch.main_port is not None:
        environment["FORGE_MAIN_PORT"] = str(launch.main_port)
    else:
        environment.pop("FORGE_MAIN_PORT", None)
    if request.precision is not None:
        environment["FORGE_PRECISION"] = request.precision
    else:
        environment.pop("FORGE_PRECISION", None)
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
            yield LocalJob(process, group, control)
        finally:
            control.close()
            try:
                process.wait(timeout=_SETUP_TIMEOUT + _CLEANUP_TIMEOUT)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
            finally:
                if group is not None:
                    _confirm_end(directory, group, launch.attempt.execution_key)


def _confirm_end(directory: Path, group: int, execution_key: str) -> None:
    """End what a wrapper left that died before it could end the group."""
    if any((directory / name).exists() for name in ("receipt.json", "outcome.json")):
        return  # The wrapper writes these only after the last process has ended.
    recovery = recover_group(group, execution_key)
    if recovery.state == "unknown":
        problem = recovery.reason or "Processes of the step may still run"
        if recovery.pids:
            problem += f". Process IDs: {', '.join(map(str, recovery.pids))}"
        raise LiveProcessesError(problem)


@contextmanager
def _log(directory: Path) -> Iterator[BinaryIO | int]:
    try:
        log = (directory / "log.txt").open("wb")
    except OSError:
        yield subprocess.DEVNULL
        return
    with log:
        yield log


def _group_main(gate: int, report: int, command: tuple[str, ...]) -> None:
    # The leader stays unreaped until the wrapper finishes signaling its group.
    # The trainer can exit before its descendants do.
    os.write(report, b"R")
    if os.read(gate, 1) != b"1":
        return
    try:
        exit_code = subprocess.call(command, stdin=subprocess.DEVNULL)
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


def _read_report(launch: LocalLaunch) -> StepReport:
    if launch.report is None:
        return StepReport()
    try:
        return StepReport.model_validate_json(launch.report.read_bytes())
    except (OSError, ValueError):
        return StepReport()  # The command ended before it could write one.


def _run_group(
    launch: LocalLaunch, directory: Path, control: BinaryIO
) -> tuple[OutcomeClass | None, str, int | None, datetime]:
    started = datetime.now(UTC)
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
            print(group.pid, flush=True)
            if control.read(1) != b"1":
                return "infrastructure-failure", _FORGE_STOPPED, None, started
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
                    return "infrastructure-failure", "Cannot read the start marker", None, started
                return "replay-refused", "This local attempt already started", None, started

            if launch.device.count:
                assigned = visible_gpus(
                    probe_machine(directory).gpus, os.environ["CUDA_VISIBLE_DEVICES"]
                )
                if len(assigned) != launch.device.count or any(
                    gpu.device_type != launch.device.device_type for gpu in assigned
                ):
                    return "infrastructure-failure", "The allocated GPUs changed", None, started

            if select.select((control,), (), (), 0)[0]:
                return "infrastructure-failure", _FORGE_STOPPED, None, started
            start_time = time.monotonic()
            gate.write(b"1")
            ready, _, _ = select.select((control, report), (), (), launch.request.max_duration)
            if not ready or (
                launch.request.max_duration is not None
                and time.monotonic() - start_time >= launch.request.max_duration
            ):
                return "timed-out", "The local step reached max_duration", None, started
            if control in ready:
                return "infrastructure-failure", _FORGE_STOPPED, None, started
            status = report.readline()
            if status == b"E":
                return "code-failure", "Cannot start the trainer", None, started
            if not status:
                return (
                    "infrastructure-failure",
                    "The local group leader exited without a status",
                    None,
                    started,
                )
            code = int(status)
            if code:
                ending = (
                    f"was killed by signal {-code}" if code < 0 else f"exited with status {code}"
                )
                return "code-failure", f"The trainer {ending}", code, started
            return None, "", code, started
        finally:
            _drain_group(group)


def _collect_receipt(root: Path, launch: LocalLaunch, fields: AttemptRecord) -> Receipt:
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
    receipt = Receipt(
        **fields.model_dump(),
        code_sha256=launch.producer.code_sha256,
        outputs=outputs,
        untraced_files=_read_report(launch).untraced_files,
    )
    result = verify_receipt(
        root,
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


def _supervise(root: Path, launch: LocalLaunch, directory: Path, control: BinaryIO) -> int:
    try:
        outcome, message, exit_code, started = _run_group(launch, directory, control)
    except (OSError, ValueError, subprocess.SubprocessError, TimeoutError):
        outcome, message, exit_code, started = (
            "infrastructure-failure",
            "The local wrapper could not supervise the process group",
            None,
            datetime.now(UTC),
        )
    fields = AttemptRecord(
        **launch.attempt.model_dump(),
        device=launch.device,
        started_at=started,
        finished_at=datetime.now(UTC),
        forge_version=version("mivern-forge"),
    )
    if outcome is None:
        try:
            receipt = _collect_receipt(root, launch, fields)
        except (OSError, ValueError, RuntimeError):
            outcome, message = "code-failure", "The trainer did not produce valid declared outputs"
        else:
            write_record(
                directory / "receipt.json",
                receipt.model_copy(update={"finished_at": datetime.now(UTC)}),
            )
            return 0
    # Only a command that ran to its end has an exit code. Its report says why it failed.
    report = StepReport() if exit_code is None else _read_report(launch)
    if report.input is not None:
        outcome = "input-corrupt"
    write_record(
        directory / "outcome.json",
        Outcome(
            **fields.model_dump(),
            outcome_class=outcome,
            message=report.message or message,
            exit_code=exit_code,
            input=report.input,
        ),
    )
    return 1


def main(arguments: Sequence[str]) -> int:
    """Run as the wrapper of an attempt, or as the leader of its process group."""
    if arguments[0] == "--group":
        _group_main(int(arguments[1]), int(arguments[2]), tuple(arguments[3:]))
        return 0
    return _wrapper_main(Path(arguments[0]))
