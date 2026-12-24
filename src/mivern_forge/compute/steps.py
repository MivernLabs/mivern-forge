"""Run steps with a compute request on the machine that runs Forge."""

from __future__ import annotations

import codecs
import fcntl
import os
import shutil
import subprocess
import sys
import time
import uuid
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from itertools import chain
from pathlib import Path
from threading import Lock
from typing import BinaryIO

from pydantic import JsonValue

from mivern_forge.compute.acceptance import (
    TerminalEvidence,
    accept_receipt,
    read_outcome,
    retry_class,
)
from mivern_forge.compute.checkpoints import HOLDING_PREFIX
from mivern_forge.compute.inventory import GPU, GPUAllocator
from mivern_forge.compute.local import LocalJob, LocalLaunch, free_port, local_job
from mivern_forge.compute.records import (
    AttemptIdentity,
    CheckpointRef,
    CheckpointSource,
    ComputeRequest,
    Outcome,
    Receipt,
    RetryClass,
)
from mivern_forge.compute.recovery import WRAPPER_LOCK, Recovery, recover_group
from mivern_forge.pipeline.artifacts import ArtifactRef, Producer
from mivern_forge.pipeline.operations import Port
from mivern_forge.pipeline.planning import PlannedCompute, PlannedStep
from mivern_forge.pipeline.state import CancelReason, OpenAttempt, SavedAttempt

ADAPTER = "local"
_POLL_SECONDS = 0.25
_WRAPPER_TIMEOUT = 30


class UnreadableReceipt(RuntimeError):
    """A step finished, and Forge cannot tell whether its outputs are whole."""


@dataclass(frozen=True)
class AttemptEnd:
    """What the files of an ended attempt prove. ``failure`` is empty with an accepted receipt."""

    receipt: Receipt | None
    failure: RetryClass | None
    message: str
    outcome: Outcome | None = None


@dataclass(frozen=True)
class StepLaunch:
    """One attempt of a step, with the inputs that Forge accepted for it."""

    step: PlannedStep
    compute: PlannedCompute
    attempt: AttemptIdentity
    inputs: Mapping[str, ArtifactRef]
    input_stores: Mapping[str, Path]
    checkpoints: CheckpointSource
    # The checkpoint that the user chose for this attempt.
    resume_checkpoint: CheckpointRef | None = None

    @property
    def request(self) -> ComputeRequest:
        return self.compute.request.model_copy(
            update={"inputs": dict(self.inputs), "resume_checkpoint": self.resume_checkpoint}
        )

    @property
    def producer(self) -> Producer:
        return self.step.operation.producer(self.attempt.result_key)


def _task_json(launch: StepLaunch, store: Path, workdir: Path) -> str:
    # The worker module loads the whole library, and only the step process needs it.
    from mivern_forge.compute.worker import StepTask

    operation = launch.step.operation
    files = () if operation.trace is None else operation.trace.files
    return StepTask(
        attempt=launch.attempt,
        source=launch.compute.source,
        base_dir=launch.compute.base_dir,
        import_path=tuple(
            str(Path(entry).resolve()) if entry == "" else entry for entry in sys.path
        ),
        files={file.path: file.source_sha256 for file in files},
        operation=operation.identity(),
        semantic_parameters=launch.step.parameters.semantic,
        producer=launch.producer,
        inputs=dict(launch.inputs),
        input_stores=dict(launch.input_stores),
        output_store=store,
        workdir=workdir,
    ).model_dump_json()


def _print(text: str) -> None:
    sys.stdout.write(text)
    sys.stdout.flush()


class LogReader:
    """Copy what the step prints to the output of this process."""

    def __init__(self, path: Path, write: Callable[[str], None] = _print) -> None:
        self._path = path
        self._write = write
        self._stream: BinaryIO | None = None
        self._broken = False
        self._decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")

    def forward(self) -> None:
        if self._broken:
            return
        if self._stream is None:
            try:
                self._stream = self._path.open("rb")
            except OSError:
                return  # The log is a best effort, and it does not exist before the start.
        try:
            while content := self._stream.read(1024 * 1024):
                self._write(self._decoder.decode(content))
        except (OSError, ValueError):
            self._broken = True  # The reader of the output is gone. The log file has it all.

    def close(self) -> None:
        self.forward()
        if self._stream is not None:
            self._stream.close()


class LocalCompute:
    """Start, follow and recover the attempts of one workspace. The caller holds its lock."""

    def __init__(self, workspace: Path) -> None:
        self._workspace = workspace
        self._gpus = GPUAllocator(workspace)
        self._ports: set[int] = set()
        self._ports_lock = Lock()

    @contextmanager
    def _main_port(self) -> Iterator[int]:
        with self._ports_lock:
            port = None
            while port is None or port in self._ports:
                port = free_port()
            self._ports.add(port)
        try:
            yield port
        finally:
            with self._ports_lock:
                self._ports.discard(port)

    def reserve(
        self,
        execution_key: str,
        compute: PlannedCompute,
        *,
        on_wait: Callable[[str], None],
        check_cancelled: Callable[[], None],
    ) -> tuple[GPU, ...]:
        """Wait until enough GPUs are free."""
        waiting = False
        while True:
            try:
                return self._gpus.acquire(execution_key, compute.check, timeout=_POLL_SECONDS)
            except TimeoutError:
                if not waiting:
                    on_wait(f"Waiting for {compute.request.gpus_per_node} free GPUs")
                    waiting = True
            check_cancelled()

    def release(self, execution_key: str) -> None:
        """Return the GPUs. Call this only if no process of the attempt is alive."""
        self._gpus.release(execution_key)

    def release_all_except(self, execution_keys: set[str]) -> None:
        self._gpus.release_all_except(execution_keys)

    def run(
        self,
        launch: StepLaunch,
        store: Path,
        gpus: tuple[GPU, ...],
        *,
        save_process: Callable[[list[dict[str, JsonValue]]], None],
        check_cancelled: Callable[[], None],
    ) -> None:
        """Run one attempt until its process group has ended.

        ``save_process`` gets the process group, the GPUs and the port before step code runs. An
        exception from ``check_cancelled`` stops the step. LiveProcessesError means that a process
        of the attempt can still be alive.
        """
        folder = self._workspace / "work" / launch.attempt.execution_key
        workdir = folder / "step"  # The step finds it empty.
        workdir.mkdir(parents=True)
        checkpoint_dir = folder / "checkpoints"
        checkpoint_dir.mkdir()
        task, report = folder / "task.json", folder / "report.json"
        task.write_text(_task_json(launch, store, workdir), encoding="utf-8")
        device = launch.compute.check.device
        assert device is not None  # Planning refuses a request that this machine cannot meet.
        optimize = ("-" + "O" * sys.flags.optimize,) if sys.flags.optimize else ()
        with self._main_port() as port:
            local = LocalLaunch(
                attempt=launch.attempt,
                request=launch.request,
                producer=launch.producer,
                outputs=launch.step.operation.outputs,
                command=(
                    sys.executable,
                    "-u",  # The log then keeps what a killed step printed.
                    *optimize,
                    "-m",
                    "mivern_forge.compute.worker",
                    str(task),
                    str(report),
                ),
                cwd=Path.cwd(),
                device=device,
                checkpoint_dir=checkpoint_dir,
                checkpoints=launch.checkpoints,
                main_port=port,
                report=report,
            )
            log = LogReader(store / launch.attempt.directory / "log.txt")
            try:
                with local_job(store, local, gpus=gpus) as job:
                    saved_at = datetime.now(UTC).isoformat()
                    entries: list[tuple[str, JsonValue]] = [
                        ("process-group", job.group),
                        *(("gpu", gpu.uuid) for gpu in gpus),
                        ("main-port", port),
                    ]
                    save_process(
                        [{"kind": kind, "id": value, "time": saved_at} for kind, value in entries]
                    )
                    check_cancelled()  # A request can arrive during the preparation.
                    job.start()
                    _follow(job, log, check_cancelled)
            finally:
                log.close()
                for held in folder.glob(f"{HOLDING_PREFIX}*"):  # A killed wrapper leaves one.
                    shutil.rmtree(held, ignore_errors=True)


def _follow(job: LocalJob, log: LogReader, check_cancelled: Callable[[], None]) -> None:
    while True:
        try:
            job.wait(_POLL_SECONDS)
            return
        except subprocess.TimeoutExpired:
            log.forward()
            check_cancelled()


def new_attempt(run_id: str, step: str, result_key: str, execution_key: str) -> AttemptIdentity:
    return AttemptIdentity(
        run_id=run_id,
        step=step,
        result_key=result_key,
        execution_key=execution_key,
        generation=uuid.uuid4().hex[:12],
    )


def generations(store: Path, execution_key: str) -> list[Path]:
    """Return the directory of each start of an attempt. An unreadable folder is an error."""
    try:
        names = os.listdir(store / "attempts" / execution_key)
    except FileNotFoundError:
        return []
    return [store / "attempts" / execution_key / n for n in sorted(names) if n.startswith("gen-")]


def unreadable_path(store: Path, execution_key: str) -> Path | None:
    """Return a file or folder of an attempt that exists and that this process cannot read."""
    attempts = store / "attempts"
    folder = attempts / execution_key
    for path in chain((store, attempts, folder), folder.rglob("*")):
        mode = os.R_OK | os.X_OK if os.path.isdir(path) else os.R_OK
        if os.path.lexists(path) and not os.access(path, mode):
            return path
    return None


def accepted_receipt(
    store: Path,
    saved: SavedAttempt,
    step: PlannedStep,
    *,
    run_id: str,
    result_key: str,
    inputs: Mapping[str, ArtifactRef],
) -> Receipt | None:
    """Return the receipt of an ended attempt, if one of its starts left a valid one.

    Raise UnreadableReceipt if the step finished and its files cannot be used.
    """
    if step.compute is None:
        return None
    request = step.compute.request.model_copy(update={"inputs": dict(inputs)})
    try:
        directories = generations(store, saved.attempt_id)
    except OSError as error:
        raise UnreadableReceipt(f"Cannot read the files of the attempt. {error}") from error
    for directory in directories:
        attempt = AttemptIdentity(
            run_id=run_id,
            step=saved.step,
            result_key=result_key,
            execution_key=saved.attempt_id,
            generation=directory.name.removeprefix("gen-"),
        )
        accepted = accept_receipt(
            store,
            attempt,
            request,
            outputs=step.operation.outputs,
            producer=step.operation.producer(result_key),
        )
        if accepted.state == "unknown":
            raise UnreadableReceipt(
                f"Step {step.name}: an earlier attempt finished, but Forge cannot use its receipt. "
                f"{accepted.reason}. Restore the files in {directory}, approve another attempt, or "
                "use a new run ID"
            )
        if accepted.receipt is not None:
            return accepted.receipt
    return None


def read_end(
    store: Path,
    attempt: AttemptIdentity,
    request: ComputeRequest,
    *,
    outputs: Mapping[str, Port],
    producer: Producer,
    cancel_reason: CancelReason | None,
) -> AttemptEnd:
    """Apply the order of checks to an attempt whose processes have ended."""
    receipt = accept_receipt(store, attempt, request, outputs=outputs, producer=producer)
    if receipt.receipt is not None:
        return AttemptEnd(receipt.receipt, None, "")
    outcome = read_outcome(store, attempt)
    failure = retry_class(
        TerminalEvidence(
            receipts=(receipt,),
            cancel_reason=cancel_reason,
            outcomes=() if outcome.record is None else (outcome.record,),
            outcome_unknown=outcome.state == "unknown",
        )
    )
    message = receipt.reason or outcome.reason or "The step process ended without a record"
    if outcome.record is not None:
        message = outcome.record.message
    return AttemptEnd(None, failure, message, outcome.record)


def _wrappers_ended(directories: list[Path]) -> bool:
    """Wait until the wrapper of a stopped Forge process has written its records."""
    deadline = time.monotonic() + _WRAPPER_TIMEOUT
    for directory in directories:
        try:
            lock = (directory / WRAPPER_LOCK).open("rb")
        except FileNotFoundError:
            continue  # The wrapper did not get to its first line.
        with lock:
            while True:
                try:
                    fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        return False
                    time.sleep(0.05)
    return True


def recover_attempt(store: Path, attempt: OpenAttempt) -> Recovery:
    """End the processes that a stopped Forge process left for an attempt."""
    if attempt.group is not None:
        recovery = recover_group(attempt.group, attempt.attempt_id)
        if recovery.state == "unknown":
            return recovery
    try:
        if not _wrappers_ended(generations(store, attempt.attempt_id)):
            return Recovery("unknown", reason="The wrapper of the step still runs")
    except OSError:
        pass  # The group has ended, and ``recovered_end`` says what it cannot read.
    return Recovery("ended")


def recovered_end(store: Path, attempt: OpenAttempt) -> AttemptEnd:
    """Apply the order of checks to an attempt of a stopped Forge process.

    The plan and the request that Forge saved at the start take the place of the current plan.
    """
    try:
        directories = generations(store, attempt.attempt_id)
    except OSError as error:
        return AttemptEnd(None, "unknown", f"Cannot read the files of the attempt. {error}")
    if not directories and attempt.group is not None:
        folder = store / "attempts" / attempt.attempt_id
        return AttemptEnd(None, "unknown", f"The folder {folder} of the attempt is missing")
    if not directories:
        message = "The Forge process stopped before the step started"
        return AttemptEnd(None, "infrastructure-failure", message)
    operation = attempt.operation
    return read_end(
        store,
        AttemptIdentity(
            run_id=attempt.run_id,
            step=attempt.step,
            result_key=attempt.task_key,
            execution_key=attempt.attempt_id,
            generation=directories[-1].name.removeprefix("gen-"),
        ),
        ComputeRequest.model_validate_json(attempt.request_json),
        outputs={name: Port.model_validate(port) for name, port in operation["outputs"].items()},
        producer=Producer(
            operation=operation["operation"],
            code_sha256=operation["code_sha256"],
            environment_sha256=operation["environment_sha256"],
            task_key=attempt.task_key,
        ),
        cancel_reason=attempt.cancel_reason,
    )
