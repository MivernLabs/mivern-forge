"""Run one start of a remote attempt on a worker, and save what it leaves."""

from __future__ import annotations

import os
import select
import shutil
import sys
import time
import uuid
from collections.abc import Callable, Iterator, Mapping
from contextlib import suppress
from datetime import datetime
from functools import cached_property
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Thread
from typing import TypeVar

import mivern_forge
from mivern_forge.compute.acceptance import accept_receipt
from mivern_forge.compute.checkpoints import (
    RESUME_DIR_ENV,
    CheckpointSaver,
    CheckpointUnusable,
    MainSaver,
    NodeSaver,
    SearchStopped,
    fetch_checkpoint,
    find_checkpoint,
    log_note,
    resume_folder,
)
from mivern_forge.compute.cluster import (
    SAVES_FOLDER,
    START_FILE,
    ClusterRecords,
    name_nodes,
    node_folder,
    report_file,
    save_name,
)
from mivern_forge.compute.inventory import GPU, probe_machine, visible_gpus
from mivern_forge.compute.local import (
    LAST_SAVE_TIMEOUT,
    LiveProcessesError,
    LocalLaunch,
    ProcessGroup,
    StepEnding,
    collect_receipt,
    failed_outcome,
    free_port,
    invalid_outputs,
    process_group,
    read_report,
    step_environment,
)
from mivern_forge.compute.records import (
    AttemptRecord,
    CheckpointRef,
    ClusterStart,
    Device,
    NodeReport,
    Outcome,
    Receipt,
    StartMarker,
    Topology,
    encode_record,
)
from mivern_forge.compute.remote import (
    CODE_FOLDER,
    ProviderRefused,
    ProviderUnavailable,
    RemoteTask,
    StartMarkers,
    WorkerFiles,
)
from mivern_forge.compute.steps import LogReader
from mivern_forge.pipeline.artifacts import ContractRegistry, file_digest
from mivern_forge.pipeline.storage import FileArtifactStore

Clock = Callable[[], datetime]
# The seconds before each try to save files and to confirm that they are there.
_SAVE_WAITS = (0, 1, 5)
# Keep time for the receipt when output confirmation runs into the finish margin.
_RECEIPT_RESERVE = 10
_RECEIPT_SEARCH_SECONDS = 10
_OUTPUT_UNCONFIRMED = "Cannot confirm that the output files were saved"
# The part of the finish margin that the newest checkpoint can use. The outcome needs the rest.
_LAST_SAVE_SHARE = 0.5
# How long the wrapper saves the newest checkpoint after the provider told it to stop. Modal gives
# 30 seconds in all.
_INTERRUPTED_SAVE_TIMEOUT = 10
# How often the wrapper copies new lines of the step to the provider's own log, and how long it
# waits for the last ones.
_LOG_POLL_SECONDS = 0.5
_LOG_END_SECONDS = 5.0
# How often a node of a cluster looks for the records of the others. The provider does not end the
# others after an error on one node, so a look is all that stops them. A file shows up about a second
# after its upload, and fewer seconds would only add requests to the storage from every node.
_LOOK_SECONDS = 5.0
# How long node 0 waits after a failure before it says what failed. When a node disappears, the
# trainers of the others lose their connection and end like a failure of the code. The provider then
# stops the other nodes too, and that took 12 seconds in the one case that was measured.
_SETTLE_SECONDS = 30.0
# How long after the stop time node 0 waits for the reports of nodes that ended their step in time.
# One look every 5 seconds needs that much for a node to save its log and its report. It uses at
# most a third of the finish margin. Modal has 30 seconds, so that 20 are left, 10 for the outputs
# and 10 for the receipt.
_REPORT_GRACE_SECONDS = 10.0
_REPORT_GRACE_SHARE = 1 / 3
_STDOUT = 1
_T = TypeVar("_T")


# The ending of a node that stopped its step because of another one, which says why.
_ENDED_ELSEWHERE = StepEnding("infrastructure-failure", "Another node ended the attempt")
_INTERRUPTED = StepEnding("infrastructure-failure", "The provider stopped the worker")
# The ending of a healthy step that this node stopped because node 0 asked for the last checkpoint.
_STOPPED = StepEnding("infrastructure-failure", "Node 0 asked for the last checkpoint")


class AttemptFailed(RuntimeError):
    """This start left no receipt. Its outcome record says why, if the worker could save one."""


class _RetryWindow:
    """Bound storage retries by the caller's deadline."""

    def __init__(
        self,
        seconds_left: Callable[[], float],
        expired: Callable[[], Exception],
    ) -> None:
        self._seconds_left = seconds_left
        self._expired = expired

    def check(self) -> None:
        if self._seconds_left() <= 0:
            raise self._expired()

    def wait(self, seconds: float) -> None:
        self.check()
        if seconds:
            time.sleep(min(seconds, max(0, self._seconds_left())))
            self.check()

    def read(self, operation: Callable[[str], _T], path: str, *, check_deadline: bool) -> _T:
        last_error = None
        for wait in _SAVE_WAITS:
            if wait or check_deadline:
                self.wait(wait)
            try:
                found = operation(path)
            except ProviderUnavailable as error:
                last_error = error
                continue
            if check_deadline:
                self.check()
            return found
        self.check()
        raise ProviderUnavailable(f"Cannot read storage at {path}") from last_error


class _WorkerFileReads:
    """Read and list storage within a shared retry window."""

    def __init__(
        self, files: WorkerFiles, window: _RetryWindow, *, check_deadline: bool = True
    ) -> None:
        self.mount = files.mount
        self.fetch = files.fetch
        self._files = files
        self._window = window
        self._check_deadline = check_deadline

    def read(self, path: str) -> bytes | None:
        return self._window.read(self._files.read, path, check_deadline=self._check_deadline)

    def list(self, path: str) -> dict[str, int]:
        return self._window.read(self._files.list, path, check_deadline=self._check_deadline)


def run_attempt(
    task_json: str,
    files: WorkerFiles,
    markers: StartMarkers,
    provider_job_id: str,
    *,
    clock: Clock,
    environment: Mapping[str, str],
    topology: Topology | None = None,
) -> None:
    """Run one start of an attempt. Return only if the attempt has a receipt that can be read.

    The provider calls this on every start, in a process that imports Forge from the job's folder.
    ``environment`` is what the step process inherits, so the provider leaves its own credentials
    out of it.

    A step on several nodes needs this call on each of them, with its ``topology``. A node other
    than 0 writes no receipt and no outcome. It returns when its part of the step succeeded or
    another node ended the attempt, so only the records say how the attempt ended.
    """
    task = RemoteTask.model_validate_json(task_json)
    nodes = 1 if topology is None else len(topology.addresses)
    if nodes != task.request.nodes:
        raise ValueError(
            f"The provider started {nodes} nodes, and the plan has {task.request.nodes}"
        )
    with TemporaryDirectory(prefix="forge-", ignore_cleanup_errors=True) as folder:
        # Forge compares paths of loaded modules, which are resolved, with paths below this folder.
        scratch = Path(folder).resolve()
        start = (task, files, markers, provider_job_id, clock, environment, scratch)
        if topology is None:
            _Start(*start).run()
        elif topology.rank == 0:
            _MainNode(*start, topology).run()
        else:
            _OtherNode(*start, topology).run()


class _LiveLog:
    """Copy the log of a start to the output of this process, which a provider shows as its log.

    ``ending`` is the last line, and ``prefix`` starts every line. An output that nobody reads
    cannot hold up the step.
    """

    def __init__(self, path: Path, heading: str, prefix: str = "") -> None:
        self._log = LogReader(path, self._write)
        self._heading = heading
        self._prefix = prefix
        self._in_line = False
        self.ending: str | None = None
        self._ended = Event()
        self._thread = Thread(target=self._run, name="forge-live-log", daemon=True)

    def __enter__(self) -> _LiveLog:
        self._thread.start()
        return self

    def __exit__(self, *_: object) -> None:
        self._ended.set()
        self._thread.join(_LOG_END_SECONDS)

    def _run(self) -> None:
        with suppress(OSError, ValueError):
            self._write(f"forge: {self._heading}\n")
            while not self._ended.wait(_LOG_POLL_SECONDS):
                self._log.forward()
            self._log.close()
            if self.ending is not None:
                start = "\n" if self._in_line else ""
                self._write(f"{start}forge: {self.ending}\n")

    def _write(self, text: str) -> None:
        # Python aborts at its exit if a thread still waits inside sys.stdout.
        content = self._marked(text).encode(errors="replace")
        while content:
            content = content[os.write(_STDOUT, content) :]
        if text:
            self._in_line = not text.endswith("\n")

    def _marked(self, text: str) -> str:
        if not self._prefix or not text:
            return text
        start = "" if self._in_line else self._prefix
        end = "\n" if text.endswith("\n") else ""
        return start + text.removesuffix("\n").replace("\n", f"\n{self._prefix}") + end


def _worker_failure(error: Exception) -> StepEnding:
    if isinstance(error, SearchStopped):
        message = "The worker reached its time limit while checking files. Raise max_duration"
        return StepEnding("timed-out", message)
    return StepEnding(
        "infrastructure-failure", f"The worker failed. {type(error).__name__}: {error}"
    )


class _Start:
    """One generation of an attempt on its only node."""

    def __init__(
        self,
        task: RemoteTask,
        files: WorkerFiles,
        markers: StartMarkers,
        provider_job_id: str,
        clock: Clock,
        environment: Mapping[str, str],
        scratch: Path,
        topology: Topology | None = None,
    ) -> None:
        self.task = task
        self.files = files
        self.markers = markers
        self.provider_job_id = provider_job_id
        self.clock = clock
        self.environment = environment
        self.scratch = scratch
        self.topology = topology
        self.rank = 0 if topology is None else topology.rank
        # The outputs before the upload. Paths below it are the same as in the file location.
        self.store = scratch / "store"
        self.workdir = scratch / "step"
        self.started = clock()
        # Receipt discovery precedes the claim that supplies the original start time.
        self.stop_time = task.limits.stop_time(self.started)
        self.reads = _WorkerFileReads(files, _RetryWindow(self._seconds_left, SearchStopped))
        generation = uuid.uuid4().hex[:12] if topology is None else topology.generation
        self.attempt = task.attempt.model_copy(update={"generation": generation})
        # Where this node keeps its log, below the store and in the file location.
        self.folder = self.attempt.directory
        if self.rank:
            self.folder = f"{self.attempt.directory}/{node_folder(self.rank)}"
        request = task.request
        self.device = Device(
            device_type=request.device_type or "cpu",
            count=request.gpus_per_node,
            world_size=request.world_size,
        )
        self.launch = LocalLaunch(
            attempt=self.attempt,
            request=request,
            producer=task.producer,
            outputs=task.outputs,
            command=(
                sys.executable,
                "-u",  # The log then keeps what a killed step printed.
                "-P",  # Forge sets the import path, and the current folder is not on it.
                "-m",
                "mivern_forge.compute.worker",
                str(scratch / "task.json"),
                str(scratch / "report.json"),
            ),
            cwd=self.workdir,
            device=self.device,
            checkpoint_dir=scratch / "checkpoints",
            checkpoints=task.checkpoints,
            main_port=free_port(),
            report=scratch / "report.json",
        )
        self.note = log_note(self.store / self.folder)
        self.saver = self._new_saver()
        self.gpus: tuple[GPU, ...] = ()
        self.resumed_from: CheckpointRef | None = None
        # The last line of the log. This text stays if the upload of a receipt has no answer.
        self.ending = f"This worker cannot confirm that step {task.attempt.step} saved a result"

    def _new_saver(self) -> CheckpointSaver:
        return CheckpointSaver(
            self.launch.checkpoint_dir, self.files, self.attempt, clock=self.clock, note=self.note
        )

    def run(self) -> None:
        attempt = self.attempt
        heading = (
            f"Mivern Forge {self.task.forge_version}, run {attempt.run_id}, step {attempt.step}, "
            f"attempt {attempt.execution_key}"
        )
        prefix = f"[node {self.rank}] " if self.rank else ""
        with _LiveLog(self.store / self.folder / "log.txt", heading, prefix) as log:
            try:
                self.ending = self._run()
            finally:
                log.ending = self.ending
                self.saver.stop()

    def _run(self) -> str:
        """Run the start, and return the last line of its log if the attempt has a result."""
        receipt = None
        saved = f"Step {self.attempt.step} has a saved result"
        try:
            try:
                self.files.fetch(())
                if self._has_receipt():
                    self._announce(run=False)
                    return saved
                ending = self._claim() or self._run_step()
                if ending.outcome is None:
                    self.saver.pause()
                    ending, receipt = self._save_outputs(ending)
            except Exception as error:  # noqa: BLE001 - this start ends here and reports the reason
                ending = _worker_failure(error)
            time_left = self._last_save_time()
            outcome = None if receipt is not None else self._settle(ending)
        except BaseException:
            # The provider takes the worker away, and the step process has ended already.
            with suppress(Exception):
                self._save_outcome(self._interruption())
            self._finish_interrupted_save()
            raise
        if receipt is None:
            try:
                self.saver.finish(time_left)
            finally:  # The provider can stop the worker during the wait.
                self._save_outcome(
                    outcome or failed_outcome(self.launch, self._fields(), ending),
                    keep_trying=self.topology is not None,
                )
            raise AttemptFailed(self.ending)
        # A failure from here on leaves no outcome, because the receipt can exist already.
        self._save_record("receipt.json", encode_record(receipt))
        return saved

    def _announce(self, *, run: bool) -> None:
        """Tell the other nodes whether to run the step. There are none here."""

    def _settle(self, ending: StepEnding) -> Outcome | None:
        """Find out what failed first on a cluster. None means that this node knows it already."""
        return None

    def _interruption(self) -> Outcome:
        """Return the outcome of a start that the provider stopped."""
        return failed_outcome(self.launch, self._fields(), _INTERRUPTED)

    def _look(self) -> StepEnding | None:
        """Return the ending that another node gives to this step. There are none here."""
        return None

    def _has_receipt(self) -> bool:
        """Say whether another start left a receipt that Forge would accept."""
        base = f"attempts/{self.attempt.execution_key}"
        # A restart can confirm a previous receipt after the step's time limit.
        deadline = time.monotonic() + _RECEIPT_SEARCH_SECONDS
        window = _RetryWindow(
            lambda: deadline - time.monotonic(),
            lambda: ProviderUnavailable("Cannot confirm an earlier receipt within the search time"),
        )
        reads = _WorkerFileReads(self.files, window, check_deadline=False)
        for path in sorted(reads.list(base)):
            directory, _, name = path.removeprefix(f"{base}/").partition("/")
            if not directory.startswith("gen-") or name != "receipt.json":
                continue
            attempt = self.attempt.model_copy(update={"generation": directory.removeprefix("gen-")})
            found = accept_receipt(
                reads,
                attempt,
                self.task.request,
                outputs=self.task.outputs,
                producer=self.task.producer,
                raise_on_unavailable=True,
            )
            if found.state == "accepted":
                return True
        return False

    def _claim(self) -> StepEnding | None:
        """Add or read the start marker. Return an ending if this start may not run the step."""
        limits = self.task.limits
        mine = StartMarker(
            run_id=self.attempt.run_id,
            step=self.attempt.step,
            result_key=self.attempt.result_key,
            generation=self.attempt.generation,
            started_at=self.started,
            provider_job_id=self.provider_job_id,
        )
        try:
            marker = self.markers.claim(self.attempt.execution_key, mine)
        except ProviderUnavailable:
            marker = None
        if marker is None:
            return StepEnding("infrastructure-failure", "Cannot read the start marker")
        if marker.started_at > limits.start_by:
            message = "The first start came after max_queue_time. A longer one gives it more time"
            return StepEnding("infrastructure-failure", message)
        if marker.generation != self.attempt.generation and not self.task.replay_safe:
            message = (
                "The provider started the step again, and the step is not replay-safe. Approve "
                "another attempt, or set replay_safe if the step may repeat its work"
            )
            return StepEnding("replay-refused", message)
        self.stop_time = limits.stop_time(marker.started_at)
        return None

    def _seconds_left(self) -> float:
        return (self.stop_time - self.clock()).total_seconds()

    def _check_time(self) -> None:
        if self._seconds_left() <= 0:
            raise SearchStopped

    def _last_save_time(self) -> Callable[[], float]:
        """Return how much time a last save has left."""
        end, margin = time.monotonic() + LAST_SAVE_TIMEOUT, self.task.limits.finish_margin

        def left() -> float:
            return min(end - time.monotonic(), self._seconds_left() + margin * _LAST_SAVE_SHARE)

        return left

    def _finish_interrupted_save(self) -> None:
        end = time.monotonic() + _INTERRUPTED_SAVE_TIMEOUT
        self.saver.finish(lambda: end - time.monotonic())

    def _run_step(self) -> StepEnding:
        if (problem := self._check_worker() or self._choose_checkpoint()) is not None:
            return problem
        self._announce(run=True)
        return self._fetch_inputs() or self._run_code()

    def _check_worker(self) -> StepEnding | None:
        """Check the time, the GPUs and the code of this node."""
        if self._seconds_left() <= 0:
            return StepEnding("timed-out", "The step had no time left at this start")
        if self.device.count:
            machine = probe_machine(self.scratch)
            self.gpus = visible_gpus(machine.gpus, self.environment.get("CUDA_VISIBLE_DEVICES"))
            if (problem := self._check_device(self.gpus)) is not None:
                return StepEnding("infrastructure-failure", problem)
        if (problem := self._copy_code()) is not None:
            return StepEnding("code-failure", problem)
        (self.store / self.folder).mkdir(parents=True)
        return None

    def _choose_checkpoint(self) -> StepEnding | None:
        """Find the checkpoint to resume from and check every byte of it."""
        try:
            self.resumed_from = self._find_checkpoint()
        except SearchStopped:
            message = "The check of the checkpoints reached the time limit. Raise max_duration"
            return StepEnding("timed-out", message)
        except CheckpointUnusable as error:
            return StepEnding("code-failure", str(error))
        if self.resumed_from is not None:
            self.note(f"The step resumes from {self.resumed_from.path}")
        return None

    def _run_code(self) -> StepEnding:
        self.workdir.mkdir()
        self.launch.checkpoint_dir.mkdir()
        self._write_task()
        environment = step_environment(self.launch, self.environment, self.gpus, self.topology)
        if self.resumed_from is not None:
            environment[RESUME_DIR_ENV] = str(resume_folder(self.files.mount, self.resumed_from))
        search = (str(_forge_folder()), environment.get("PYTHONPATH"))
        environment["PYTHONPATH"] = os.pathsep.join(filter(None, search))
        ending = None
        try:
            with process_group(self.launch, self.store / self.folder, environment) as group:
                ending = self._follow(group)
        except LiveProcessesError:
            # What is left ends with the worker. Until then it can still change the outputs.
            if ending is None or ending.outcome is None:
                raise
        return ending

    def _fetch_inputs(self) -> StepEnding | None:
        store = FileArtifactStore(self.files.mount, ContractRegistry())
        for name, ref in self.task.inputs.items():
            payload = f"{ref.path}/payload"
            try:
                try:
                    self.files.fetch((f"{ref.path}/artifact.json",), check=self._check_time)
                    manifest = store.read_manifest(ref)
                except (OSError, ValueError):
                    continue  # The step process reports a missing or invalid manifest.
                # Include extra files so that the step can check the whole input contract.
                paths = set(self.reads.list(payload))
                paths.update(f"{payload}/{item.path}" for item in manifest.payloads)
                with suppress(OSError):
                    self.files.fetch(sorted(paths), check=self._check_time)
            except ProviderUnavailable as error:
                message = (
                    f"Input {name} failed its check. Unverified artifact at {ref.path}: {error}"
                )
                return StepEnding("infrastructure-failure", message)
        return None

    def _find_checkpoint(self) -> CheckpointRef | None:
        return find_checkpoint(
            self.reads,
            self.attempt,
            self.task.checkpoints,
            self.task.request.resume_checkpoint,
            check=self._check_time,
            note=self.note,
        )

    def _follow(self, group: ProcessGroup) -> StepEnding:
        # The files of this node can arrive long after another node has failed.
        if (ending := self._look()) is not None:
            return ending
        left = self._seconds_left()
        if left > 0:
            group.start()
            self.saver.start()
            if (ending := self._wait_for_step(group, left)) is not None:
                return ending
        message = "The step reached its time limit. Raise max_duration if it needs more time"
        return StepEnding("timed-out", message)

    def _wait_for_step(self, group: ProcessGroup, left: float) -> StepEnding | None:
        """Wait until the step ends. None means that its time is over."""
        ready = select.select((group.report,), (), (), left)[0]
        # The clock can get ahead of the wait, for example while the machine is suspended.
        return group.ending() if ready and self._seconds_left() > 0 else None

    def _check_device(self, gpus: tuple[GPU, ...]) -> str | None:
        found = sorted({gpu.device_type or gpu.name for gpu in gpus})
        if found == [self.device.device_type] and len(gpus) == self.device.count:
            return None
        planned = self.device
        self.device = Device(
            device_type=", ".join(found) or "cpu", count=len(gpus), world_size=max(1, len(gpus))
        )
        actual = f"{len(gpus)} x {self.device.device_type}" if gpus else "no GPU"
        return f"The worker has {actual}, and the plan has {planned.count} x {planned.device_type}"

    def _copy_code(self) -> str | None:
        """Copy the sent code to local disk and check every sent file. Name one that differs."""
        job = _forge_folder().parent
        for name, expected in self.task.files.items():
            path = job / name
            try:
                if name.startswith(f"{CODE_FOLDER}/"):
                    path = self.scratch / name
                    path.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copyfile(job / name, path)
                matches = file_digest(path)[0] == expected
            except FileNotFoundError:
                matches = False
            if not matches:
                return f"The worker did not get the file {name} that the plan has"
        return None

    def _write_task(self) -> None:
        # The worker module loads the whole library, and only a start that runs the step needs it.
        from mivern_forge.compute.worker import SentCode, StepTask

        task, code = self.task, self.scratch / CODE_FOLDER
        base_dir = (code / task.base_dir).resolve()
        base_dir.mkdir(parents=True, exist_ok=True)
        dependencies = tuple(code / path for path in task.source.code_dependencies)
        step = StepTask(
            attempt=self.attempt,
            source=task.source.model_copy(update={"code_dependencies": dependencies}),
            base_dir=base_dir,
            import_path=tuple(str((code / path).resolve()) for path in task.import_path),
            files=task.counted,
            operation=task.operation,
            semantic_parameters=task.semantic_parameters,
            producer=task.producer,
            inputs=task.inputs,
            input_stores=dict.fromkeys(task.inputs, self.files.mount),
            output_store=self.store,
            workdir=self.workdir,
            node_rank=self.rank,
            sent=SentCode(folder=code, modules=task.modules),
        )
        (self.scratch / "task.json").write_text(step.model_dump_json(), encoding="utf-8")

    def _save_outputs(self, ending: StepEnding) -> tuple[StepEnding, Receipt | None]:
        """Upload the files that a finished step left, and describe them in a receipt."""
        try:
            receipt = collect_receipt(
                self.store, self.launch, self._fields(), resumed_from=self.resumed_from
            )
        except (OSError, ValueError, RuntimeError):
            return invalid_outputs(ending), None
        outputs: dict[str, Path] = {}
        for output in receipt.outputs.values():
            names = (f"payload/{item.path}" for item in output.manifest.payloads)
            for name in ("artifact.json", *names):
                path = f"{output.ref.path}/{name}"
                outputs[path] = self.store / path
        try:
            self._upload_outputs(outputs)
        except ProviderUnavailable as error:
            return StepEnding("infrastructure-failure", str(error)), None
        except ValueError as error:
            message = f"The provider refused the output files. {error}"
            return StepEnding("code-failure", message), None
        self._save_log()
        return ending, receipt.model_copy(update={"finished_at": self.clock()})

    def _upload_outputs(self, outputs: Mapping[str, Path]) -> None:
        """Upload the output files. An upload without an answer can have saved some of them."""
        margin = self.task.limits.finish_margin
        reserve = min(_RECEIPT_RESERVE, margin / 2)
        window = _RetryWindow(
            lambda: self._seconds_left() + margin - reserve,
            lambda: ProviderUnavailable(_OUTPUT_UNCONFIRMED),
        )
        missing = dict(outputs)
        for wait in _SAVE_WAITS:
            # Always give the first upload answer a chance to be confirmed.
            check = window.check if wait else None
            if check is not None:
                window.wait(wait)
            try:
                self.files.upload(missing)
                return
            except (ProviderUnavailable, FileExistsError):
                with suppress(ProviderUnavailable):
                    if check is not None:
                        check()
                    listed = self.files.list(self.attempt.directory)
                    if check is not None:
                        check()
                    missing = {
                        path: file
                        for path, file in missing.items()
                        if path not in listed or not self._saved(path, check)
                    }
            if not missing:
                return
        raise ProviderUnavailable(_OUTPUT_UNCONFIRMED)

    def _saved(self, path: str, check: Callable[[], None] | None) -> bool:
        saved = self.files.mount / path
        try:
            self.files.fetch((path,), check=check)
            return file_digest(saved, check) == file_digest(self.store / path, check)
        except OSError:
            return False

    def _save_log(self) -> None:
        path = f"{self.folder}/log.txt"
        with suppress(Exception):  # A missing log fails nothing.
            if (self.store / path).is_file():
                self.files.upload({path: self.store / path})

    def _fields(self) -> AttemptRecord:
        return AttemptRecord(
            **self.attempt.model_dump(),
            device=self.device,
            started_at=self.started,
            finished_at=self.clock(),
            forge_version=self.task.forge_version,
        )

    def _save_outcome(self, outcome: Outcome, *, keep_trying: bool = False) -> None:
        self._save_log()
        self.ending = (
            f"Step {outcome.step} ended without a result. {outcome.outcome_class}. "
            f"{outcome.message}"
        )
        try:
            self._save_record("outcome.json", encode_record(outcome), keep_trying=keep_trying)
        except Exception as error:
            raise AttemptFailed(self.ending) from error

    def _save_record(self, name: str, content: bytes, *, keep_trying: bool = False) -> None:
        """Upload a record and read it back. An upload that got no answer can have worked.

        ``keep_trying`` goes on until the stop time. It is for a record that other nodes wait for,
        because they cost money until they see it.
        """
        path = f"{self.attempt.directory}/{name}"
        # A refusal, such as one of a rate limit, can pass too.
        unsaved = (ProviderUnavailable, ProviderRefused) if keep_trying else (ProviderUnavailable,)
        for wait in self._save_waits(keep_trying):
            time.sleep(wait)
            with suppress(*unsaved, FileExistsError):
                self.files.upload({path: content})
            with suppress(*unsaved):
                if self.files.read(path) == content:
                    return
        raise ProviderUnavailable(f"Cannot confirm that {path} was saved")

    def _save_waits(self, keep_trying: bool) -> Iterator[float]:
        yield from _SAVE_WAITS
        while keep_trying and (left := self._seconds_left()) > 0:
            yield min(_LOOK_SECONDS, left)


class _ClusterNode(_Start):
    """What every node of a cluster does while its step runs."""

    @cached_property
    def records(self) -> ClusterRecords:
        # These reads have no retries of their own, because the next look comes soon.
        assert self.topology is not None
        return ClusterRecords(self.files, self.attempt, self.topology)

    def _wait_for_step(self, group: ProcessGroup, left: float) -> StepEnding | None:
        while left > 0:
            if select.select((group.report,), (), (), min(left, _LOOK_SECONDS))[0]:
                return group.ending() if self._seconds_left() > 0 else None
            if (ending := self._look()) is not None:
                return ending
            left = self._seconds_left()
        return None


class _MainNode(_ClusterNode):
    """Node 0. It decides for all nodes, and it alone writes the receipt or the outcome."""

    saver: MainSaver
    announced = False
    # What failed on this node itself.
    failure: Outcome | None = None

    def _new_saver(self) -> CheckpointSaver:
        return MainSaver(
            self.launch.checkpoint_dir,
            self.files,
            self.attempt,
            clock=self.clock,
            note=self.note,
            records=self.records,
            look_seconds=_LOOK_SECONDS,
        )

    def _announce(self, *, run: bool) -> None:
        assert self.launch.main_port is not None
        start = ClusterStart(
            **self.attempt.model_dump(),
            run=run,
            stop_time=self.stop_time,
            main_port=self.launch.main_port,
            checkpoint=self.resumed_from,
        )
        self.announced = True
        self._save_record(START_FILE, encode_record(start), keep_trying=True)

    def _look(self) -> StepEnding | None:
        failed = any(report.failure is not None for report in self.records.reports())
        return _ENDED_ELSEWHERE if failed else None

    def _run_step(self) -> StepEnding:
        ending = super()._run_step()
        return ending if ending.outcome is not None else self._wait_for_nodes(ending)

    def _wait_for_nodes(self, ending: StepEnding) -> StepEnding:
        """Wait until the step has succeeded on every node, because a result needs all of them.

        This node has finished in time, so the others get a part of the finish margin to say that
        they have too.
        """
        grace = min(_REPORT_GRACE_SECONDS, self.task.limits.finish_margin * _REPORT_GRACE_SHARE)
        while self._look() is None:
            if not self.records.missing():
                return ending
            if (left := self._seconds_left() + grace) <= 0:
                message = (
                    "The other nodes reached the time limit. Raise max_duration if they need more"
                )
                return StepEnding("timed-out", message)
            time.sleep(min(_LOOK_SECONDS, left))
        return _ENDED_ELSEWHERE

    def _settle(self, ending: StepEnding) -> Outcome | None:
        """Give the other nodes and the provider time to show what failed first.

        The step has ended on this node. The nodes save the last checkpoint at the same time.
        """
        if ending is not _ENDED_ELSEWHERE:
            self.failure = failed_outcome(self.launch, self._fields(), ending)
        if not self.announced:
            return self.failure  # No other node has started the step.
        end = time.monotonic() + _SETTLE_SECONDS
        self._ask_for_last_checkpoint()
        while True:
            reports = self.records.reports()
            missing = self.records.missing()
            waiting = missing or any(report.interrupted for report in reports)
            left = min(end - time.monotonic(), self._seconds_left())
            if left <= 0 or not waiting:
                break
            time.sleep(min(_LOOK_SECONDS, left))
        gone = {report.rank for report in reports if not _saves_after_its_report(report)}
        if time.monotonic() >= end:
            gone.update(missing)  # A node that runs its step has had the time to stop it.
        self.saver.give_up(gone)
        first = self._first_failure()
        message = first.message
        if missing:
            message = f"{message.rstrip('.')}. No report came from {name_nodes(missing)}"
        return first.model_copy(update={**dict(self._fields()), "message": message})

    def _ask_for_last_checkpoint(self) -> None:
        """Ask the other nodes to stop their step and to save the newest checkpoint of this node."""
        try:
            request = self.saver.ask_last()
            confirmed = False
            try:
                name = f"{SAVES_FOLDER}/{save_name(request.number)}"
                self._save_record(name, encode_record(request))
                confirmed = True
            finally:
                self.saver.last_sent(request, confirmed=confirmed)
        except Exception as error:  # noqa: BLE001 - the attempt ends without the last checkpoint
            self.note(f"Forge could not ask the other nodes for the last checkpoint. {error}")

    def _interruption(self) -> Outcome:
        first = self._first_failure(super()._interruption())
        return first.model_copy(update=dict(self._fields()))

    def _first_failure(self, interruption: Outcome | None = None) -> Outcome:
        """Return the failure of all nodes that came first by their clocks.

        A trainer that loses its connection to an interrupted node ends like a failure of the code,
        so an interruption makes every such failure doubtful. A lost node causes no other class.
        """
        reports = self.records.reports()
        found = [
            report.failure.model_copy(
                update={"message": f"Node {report.rank}: {report.failure.message}"}
            )
            for report in reports
            if report.failure is not None
        ]
        found.extend(own for own in (self.failure, interruption) if own is not None)
        found.sort(key=lambda failure: failure.finished_at)
        for failure in found:
            self.note(f"The step failed. {failure.outcome_class}. {failure.message}")
        if interruption is not None or any(report.interrupted for report in reports):
            found = [failure for failure in found if failure.outcome_class != "code-failure"]
        return found[0]

    def _save_outcome(self, outcome: Outcome, *, keep_trying: bool = False) -> None:
        try:
            super()._save_outcome(outcome, keep_trying=keep_trying)
        except AttemptFailed:
            raise
        except BaseException:
            # The other nodes run until they see this record.
            with suppress(Exception):
                super()._save_outcome(outcome)
            raise

    def _save_outputs(self, ending: StepEnding) -> tuple[StepEnding, Receipt | None]:
        ending, receipt = super()._save_outputs(ending)
        if receipt is None:
            return ending, None
        untraced = set(receipt.untraced_files)
        untraced.update(*(report.untraced_files for report in self.records.reports()))
        return ending, receipt.model_copy(update={"untraced_files": tuple(sorted(untraced))})


class _OtherNode(_ClusterNode):
    """A node other than 0. It runs the step when node 0 says so, and reports how it ended."""

    saver: NodeSaver
    asked_for_last = False

    def _new_saver(self) -> CheckpointSaver:
        return NodeSaver(
            self.launch.checkpoint_dir,
            self.files,
            self.attempt,
            clock=self.clock,
            note=self.note,
            rank=self.rank,
        )

    def _run(self) -> str:
        report, reported = None, False
        try:
            try:
                ending = self._run_step()
            except Exception as error:  # noqa: BLE001 - this node ends here and reports the reason
                ending = _worker_failure(error)
            stopped = f"Node {self.rank} stopped, because node 0 ended the attempt"
            if ending is _ENDED_ELSEWHERE:
                self._save_log()
                return stopped
            report = self._report(ending)
            self._save_report(report, keep_trying=True)
            reported = True
            if _saves_after_its_report(report):
                self._save_last_checkpoint()
        except AttemptFailed:
            raise
        except BaseException:
            # The rule of node 0 for its class holds here too. A finished part stays finished, and
            # only a failure of the code can come from the interruption.
            failure = None if report is None else report.failure
            if report is None or (failure and failure.outcome_class == "code-failure"):
                report = self._report(_INTERRUPTED)
            if not reported:
                with suppress(Exception):
                    self._save_report(report)
            self._finish_interrupted_save()
            raise
        if report.failure is not None:
            raise AttemptFailed(self.ending)
        if report.stopped:
            return stopped
        return f"Node {self.rank} finished its part of step {self.attempt.step}"

    def _save_last_checkpoint(self) -> None:
        """Save what node 0 still asks for, until it ends the attempt."""
        time_left = self._last_save_time()
        self.saver.end_step()
        while self._look() is not _ENDED_ELSEWHERE and (left := time_left()) > 0:
            time.sleep(min(_LOOK_SECONDS, left))

    def _choose_checkpoint(self) -> StepEnding | None:
        """Wait for the decision of node 0, and get the checkpoint that it has verified."""
        while True:
            # A node that comes late can find both records.
            if self.records.outcome() is not None:
                return _ENDED_ELSEWHERE
            if (start := self.records.start()) is not None:
                break
            if (left := self._seconds_left()) <= 0:
                message = "Node 0 did not say before the time limit whether to run the step"
                return StepEnding("timed-out", message)
            time.sleep(min(_LOOK_SECONDS, left))
        if not start.run:
            return _ENDED_ELSEWHERE
        self.stop_time = start.stop_time
        self.launch = self.launch.model_copy(update={"main_port": start.main_port})
        # The first fetch prepares the local root, so it has to come after the wait. The root then
        # has everything that node 0 saw.
        self.files.fetch(())
        if start.checkpoint is None:
            return None
        problem = fetch_checkpoint(self.reads, start.checkpoint, check=self._check_time)
        if problem is not None:
            message = f"This node cannot use checkpoint {start.checkpoint.path}. {problem}"
            return StepEnding("infrastructure-failure", message)
        self.resumed_from = start.checkpoint
        self.note(f"The step resumes from {start.checkpoint.path}")
        return None

    def _look(self) -> StepEnding | None:
        """Hand the new requests of node 0 to the saver, and say whether the step has to end."""
        if self.records.outcome() is not None:
            return _ENDED_ELSEWHERE
        for request in self.records.new_saves():
            self.saver.answer(request)
            self.asked_for_last |= request.last
        return _STOPPED if self.asked_for_last else None

    def _report(self, ending: StepEnding) -> NodeReport:
        fields = self._fields()
        failure = None
        if ending.outcome is not None and ending is not _STOPPED:
            failure = failed_outcome(self.launch, fields, ending)
            self.ending = (
                f"Step {failure.step} failed on node {self.rank}. {failure.outcome_class}. "
                f"{failure.message}"
            )
        return NodeReport(
            **fields.model_dump(),
            rank=self.rank,
            failure=failure,
            interrupted=ending is _INTERRUPTED,
            stopped=ending is _STOPPED,
            untraced_files=read_report(self.launch).untraced_files,
        )

    def _save_report(self, report: NodeReport, *, keep_trying: bool = False) -> None:
        self._save_log()
        try:
            self._save_record(
                report_file(self.rank), encode_record(report), keep_trying=keep_trying
            )
        except Exception as error:
            raise AttemptFailed(self.ending) from error


def _saves_after_its_report(report: NodeReport) -> bool:
    """Say whether a node still saves its files of a checkpoint. A finished node has ended."""
    return report.stopped or (report.failure is not None and not report.interrupted)


def _forge_folder() -> Path:
    return Path(mivern_forge.__file__).resolve().parents[1]
