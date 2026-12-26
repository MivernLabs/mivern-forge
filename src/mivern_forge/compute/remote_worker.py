"""Run one start of a remote attempt on a worker, and save what it leaves."""

from __future__ import annotations

import os
import select
import shutil
import sys
import time
import uuid
from collections.abc import Callable, Mapping
from contextlib import suppress
from datetime import datetime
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
    SearchStopped,
    find_checkpoint,
    log_note,
    resume_folder,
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
    step_environment,
)
from mivern_forge.compute.records import (
    AttemptRecord,
    CheckpointRef,
    Device,
    Receipt,
    StartMarker,
    encode_record,
)
from mivern_forge.compute.remote import (
    CODE_FOLDER,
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
_STDOUT = 1
_T = TypeVar("_T")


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
) -> None:
    """Run one start of an attempt. Return only if the attempt has a receipt that can be read.

    The provider calls this on every start, in a process that imports Forge from the job's folder.
    ``environment`` is what the step process inherits, so the provider leaves its own credentials
    out of it.
    """
    task = RemoteTask.model_validate_json(task_json)
    with TemporaryDirectory(prefix="forge-", ignore_cleanup_errors=True) as folder:
        # Forge compares paths of loaded modules, which are resolved, with paths below this folder.
        scratch = Path(folder).resolve()
        _Start(task, files, markers, provider_job_id, clock, environment, scratch).run()


class _LiveLog:
    """Copy the log of a start to the output of this process, which a provider shows as its log.

    ``ending`` is the last line. An output that nobody reads cannot hold up the step.
    """

    def __init__(self, path: Path, heading: str) -> None:
        self._log = LogReader(path, self._write)
        self._heading = heading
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
        content = text.encode(errors="replace")
        while content:
            content = content[os.write(_STDOUT, content) :]
        if text:
            self._in_line = not text.endswith("\n")


class _Start:
    """One generation of an attempt."""

    def __init__(
        self,
        task: RemoteTask,
        files: WorkerFiles,
        markers: StartMarkers,
        provider_job_id: str,
        clock: Clock,
        environment: Mapping[str, str],
        scratch: Path,
    ) -> None:
        self.task = task
        self.files = files
        self.markers = markers
        self.provider_job_id = provider_job_id
        self.clock = clock
        self.environment = environment
        self.scratch = scratch
        # The outputs before the upload. Paths below it are the same as in the file location.
        self.store = scratch / "store"
        self.workdir = scratch / "step"
        self.started = clock()
        # Receipt discovery precedes the claim that supplies the original start time.
        self.stop_time = task.limits.stop_time(self.started)
        self.reads = _WorkerFileReads(files, _RetryWindow(self._seconds_left, SearchStopped))
        self.attempt = task.attempt.model_copy(update={"generation": uuid.uuid4().hex[:12]})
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
        self.note = log_note(self.store / self.attempt.directory)
        self.saver = CheckpointSaver(
            self.launch.checkpoint_dir, files, self.attempt, clock=clock, note=self.note
        )
        self.resumed_from: CheckpointRef | None = None
        # The last line of the log. This text stays if the upload of a receipt has no answer.
        self.ending = f"This worker cannot confirm that step {task.attempt.step} saved a result"

    def run(self) -> None:
        attempt = self.attempt
        heading = (
            f"Mivern Forge {self.task.forge_version}, run {attempt.run_id}, step {attempt.step}, "
            f"attempt {attempt.execution_key}"
        )
        with _LiveLog(self.store / attempt.directory / "log.txt", heading) as log:
            try:
                self._run()
                self.ending = f"Step {attempt.step} has a saved result"
            finally:
                log.ending = self.ending
                self.saver.stop()

    def _run(self) -> None:
        receipt = None
        try:
            self.files.fetch(())
            if self._has_receipt():
                return
            ending = self._claim() or self._run_step()
            if ending.outcome is None:
                self.saver.pause()
                ending, receipt = self._save_outputs(ending)
        except SearchStopped:
            message = "The worker reached its time limit while checking files. Raise max_duration"
            ending = StepEnding("timed-out", message)
        except Exception as error:  # noqa: BLE001 - this start ends here and reports the reason
            ending = StepEnding(
                "infrastructure-failure", f"The worker failed. {type(error).__name__}: {error}"
            )
        except BaseException:
            # The provider takes the worker away, and the step process has ended already.
            message = "The provider stopped the worker"
            with suppress(Exception):
                self._save_outcome(StepEnding("infrastructure-failure", message))
            end = time.monotonic() + _INTERRUPTED_SAVE_TIMEOUT
            self.saver.finish(lambda: end - time.monotonic())
            raise
        if receipt is None:
            try:
                self.saver.finish(self._last_save_time())
            finally:  # The provider can stop the worker during the wait.
                self._save_outcome(ending)
            raise AttemptFailed(self.ending)
        # A failure from here on leaves no outcome, because the receipt can exist already.
        self._save_record("receipt.json", encode_record(receipt))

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

    def _run_step(self) -> StepEnding:
        if self._seconds_left() <= 0:
            return StepEnding("timed-out", "The step had no time left at this start")
        gpus: tuple[GPU, ...] = ()
        if self.device.count:
            machine = probe_machine(self.scratch)
            gpus = visible_gpus(machine.gpus, self.environment.get("CUDA_VISIBLE_DEVICES"))
            if (problem := self._check_device(gpus)) is not None:
                return StepEnding("infrastructure-failure", problem)
        if (problem := self._copy_code()) is not None:
            return StepEnding("code-failure", problem)

        directory = self.store / self.attempt.directory
        directory.mkdir(parents=True)
        try:
            self.resumed_from = self._find_checkpoint()
        except SearchStopped:
            message = "The check of the checkpoints reached the time limit. Raise max_duration"
            return StepEnding("timed-out", message)
        except CheckpointUnusable as error:
            return StepEnding("code-failure", str(error))
        if self.resumed_from is not None:
            self.note(f"The step resumes from {self.resumed_from.path}")
        if (input_failure := self._fetch_inputs()) is not None:
            return input_failure
        self.workdir.mkdir()
        self.launch.checkpoint_dir.mkdir()
        self._write_task()
        environment = step_environment(self.launch, self.environment, gpus)
        if self.resumed_from is not None:
            environment[RESUME_DIR_ENV] = str(resume_folder(self.files.mount, self.resumed_from))
        search = (str(_forge_folder()), environment.get("PYTHONPATH"))
        environment["PYTHONPATH"] = os.pathsep.join(filter(None, search))
        ending = None
        try:
            with process_group(self.launch, directory, environment) as group:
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
        left = self._seconds_left()
        if left > 0:
            group.start()
            self.saver.start()
            ready = select.select((group.report,), (), (), left)[0]
            # The clock can get ahead of the wait, for example while the machine is suspended.
            if ready and self._seconds_left() > 0:
                return group.ending()
        message = "The step reached its time limit. Raise max_duration if it needs more time"
        return StepEnding("timed-out", message)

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
        path = f"{self.attempt.directory}/log.txt"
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

    def _save_outcome(self, ending: StepEnding) -> None:
        self._save_log()
        outcome = failed_outcome(self.launch, self._fields(), ending)
        self.ending = (
            f"Step {outcome.step} ended without a result. {outcome.outcome_class}. "
            f"{outcome.message}"
        )
        try:
            self._save_record("outcome.json", encode_record(outcome))
        except Exception as error:
            raise AttemptFailed(self.ending) from error

    def _save_record(self, name: str, content: bytes) -> None:
        """Upload a record and read it back. An upload that got no answer can have worked."""
        path = f"{self.attempt.directory}/{name}"
        for wait in _SAVE_WAITS:
            time.sleep(wait)
            with suppress(ProviderUnavailable, FileExistsError):
                self.files.upload({path: content})
            with suppress(ProviderUnavailable):
                if self.files.read(path) == content:
                    return
        raise ProviderUnavailable(f"Cannot confirm that {path} was saved")


def _forge_folder() -> Path:
    return Path(mivern_forge.__file__).resolve().parents[1]
