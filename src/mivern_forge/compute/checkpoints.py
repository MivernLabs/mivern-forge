"""Save the checkpoints of a running step, and find the one that a new start resumes from."""

from __future__ import annotations

import os
import shutil
import stat
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager, suppress
from datetime import datetime
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
from threading import Event, Thread
from typing import NamedTuple, Protocol

from pydantic import TypeAdapter, ValidationError

from mivern_forge.compute.acceptance import local_file_size
from mivern_forge.compute.records import (
    AttemptIdentity,
    CheckpointFile,
    CheckpointManifest,
    CheckpointRef,
    CheckpointSource,
    PathPart,
    RecordRead,
    SavedCheckpoint,
    encode_record,
    read_record,
    write_atomic,
)
from mivern_forge.compute.remote import Content, ProviderUnavailable, WorkerReads
from mivern_forge.pipeline.artifacts import file_digest

CHECKPOINT_DIR_ENV = "FORGE_CHECKPOINT_DIR"
RESUME_DIR_ENV = "FORGE_RESUME_DIR"
MANIFEST = "checkpoint.json"
# A folder with this prefix, next to the folder of the trainer, keeps the files of a running save.
_HOLDING_PREFIX = ".saving-"
# How often the wrapper looks for a new checkpoint.
_POLL_SECONDS = 0.5
# The seconds before each try to save the files of a checkpoint.
_SAVE_WAITS = (0, 1, 5)
# How long the wrapper waits after those tries before it starts again.
_RETRY_SECONDS = 30.0
# How long the wrapper waits for the thread after it told it to stop.
_STOP_SECONDS = 2.0
_COPY_BYTES = 1024 * 1024
_CHECKPOINT_ID: TypeAdapter[str] = TypeAdapter(PathPart)

Note = Callable[[str], None]


class CheckpointUnusable(ValueError):
    """The checkpoint that the user chose is missing or damaged."""


class SearchStopped(Exception):
    """The start has to end before Forge has checked the checkpoints."""


class _SaverStopped(Exception):
    """The wrapper does not wait for this save any longer."""


class _Completed(NamedTuple):
    """A checkpoint of a trainer, and when the trainer completed it."""

    time_ns: int
    checkpoint_id: str


def complete_checkpoint(folder: str | Path) -> None:
    """Mark a checkpoint as complete, so that Forge saves it.

    Call this in one process, after every process has written its files to ``folder``, which is a
    new folder directly in ``FORGE_CHECKPOINT_DIR``. It hashes the files and writes
    ``checkpoint.json`` last. Raise FileNotFoundError if the folder does not exist, ValueError if
    it has no files or contains a link or another special file, and FileExistsError if the
    checkpoint is complete already.
    """
    root = Path(folder).resolve(strict=True)
    if (root / MANIFEST).exists():
        raise FileExistsError(f"The checkpoint {folder} is complete already")
    files = []
    for path in sorted(root.rglob("*")):
        mode = path.lstat().st_mode
        if stat.S_ISDIR(mode):
            continue
        if not stat.S_ISREG(mode):
            raise ValueError(f"{path} is not a regular file, so Forge cannot save it")
        sha256, size = file_digest(path)
        name = path.relative_to(root).as_posix()
        files.append(CheckpointFile(path=name, size_bytes=size, sha256=sha256))
    if not files:
        raise ValueError(f"The checkpoint {folder} has no files")
    manifest = CheckpointManifest(api_version="mivern.checkpoint/v1", files=tuple(files))
    write_atomic(root / MANIFEST, manifest.model_dump_json().encode(), claim=True)


class SaveTarget(Protocol):
    """The part of a file location that a save needs."""

    def upload(self, files: Mapping[str, Content], check: Callable[[], None]) -> None: ...

    def list(self, path: str) -> dict[str, int]: ...


class StoreFiles:
    """The artifact store of this machine as the target of a save."""

    def __init__(self, root: Path) -> None:
        self._root = root

    def upload(self, files: Mapping[str, Content], check: Callable[[], None]) -> None:
        """Copy files. A failure removes them again, because the step can need the disk space."""
        copied: list[Path] = []
        try:
            for path, source in files.items():
                target = self._root / path
                target.parent.mkdir(parents=True, exist_ok=True)
                if isinstance(source, bytes):
                    write_atomic(target, source, claim=True)
                    continue
                with source.open("rb") as content, target.open("xb") as copy:
                    copied.append(target)
                    while chunk := content.read(_COPY_BYTES):
                        check()
                        copy.write(chunk)
                target.chmod(0o444)
        except Exception:
            for target in copied:
                target.unlink(missing_ok=True)
            raise

    def discard(self, path: str) -> None:
        """Remove the files of a checkpoint that gets no record."""
        shutil.rmtree(self._root / path, ignore_errors=True)

    def list(self, path: str) -> dict[str, int]:
        files = (file for file in (self._root / path).rglob("*") if file.is_file())
        return {file.relative_to(self._root).as_posix(): file.stat().st_size for file in files}


class CheckpointSaver:
    """Save each complete checkpoint of a step from a thread, while the wrapper follows the step.

    ``folder`` is where the step leaves its checkpoints. ``note`` tells the user what happened to
    one. ``discard`` removes the files of one that gets no record, if the location can do that. No
    problem with a checkpoint leaves this class.
    """

    def __init__(
        self,
        folder: Path,
        target: SaveTarget,
        attempt: AttemptIdentity,
        *,
        clock: Callable[[], datetime],
        note: Note,
        discard: Callable[[str], None] | None = None,
    ) -> None:
        self._folder = folder
        self._target = target
        self._attempt = attempt
        self._clock = clock
        self._note = note
        self._discard = discard
        self._thread: Thread | None = None
        self._wake, self._stopped = Event(), Event()
        self._paused = self._finishing = False
        # The checkpoints that can still be saved, oldest first, and all that this class has seen.
        self._waiting: list[_Completed] = []
        self._seen: set[_Completed] = set()
        # The checkpoint that has files below its ID in the location.
        self._sent: dict[str, _Completed] = {}
        self._records: dict[str, bytes] = {}
        self._saved: set[str] = set()

    def start(self) -> None:
        # A daemon, so that an upload that hangs cannot keep the wrapper alive.
        self._thread = Thread(target=self._run, name="forge-checkpoints", daemon=True)
        self._thread.start()

    def pause(self) -> None:
        """End a running save and start no other, because the step has finished."""
        self._paused = True

    def finish(self, time_left: Callable[[], float]) -> None:
        """Save the newest complete checkpoint, and wait for that while there is time left."""
        if self._thread is None:
            return
        self._paused, self._finishing = False, True
        self._wake.set()
        while self._thread.is_alive():
            left = time_left()
            if left <= 0:
                self._note("There was no time left to save the newest checkpoint")
                self.stop()
                return
            self._thread.join(min(left, 0.1))

    def stop(self) -> None:
        """End a running save for good, and wait a moment so that it leaves nothing behind."""
        self._stopped.set()
        self._wake.set()
        if self._thread is not None:
            self._thread.join(_STOP_SECONDS)

    def _run(self) -> None:
        self._save_all()
        for found in list(self._sent.values()):
            self._drop(found)

    def _save_all(self) -> None:
        while not self._stopped.is_set():
            finishing = self._finishing  # Read this first, so that the last look sees everything.
            self._look()
            newest = None if self._paused or not self._waiting else self._waiting[-1]
            seen = len(self._seen)
            settled = newest is None or self._save(newest)
            if newest is not None and (settled or len(self._seen) > seen):
                continue
            if finishing:
                return
            self._wake.wait(_POLL_SECONDS if settled else _RETRY_SECONDS)

    def _look(self) -> None:
        """Add the checkpoints that the trainer completed since the last look."""
        found = []
        with suppress(OSError):
            for folder in os.scandir(self._folder):
                # A trainer can keep a link such as "latest" and hidden folders for its own use.
                if folder.name.startswith(".") or not folder.is_dir(follow_symlinks=False):
                    continue
                with suppress(OSError):
                    info = os.lstat(Path(folder.path, MANIFEST))
                    found.append(_Completed(info.st_mtime_ns, folder.name))
        # Two looks give an order that a change of the clock cannot upset.
        new = sorted(set(found) - self._seen)
        self._seen.update(new)
        self._waiting.extend(new)

    def _save(self, found: _Completed) -> bool:
        """Save one checkpoint. Return False if a later try can still work."""
        try:
            path = self._save_files(found)
        except _SaverStopped:
            return False
        except (OSError, ValueError) as error:
            # The trainer can have deleted or changed the files. Another save can still work.
            self._note(f"Forge did not save checkpoint {found.checkpoint_id}. {error}")
            self._waiting.remove(found)
            self._drop(found)
        except Exception as error:  # noqa: BLE001 - a checkpoint must not stop the step
            self._note(f"Forge could not save checkpoint {found.checkpoint_id} yet. {error}")
            return False
        else:
            self._note(f"Saved checkpoint {path}")
            self._saved.add(found.checkpoint_id)
            self._waiting.clear()  # The others are older.
        return True

    def _drop(self, found: _Completed) -> None:
        """Remove what a save without a record left in the location."""
        checkpoint_id = found.checkpoint_id
        if (
            self._discard is not None
            and checkpoint_id not in self._saved
            and self._sent.get(checkpoint_id) == found
        ):
            self._discard(self._path(checkpoint_id))

    def _path(self, checkpoint_id: str) -> str:
        # The generation and the checkpoint ID make this path new.
        return f"{self._attempt.directory}/checkpoints/{checkpoint_id}"

    def _save_files(self, found: _Completed) -> str:
        checkpoint_id = found.checkpoint_id
        try:
            _CHECKPOINT_ID.validate_python(checkpoint_id)
        except ValidationError:
            raise ValueError(
                "Name its folder with letters, digits, dots, dashes and underscores"
            ) from None
        path = self._path(checkpoint_id)
        if self._sent.get(checkpoint_id, found) != found:
            raise ValueError("An earlier save has the same name. Use a new folder for each save")
        if checkpoint_id not in self._records:
            manifest = _read_manifest(self._folder / checkpoint_id)
            self._sent[checkpoint_id] = found
            with self._held(checkpoint_id, manifest.files) as held:
                self._upload(path, {f"files/{f.path}": held / f.path for f in manifest.files})
                for file in manifest.files:
                    if file_digest(held / file.path, self._check) != (file.sha256, file.size_bytes):
                        raise ValueError(
                            f"{file.path} is not the file that its {MANIFEST} describes"
                        )
            saved = SavedCheckpoint(
                **self._attempt.model_dump(),
                checkpoint_id=checkpoint_id,
                saved_at=self._clock(),
                files=manifest.files,
            )
            # A later try sends the same bytes, because an upload without an answer can be there.
            self._records[checkpoint_id] = encode_record(saved)
        self._upload(path, {MANIFEST: self._records[checkpoint_id]})
        return path

    @contextmanager
    def _held(self, checkpoint_id: str, files: Sequence[CheckpointFile]) -> Iterator[Path]:
        """Return a folder that keeps the files if the trainer deletes them during the save.

        A trainer that keeps only its newest checkpoints can delete one before a slow upload ends.
        """
        folder = self._folder / checkpoint_id
        try:
            holding = TemporaryDirectory(
                dir=self._folder.parent, prefix=_HOLDING_PREFIX, ignore_cleanup_errors=True
            )
        except OSError:
            holding = None  # The save can still work without the protection.
        if holding is None:
            yield folder
            return
        with holding as name:
            held = Path(name)
            try:
                for file in files:
                    target = held / file.path
                    target.parent.mkdir(parents=True, exist_ok=True)
                    os.link(folder / file.path, target)
            except FileNotFoundError:
                raise
            except OSError:  # Not every file system has hard links.
                held = folder
            yield held

    def _upload(self, base: str, files: Mapping[str, Content]) -> None:
        """Upload files below ``base``. An upload without an answer can have saved some of them."""
        sizes = {
            f"{base}/{name}": len(content) if isinstance(content, bytes) else content.stat().st_size
            for name, content in files.items()
        }
        missing = {f"{base}/{name}": content for name, content in files.items()}
        seen = len(self._seen)
        for wait in _SAVE_WAITS:
            if self._stopped.wait(wait):
                raise _SaverStopped
            try:
                self._target.upload(missing, self._check)
                return
            except (ProviderUnavailable, FileExistsError):
                with suppress(ProviderUnavailable):
                    # Only this thread writes below ``base``, and a resume checks every digest.
                    there = self._target.list(base)
                    missing = {p: c for p, c in missing.items() if there.get(p) != sizes[p]}
            if not missing:
                return
            self._look()
            if len(self._seen) > seen:
                break  # A newer checkpoint is worth more than another try.
        raise ProviderUnavailable("The storage did not confirm the upload")

    def _check(self) -> None:
        if self._stopped.is_set() or self._paused:
            raise _SaverStopped


def remove_held_files(checkpoint_dir: Path) -> None:
    """Remove what a killed wrapper kept for a save. No wrapper may use it any more."""
    for held in checkpoint_dir.parent.glob(f"{_HOLDING_PREFIX}*"):
        shutil.rmtree(held, ignore_errors=True)


def _read_manifest(folder: Path) -> CheckpointManifest:
    """Read the manifest of a trainer, and check that its files are there."""
    size = local_file_size(folder)
    if size(MANIFEST) is None:
        raise ValueError(f"Its {MANIFEST} is not a regular file")
    try:
        manifest = CheckpointManifest.model_validate_json((folder / MANIFEST).read_bytes())
    except ValidationError as error:
        problem = error.errors()[0]
        place = ".".join(map(str, problem["loc"]))
        raise ValueError(f"Its {MANIFEST} is not valid. {place}: {problem['msg']}") from error
    for file in manifest.files:
        found = size(file.path)
        if found is None:
            raise ValueError(f"{file.path} is not a regular file in its folder")
        if found != file.size_bytes:
            raise ValueError(f"{file.path} has {found} bytes, not {file.size_bytes}")
    return manifest


def find_checkpoint(
    files: Path | WorkerReads,
    attempt: AttemptIdentity,
    source: CheckpointSource,
    chosen: CheckpointRef | None,
    *,
    check: Callable[[], None],
    note: Note,
) -> CheckpointRef | None:
    """Return the checkpoint that this start resumes from, after a check of every byte.

    It is the newest good one of this attempt or an attempt in ``source``. ``chosen`` counts if
    there is none, and has to be good then. Raise CheckpointUnusable if it is not. ``check`` can
    raise SearchStopped to end the work.
    """
    for saved in _saved_checkpoints(files, attempt, source, check, note):
        problem = _problem(files, saved, check)
        if problem is None:
            return CheckpointRef(location=source.location, path=saved.path)
        note(f"Forge skips checkpoint {saved.path}. {problem}")
    if chosen is None:
        return None
    read = _read_checkpoint(files, f"{chosen.path}/{MANIFEST}", check)
    if read is None:
        reason = "There is no complete checkpoint in that folder"
    elif read.record is None:
        reason = read.reason or "There is no complete checkpoint in that folder"
    elif read.record.path != chosen.path:
        reason = f"Its record names {read.record.path}"
    elif (read.record.run_id, read.record.step) != (attempt.run_id, attempt.step):
        reason = f"It belongs to step {read.record.step} of run {read.record.run_id}"
    elif read.record.result_key != attempt.result_key:
        reason = "It belongs to a step with other code, inputs or settings"
    else:
        problem = _problem(files, read.record, check)
        if problem is None:
            return chosen
        reason = problem
    raise CheckpointUnusable(f"The step cannot resume from {chosen.path}. {reason}")


def _saved_checkpoints(
    files: Path | WorkerReads,
    attempt: AttemptIdentity,
    source: CheckpointSource,
    check: Callable[[], None],
    note: Note,
) -> list[SavedCheckpoint]:
    """Return the checkpoints that have a whole record, newest first."""
    found = []
    for key in {attempt.execution_key, *source.earlier_attempts}:
        for path in _checkpoint_records(files, key):
            read = _read_checkpoint(files, path, check)
            if read is None:
                continue  # The listing can be ahead of this worker's view of the files.
            record = read.record
            folder = path.removesuffix(f"/{MANIFEST}")
            if record is None:
                note(f"Forge skips checkpoint {folder}. {read.reason or 'Its record is damaged'}")
            elif (
                record.path == folder
                and (record.run_id, record.step) == (attempt.run_id, attempt.step)
                and record.result_key == attempt.result_key
            ):
                found.append(record)
    return sorted(found, key=lambda record: (record.saved_at, record.path), reverse=True)


def _checkpoint_records(files: Path | WorkerReads, key: str) -> Iterator[str]:
    base = f"attempts/{key}"
    pattern = f"gen-*/checkpoints/*/{MANIFEST}"
    if isinstance(files, Path):
        for local in (files / base).glob(pattern):
            yield local.relative_to(files).as_posix()
        return
    for path in files.list(base):
        name = PurePosixPath(path)
        if len(name.parts) == 6 and name.is_relative_to(base) and name.match(pattern):
            yield path


def _read_checkpoint(
    files: Path | WorkerReads, path: str, check: Callable[[], None]
) -> RecordRead[SavedCheckpoint] | None:
    if isinstance(files, Path):
        return read_record(files / path, SavedCheckpoint)
    try:
        files.fetch((path,), check=check)
    except FileNotFoundError:
        return None
    except OSError:
        return RecordRead("unknown", reason="Cannot read the record")
    return read_record(files.mount / path, SavedCheckpoint)


def fetch_checkpoint(
    files: WorkerReads, checkpoint: CheckpointRef, *, check: Callable[[], None]
) -> str | None:
    """Get the files of a checkpoint that another node has verified, and say what is wrong.

    This compares only the sizes, because the other node has read every byte.
    """
    read = _read_checkpoint(files, f"{checkpoint.path}/{MANIFEST}", check)
    if read is None or read.record is None:
        return "Its record cannot be read"
    try:
        return _size_problem(files, read.record, check)
    except OSError as error:
        return f"Forge cannot read it. {error}"


def _size_problem(
    files: Path | WorkerReads, saved: SavedCheckpoint, check: Callable[[], None]
) -> str | None:
    """Get every file of a checkpoint and compare its size with the record."""
    size = local_file_size(files if isinstance(files, Path) else files.mount)
    for file in saved.files:
        path = f"{saved.path}/files/{file.path}"
        if not isinstance(files, Path):
            with suppress(OSError):
                files.fetch((path,), check=check)
        found = size(path)
        if found is None:
            return f"{file.path} is missing"
        if found != file.size_bytes:
            return f"{file.path} has the wrong size"
    return None


def _problem(
    files: Path | WorkerReads, saved: SavedCheckpoint, check: Callable[[], None]
) -> str | None:
    """Compare every file of a checkpoint with its record, and say what is wrong."""
    root = files if isinstance(files, Path) else files.mount
    folder = f"{saved.path}/files"
    try:
        if (problem := _size_problem(files, saved, check)) is not None:
            return problem
        for file in saved.files:
            if file_digest(root / folder / file.path, check)[0] != file.sha256:
                return f"The content of {file.path} is wrong"
    except OSError as error:
        return f"Forge cannot read it. {error}"
    return None


def resume_folder(mount: Path, checkpoint: CheckpointRef) -> Path:
    """Return the folder with the files of a checkpoint."""
    return mount / checkpoint.path / "files"


def log_note(directory: Path) -> Note:
    """Return a function that adds a line to the log of a start."""

    def note(message: str) -> None:
        with suppress(OSError), (directory / "log.txt").open("a", encoding="utf-8") as log:
            log.write(f"forge: {message}\n")

    return note
