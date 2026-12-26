"""Save the checkpoints of a running step, and find the one that a new start resumes from."""

from __future__ import annotations

import os
import shutil
import stat
import time
from collections import deque
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager, suppress
from datetime import datetime
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
from threading import Event, RLock, Thread
from typing import NamedTuple, Protocol

from pydantic import TypeAdapter, ValidationError

from mivern_forge.compute.acceptance import local_file_size
from mivern_forge.compute.cluster import (
    SAVES_FOLDER,
    ClusterRecords,
    name_nodes,
    part_name,
    save_name,
)
from mivern_forge.compute.records import (
    AttemptIdentity,
    CheckpointFile,
    CheckpointManifest,
    CheckpointPart,
    CheckpointRef,
    CheckpointSave,
    CheckpointSource,
    NodeManifest,
    PathPart,
    RecordRead,
    SavedCheckpoint,
    encode_record,
    read_record,
    write_atomic,
)
from mivern_forge.compute.remote import Content, ProviderRefused, ProviderUnavailable, WorkerReads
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
# How many complete checkpoints a node other than 0 keeps for the next request. Node 0 asks for its
# newest one, and all nodes complete a checkpoint at about the same time.
_KEPT_CHECKPOINTS = 2
# How long node 0 still looks for the list of a node that sends nothing more. Modal does not say
# that files show up in the order of their uploads, so a report can show up before a list.
_LATE_PART_SECONDS = 5.0
# After so many looks for the files of other nodes, the log says who is missing.
_LOOKS_BEFORE_NOTE = 6
_COPY_BYTES = 1024 * 1024
_SAME_NAME = "An earlier save has the same name. Use a new folder for each save"
_ONE_CONTENT = (
    "a checkpoint has each path once. The usual cause is save_on_each_node=True of the Trainer or "
    "use_node_local_storage of DeepSpeed. Turn it off"
)
_CALL_ON_EVERY_NODE = "Every node has to call complete_checkpoint once for each checkpoint"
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

    A step on several nodes calls this once on every node, with the same folder name. A node that
    has no files of the checkpoint calls it too, with an empty folder or one that does not exist.
    """
    several_nodes = int(os.environ.get("FORGE_NUM_NODES", "1")) > 1
    if several_nodes:
        Path(folder).mkdir(exist_ok=True)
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
    if not files and not several_nodes:
        raise ValueError(f"The checkpoint {folder} has no files")
    manifest = NodeManifest(api_version="mivern.checkpoint/v1", files=tuple(files))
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

    _manifest_model: type[CheckpointManifest] = CheckpointManifest
    # Whether a newer checkpoint is worth more than another try to save this one.
    _prefers_newer = True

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
            self._forget(found)
        return True

    def _forget(self, found: _Completed) -> None:
        """Drop a checkpoint and the older ones, because a start resumes from the newest."""
        if found in self._waiting:
            del self._waiting[: self._waiting.index(found) + 1]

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
        self._check_name(found)
        if checkpoint_id not in self._records:
            saved = SavedCheckpoint(
                **self._attempt.model_dump(),
                checkpoint_id=checkpoint_id,
                files=self._send(found),
                saved_at=self._clock(),
            )
            # A later try sends the same bytes, because an upload without an answer can be there.
            self._records[checkpoint_id] = encode_record(saved)
        path = self._path(checkpoint_id)
        self._upload(path, {MANIFEST: self._records[checkpoint_id]})
        return path

    def _check_name(self, found: _Completed) -> None:
        checkpoint_id = found.checkpoint_id
        try:
            _CHECKPOINT_ID.validate_python(checkpoint_id)
        except ValidationError:
            raise ValueError(
                "Name its folder with letters, digits, dots, dashes and underscores"
            ) from None
        if self._sent.get(checkpoint_id, found) != found:
            raise ValueError(_SAME_NAME)

    def _send(self, found: _Completed) -> tuple[CheckpointFile, ...]:
        """Upload the files of a checkpoint, and return the files for its record."""
        checkpoint_id = found.checkpoint_id
        folder = self._source(found)
        manifest = _read_manifest(folder, self._manifest_model)
        self._sent[checkpoint_id] = found
        with self._held(folder, manifest.files) as held:
            files = {f"files/{file.path}": held / file.path for file in manifest.files}
            self._upload(self._path(checkpoint_id), files)
            for file in manifest.files:
                if file_digest(held / file.path, self._check) != (file.sha256, file.size_bytes):
                    raise ValueError(f"{file.path} is not the file that its {MANIFEST} describes")
        return manifest.files

    def _source(self, found: _Completed) -> Path:
        """Return the folder that has the files of a checkpoint."""
        return self._folder / found.checkpoint_id

    @contextmanager
    def _held(self, folder: Path, files: Sequence[CheckpointFile]) -> Iterator[Path]:
        """Return a folder that keeps the files if the trainer deletes them during the save.

        A trainer that keeps only its newest checkpoints can delete one before a slow upload ends.
        """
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
                _link(folder, held, [file.path for file in files])
            except FileNotFoundError:
                raise
            except OSError:  # Not every file system has hard links.
                held = folder
            yield held

    def _upload(self, base: str, files: Mapping[str, Content]) -> None:
        """Upload files below ``base``. An upload without an answer can have saved some of them."""
        if not files:
            return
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
                    there = self._target.list(base)
                    missing = {
                        path: content
                        for path, content in missing.items()
                        if not self._is_there(
                            path.removeprefix(f"{base}/"), there.get(path), sizes[path]
                        )
                    }
            if not missing:
                return
            self._look()
            if self._prefers_newer and len(self._seen) > seen:
                break
        raise ProviderUnavailable("The storage did not confirm the upload")

    def _is_there(self, name: str, found: int | None, size: int) -> bool:
        """Say whether a listed size means that a file needs no other upload."""
        # Only this machine writes below the folder, and a resume checks every digest.
        return found == size

    def _check(self) -> None:
        if self._stopped.is_set() or self._paused:
            raise _SaverStopped


def _link(folder: Path, target: Path, names: Iterable[str]) -> None:
    for name in names:
        link = target / name
        link.parent.mkdir(parents=True, exist_ok=True)
        os.link(folder / name, link)


class _ClusterSaver(CheckpointSaver):
    """What the savers of all nodes of a cluster have in common.

    Node 0 names a checkpoint in ``saves/<number>.json``. Every node uploads its files into the
    folder of that checkpoint. The other nodes add a list of theirs, and node 0 joins the lists into
    the record that makes the checkpoint count. The log gets each message only once.
    """

    _manifest_model = NodeManifest

    def __init__(
        self,
        folder: Path,
        target: SaveTarget,
        attempt: AttemptIdentity,
        *,
        clock: Callable[[], datetime],
        note: Note,
    ) -> None:
        # On node 0, the wrapper looks for the last checkpoint while the thread looks too.
        self._lock = RLock()
        said: set[str] = set()

        def note_once(message: str) -> None:
            with self._lock:
                if message in said:
                    return
                said.add(message)
            note(message)

        super().__init__(folder, target, attempt, clock=clock, note=note_once)

    def _look(self) -> None:
        with self._lock:
            super()._look()

    def _check_name(self, found: _Completed) -> None:
        """Refuse a name that the trainer has used twice until now.

        The nodes could otherwise send files of different saves under one name. A save therefore
        calls this again after it has the files.
        """
        super()._check_name(found)
        with self._lock:
            self._look()
            if sum(other.checkpoint_id == found.checkpoint_id for other in self._seen) > 1:
                raise ValueError(_SAME_NAME)

    def _is_there(self, name: str, found: int | None, size: int) -> bool:
        if found is not None and found != size and name.startswith("files/"):
            raise ValueError(
                f"The storage has {name.removeprefix('files/')} with {found} bytes, and this node "
                f"has it with {size}. An upload was cut, or another node has different content for "
                f"it, and {_ONE_CONTENT}"
            )
        # Another node can have the same path with other content. Node 0 compares the digests.
        return super()._is_there(name, found, size)


class MainSaver(_ClusterSaver):
    """The saver of node 0. It chooses each checkpoint, and writes the record."""

    def __init__(
        self,
        folder: Path,
        target: SaveTarget,
        attempt: AttemptIdentity,
        *,
        clock: Callable[[], datetime],
        note: Note,
        records: ClusterRecords,
        look_seconds: float,
    ) -> None:
        super().__init__(folder, target, attempt, clock=clock, note=note)
        self._cluster = records
        self._look_seconds = look_seconds
        # All requests, and those that the storage has confirmed.
        self._requests: dict[str | None, CheckpointSave] = {}
        self._asked: set[str] = set()
        self._last_failed = False
        # The nodes that send nothing more, and from when on a part of them counts as lost.
        self._gone: frozenset[int] = frozenset()
        self._lost_after = 0.0
        # The checkpoint that needs parts, those that are there, and when to look for others.
        self._open: str | None = None
        self._found: dict[int, CheckpointPart] = {}
        self._next_look = 0.0

    def ask_last(self) -> CheckpointSave:
        """Go on with only the newest checkpoint, and return the request for it.

        The step has ended on this node. The caller sends the request, because the thread can be in
        a long upload, and then calls ``last_sent``.
        """
        with self._lock:
            self._look()
            newest = self._newest_with_a_name()
            if newest in self._requests:
                newest = None
            request = self._request(newest, last=True)
            self._paused, self._finishing = False, True
        self._wake.set()
        return request

    def last_sent(self, request: CheckpointSave, *, confirmed: bool) -> None:
        """Say whether the storage has the last request. The thread waits for this."""
        if confirmed and request.checkpoint_id is not None:
            self._asked.add(request.checkpoint_id)
        self._last_failed = not confirmed

    def give_up(self, nodes: Iterable[int]) -> None:
        """Wait no longer for these nodes. What they have sent already still counts."""
        self._lost_after = time.monotonic() + _LATE_PART_SECONDS
        self._gone = frozenset(nodes)

    def _newest_with_a_name(self) -> str | None:
        for found in reversed(tuple(self._waiting)):
            with suppress(ValueError):  # The thread says what is wrong with a name.
                self._check_name(found)
                return found.checkpoint_id
        return None

    def _request(self, checkpoint_id: str | None, *, last: bool = False) -> CheckpointSave:
        with self._lock:
            if checkpoint_id not in self._requests:
                if self._finishing:  # Only a save that has begun can still end.
                    raise ValueError("The other nodes save no more checkpoints of this attempt")
                self._requests[checkpoint_id] = CheckpointSave(
                    **self._attempt.model_dump(),
                    number=len(self._requests) + 1,
                    checkpoint_id=checkpoint_id,
                    last=last,
                )
            return self._requests[checkpoint_id]

    def _send(self, found: _Completed) -> tuple[CheckpointFile, ...]:
        """Upload the files of this node, wait for the other nodes, and return all files."""
        checkpoint_id = found.checkpoint_id
        _read_manifest(self._source(found), self._manifest_model)  # Ask only for a good one.
        self._ask(checkpoint_id)
        self._open, self._found, self._next_look = checkpoint_id, {}, 0.0
        try:
            own = super()._send(found)
            files = _join(own, self._wait_for_parts(checkpoint_id))
        finally:
            self._open = None
        self._check_name(found)
        return files

    def _ask(self, checkpoint_id: str) -> None:
        if checkpoint_id in self._asked:
            return
        request = self._request(checkpoint_id)
        while request.last and checkpoint_id not in self._asked:
            self._check()
            if self._last_failed:
                raise ValueError("The other nodes did not get the request for it")
            self._stopped.wait(min(_POLL_SECONDS, self._look_seconds))
        if not request.last:
            self._upload(
                f"{self._attempt.directory}/{SAVES_FOLDER}",
                {save_name(request.number): encode_record(request)},
            )
            self._asked.add(checkpoint_id)

    def _wait_for_parts(self, checkpoint_id: str) -> dict[int, CheckpointPart]:
        seen = len(self._seen)
        note_after = time.monotonic() + _LOOKS_BEFORE_NOTE * self._look_seconds
        while True:
            self._check()
            parts = self._parts(checkpoint_id)
            missing = set(self._cluster.others) - parts.keys()
            if not missing:
                return parts
            self._look()
            if len(self._seen) > seen and time.monotonic() >= note_after:
                self._note(
                    f"Checkpoint {checkpoint_id} still needs the files of {name_nodes(missing)}, "
                    "and Forge saves no newer one until then. A slow upload ends by itself. "
                    "Otherwise call complete_checkpoint once on every node, and not only on global "
                    "rank 0"
                )
            self._stopped.wait(min(_POLL_SECONDS, self._look_seconds))

    def _parts(self, checkpoint_id: str) -> dict[int, CheckpointPart]:
        """Return the parts that are there, and look for others every few seconds.

        Raise ValueError if the checkpoint cannot get all of them.
        """
        if time.monotonic() < self._next_look:
            return self._found
        # Read this first, because a node saves its part before it ends.
        gone = self._gone if time.monotonic() >= self._lost_after else frozenset()
        try:
            self._found = self._cluster.parts(checkpoint_id)
        except (ProviderUnavailable, ProviderRefused):
            gone = frozenset()  # Nobody knows whether a part is lost.
        self._next_look = time.monotonic() + self._look_seconds
        if time.monotonic() < self._lost_after:
            self._next_look = min(self._next_look, self._lost_after)
        for rank, part in sorted(self._found.items()):
            if part.problem is not None:
                raise ValueError(f"Node {rank}: {part.problem}")
        if lost := gone - self._found.keys():
            raise ValueError(
                f"The files of {name_nodes(lost)} did not arrive before the node ended"
            )
        return self._found

    def _check(self) -> None:
        super()._check()
        if self._gone and self._open is not None:
            # An upload of this node is of no use without the files of the others.
            self._parts(self._open)


def _join(
    own: Sequence[CheckpointFile], parts: Mapping[int, CheckpointPart]
) -> tuple[CheckpointFile, ...]:
    """Return the files of all nodes. Raise ValueError if two nodes disagree on one of them."""
    joined: dict[str, tuple[int, CheckpointFile]] = {}
    for rank, files in ((0, own), *((rank, parts[rank].files) for rank in sorted(parts))):
        for file in files:
            first, known = joined.setdefault(file.path, (rank, file))
            if known != file:
                raise ValueError(
                    f"{name_nodes((first, rank)).capitalize()} have different content for "
                    f"{file.path}, and {_ONE_CONTENT}"
                )
    if not joined:
        raise ValueError("It has no files on any node")
    return tuple(joined[path][1] for path in sorted(joined))


class NodeSaver(_ClusterSaver):
    """The saver of a node other than 0. It saves what node 0 asks for."""

    _prefers_newer = False  # Node 0 waits for this one.

    def __init__(
        self,
        folder: Path,
        target: SaveTarget,
        attempt: AttemptIdentity,
        *,
        clock: Callable[[], datetime],
        note: Note,
        rank: int,
    ) -> None:
        super().__init__(folder, target, attempt, clock=clock, note=note)
        self._rank = rank
        self._requests: deque[CheckpointSave] = deque()
        self._step_ended = False
        # The request that this node answers now, and how many checkpoints it had completed then.
        self._current, self._before = 0, 0
        # Hard links to the newest checkpoints, or None where the file system has none.
        self._kept: dict[_Completed, TemporaryDirectory[str] | None] = {}

    def answer(self, request: CheckpointSave) -> None:
        """Save the files of a checkpoint, after those of the earlier requests."""
        self._requests.append(request)
        self._wake.set()

    def end_step(self) -> None:
        """Tell the thread that this node completes no other checkpoint, and let it go on."""
        self._step_ended = True
        self._wake.set()
        if self._thread is None:
            self.start()  # The step has not run, and node 0 still waits for an answer.

    def _run(self) -> None:
        super()._run()
        self._waiting.clear()
        self._free()

    def _save_all(self) -> None:
        while not self._stopped.is_set():
            finishing = self._finishing
            ended = finishing or self._step_ended  # Read this before the look too.
            self._look()
            wait = _POLL_SECONDS
            if self._requests:
                request = self._requests[0]
                try:
                    if self._answer(request, ended):
                        self._requests.popleft()
                        continue
                except _SaverStopped:
                    return
                except Exception as error:  # noqa: BLE001 - a checkpoint must not stop the step
                    self._note(
                        f"Forge could not save checkpoint {request.checkpoint_id} yet. {error}"
                    )
                    wait = _RETRY_SECONDS
            if finishing:
                return
            self._wake.wait(wait)
            self._wake.clear()  # The next round reads everything that a wake can stand for.

    def _answer(self, request: CheckpointSave, ended: bool) -> bool:
        """Send the files and the part of this node. Return False if it has to wait for the step."""
        checkpoint_id = request.checkpoint_id
        if checkpoint_id is None:
            return True
        found = [other for other in self._seen if other.checkpoint_id == checkpoint_id]
        if checkpoint_id in self._records and found:
            try:
                self._check_name(found[0])
            except ValueError:
                # The part of an earlier try has the files of the first save. If the storage has it
                # already, node 0 has its answer.
                base = self._path(checkpoint_id)
                if f"{base}/{part_name(self._rank)}" not in self._target.list(base):
                    del self._records[checkpoint_id]
        if checkpoint_id not in self._records:
            if self._current != request.number:
                self._current, self._before = request.number, len(self._seen)
            files: tuple[CheckpointFile, ...] = ()
            problem = None
            if found:
                try:
                    self._check_name(found[0])
                    files = self._send(found[0])
                    self._check_name(found[0])
                except (OSError, ValueError) as error:
                    files, problem = (), str(error)
            elif ended:
                problem = (
                    f"Its step ended before it completed this checkpoint. {_CALL_ON_EVERY_NODE}"
                )
            elif len(self._seen) > self._before:
                problem = (
                    "It completed another checkpoint, but not this one. "
                    f"{_CALL_ON_EVERY_NODE}, with the same folder name"
                )
            else:
                return False
            if problem is not None:
                self._note(f"Forge did not save checkpoint {checkpoint_id}. {problem}")
            part = CheckpointPart(
                **self._attempt.model_dump(),
                checkpoint_id=checkpoint_id,
                rank=self._rank,
                files=files,
                problem=problem,
            )
            self._records[checkpoint_id] = encode_record(part)
        self._upload(
            self._path(checkpoint_id), {part_name(self._rank): self._records[checkpoint_id]}
        )
        for older in found:
            self._forget(older)
        return True

    def _look(self) -> None:
        """Look for new checkpoints too, and keep the files of the newest ones.

        A trainer can delete a checkpoint before the request for it arrives.
        """
        super()._look()
        self._free()
        for found in self._worth_keeping() - self._kept.keys():
            self._kept[found] = self._keep(found)

    def _worth_keeping(self) -> set[_Completed]:
        """Return the newest checkpoints and the one that this node answers now."""
        asked = self._requests[0].checkpoint_id if self._requests else None
        return {
            *self._waiting[-_KEPT_CHECKPOINTS:],
            *(found for found in self._waiting if found.checkpoint_id == asked),
        }

    def _free(self) -> None:
        for found in self._kept.keys() - self._worth_keeping():
            if (kept := self._kept.pop(found)) is not None:
                kept.cleanup()

    def _keep(self, found: _Completed) -> TemporaryDirectory[str] | None:
        folder = self._folder / found.checkpoint_id
        try:
            manifest = _read_manifest(folder, self._manifest_model)
        except (OSError, ValueError):
            return None  # The answer to a request says what is wrong.
        try:
            kept = TemporaryDirectory(
                dir=self._folder.parent, prefix=_HOLDING_PREFIX, ignore_cleanup_errors=True
            )
        except OSError:
            return None
        try:
            _link(folder, Path(kept.name), [MANIFEST, *(file.path for file in manifest.files)])
        except OSError as error:
            kept.cleanup()
            if not isinstance(error, FileNotFoundError):
                self._note(
                    "Forge cannot make hard links to the checkpoints. One that the trainer deletes "
                    f"before Forge has saved it is lost. {error.strerror}"
                )
            return None
        return kept

    def _source(self, found: _Completed) -> Path:
        if (kept := self._kept.get(found)) is not None:
            return Path(kept.name)
        folder = super()._source(found)
        if not folder.exists():
            raise ValueError("The trainer deleted it before Forge could save it")
        return folder

    @contextmanager
    def _held(self, folder: Path, files: Sequence[CheckpointFile]) -> Iterator[Path]:
        yield folder  # It has the links already, if the file system has any.


def remove_held_files(checkpoint_dir: Path) -> None:
    """Remove what a killed wrapper kept for a save. No wrapper may use it any more."""
    for held in checkpoint_dir.parent.glob(f"{_HOLDING_PREFIX}*"):
        shutil.rmtree(held, ignore_errors=True)


def _read_manifest(folder: Path, model: type[CheckpointManifest]) -> CheckpointManifest:
    """Read the manifest of a trainer, and check that its files are there."""
    size = local_file_size(folder)
    if size(MANIFEST) is None:
        raise ValueError(f"Its {MANIFEST} is not a regular file")
    try:
        manifest = model.model_validate_json((folder / MANIFEST).read_bytes())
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
