"""Run one attempt on a rented machine, below the supervisor that destroys the machine."""

from __future__ import annotations

import os
import select
import signal
import sys
import traceback
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from threading import Event, Lock, Thread
from types import TracebackType

from mivern_forge.compute.r2_access import WorkerAccess
from mivern_forge.compute.r2_objects import R2Objects
from mivern_forge.compute.r2_worker import R2StartMarkers, R2WorkerFiles
from mivern_forge.compute.remote_worker import AttemptFailed, run_attempt

# The exit statuses for which the supervisor saves no error file.
RECEIPT_SAVED = 0
OUTCOME_SAVED = 3

PIECE_SECONDS = 10.0
PIECE_BYTES = 1024 * 1024
# How long the end of the worker waits for the last piece.
_END_SECONDS = 5.0
_STDOUT = 1
# A pipe that can be written to takes this much without a wait on every system.
_PIPE_BYTES = 512

SavePiece = Callable[[str, bytes], None]


def live_folder(execution_key: str) -> str:
    """Return the folder with a folder of log pieces for each start of an attempt."""
    return f"attempts/{execution_key}/live"


class LogPieces:
    """Collect output, and save what is new as the next numbered file every few seconds.

    A number exists only after all before it. Output that comes faster than it can be saved is left
    out, the oldest first, and the piece says so. No error leaves this class.
    """

    def __init__(
        self,
        save: SavePiece,
        folder: str,
        *,
        seconds: float = PIECE_SECONDS,
        piece_bytes: int = PIECE_BYTES,
    ) -> None:
        self._save = save
        self._folder = folder
        self._seconds = seconds
        self._note_bytes = 100
        self._most_bytes = piece_bytes - self._note_bytes
        self._new = bytearray()
        self._left_out = 0
        self._lock = Lock()
        self._number = 1
        # A piece keeps its content until it is saved, because an upload without an answer can have
        # worked.
        self._piece = b""
        self._ended = Event()
        self._thread = Thread(target=self._run, name="forge-log-pieces", daemon=True)

    def start(self) -> None:
        self._thread.start()

    def add(self, content: bytes) -> None:
        with self._lock:
            self._new += content
            if (extra := len(self._new) - self._most_bytes) > 0:
                self._left_out += extra
                del self._new[:extra]

    def end(self, seconds: float) -> None:
        """Save the rest, for at most this long."""
        self._ended.set()
        self._thread.join(seconds)

    def _run(self) -> None:
        while not self._ended.wait(self._seconds):
            self._save_next()
        while self._save_next():
            pass

    def _save_next(self) -> bool:
        """Save one piece. Return False if there is none or it is not saved."""
        self._piece = self._piece or self._take()
        if not self._piece:
            return False
        try:
            self._save(f"{self._folder}/{self._number:06}.txt", self._piece)
        except FileExistsError:
            pass  # The upload before this one worked and its answer was lost.
        except Exception:  # noqa: BLE001 - the step does not depend on its live log
            return False
        self._piece = b""
        self._number += 1
        return True

    def _take(self) -> bytes:
        with self._lock:
            content, left_out = bytes(self._new), self._left_out
            self._new.clear()
            self._left_out = 0
        if not left_out:
            return content
        return f"\nforge: {left_out} bytes are left out here. log.txt has them\n".encode() + content


class CopiedOutput:
    """Give the output of this process to ``pieces`` too, while it goes on to where it went.

    If nobody reads it there, that copy has gaps. The step and the pieces do not wait for it.
    """

    def __init__(self, pieces: LogPieces) -> None:
        self._pieces = pieces
        self._thread = Thread(target=self._run, name="forge-output", daemon=True)

    def __enter__(self) -> CopiedOutput:
        self._output = os.dup(_STDOUT)
        self._reader, writer = os.pipe()
        os.dup2(writer, _STDOUT)
        os.close(writer)
        self._thread.start()
        self._pieces.start()
        return self

    def __exit__(
        self,
        kind: type[BaseException] | None,
        error: BaseException | None,
        trace: TracebackType | None,
    ) -> None:
        os.dup2(self._output, _STDOUT)  # This closes the pipe, so its reader ends.
        # After a signal, every second counts for what is more important than the live log.
        seconds = _END_SECONDS if kind is None or issubclass(kind, Exception) else 1.0
        self._thread.join(1.0)
        self._pieces.end(seconds)

    def _run(self) -> None:
        wait = 1.0
        while content := os.read(self._reader, 64 * 1024):
            self._pieces.add(content)
            while content:
                if not select.select((), (self._output,), (), wait)[1]:
                    wait = 0.0  # Until somebody reads again.
                    break
                wait = 1.0
                try:
                    content = content[os.write(self._output, content[:_PIPE_BYTES]) :]
                except OSError:
                    break  # Nobody can read the output any more.


def _interrupt(number: int, _: object) -> None:
    """End the attempt as the wrapper does when a provider takes its worker away."""
    signal.signal(number, signal.SIG_IGN)
    raise KeyboardInterrupt


def _run(folder: Path, instance: str) -> int:
    access = WorkerAccess.model_validate_json((folder / "access.json").read_bytes())
    started = f"{datetime.now(UTC):%Y%m%dT%H%M%S%fZ}"
    # The live log has a client of its own, so that a slow piece takes no connection from the step.
    objects = R2Objects(access.bucket, access.write)
    pieces = LogPieces(
        lambda path, content: objects.upload({path: content}),
        f"{live_folder(access.execution_key)}/{started}",
    )
    with CopiedOutput(pieces):
        try:
            run_attempt(
                (folder / "task.json").read_text(encoding="utf-8"),
                R2WorkerFiles(access, folder),
                R2StartMarkers(access),
                instance,
                clock=lambda: datetime.now(UTC),
                environment=dict(os.environ),
            )
        except AttemptFailed as error:
            if error.__cause__ is not None:  # The worker could not save the outcome either.
                raise
            return OUTCOME_SAVED
    return RECEIPT_SAVED


def main() -> None:
    """Run the attempt of ``folder``. The supervisor passes the folder and the instance ID."""
    signal.signal(signal.SIGTERM, _interrupt)
    status = 1
    try:
        status = _run(Path(sys.argv[1]), sys.argv[2])
    except BaseException:  # noqa: BLE001 - the process ends here, and the supervisor saves this
        traceback.print_exc()
    # An ordinary exit waits for the threads of an upload that nobody needs any more.
    sys.stderr.flush()
    os._exit(status)
