"""Bounded POSIX metadata with fail-closed handling of uncertain writes."""

from __future__ import annotations

import fcntl
import os
import sys
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

MAX_METADATA_BYTES = 1024 * 1024


class PersistenceUncertain(RuntimeError):
    """A metadata mutation failed; inspect durable evidence before further writes."""


class DurableFiles:
    def __init__(self, root: Path, *, max_bytes: int = MAX_METADATA_BYTES) -> None:
        if max_bytes < 1:
            raise ValueError("Metadata bound must be positive")
        self.root = root.resolve()
        self.max_bytes = max_bytes
        self._uncertain = False

    def _path(self, name: str) -> Path:
        if not name or name in {".", ".."} or "/" in name or "\\" in name:
            raise ValueError("Metadata names must be single path components")
        path = self.root / name
        if path.is_symlink():
            raise ValueError("Metadata may not be a symlink")
        return path

    def ensure_writable(self) -> None:
        if self._uncertain:
            raise PersistenceUncertain("Storage uncertainty requires explicit external inspection")

    def latch_uncertainty(self) -> None:
        """Propagate another owned metadata writer's uncertainty without disk mutation."""
        self._uncertain = True

    def read(self, name: str) -> bytes | None:
        path = self._path(name)
        try:
            with path.open("rb") as stream:
                payload = stream.read(self.max_bytes + 1)
        except FileNotFoundError:
            return None
        if len(payload) > self.max_bytes:
            raise ValueError("Metadata exceeds its byte bound")
        return payload

    @staticmethod
    def _sync_directory(directory: Path) -> None:
        descriptor = os.open(directory, os.O_RDONLY)
        try:
            os.fsync(descriptor)
        finally:
            primary = sys.exception()
            try:
                os.close(descriptor)
            except OSError as error:
                if primary is None:
                    raise
                primary.add_note(f"Directory descriptor close also failed: {error}")

    def _ensure_root(self) -> None:
        missing = []
        directory = self.root
        while not directory.exists():
            missing.append(directory)
            directory = directory.parent
        try:
            for directory in reversed(missing):
                directory.mkdir(exist_ok=True)
            # An existing ancestor may have just been created by another initializer.
            # Sync its entry too; existence is not evidence of directory durability.
            directory = self.root
            while True:
                self._sync_directory(directory)
                if directory == directory.parent:
                    break
                directory = directory.parent
        except OSError as error:
            self.latch_uncertainty()
            raise PersistenceUncertain("Metadata directory durability is uncertain") from error
        except BaseException:
            self.latch_uncertainty()
            raise

    def write(self, name: str, payload: bytes, *, exclusive: bool = False) -> None:
        self.ensure_writable()
        if len(payload) > self.max_bytes:
            raise ValueError("Metadata exceeds its byte bound")
        path = self._path(name)
        temporary = self.root / f".metadata-{uuid.uuid4().hex}.tmp"
        try:
            self._ensure_root()
            with temporary.open("xb") as stream:
                os.fchmod(stream.fileno(), 0o600)
                stream.write(payload)
                stream.flush()
                os.fsync(stream.fileno())
            if exclusive:
                os.link(temporary, path)
                temporary.unlink()
            else:
                os.replace(temporary, path)
            self._sync_directory(self.root)
            self._sync_directory(self.root.parent)
        except FileExistsError as primary:
            try:
                temporary.unlink(missing_ok=True)
            finally:
                cleanup_error = sys.exception()
                if cleanup_error is not None and cleanup_error is not primary:
                    self.latch_uncertainty()
                    primary.add_note(f"Metadata cleanup also failed: {cleanup_error}")
                    raise primary from primary.__cause__
            raise
        except OSError as error:
            self.latch_uncertainty()
            raise PersistenceUncertain("Metadata durability is uncertain") from error
        except BaseException:
            self.latch_uncertainty()
            raise

    @contextmanager
    def lock(self, name: str = "controller.lock") -> Iterator[None]:
        self.ensure_writable()
        self._ensure_root()
        with self._path(name).open("a+b") as stream:
            try:
                fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as error:
                raise ValueError("Another local owner holds this metadata lock") from error
            try:
                yield
            finally:
                primary = sys.exception()
                try:
                    fcntl.flock(stream, fcntl.LOCK_UN)
                except OSError as error:
                    if primary is None:
                        raise
                    primary.add_note(f"Metadata lock release also failed: {error}")
