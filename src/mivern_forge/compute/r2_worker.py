"""Reach the files and the start marker of one attempt in R2 from its worker."""

from __future__ import annotations

import os
import shutil
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path

from mivern_forge.compute.r2_access import WorkerAccess
from mivern_forge.compute.r2_objects import R2Objects
from mivern_forge.compute.records import StartMarker, decode_record, encode_record
from mivern_forge.compute.remote import Content, ProviderRefused, ProviderUnavailable
from mivern_forge.pipeline.artifacts import relative_path


class R2WorkerFiles:
    """The file location seen from the wrapper, with local copies of what it fetched.

    The copies are in a folder of this class below ``folder``. The first fetch empties it, so that
    a start on the disk of an earlier one trusts no old copy and does not run out of space.
    """

    def __init__(self, access: WorkerAccess, folder: Path) -> None:
        self.mount = folder.resolve() / "r2-files"
        self._attempt = f"attempts/{access.execution_key}"
        self._own = R2Objects(access.bucket, access.write)
        self._others = None if access.read is None else R2Objects(access.bucket, access.read)
        self._ready = False
        self._fetched: set[str] = set()

    def fetch(self, paths: Sequence[str], check: Callable[[], None] | None = None) -> None:
        """Download files that this process has not fetched yet. None changes in R2 after its upload.

        The copies and their folders are read-only, which stops a mistake of a step that does not
        run as root. The check of the inputs after the step finds a change in any case.
        """
        if check is not None:
            check()
        by_key: dict[R2Objects, dict[str, Path]] = {}
        for path in paths:
            if path not in self._fetched:
                copies = by_key.setdefault(self._objects(path), {})
                copies[path] = self.mount / relative_path(path)
        if self._ready and not by_key:
            return
        if not self._ready:
            if self.mount.exists():
                self._set_folders(0o755)
                shutil.rmtree(self.mount)
            self.mount.mkdir(parents=True)
            self._ready = True
        self._set_folders(0o755)
        try:
            for objects, copies in by_key.items():
                objects.download(copies, check=check)
                for copy in copies.values():
                    copy.chmod(0o444)
                self._fetched.update(copies)
        finally:
            self._set_folders(0o555)

    def read(self, path: str) -> bytes | None:
        return self._objects(path).read(path)

    def list(self, path: str) -> dict[str, int]:
        return self._objects(path).list(path)

    def upload(self, files: Mapping[str, Content], check: Callable[[], None] | None = None) -> None:
        self._own.upload(files, check=check)

    def _set_folders(self, mode: int) -> None:
        for folder, _, _ in os.walk(self.mount):
            os.chmod(folder, mode)

    def _objects(self, path: str) -> R2Objects:
        if f"{path}/".startswith(f"{self._attempt}/"):
            return self._own
        if self._others is None:
            raise ProviderRefused(f"The step declares no files in R2, so no key covers {path}")
        return self._others


class R2StartMarkers:
    """The start marker of an attempt, a file that only one start can add."""

    def __init__(self, access: WorkerAccess) -> None:
        self._objects = R2Objects(access.bucket, access.write)

    def claim(self, execution_key: str, marker: StartMarker) -> StartMarker | None:
        path = f"attempts/{execution_key}/start.json"
        try:
            self._objects.upload({path: encode_record(marker)})
        except (FileExistsError, ProviderUnavailable):
            # A marker whose answer was lost can be there, and it can be the one of this start.
            content = self._objects.read(path)
            return None if content is None else decode_record(content, StartMarker).record
        return marker
