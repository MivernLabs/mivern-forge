"""Keep the files of remote steps in a Cloudflare R2 bucket."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime, timedelta
from pathlib import Path
from typing import Literal

from pydantic import JsonValue

from mivern_forge.compute.r2_access import WorkerAccess, sign_worker_access
from mivern_forge.compute.r2_credentials import ParentKey
from mivern_forge.compute.r2_objects import R2Bucket, R2Objects
from mivern_forge.compute.remote import Content, RemoteTask


def bucket_label(identity: Mapping[str, JsonValue]) -> str:
    """Name a bucket and its folder from the saved identity of a location."""
    root = identity.get("root")
    return f"R2 bucket {identity.get('bucket')}" + (f"/{root}" if root else "")


class R2Location:
    """A folder of a bucket as a file location, seen from the Forge machine.

    Its name is its identity, because R2 tells this key no ID of a bucket. Forge therefore cannot
    see that somebody deleted the bucket and created it again. The files of the old one are then
    missing.
    """

    kind = "r2-bucket"
    # A reader sees a finished upload at once. An upload whose client is gone can still finish after
    # a reader found nothing. Nobody has measured how long after.
    settle_seconds = 30.0

    def __init__(self, bucket: R2Bucket, key: ParentKey) -> None:
        self._bucket = bucket
        self._key = key
        self._objects = R2Objects(bucket, key)

    @property
    def identity(self) -> Mapping[str, JsonValue]:
        """Ask R2 for the bucket and return its name. Raise ValueError if it does not exist."""
        self._objects.check_bucket()
        return self._bucket.model_dump()

    def list(self, path: str) -> dict[str, int]:
        return self._objects.list(path)

    def read(self, path: str) -> bytes | None:
        return self._objects.read(path)

    def upload(self, files: Mapping[str, Content], *, overwrite: bool = False) -> None:
        self._objects.upload(files, overwrite=overwrite)

    def download(self, path: str, target: Path) -> None:
        root = target.resolve()
        files = {}
        for name in self.list(path):
            destination = root / name.removeprefix(f"{path}/")
            if not destination.resolve().is_relative_to(root) or destination.is_symlink():
                raise ValueError(f"The download path leaves {root}")
            files[name] = destination
        self._objects.download(files)

    def sign_url(self, method: Literal["GET", "PUT"], path: str, expires: timedelta) -> str:
        """Return an address for one file, for a program without a key. It is a secret itself."""
        return self._objects.sign_url(method, path, expires)

    def sign_worker_access(self, task: RemoteTask, now: datetime) -> WorkerAccess:
        """Return temporary keys for the worker of one attempt, made from the key of the user."""
        return sign_worker_access(task, self._bucket, self._key, now=now)

    def remove(self, path: str, *, recursive: bool = False) -> None:
        if recursive:
            self._objects.remove_folder(path)
        else:
            self._objects.remove(path)
