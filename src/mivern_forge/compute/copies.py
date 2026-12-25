"""Copy artifacts between the Forge machine and a remote file location.

A copy goes to ``copies/<artifact_id>/``. The artifact ID fixes its content, so writing a copy again
over an unfinished one is safe.
"""

from __future__ import annotations

import tempfile
import time
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import TypeVar

from mivern_forge.compute.remote import FileLocation, ProviderUnavailable
from mivern_forge.pipeline.artifacts import ArtifactManifest, ArtifactRef, ContractRegistry
from mivern_forge.pipeline.storage import FileArtifactStore

T = TypeVar("T")
Check = Callable[[], None]

# How long Forge waits before each new try of a call that got no answer.
RETRY_WAITS = (1.0, 5.0)
_POLL_SECONDS = 0.25
_MAX_POLL_SECONDS = 5.0


def pause(seconds: float, check: Check) -> None:
    """Sleep, and call ``check`` often enough that a cancel acts at once."""
    end = time.monotonic() + seconds
    while (left := end - time.monotonic()) > 0:
        check()
        time.sleep(min(left, _POLL_SECONDS))


def answered(call: Callable[[], T], check: Check) -> T:
    """Repeat a call that can run twice. Raise TimeoutError if the provider does not answer."""
    for wait in RETRY_WAITS:
        try:
            return call()
        except ProviderUnavailable:
            pause(wait, check)
    try:
        return call()
    except ProviderUnavailable as error:
        raise TimeoutError(f"The provider does not answer. {error}") from error


def copy_ref(ref: ArtifactRef) -> ArtifactRef:
    return ref.model_copy(update={"path": f"copies/{ref.artifact_id}"})


def wrong_file(
    found: Mapping[str, int], ref: ArtifactRef, manifest: ArtifactManifest
) -> str | None:
    """Return a file of an artifact that a listing does not have with its size."""
    sizes = {f"{ref.path}/artifact.json": len(manifest.encode())}
    sizes |= {f"{ref.path}/payload/{item.path}": item.size_bytes for item in manifest.payloads}
    return next((path for path, size in sizes.items() if found.get(path) != size), None)


def missing_file(
    files: FileLocation, ref: ArtifactRef, manifest: ArtifactManifest, check: Check
) -> str | None:
    """Return a file of an artifact that is not there with its size after the location's wait."""
    end = time.monotonic() + (files.settle_seconds or 0)
    interval = _POLL_SECONDS
    while True:
        missing = wrong_file(answered(lambda: files.list(ref.path), check), ref, manifest)
        if missing is None or time.monotonic() >= end:
            return missing
        pause(interval, check)
        interval = min(interval * 2, _MAX_POLL_SECONDS)


def check_files(
    files: FileLocation, ref: ArtifactRef, manifest: ArtifactManifest, check: Check
) -> None:
    """Raise ValueError if a file is not there. The worker checks the digests."""
    try:
        if missing := missing_file(files, ref, manifest, check):
            raise FileNotFoundError(f"{missing} is missing or has the wrong size")
    except OSError as error:
        raise ValueError(f"Unverified artifact at {ref.path}: {error}") from error


def check_manifest(
    files: FileLocation, ref: ArtifactRef, manifest: ArtifactManifest, check: Check
) -> None:
    """Raise ValueError if the manifest file of an artifact has other content."""
    if answered(lambda: files.read(f"{ref.path}/artifact.json"), check) != manifest.encode():
        raise ValueError(f"Unverified artifact at {ref.path}: Artifact manifest digest mismatch")


def upload_copy(
    files: FileLocation,
    payload: Path,
    ref: ArtifactRef,
    manifest: ArtifactManifest,
    check: Check,
    *,
    again: bool = False,
) -> ArtifactRef:
    """Make sure that a file location has a copy of an artifact, and return its place there.

    ``payload`` holds files whose digests the caller has checked. ``again`` replaces a copy that
    looks complete.
    """
    copy = copy_ref(ref)
    if not again:
        found = answered(lambda: files.list(copy.path), check)
        # Only an upload that finished has a manifest, so an unfinished one needs no wait.
        if f"{copy.path}/artifact.json" in found and not missing_file(files, copy, manifest, check):
            return copy
    content = {f"{copy.path}/payload/{p.path}": payload / p.path for p in manifest.payloads}
    answered(lambda: files.upload(content, overwrite=True), check)
    last = {f"{copy.path}/artifact.json": manifest.encode()}
    answered(lambda: files.upload(last, overwrite=True), check)
    if missing := missing_file(files, copy, manifest, check):
        raise TimeoutError(f"The upload of {missing} did not show up. Start the run again")
    return copy


def fetch_copy(
    files: FileLocation,
    root: Path,
    ref: ArtifactRef,
    manifest: ArtifactManifest,
    check: Check,
) -> ArtifactRef:
    """Download an artifact to the store at ``root``, over a copy that is not complete.

    Raise ValueError if the remote files do not match their digests.
    """
    copy = copy_ref(ref)
    folder = root / copy.path
    folder.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=folder.parent, prefix=".") as name:
        download = Path(name) / "download"
        payload = download / "payload"
        payload.mkdir(parents=True)
        try:
            answered(lambda: files.download(f"{ref.path}/payload", payload), check)
        except OSError as error:
            raise ValueError(f"Unverified artifact at {ref.path}: {error}") from error
        (download / "artifact.json").write_bytes(manifest.encode())
        _verify(Path(name), ref.model_copy(update={"path": "download"}))
        if folder.exists():
            folder.rename(Path(name) / "replaced")
        try:
            download.rename(folder)
        except OSError:
            if not holds_copy(root, ref):  # Another process can have made the same copy.
                raise
    return copy


def holds_copy(root: Path, ref: ArtifactRef) -> bool:
    try:
        _verify(root, copy_ref(ref))
    except ValueError:
        return False
    return True


def _verify(root: Path, ref: ArtifactRef) -> None:
    FileArtifactStore(root, ContractRegistry()).verify(ref)
