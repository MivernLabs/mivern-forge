from __future__ import annotations

import hashlib
import json
import os
import shutil
import stat
from collections.abc import Callable, Iterator
from contextlib import contextmanager, suppress
from pathlib import Path
from typing import BinaryIO, Literal

from pydantic import ConfigDict, Field

from mivern_forge.pipeline.artifacts import (
    ArtifactDraft,
    ArtifactIdentity,
    ArtifactManifest,
    ArtifactRef,
    ContractRegistry,
    Payload,
    Producer,
    Record,
    file_digest,
    relative_path,
)


def failure_reason(error: BaseException) -> Literal["corrupt", "missing", "unreadable"]:
    """Say why an artifact did not verify. ``unreadable`` proves nothing about its files."""
    cause: BaseException | None = error
    while cause is not None:
        if isinstance(cause, (FileNotFoundError, NotADirectoryError)):
            return "missing"
        if isinstance(cause, OSError):
            return "unreadable"
        cause = cause.__cause__
    return "corrupt"


class PublicationLimits(Record):
    """Trusted limits for one publication, independent of its artifact contract."""

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    max_payload_bytes: int = Field(ge=0)
    max_files: int = Field(gt=0)
    max_manifest_bytes: int = Field(gt=0)


def preflight_publication(
    draft: ArtifactDraft, source: Path, limits: PublicationLimits
) -> dict[str, int]:
    """Pin ordinary payload sizes and reject excess allocations before store writes."""
    if len(draft.files) > limits.max_files:
        raise ValueError("Artifact exceeds publication file allocation")
    sizes: dict[str, int] = {}
    total = 0
    for name in sorted(draft.files):
        original = FileArtifactStore._payload(source, name)
        info = original.lstat()
        if not stat.S_ISREG(info.st_mode):
            raise ValueError(f"Artifact requires ordinary payload files: {name}")
        total += info.st_size
        if total > limits.max_payload_bytes:
            raise ValueError("Artifact exceeds publication byte allocation")
        sizes[name] = info.st_size
    return sizes


class PayloadChanged(ValueError):
    """A payload no longer has the type or size expected by its reader."""


def _read_pinned(
    stream: BinaryIO,
    size: int,
    writer: BinaryIO | None = None,
    *,
    check: Callable[[], None] | None = None,
) -> str:
    checksum = hashlib.sha256()
    remaining = size
    while remaining:
        if check is not None:
            check()
        chunk = stream.read(min(remaining, 1024 * 1024))
        if not chunk:
            raise PayloadChanged("Artifact payload shrank during publication")
        checksum.update(chunk)
        if writer is not None:
            writer.write(chunk)
        remaining -= len(chunk)
    if stream.read(1):
        raise PayloadChanged("Artifact payload grew during publication")
    return checksum.hexdigest()


@contextmanager
def _ordinary_reader(path: Path) -> Iterator[BinaryIO]:
    descriptor = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    with os.fdopen(descriptor, "rb") as reader:
        if not stat.S_ISREG(os.fstat(reader.fileno()).st_mode):
            raise PayloadChanged("Artifact requires ordinary payload files")
        yield reader


def _pinned_digest(path: Path, size: int) -> tuple[str, int]:
    with _ordinary_reader(path) as reader:
        return _read_pinned(reader, size), size


def _copy_pinned(original: Path, target: Path, size: int) -> tuple[str, int]:
    with _ordinary_reader(original) as reader:
        with target.open("xb") as writer:
            checksum = _read_pinned(reader, size, writer)
            writer.flush()
            os.fsync(writer.fileno())
    if _pinned_digest(original, size) != (checksum, size):
        raise ValueError("Artifact payload changed during publication")
    return checksum, size


def _encode_manifest(manifest: ArtifactManifest, max_bytes: int) -> bytes:
    encoder = json.JSONEncoder(
        sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    )
    encoded = bytearray()
    for chunk in encoder.iterencode(manifest.model_dump(mode="json")):
        remaining = max_bytes - len(encoded)
        if len(chunk) > remaining:
            raise ValueError("Artifact exceeds publication manifest allocation")
        payload = chunk.encode("utf-8")
        if len(payload) > remaining:
            raise ValueError("Artifact exceeds publication manifest allocation")
        encoded.extend(payload)
    return bytes(encoded)


def _sync_directory(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


class FileArtifactStore:
    """Immutable attempt outputs. Cache selection belongs to local control state."""

    def __init__(self, root: str | Path, contracts: ContractRegistry) -> None:
        self.root = Path(root).resolve()
        self.contracts = contracts

    # A store on other storage than a local disk overrides these four, such as a mounted Volume.
    def _reload(self) -> None:
        pass

    def validate_control_workspace(self, workspace: Path) -> None:
        pass

    def _sync(self, directory: Path) -> None:
        _sync_directory(directory)

    def _commit(self, directory: Path) -> None:
        self._sync(directory)

    def _directory(self, path: str) -> Path:
        relative_path(path)
        directory = self.root / path
        if not directory.resolve().is_relative_to(self.root) or directory.is_symlink():
            raise ValueError("Artifact location escapes its store")
        return directory

    @staticmethod
    def _payload_root(directory: Path) -> Path:
        root = directory / "payload"
        if root.is_symlink():
            raise ValueError("Artifact payload directory is a symlink")
        return root

    @staticmethod
    def _payload(root: Path, path: str) -> Path:
        relative_path(path)
        target = root / path
        try:
            mode = target.lstat().st_mode
        except OSError as error:
            raise ValueError(f"Invalid artifact payload: {path}") from error
        if not stat.S_ISREG(mode) or not target.resolve().is_relative_to(root.resolve()):
            raise ValueError(f"Invalid artifact payload: {path}")
        return target

    def read(self, ref: ArtifactRef) -> tuple[Path, ArtifactManifest]:
        """Verify the digests and the contract of an artifact."""
        payload_root, manifest = self.verify(ref)
        try:
            self.contracts.validate(payload_root, manifest)
        except (OSError, ValueError) as error:
            raise ValueError(f"Unverified artifact at {ref.path}: {error}") from error
        return payload_root, manifest

    def verify(self, ref: ArtifactRef) -> tuple[Path, ArtifactManifest]:
        """Verify the digests only. This also works for a contract that is not registered."""
        self._reload()
        try:
            directory, manifest = self._read_manifest(ref)
            payload_root = self._payload_root(directory)
            for item in manifest.payloads:
                target = self._payload(payload_root, item.path)
                if file_digest(target) != (item.sha256, item.size_bytes):
                    raise ValueError(f"Artifact payload digest/size mismatch: {item.path}")
            return payload_root, manifest
        except (OSError, ValueError) as error:
            raise ValueError(f"Unverified artifact at {ref.path}: {error}") from error

    def read_manifest(self, ref: ArtifactRef) -> ArtifactManifest:
        """Verify the manifest identity without opening the files that it describes."""
        self._reload()
        try:
            _, manifest = self._read_manifest(ref)
            return manifest
        except (OSError, ValueError) as error:
            raise ValueError(f"Unverified artifact at {ref.path}: {error}") from error

    def _read_manifest(self, ref: ArtifactRef) -> tuple[Path, ArtifactManifest]:
        directory = self._directory(ref.path)
        manifest_path = directory / "artifact.json"
        content = manifest_path.read_bytes()
        if hashlib.sha256(content).hexdigest() != ref.manifest_sha256:
            raise ValueError("Artifact manifest digest mismatch")
        manifest = ArtifactManifest.model_validate_json(content)
        if (manifest.kind, manifest.contract) != (ref.kind, ref.contract):
            raise ValueError("Artifact reference/manifest contract mismatch")
        return directory, manifest

    def recover(self, attempt_id: str, output: str) -> ArtifactRef:
        """Inspect only the attempt/output recorded by its owner, never scan for hits."""
        path = f"attempts/{relative_path(attempt_id)}/{relative_path(output)}"
        self._reload()
        try:
            directory = self._directory(path)
            manifest_path = directory / "artifact.json"
            checksum, _ = file_digest(manifest_path)
            manifest = ArtifactManifest.model_validate_json(manifest_path.read_bytes())
        except (OSError, ValueError) as error:
            raise ValueError(f"Attempt output is not committed: {path}") from error
        ref = ArtifactRef(
            artifact_id=checksum,
            manifest_sha256=checksum,
            path=path,
            kind=manifest.kind,
            contract=manifest.contract,
        )
        self.read(ref)
        return ref

    def publish(
        self,
        draft: ArtifactDraft,
        source: Path,
        producer: Producer,
        lineage: tuple[ArtifactIdentity, ...],
        attempt_id: str,
        output: str,
        *,
        limits: PublicationLimits | None = None,
    ) -> ArtifactRef:
        self.contracts.require(draft.contract)
        sizes = preflight_publication(draft, source, limits) if limits is not None else None
        path = f"attempts/{relative_path(attempt_id)}/{relative_path(output)}"
        directory = self._directory(path)
        # Never reopen a partial or committed attempt for writing.
        directory.mkdir(parents=True, exist_ok=False)
        parent = directory
        while True:
            self._sync(parent)
            if parent == self.root:
                break
            parent = parent.parent
        self._sync(self.root.parent)
        payload_root = directory / "payload"
        payload_root.mkdir()
        payloads = []
        for name, media_type in sorted(draft.files.items()):
            original = self._payload(source, name)
            target = payload_root / name
            target.parent.mkdir(parents=True, exist_ok=True)
            if sizes is None:
                with original.open("rb") as reader, target.open("xb") as writer:
                    shutil.copyfileobj(reader, writer, 1024 * 1024)
                    writer.flush()
                    os.fsync(writer.fileno())
                expected = file_digest(original)
            else:
                expected = _copy_pinned(original, target, sizes[name])
            if not original.stat().st_mode & 0o222:
                # Verification still guards a filesystem without permission support.
                with suppress(OSError):
                    target.chmod(0o444)
            observed = file_digest(target) if sizes is None else _pinned_digest(target, sizes[name])
            if observed != expected:
                raise ValueError(f"Payload changed during publication: {name}")
            payloads.append(
                Payload(
                    path=name, sha256=expected[0], size_bytes=expected[1], media_type=media_type
                )
            )
            parent = target.parent
            while parent.is_relative_to(payload_root):
                self._sync(parent)
                parent = parent.parent
        manifest = ArtifactManifest(
            kind=draft.kind,
            contract=draft.contract,
            producer=producer,
            payloads=tuple(payloads),
            lineage=lineage,
            licences=draft.licences,
            provenance=draft.provenance,
            splits=draft.splits,
            metadata=draft.metadata,
        )
        encoded = None if limits is None else _encode_manifest(manifest, limits.max_manifest_bytes)
        self.contracts.validate(payload_root, manifest)
        self._commit(directory)  # Payloads must be durable before any completion manifest.
        with (directory / "artifact.json").open("xb") as writer:
            writer.write(manifest.encode() if encoded is None else encoded)
            writer.flush()
            os.fsync(writer.fileno())
        self._commit(directory)  # Completion manifest is written last and committed separately.
        self._sync(directory.parent)
        return self.recover(attempt_id, output)
