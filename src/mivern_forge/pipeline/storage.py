from __future__ import annotations

import os
import shutil
from pathlib import Path

from mivern_forge.pipeline.artifacts import (
    ArtifactDraft,
    ArtifactIdentity,
    ArtifactManifest,
    ArtifactRef,
    ContractRegistry,
    Payload,
    Producer,
    file_digest,
    relative_path,
)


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
    def _payload(root: Path, path: str) -> Path:
        relative_path(path)
        target = root / path
        if (
            target.is_symlink()
            or not target.is_file()
            or not target.resolve().is_relative_to(root.resolve())
        ):
            raise ValueError(f"Invalid artifact payload: {path}")
        return target

    def read(self, ref: ArtifactRef) -> tuple[Path, ArtifactManifest]:
        self._reload()
        directory = self._directory(ref.path)
        manifest_path = directory / "artifact.json"
        try:
            checksum, _ = file_digest(manifest_path)
            if checksum != ref.manifest_sha256:
                raise ValueError("Artifact manifest digest mismatch")
            manifest = ArtifactManifest.model_validate_json(manifest_path.read_bytes())
            if (manifest.kind, manifest.contract) != (ref.kind, ref.contract):
                raise ValueError("Artifact reference/manifest contract mismatch")
            payload_root = directory / "payload"
            for item in manifest.payloads:
                target = self._payload(payload_root, item.path)
                if file_digest(target) != (item.sha256, item.size_bytes):
                    raise ValueError(f"Artifact payload digest/size mismatch: {item.path}")
            self.contracts.validate(payload_root, manifest)
            return payload_root, manifest
        except (OSError, ValueError) as error:
            raise ValueError(f"Unverified artifact at {ref.path}: {error}") from error

    def recover(self, attempt_id: str, output: str) -> ArtifactRef:
        """Inspect only the attempt/output recorded by its owner, never scan for hits."""
        path = f"attempts/{relative_path(attempt_id)}/{relative_path(output)}"
        self._reload()
        directory = self._directory(path)
        manifest_path = directory / "artifact.json"
        try:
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
    ) -> ArtifactRef:
        self.contracts.require(draft.contract)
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
            with original.open("rb") as reader, target.open("xb") as writer:
                shutil.copyfileobj(reader, writer, 1024 * 1024)
                writer.flush()
                os.fsync(writer.fileno())
            expected = file_digest(original)
            if file_digest(target) != expected:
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
        self.contracts.validate(payload_root, manifest)
        self._commit(directory)  # Payloads must be durable before any completion manifest.
        with (directory / "artifact.json").open("xb") as writer:
            writer.write(manifest.encode())
            writer.flush()
            os.fsync(writer.fileno())
        self._commit(directory)  # Completion manifest is written last and committed separately.
        self._sync(directory.parent)
        return self.recover(attempt_id, output)
