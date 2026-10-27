from pathlib import Path
from typing import Protocol

from mivern_forge.pipeline.artifacts import ContractRegistry
from mivern_forge.pipeline.storage import FileArtifactStore


class VolumeIO(Protocol):
    def commit(self) -> None: ...
    def reload(self) -> None: ...


class ModalVolumeArtifactStore(FileArtifactStore):
    """Mounted Modal Volume v1 protocol; no SDK import or remote resource creation."""

    def __init__(
        self,
        root: str | Path,
        contracts: ContractRegistry,
        volume: VolumeIO,
        *,
        volume_version: int,
    ) -> None:
        if volume_version != 1:
            raise ValueError("Only explicitly configured Modal Volume v1 is supported")
        super().__init__(root, contracts)
        self.volume = volume
        self.volume_version = volume_version

    def validate_control_workspace(self, workspace: Path) -> None:
        if workspace.is_relative_to(self.root):
            raise ValueError("Control SQLite and controller locks must not live on a Modal Volume")

    def _reload(self) -> None:
        self.volume.reload()

    def _sync(self, directory: Path) -> None:
        # Provider commits, rather than local directory fsync, establish durability.
        pass

    def _commit(self, directory: Path) -> None:
        self.volume.commit()
