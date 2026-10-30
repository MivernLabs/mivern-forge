"""Validate a declared mount against one trusted physical filesystem namespace."""

from __future__ import annotations

import re
from pathlib import Path

from mivern_forge.execution._modal_contracts import MountedWorkspace


def _absolute(path: Path) -> Path:
    value = str(path)
    if (
        not path.is_absolute()
        or ".." in path.parts
        or "\\" in value
        or "\x00" in value
        or value.startswith("//")
    ):
        raise ValueError(f"Mounted paths must be normalized absolute paths: {value!r}")
    return path


def modal_volume_root(volume_id: str) -> Path:
    """Return Modal SDK 1.5.5's physical Volume root for an admitted Volume ID.

    The caller must independently establish the actual mounted Volume identity.
    This path convention does not grant permission to access that Volume.
    """
    if re.fullmatch(r"vo-[A-Za-z0-9_-]+", volume_id) is None:
        raise ValueError(f"Invalid Modal Volume ID: {volume_id!r}")
    return Path("/__modal/volumes") / volume_id


class MountedNamespace:
    """Admit one explicit mount alias while forbidding redirected descendants.

    Construction performs no filesystem access. Every resolution rechecks the
    mount and its expected physical anchor, including after Volume reloads.
    Without an explicit anchor, the declared mount must itself be canonical.
    """

    def __init__(self, mount_path: str, *, canonical_root: Path | None = None) -> None:
        self.mount = _absolute(Path(mount_path))
        if str(self.mount) != mount_path:
            raise ValueError(f"Mounted path must be normalized: {mount_path!r}")
        self.root = _absolute(canonical_root if canonical_root is not None else self.mount)

    def resolve(self, path: Path) -> Path:
        """Return the physical path only if its declared namespace is unchanged.

        The mount must exist as a directory. Descendants may be absent, allowing
        first publication into a fresh namespace; existing child symlinks cannot
        redirect them, even to another location within the admitted Volume.
        """
        path = _absolute(path)
        if not path.is_relative_to(self.mount):
            raise ValueError(f"Mounted path {path} is outside declared mount {self.mount}")
        root_resolved = self.root.resolve()
        if root_resolved != self.root:
            raise ValueError(
                f"Mounted physical root {self.root} redirects to {root_resolved}; "
                "the expected anchor must be canonical"
            )
        mount_resolved = self.mount.resolve()
        if mount_resolved != self.root:
            raise ValueError(
                f"Mounted path {self.mount} resolves to {mount_resolved}; "
                f"expected physical root {self.root}"
            )
        if not self.mount.is_dir():
            raise ValueError(f"Mounted path {self.mount} must exist as a directory")
        expected = self.root / path.relative_to(self.mount)
        resolved = path.resolve()
        if resolved != expected:
            raise ValueError(
                f"Mounted child path {path} resolves to {resolved}; expected {expected}; "
                "child paths may not redirect through symlinks"
            )
        return expected

    def validate_workspace(self, workspace: MountedWorkspace) -> None:
        """Check the exact declared mount and all three disjoint workspace roots."""
        if Path(workspace.mount_path) != self.mount:
            raise ValueError(
                f"Workspace mount {workspace.mount_path} differs from declared mount {self.mount}"
            )
        for value in (
            workspace.mount_path,
            workspace.resource_root,
            workspace.artifact_root,
            workspace.receipt_root,
        ):
            self.resolve(Path(value))
