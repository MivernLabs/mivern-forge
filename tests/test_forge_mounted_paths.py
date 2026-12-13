"""Real filesystem coverage for explicit mount aliases and strict child paths."""

from __future__ import annotations

from pathlib import Path

import pytest

from mivern_forge.execution._modal_contracts import MountedWorkspace
from mivern_forge.execution._persistence import PersistenceUncertain
from mivern_forge.execution.modal_worker import GuardedVolumeIO
from mivern_forge.execution.mounted_paths import MountedNamespace, modal_volume_root


def workspace(mount: Path) -> MountedWorkspace:
    return MountedWorkspace(
        volume_name="fixture",
        environment_name="main",
        mount_path=str(mount),
        resource_root=str(mount / "resources"),
        artifact_root=str(mount / "artifacts"),
        receipt_root=str(mount / "receipts"),
    )


def alias(tmp_path: Path) -> tuple[Path, Path]:
    physical = tmp_path / "physical"
    physical.mkdir()
    mount = tmp_path / "workspace"
    mount.symlink_to(physical, target_is_directory=True)
    return mount, physical


def test_explicit_anchor_admits_mount_alias_and_absent_children(tmp_path: Path) -> None:
    mount, physical = alias(tmp_path)
    namespace = MountedNamespace(str(mount), canonical_root=physical)
    namespace.validate_workspace(workspace(mount))
    assert namespace.resolve(mount) == physical
    assert namespace.resolve(mount / "resources" / "missing.csv") == (
        physical / "resources" / "missing.csv"
    )


def test_default_namespace_retains_strict_canonical_paths(tmp_path: Path) -> None:
    namespace = MountedNamespace(str(tmp_path))
    namespace.validate_workspace(workspace(tmp_path))
    assert namespace.resolve(tmp_path / "artifacts") == tmp_path / "artifacts"


def test_default_namespace_rejects_mount_alias(tmp_path: Path) -> None:
    mount, physical = alias(tmp_path)
    with pytest.raises(ValueError, match="expected anchor must be canonical") as raised:
        MountedNamespace(str(mount)).validate_workspace(workspace(mount))
    assert str(mount) in str(raised.value)
    assert str(physical) in str(raised.value)


def test_wrong_explicit_anchor_is_rejected(tmp_path: Path) -> None:
    mount, physical = alias(tmp_path)
    other = tmp_path / "other"
    other.mkdir()
    with pytest.raises(ValueError, match="expected physical root") as raised:
        MountedNamespace(str(mount), canonical_root=other).resolve(mount)
    assert str(physical) in str(raised.value)
    assert str(other) in str(raised.value)


def test_mount_alias_change_is_not_trusted_after_initial_validation(tmp_path: Path) -> None:
    mount, physical = alias(tmp_path)
    namespace = MountedNamespace(str(mount), canonical_root=physical)
    namespace.validate_workspace(workspace(mount))
    other = tmp_path / "other"
    other.mkdir()
    mount.unlink()
    mount.symlink_to(other, target_is_directory=True)
    with pytest.raises(ValueError, match="expected physical root"):
        namespace.resolve(mount / "artifacts" / "artifact.json")


@pytest.mark.parametrize("inside", [False, True])
@pytest.mark.parametrize("root", ["resources", "artifacts", "receipts"])
def test_workspace_children_cannot_redirect_inside_or_outside_volume(
    tmp_path: Path, inside: bool, root: str
) -> None:
    mount, physical = alias(tmp_path)
    target = (physical if inside else tmp_path) / "elsewhere"
    target.mkdir()
    (physical / root).symlink_to(target, target_is_directory=True)
    namespace = MountedNamespace(str(mount), canonical_root=physical)
    with pytest.raises(ValueError, match="child paths may not redirect") as raised:
        namespace.validate_workspace(workspace(mount))
    assert str(mount / root) in str(raised.value)
    assert str(target) in str(raised.value)


def test_deep_control_path_alias_is_rejected(tmp_path: Path) -> None:
    mount, physical = alias(tmp_path)
    (physical / "receipts").mkdir()
    (physical / "elsewhere").mkdir()
    (physical / "receipts" / "invocation").symlink_to(
        physical / "elsewhere", target_is_directory=True
    )
    namespace = MountedNamespace(str(mount), canonical_root=physical)
    with pytest.raises(ValueError, match="child paths may not redirect"):
        namespace.resolve(mount / "receipts" / "invocation" / "terminal.json")


def test_physical_anchor_cannot_itself_be_an_alias(tmp_path: Path) -> None:
    mount, physical = alias(tmp_path)
    second_alias = tmp_path / "second-alias"
    second_alias.symlink_to(physical, target_is_directory=True)
    with pytest.raises(ValueError, match="expected anchor must be canonical"):
        MountedNamespace(str(mount), canonical_root=second_alias).resolve(mount)


def test_constructor_defers_filesystem_checks_but_use_requires_mount(tmp_path: Path) -> None:
    mount = tmp_path / "not-mounted-yet"
    namespace = MountedNamespace(str(mount))
    with pytest.raises(ValueError, match="must exist as a directory"):
        namespace.resolve(mount)
    mount.mkdir()
    assert namespace.resolve(mount / "future") == mount / "future"


def test_mount_must_be_a_directory(tmp_path: Path) -> None:
    mount = tmp_path / "file"
    mount.write_text("not a directory")
    with pytest.raises(ValueError, match="must exist as a directory"):
        MountedNamespace(str(mount)).resolve(mount)


@pytest.mark.parametrize("relative", ["../foreign", "resources/../../foreign"])
def test_parent_traversal_is_rejected_before_resolution(tmp_path: Path, relative: str) -> None:
    mount, physical = alias(tmp_path)
    with pytest.raises(ValueError, match="normalized absolute"):
        MountedNamespace(str(mount), canonical_root=physical).resolve(mount / relative)


def test_path_outside_declared_alias_is_rejected_even_if_physical(tmp_path: Path) -> None:
    mount, physical = alias(tmp_path)
    with pytest.raises(ValueError, match="outside declared mount"):
        MountedNamespace(str(mount), canonical_root=physical).resolve(physical / "resources")


def test_workspace_requires_exact_declared_mount(tmp_path: Path) -> None:
    mount, physical = alias(tmp_path)
    with pytest.raises(ValueError, match="differs from declared mount"):
        MountedNamespace(str(mount), canonical_root=physical).validate_workspace(
            workspace(physical)
        )


@pytest.mark.parametrize(
    "mount", ["relative", "/workspace/../outside", "//workspace", "/workspace/"]
)
def test_constructor_rejects_noncanonical_mount_declarations(mount: str) -> None:
    with pytest.raises(ValueError, match="normalized"):
        MountedNamespace(mount)


def test_reload_redirect_latches_uncertainty_before_later_commit(tmp_path: Path) -> None:
    mount, physical = alias(tmp_path)
    namespace = MountedNamespace(str(mount), canonical_root=physical)
    selected = workspace(mount)
    namespace.validate_workspace(selected)
    other = physical / "elsewhere"
    other.mkdir()

    class ReloadingVolume:
        commits = 0

        def reload(self) -> None:
            (physical / "artifacts").symlink_to(other, target_is_directory=True)

        def commit(self) -> None:
            self.commits += 1

    volume = ReloadingVolume()
    guarded = GuardedVolumeIO(volume, after_reload=lambda: namespace.validate_workspace(selected))
    with pytest.raises(ValueError, match="child paths may not redirect"):
        guarded.reload()
    assert guarded.uncertain
    with pytest.raises(PersistenceUncertain):
        guarded.commit()
    assert volume.commits == 0


@pytest.mark.parametrize("volume_id", ["vo-fixture", "vo-TqNYpopjmzjYd4jOidm4f9", "vo-a_b-C"])
def test_modal_root_maps_only_valid_volume_ids(volume_id: str) -> None:
    assert modal_volume_root(volume_id) == Path("/__modal/volumes") / volume_id


@pytest.mark.parametrize(
    "volume_id", ["", "vo-", "ap-foreign", "vo-a/b", "vo-../outside", "vo-a\n"]
)
def test_modal_root_rejects_invalid_volume_ids(volume_id: str) -> None:
    with pytest.raises(ValueError, match="Invalid Modal Volume ID"):
        modal_volume_root(volume_id)
