from __future__ import annotations

import copy
import os
import shutil
from datetime import UTC, datetime
from pathlib import Path

import pytest
from pydantic import JsonValue, ValidationError

from mivern_forge.execution import modal_profile as profile_module
from mivern_forge.execution.authored import AuthoredDocument, authored_worker_key
from mivern_forge.execution.modal_profile import (
    ExistingModalVolume,
    ModalPaths,
    ModalProfile,
)
from mivern_forge.pipeline.artifacts import canonical_bytes, digest

DEADLINE = datetime(2026, 10, 30, tzinfo=UTC)


def make_profile(tmp_path: Path) -> ModalProfile:
    mount = tmp_path / "mounted"
    return ModalProfile.model_validate_json(
        canonical_bytes(
            {
                "image": "ghcr.io/example/forge@sha256:" + "a" * 64,
                "volume": {
                    "name": "existing-data",
                    "id": "vo-fixture",
                    "environment": "main",
                    "mount_path": str(mount),
                },
                "paths": {
                    "resources": str(mount / "resources"),
                    "artifacts": str(mount / "artifacts"),
                    "receipts": str(mount / "receipts"),
                    "base_dir": str(mount / "resources" / "project"),
                },
                "resources": {
                    "cpu": 2.0,
                    "memory_mb": 2048,
                    "timeout_seconds": 60,
                    "startup_timeout_seconds": 30,
                    "rpc_timeout_seconds": 10.0,
                },
            }
        )
    )


def document(profile: ModalProfile) -> AuthoredDocument:
    return AuthoredDocument(
        base_dir=profile.paths.base_dir,
        run_id="fixture",
        data={
            "apiVersion": "mivern.forge/v1",
            "kind": "Pipeline",
            "name": "profile-fixture",
            "executor": {
                "type": "modal",
                "profile": profile.model_dump(mode="json"),
                "deadline": DEADLINE.isoformat(),
            },
            "adapters": {"tables": {"type": "pandas"}},
            "steps": {"source": {"operation": "tables.read_csv", "inputs": {"path": "rows.csv"}}},
        },
    )


def changed(profile: ModalProfile, **updates: JsonValue) -> ModalProfile:
    return ModalProfile.model_validate_json(
        canonical_bytes({**profile.model_dump(mode="json"), **updates})
    )


def test_profile_binds_image_namespace_resources_and_worker(tmp_path: Path) -> None:
    profile = make_profile(tmp_path)
    binding = profile.binding
    assert profile.key == digest(profile.model_dump(mode="json"))
    assert binding.workspace == profile.workspace
    assert binding.workspace.volume_name == "existing-data"
    assert binding.workspace.version == 1
    assert binding.limits == profile.resources
    assert binding.worker_key == authored_worker_key(
        profile_key=profile.key, code_sha256=profile.code_sha256, checkpoint_limits=None
    )
    other = changed(profile, image="ghcr.io/example/forge@sha256:" + "b" * 64)
    assert other.key != profile.key
    assert other.code_sha256 != profile.code_sha256
    assert other.binding.worker_key != binding.worker_key
    assert other.binding.image_identity != binding.image_identity


@pytest.mark.parametrize("boundary", ["_modal_sdk.py", "_modal_contracts.py", "modal.py"])
def test_network_and_ownership_implementation_changes_invalidate_the_code_pin(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, boundary: str
) -> None:
    profile = make_profile(tmp_path)
    package = Path(profile_module.__file__).parents[1]
    clone = tmp_path / "cloned_package"
    shutil.copytree(package, clone, ignore=shutil.ignore_patterns("__pycache__"))
    monkeypatch.setattr(profile_module, "__file__", str(clone / "execution/modal_profile.py"))
    before = profile.code_sha256
    selected = clone / "execution" / boundary
    selected.write_bytes(selected.read_bytes() + b"\n# changed admitted implementation\n")
    assert profile.code_sha256 != before


@pytest.mark.parametrize(
    "image", ["image:latest", "image@sha256:" + "A" * 64, "image @sha256:" + "a" * 64]
)
def test_image_requires_fixed_registry_digest(tmp_path: Path, image: str) -> None:
    with pytest.raises(ValidationError):
        changed(make_profile(tmp_path), image=image)


@pytest.mark.parametrize("version", [True, 2, "1"])
def test_existing_volume_requires_explicit_version_one(version: object) -> None:
    with pytest.raises(ValidationError):
        ExistingModalVolume.model_validate(
            {
                "name": "data",
                "id": "vo-existing",
                "environment": "main",
                "mount_path": "/workspace",
                "version": version,
            }
        )


@pytest.mark.parametrize(
    "base",
    ["relative", "/workspace/resources/../escape", "/workspace/resources//project", "/outside"],
)
def test_base_directory_is_canonical_and_inside_resources(base: str) -> None:
    with pytest.raises(ValidationError):
        ModalPaths(
            resources="/workspace/resources",
            artifacts="/workspace/artifacts",
            receipts="/workspace/receipts",
            base_dir=base,
        )


def test_output_roots_must_be_disjoint_and_control_allocation_complete(tmp_path: Path) -> None:
    profile = make_profile(tmp_path)
    paths = profile.paths.model_dump(mode="json")
    paths["artifacts"] = profile.paths.resources + "/artifacts"
    with pytest.raises(ValidationError, match="disjoint"):
        changed(profile, paths=paths)
    resources = profile.resources.model_dump(mode="json")
    resources["max_control_bytes"] = 1024
    with pytest.raises(ValidationError, match="full 1 MiB"):
        changed(profile, resources=resources)


@pytest.mark.parametrize(
    "reference",
    [
        "relative.py:merge",
        "/workspace/code.py:merge",
        "module:_private",
        "module",
        "module:public._private",
    ],
)
def test_explicit_image_code_references_are_canonical(reference: str, tmp_path: Path) -> None:
    profile = make_profile(tmp_path)
    if reference == "/workspace/code.py:merge":
        reference = profile.volume.mount_path + "/code.py:merge"
    with pytest.raises(ValidationError):
        changed(profile, python_references=[reference])


def test_exact_import_and_helper_allowlists_require_bounded_image_code(tmp_path: Path) -> None:
    profile = make_profile(tmp_path)
    helper = tmp_path / "packaged" / "helper.py"
    helper.parent.mkdir()
    helper.write_text("raise RuntimeError('admission must not import this file')\n")
    profile = changed(
        profile,
        python_references=["my_project.operations:merge", str(helper) + ":merge"],
        code_dependencies=[str(helper)],
    )
    profile.admit_python("my_project.operations:merge")
    profile.admit_python(str(helper) + ":merge")
    profile.admit_dependency(helper)
    profile.admit_python("mivern_forge.adapters.datasets:PandasAdapter")
    with pytest.raises(ValueError, match="allowlist"):
        profile.admit_python("my_project.operations:other")
    with pytest.raises(ValueError, match="allowlist"):
        profile.admit_dependency(tmp_path / "other.py")


def test_profile_rejects_duplicates_and_excessive_metadata(tmp_path: Path) -> None:
    profile = make_profile(tmp_path)
    with pytest.raises(ValidationError, match="unique"):
        changed(profile, python_references=["pkg:merge", "pkg:merge"])
    with pytest.raises(ValidationError, match="32 KiB"):
        changed(profile, python_references=["package" + "a" * 32768 + ":merge"])


def test_schema_admission_matches_fixed_profile_without_reading_resources(tmp_path: Path) -> None:
    profile = make_profile(tmp_path)
    request = document(profile)
    assert profile.admit_configuration(request.data) == DEADLINE
    profile.admit_document(request)
    assert not Path(profile.paths.base_dir).exists()
    altered = copy.deepcopy(request.data)
    altered["executor"] = {"type": "local"}
    with pytest.raises(ValueError, match="executor differs"):
        profile.admit_configuration(altered)


@pytest.mark.parametrize(
    "path", ["../../../../outside.csv", "/etc/passwd", "~/rows.csv", "step://another/result"]
)
def test_builtin_csv_resource_escapes_reject_before_imports(tmp_path: Path, path: str) -> None:
    profile = make_profile(tmp_path)
    request = document(profile)
    request.data["steps"] = {"source": {"operation": "tables.read_csv", "inputs": {"path": path}}}
    with pytest.raises(ValueError, match="resource|home directory"):
        profile.admit_document(request)


def test_builtin_parquet_and_model_paths_remain_in_resources(tmp_path: Path) -> None:
    profile = make_profile(tmp_path)
    request = document(profile)
    request.data["adapters"] = {"shards": {"type": "parquet"}}
    request.data["steps"] = {
        "source": {
            "operation": "shards.read_shards",
            "inputs": {
                "files": [{"path": "/outside/shard.parquet", "sha256": "a" * 64, "size_bytes": 10}]
            },
        }
    }
    with pytest.raises(ValueError, match="resource namespace"):
        profile.admit_document(request)
    request.data["adapters"] = {
        "trainer": {"type": "sentence_transformers", "config": {"model": "model", "device": "cuda"}}
    }
    with pytest.raises(ValueError, match="CPU"):
        profile.admit_document(request)
    request.data["adapters"] = {
        "trainer": {"type": "sentence_transformers", "config": {"model": "/outside/model"}}
    }
    with pytest.raises(ValueError, match="resource namespace"):
        profile.admit_document(request)


def test_reload_visible_path_redirects_are_rejected(tmp_path: Path) -> None:
    profile = make_profile(tmp_path)
    Path(profile.volume.mount_path).mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    Path(profile.paths.resources).symlink_to(outside, target_is_directory=True)
    with pytest.raises(ValueError, match="redirect"):
        profile.admit_document(document(profile))


def test_nested_resolver_code_is_checked_before_loader_imports(tmp_path: Path) -> None:
    profile = make_profile(tmp_path)
    request = document(profile)
    request.data["steps"] = {
        "consume": {
            "operation": "tables.concat",
            "inputs": {
                "left": {
                    "from": "step://source/result",
                    "fields": {"resolve": {"python": "untrusted.module:choose"}},
                },
                "right": "step://source/result",
            },
        }
    }
    with pytest.raises(ValueError, match="allowlist"):
        profile.admit_document(request)


def test_helper_redirect_cannot_be_admitted_as_image_source(tmp_path: Path) -> None:
    target = tmp_path / "actual.py"
    target.write_text("value = 1\n")
    helper = tmp_path / "redirect.py"
    helper.symlink_to(target)
    profile = changed(make_profile(tmp_path), code_dependencies=[str(helper)])
    with pytest.raises(ValueError, match="unredirected"):
        profile.admit_dependency(helper)


@pytest.mark.parametrize("special", ["fifo", "oversized", "directory"])
def test_image_source_admission_prevents_blocking_or_unbounded_loader_reads(
    tmp_path: Path, special: str
) -> None:
    source = tmp_path / "source.py"
    if special == "fifo":
        os.mkfifo(source)
    elif special == "directory":
        source.mkdir()
    else:
        with source.open("wb") as stream:
            stream.truncate(1024 * 1024 + 1)
    selected = changed(
        make_profile(tmp_path),
        python_references=[str(source) + ":emit"],
        code_dependencies=[str(source)],
    )
    with pytest.raises(ValueError, match="ordinary file bounded"):
        selected.admit_python(str(source) + ":emit")
    with pytest.raises(ValueError, match="ordinary file bounded"):
        selected.admit_dependency(source)


def test_physical_volume_code_cannot_be_admitted_as_image_code(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    selected = make_profile(tmp_path)
    physical = tmp_path / "physical-volume"
    physical.mkdir()
    code = physical / "mounted.py"
    code.write_text("def emit() -> int:\n    return 1\n")
    selected = changed(selected, python_references=[f"{code}:emit"])
    monkeypatch.setattr(profile_module, "modal_volume_root", lambda volume_id: physical)
    with pytest.raises(ValueError, match="image code outside the mount"):
        selected.admit_python(f"{code}:emit")
