"""Describe the installed environment and share its source ownership rules with tracing."""

from __future__ import annotations

import hashlib
import json
import os
import platform
import re
import subprocess
import sys
import sysconfig
from collections.abc import Sequence
from dataclasses import dataclass
from importlib import metadata
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import url2pathname

from mivern_forge.pipeline.artifacts import digest

_FORGE = "mivern-forge"
_CACHES = {".git", "__pycache__", ".mypy_cache", ".pytest_cache", ".ruff_cache"}


def _package_name(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def _git(folder: Path, *args: str) -> bytes | None:
    try:
        result = subprocess.run(
            ["git", "-C", str(folder), *args],
            capture_output=True,
            timeout=10,
            check=False,
            # Inside a Git hook, GIT_DIR names the hook's repository.
            env={k: v for k, v in os.environ.items() if not k.startswith("GIT_")},
        )
    except FileNotFoundError:
        return None
    return result.stdout if result.returncode == 0 else None


def _git_root(folder: Path) -> Path | None:
    """Return None outside a repository, or if Git refuses to read one that another user owns."""
    root = _git(folder, "rev-parse", "--show-toplevel")
    return None if root is None else Path(os.fsdecode(root.rstrip(b"\n"))).resolve()


@dataclass(frozen=True)
class _Package:
    name: str
    distribution: metadata.Distribution
    direct_url: dict[str, object]
    editable: Path | None
    own: bool


class SourceInventory:
    """Use one installed-package inventory for tracing and environment identity."""

    def __init__(self, base_dir: Path, *, search_path: Sequence[str] | None = None) -> None:
        self.search_path = tuple(sys.path if search_path is None else search_path)
        base_dir = base_dir.resolve()
        self._packages: dict[str, _Package] = {}
        self._installed: dict[Path, list[metadata.Distribution]] = {}
        self._owned_paths: dict[Path, set[Path]] = {}
        self._library = tuple(
            Path(sysconfig.get_path(kind)).resolve()
            for kind in ("stdlib", "platstdlib", "purelib", "platlib")
        )
        pipeline_repo = _git_root(base_dir)
        for dist in metadata.distributions(path=list(self.search_path)):
            if not dist.name:
                continue
            name = _package_name(dist.name)
            if name in self._packages:
                continue
            direct: object = json.loads(dist.read_text("direct_url.json") or "{}")
            if not isinstance(direct, dict):
                raise ValueError(f"Invalid direct_url.json for {name}")
            editable = _editable_folder(direct)
            own = (
                editable is not None
                and name != _FORGE
                and (
                    base_dir.is_relative_to(editable)
                    or (pipeline_repo is not None and _git_root(editable) == pipeline_repo)
                )
            )
            self._packages[name] = _Package(name, dist, direct, editable, own)
            root = Path(str(dist.locate_file(""))).resolve()
            self._installed.setdefault(root, []).append(dist)

    def is_user_source(self, path: Path) -> bool:
        if any(path.is_relative_to(root) for root in self._library):
            return False
        editable = [
            package
            for package in self._packages.values()
            if package.editable is not None and path.is_relative_to(package.editable)
        ]
        if editable:
            # A nested external editable install still belongs to the environment.
            return all(package.own for package in editable)
        for parent in path.parents:
            if parent not in self._installed:
                continue
            if parent not in self._owned_paths:
                self._owned_paths[parent] = {
                    Path(str(dist.locate_file(file))).resolve()
                    for dist in self._installed[parent]
                    for file in dist.files or ()
                }
            if path in self._owned_paths[parent]:
                return False
        return True

    def editable_search_paths(self) -> tuple[Path, ...]:
        """Find source used by editable finders that place no directory on sys.path."""
        paths: list[Path] = []
        for package in self._packages.values():
            if package.editable is not None:
                paths.extend((package.editable, package.editable / "src"))
        return tuple(dict.fromkeys(paths))

    def require(self, names: Sequence[str]) -> None:
        for name in names:
            if _package_name(name) not in self._packages:
                raise ValueError(f"Install required package {name!r} before planning this step.")

    def environment(
        self,
        *,
        required_packages: Sequence[str] = (),
        lockfile: Path | None = None,
    ) -> LocalEnvironment:
        self.require(required_packages)
        packages = tuple(
            PackageIdentity(name, package.distribution.version, _origin(package))
            for name, package in sorted(self._packages.items())
        )
        lockfile_sha256 = None
        if lockfile is not None:
            with lockfile.open("rb") as source:
                lockfile_sha256 = hashlib.file_digest(source, "sha256").hexdigest()
        return LocalEnvironment(
            python=(sys.implementation.name, platform.python_version(), sys.flags.optimize),
            system=(sys.platform, platform.machine()),
            packages=packages,
            lockfile_sha256=lockfile_sha256,
        )


def _editable_folder(direct: dict[str, object]) -> Path | None:
    info = direct.get("dir_info")
    if isinstance(info, dict) and info.get("editable") is True:
        return _local_folder(direct)
    return None


def _local_folder(direct: dict[str, object]) -> Path:
    url = direct.get("url")
    if isinstance(url, str):
        parts = urlsplit(url)
        if parts.scheme == "file" and parts.netloc in ("", "localhost"):
            return Path(url2pathname(parts.path)).resolve()
    raise ValueError("Package installation metadata must name a local source folder.")


def _origin(package: _Package) -> str | None:
    direct = package.direct_url
    if package.editable is not None:
        return None if package.own else _folder_digest(package.editable)
    if "dir_info" in direct:
        return _record_digest(package.distribution)
    vcs = direct.get("vcs_info")
    if isinstance(vcs, dict) and isinstance(vcs.get("commit_id"), str) and vcs["commit_id"]:
        return str(vcs["commit_id"])
    archive = direct.get("archive_info")
    if isinstance(archive, dict):
        hashes = archive.get("hashes", {})
        if isinstance(hashes, dict) and hashes:
            if all(isinstance(value, str) and value for value in hashes.values()):
                if isinstance(hashes.get("sha256"), str):
                    return str(hashes["sha256"])
                # Preserve the algorithm if the installer recorded a different hash.
                return digest(hashes)
        legacy = archive.get("hash")
        if isinstance(legacy, str) and "=" in legacy and legacy.split("=", 1)[1]:
            algorithm, value = legacy.split("=", 1)
            return value if algorithm == "sha256" else digest({algorithm: value})
    # uv records a URL without a digest.
    return _record_digest(package.distribution) if direct else None


def _record_digest(dist: metadata.Distribution) -> str:
    # Leave out what differs between two installs of the same package. Those are the installer's
    # own files, and the scripts outside the package folder, which name the Python of one machine.
    record = dist.read_text("RECORD")
    if record is None:
        raise ValueError(f"Reinstall {dist.name} with a package RECORD.")
    files = [
        (file.as_posix(), file.hash.value)
        for file in dist.files or ()
        if file.hash is not None
        and file.hash.mode == "sha256"
        and ".." not in file.parts
        and not (
            file.parent.name.endswith(".dist-info")
            and file.name in {"direct_url.json", "INSTALLER", "REQUESTED"}
        )
    ]
    if not files:
        raise ValueError(f"Reinstall {dist.name} with SHA-256 hashes in its RECORD.")
    return digest(sorted(files))


def _walk_files(folder: Path) -> list[Path]:
    files: list[Path] = []
    for path in folder.iterdir():
        if path.name in _CACHES or (path.is_dir() and (path / "pyvenv.cfg").is_file()):
            continue
        if path.is_symlink() or not path.is_dir():
            files.append(path)
        else:
            files.extend(_walk_files(path))
    return files


def _folder_digest(folder: Path) -> str:
    listing = None
    if _git_root(folder) is not None:
        listing = _git(
            folder, "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", "."
        )
    paths = (
        _walk_files(folder)
        if listing is None
        else [folder / os.fsdecode(name) for name in set(listing.split(b"\0")) if name]
    )
    files: dict[str, object] = {}
    for path in sorted(paths):
        name = path.relative_to(folder).as_posix()
        if path.is_symlink():
            if not path.is_file():
                raise ValueError(f"Cannot fingerprint editable package link {path}.")
            files[name] = [os.readlink(path), hashlib.sha256(path.read_bytes()).hexdigest()]
        elif path.is_file():
            with path.open("rb") as source:
                files[name] = hashlib.file_digest(source, "sha256").hexdigest()
        elif path.is_dir() and (path / ".git").exists():
            files[name] = _folder_digest(path)
        elif path.exists():
            raise ValueError(f"Cannot fingerprint editable package entry {path}.")
        # Git can list a tracked file that is missing from the working tree.
    return digest(files)


@dataclass(frozen=True)
class PackageIdentity:
    name: str
    version: str
    origin: str | None


@dataclass(frozen=True)
class LocalEnvironment:
    python: tuple[str, str, int]
    system: tuple[str, str]
    packages: tuple[PackageIdentity, ...]
    lockfile_sha256: str | None = None

    def as_dict(self) -> dict[str, object]:
        return {
            "python": list(self.python),
            "system": list(self.system),
            "packages": [[pkg.name, pkg.version, pkg.origin] for pkg in self.packages],
        }

    @property
    def sha256(self) -> str:
        return digest(self.as_dict())
