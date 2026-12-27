"""Describe the installed packages, and tell the user's own source from theirs."""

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
from functools import cached_property
from importlib import metadata
from pathlib import Path
from types import ModuleType
from typing import TYPE_CHECKING
from urllib.parse import urlsplit
from urllib.request import url2pathname

from mivern_forge.compute.images import image_digest
from mivern_forge.pipeline.artifacts import digest

if TYPE_CHECKING:
    from mivern_forge.pipeline.identity_code import CodeTrace

_FORGE = "mivern-forge"
# The start of the module names under which YAML references are loaded.
USER_MODULE = "_mivern_forge_user_"
# A package's metadata folder below the site folder, such as ray/thirdparty_files/psutil-7.dist-info.
# A path with a comma is quoted.
_NESTED_METADATA = re.compile(r'"?(.+)/([^/-]+)(?:-[^/]*)?\.(?:dist|egg)-info/')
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


def module_file(module: ModuleType) -> Path | None:
    filename = vars(module).get("__file__")
    if isinstance(filename, str) and filename.endswith(".py"):
        return Path(filename).resolve()
    return None


@dataclass(frozen=True)
class _Found:
    version: str | None
    distribution: metadata.Distribution
    root: Path


@dataclass(frozen=True)
class _Package:
    name: str
    version: str
    distribution: metadata.Distribution
    direct_url: dict[str, object]
    editable: Path | None
    own: bool


class SourceInventory:
    """The installed packages and loaded modules at the time of planning.

    Every step of a plan shares one inventory. The check before a step runs uses it again, so a
    module that an earlier step imported does not look like changed code.
    """

    # What the plan says about the code. A remote worker has it, and does not trace the code again.
    planned_trace: CodeTrace | None = None

    def __init__(self, base_dir: Path, *, search_path: Sequence[str] | None = None) -> None:
        self.search_path = tuple(sys.path if search_path is None else search_path)
        self.modules = {
            name: module
            for name, module in sys.modules.copy().items()
            if isinstance(module, ModuleType)
        }
        self._base_dir = base_dir.resolve()
        self._installed: dict[Path, list[metadata.Distribution]] = {}
        self._owned_paths: dict[Path, set[Path]] = {}
        self._folder_paths: dict[Path, set[Path]] = {}
        self._library = tuple(
            Path(sysconfig.get_path(kind)).resolve()
            for kind in ("stdlib", "platstdlib", "purelib", "platlib")
        )

    @cached_property
    def loaded_files(self) -> dict[Path, list[dict[str, object]]]:
        """The globals of each loaded module, by its source file."""
        files: dict[Path, list[dict[str, object]]] = {}
        for name, module in self.modules.items():
            path = module_file(module)
            # Nothing can import a module that a YAML reference loaded. Its functions lead to it.
            if path is not None and not name.startswith(USER_MODULE):
                files.setdefault(path, []).append(vars(module))
        return files

    @cached_property
    def _linked_library_files(self) -> set[Path]:
        """The loaded files that the folder of the standard library holds as links.

        Debian and Ubuntu keep sitecustomize.py, which each Python process loads, in /etc.
        """
        files: set[Path] = set()
        for module in self.modules.values():
            path = module_file(module)
            if path is None or path == Path(module.__file__ or ""):
                continue
            if Path(module.__file__ or "").parent.resolve() in self._library[:2]:
                files.add(path)
        return files

    @cached_property
    def _packages(self) -> dict[str, _Package]:
        found: dict[str, list[_Found]] = {}
        for dist in metadata.distributions(path=list(self.search_path)):
            try:
                fields = dist.metadata
                # From Python 3.12, a lookup of a missing field gives a deprecation warning.
                recorded = fields["Name"] if "Name" in fields else None
                version = fields["Version"] if "Version" in fields else None
            except (OSError, UnicodeDecodeError):
                continue  # Python cannot name this damaged installation either.
            if not recorded:
                continue
            root = Path(str(dist.locate_file(""))).resolve()
            found.setdefault(_package_name(recorded), []).append(_Found(version, dist, root))
        bundled = _bundled({item.root for items in found.values() for item in items})

        packages: dict[str, _Package] = {}
        base_dir = self._base_dir
        pipeline_repo = _git_root(base_dir)
        for name, items in found.items():
            copies = [(item.root, name) in bundled for item in items]
            # A loaded module can come from the installation that a copy now hides.
            for item in items if any(copies) else items[:1]:
                self._installed.setdefault(item.root, []).append(item.distribution)
            counted = _counted(items, copies)
            if counted is None:
                continue
            dist = counted.distribution
            try:
                direct: object = json.loads(dist.read_text("direct_url.json") or "{}")
                if not isinstance(direct, dict):
                    raise ValueError("Expected a JSON object")
                editable = _editable_folder(direct)
            except ValueError as error:
                raise ValueError(
                    f"The direct_url.json of the installed package {name} is damaged. "
                    f"Reinstall the package. {error}"
                ) from error
            own = (
                editable is not None
                and name != _FORGE
                and (
                    base_dir.is_relative_to(editable)
                    or (pipeline_repo is not None and _git_root(editable) == pipeline_repo)
                )
            )
            packages[name] = _Package(name, counted.version, dist, direct, editable, own)
        return packages

    def is_user_source(self, path: Path) -> bool:
        if any(path.is_relative_to(root) for root in self._library):
            return False
        if path in self._linked_library_files:
            return False
        for package in self._packages.values():
            folder = package.editable
            if folder is None or package.own or not path.is_relative_to(folder):
                continue
            # The environment covers exactly the files in this package's digest.
            if path in self._covered(folder):
                return False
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

    def origin(self, path: Path, module: str) -> str:
        """Name the origin of a function or class for a result key.

        The user's own source has its path from the pipeline's folder, however Python loaded it.
        """
        if self.is_user_source(path):
            return Path(os.path.relpath(path, self._base_dir)).as_posix()
        return module

    def class_name(self, cls: type[object], declared: object = None) -> str:
        """Name a class. ``declared`` holds the helper modules that only a YAML reference has."""
        module = declared.get(cls.__module__) if isinstance(declared, dict) else None
        module = module or sys.modules.get(cls.__module__)
        path = None if module is None else module_file(module)
        origin = cls.__module__ if path is None else self.origin(path, cls.__module__)
        return f"{origin}:{cls.__qualname__}"

    def _covered(self, folder: Path) -> set[Path]:
        if folder not in self._folder_paths:
            self._folder_paths[folder] = {file.resolve() for file in _folder_files(folder)}
        return self._folder_paths[folder]

    @cached_property
    def loaded_packages(self) -> dict[str, int]:
        """The time of the last change to each loaded editable package of the environment."""
        loaded = {path for path in map(module_file, self.modules.values()) if path is not None}
        changes: dict[str, int] = {}
        for name, package in self._packages.items():
            folder = package.editable
            if folder is None or package.own:
                continue
            files = self._covered(folder)
            if not loaded.isdisjoint(files):
                # The package can also read its other files when Python loads it.
                changes[name] = max(file.stat().st_ctime_ns for file in files if file.is_file())
        return changes

    def require(self, names: Sequence[str]) -> None:
        for name in names:
            if _package_name(name) not in self._packages:
                raise ValueError(f"Install required package {name!r} before planning this step.")

    @cached_property
    def environment(self) -> LocalEnvironment:
        return LocalEnvironment(
            python=(sys.implementation.name, platform.python_version(), sys.flags.optimize),
            system=(sys.platform, platform.machine()),
            packages=tuple(
                PackageIdentity(name, package.version, _origin(package))
                for name, package in sorted(self._packages.items())
            ),
        )

    @cached_property
    def _forge_entry(self) -> list[str | None]:
        package = self._packages.get(_FORGE)
        if package is None:
            raise ValueError("Install mivern-forge before planning a step in an image")
        return [package.name, package.version, _origin(package)]

    def image_environment(self, image: str, *, operation_sha256: str | None = None) -> str:
        """Identify the pinned image and the Forge package sent with the step."""
        parts: dict[str, object] = {
            "image": image_digest(image),
            "forge": self._forge_entry,
        }
        if operation_sha256 is not None:
            parts["operation"] = operation_sha256
        return digest(parts)


def _bundled(roots: set[Path]) -> set[tuple[Path, str]]:
    """The folder and name of each package that another installed package lists as its own files.

    Ray and Setuptools add a folder with such copies to sys.path when Python imports them.
    """
    copies: set[tuple[Path, str]] = set()
    for site in roots:
        if not any(root != site and root.is_relative_to(site) for root in roots):
            continue
        for dist in metadata.distributions(path=[str(site)]):
            try:
                record = dist.read_text("RECORD") or ""
            except (OSError, UnicodeDecodeError):
                continue  # The copies of a package with a damaged record count.
            for line in record.splitlines():
                if "-info/" in line and (copy := _NESTED_METADATA.match(line)):
                    copies.add(((site / copy[1]).resolve(), _package_name(copy[2])))
    return copies


def _counted(items: Sequence[_Found], bundled: Sequence[bool]) -> _Found | None:
    """Choose what counts of the installations of one name, in the order of sys.path.

    Python uses the first. A bundled copy counts only if it hides another installation. Otherwise
    the version of the package that bundles it covers it, and the key does not depend on imports.
    """
    if not bundled[0]:
        return items[0]
    installed = [item for item, copy in zip(items, bundled, strict=True) if not copy]
    if not installed:
        return None
    first, hidden = items[0], installed[0]
    if first.version == hidden.version and _from_index(first) and _from_index(hidden):
        return hidden
    return first


def _from_index(item: _Found) -> bool:
    """Whether the version is enough to tell what is installed."""
    try:
        return item.distribution.read_text("direct_url.json") is None
    except (OSError, UnicodeDecodeError):
        return False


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


def _record_digest(dist: metadata.Distribution) -> str | None:
    # Leave out what differs between two installs of the same package. Those are the installer's
    # own files, and the scripts outside the package folder, which name the Python of one machine.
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
    # Conda installs many packages without hashes. Their version has to be enough.
    return digest(sorted(files)) if files else None


def _walk_files(folder: Path) -> list[Path]:
    files: list[Path] = []
    for path in folder.iterdir():
        if path.name in _CACHES or any(
            (path / marker).exists() for marker in ("pyvenv.cfg", "conda-meta")
        ):
            continue
        if path.is_symlink() or not path.is_dir():
            files.append(path)
        else:
            files.extend(_walk_files(path))
    return files


def _folder_files(folder: Path) -> list[Path]:
    listing = None
    if _git_root(folder) is not None:
        listing = _git(
            folder, "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", "."
        )
    if listing is None:
        return sorted(_walk_files(folder))
    files: list[Path] = []
    for name in sorted(set(listing.split(b"\0")) - {b""}):
        path = folder / os.fsdecode(name)
        # Git lists a submodule or a nested repository as one entry.
        nested = not path.is_symlink() and (path / ".git").exists()
        files.extend(_folder_files(path) if nested else [path])
    return files


def _folder_digest(folder: Path) -> str:
    files: dict[str, object] = {}
    for path in _folder_files(folder):
        link = os.readlink(path) if path.is_symlink() else None
        checksum = None
        # A link can lead to a folder or nowhere, and Git lists deleted files too.
        if path.is_file():
            with path.open("rb") as source:
                checksum = hashlib.file_digest(source, "sha256").hexdigest()
        files[path.relative_to(folder).as_posix()] = [link, checksum]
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

    def as_dict(self) -> dict[str, object]:
        return {
            "python": list(self.python),
            "system": list(self.system),
            "packages": [[pkg.name, pkg.version, pkg.origin] for pkg in self.packages],
        }

    @property
    def sha256(self) -> str:
        return digest(self.as_dict())
