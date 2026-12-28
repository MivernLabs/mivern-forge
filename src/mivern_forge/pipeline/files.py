"""File and directory outputs of callable steps, and the limits on publishing them.

A step hands over paths inside its private work directory. Publication renames the
output within that directory and then streams a copy into the artifact store. The
store never takes over the step's own inode: a hard link would share it with the
writable work directory, and a rename would leave it open to any descriptor that a
step's thread or child process still holds. Either one could change committed bytes.
"""

from __future__ import annotations

import os
import stat
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from tempfile import mkdtemp

from pydantic import ConfigDict, Field

from mivern_forge.pipeline.artifacts import ArtifactManifest, Record

FILE_CONTRACT = "mivern.forge.file/v1"
DIRECTORY_CONTRACT = "mivern.forge.directory/v1"
# A guessed type would depend on the host's MIME tables and change the manifest digest.
MEDIA_TYPE = "application/octet-stream"


class ArtifactLimits(Record):
    """Largest file, directory, model or table output that one step may publish.

    Unset fields use the output kind's defaults. Limits stay out of plan and task keys.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    max_bytes: int = Field(default=512 * 1024**2, gt=0)
    max_files: int = Field(default=4096, gt=0)


@dataclass(frozen=True)
class FileExport:
    """One closed file.

    A step returns one under its work directory, and receives one that is a verified store file.
    """

    path: Path


@dataclass(frozen=True)
class DirectoryExport:
    """One closed directory.

    A step returns one under its work directory, and receives one with verified store files.
    """

    path: Path


def _walk(root: Path) -> Iterator[tuple[str, os.stat_result]]:
    pending = [root]
    while pending:
        with os.scandir(pending.pop()) as children:
            for child in children:
                details = child.stat(follow_symlinks=False)
                path = Path(child.path)
                if stat.S_ISDIR(details.st_mode):
                    pending.append(path)
                yield path.relative_to(root).as_posix(), details


def _check_name(path: str, label: str) -> None:
    if "\\" in path:
        raise ValueError(
            f"{label} has the file {path!r}, and an artifact cannot have a backslash in a file "
            "name. Rename the file"
        )


def _limit_error(problem: str, default_advice: str, advice: str | None) -> ValueError:
    if advice is not None:
        return ValueError(f"{problem}. {advice}")
    return ValueError(f"{problem}; {default_advice}")


def directory_sizes(
    root: Path,
    limits: ArtifactLimits,
    label: str,
    *,
    limit_advice: str | None = None,
    empty_advice: str | None = None,
) -> dict[str, int]:
    files: dict[str, int] = {}
    entries = size = 0
    # Directories count as entries, so a tree of empty ones cannot grow without bound.
    max_entries = 2 * limits.max_files
    for path, details in _walk(root):
        entries += 1
        if entries > max_entries:
            raise _limit_error(
                f"{label} exceeds {max_entries} filesystem entries",
                "raise max_files in limits",
                limit_advice,
            )
        if stat.S_ISDIR(details.st_mode):
            continue
        if not stat.S_ISREG(details.st_mode):
            raise ValueError(f"{label} requires ordinary files without symlinks")
        _check_name(path, label)
        size += details.st_size
        files[path] = details.st_size
        if len(files) > limits.max_files or size > limits.max_bytes:
            raise _limit_error(
                f"{label} exceeds {limits.max_files} files or {limits.max_bytes} bytes",
                "raise the step's limits",
                limit_advice,
            )
    if not files:
        suffix = "" if empty_advice is None else f". {empty_advice}"
        raise ValueError(f"{label} is empty{suffix}")
    return files


def file_size(
    path: Path,
    limits: ArtifactLimits,
    *,
    label: str = "File export",
    limit_advice: str | None = None,
) -> int:
    _check_name(path.name, label)
    size = path.stat().st_size
    if size > limits.max_bytes:
        raise _limit_error(
            f"{label} exceeds {limits.max_bytes} bytes",
            "raise max_bytes in limits",
            limit_advice,
        )
    return size


def _is_in_place(source: Path, destination: Path) -> bool:
    # A scratch symlink with the output's name can point anywhere, also back to the source.
    return not destination.is_symlink() and source == destination.resolve()


def _place(output: Path, destination: Path) -> None:
    """Move a staged output to its fixed name, keeping scratch files that already use it."""
    if destination.exists() or destination.is_symlink():
        destination.rename(output.with_name("scratch"))
    output.rename(destination)


def _protect(root: Path, files: Iterable[str]) -> None:
    """Drop write permission, which the store keeps, so a consumer cannot overwrite its input."""
    for path in files:
        (root / path).chmod(0o444)


def stage_directory(
    source: Path, destination: Path, workdir: Path, *, limits: ArtifactLimits, label: str
) -> dict[str, str]:
    """Inventory a private directory and rename it to its output location in the workdir."""
    resolved, private = source.resolve(), workdir.resolve()
    if (
        source.is_symlink()
        or not source.is_dir()
        or resolved == private
        or not resolved.is_relative_to(private)
    ):
        raise ValueError(f"{label} must be a private directory under the task workdir")
    files = dict.fromkeys(directory_sizes(source, limits, label), MEDIA_TYPE)
    if not _is_in_place(resolved, destination):
        staging = Path(mkdtemp(prefix=".export-", dir=private))
        _place(resolved.rename(staging / "output"), destination)
    _protect(destination, files)
    return files


def stage_file(
    source: Path, destination: Path, workdir: Path, *, limits: ArtifactLimits
) -> dict[str, str]:
    """Rename a private file, keeping its name, into its output directory in the workdir."""
    resolved, private = source.resolve(), workdir.resolve()
    if source.is_symlink() or not source.is_file() or not resolved.is_relative_to(private):
        raise ValueError("File export must be a private ordinary file under the task workdir")
    file_size(resolved, limits)
    if not _is_in_place(resolved.parent, destination):
        output = Path(mkdtemp(prefix=".export-", dir=private)) / "output"
        output.mkdir()
        resolved.rename(output / resolved.name)
        _place(output, destination)
    files = {resolved.name: MEDIA_TYPE}
    _protect(destination, files)
    return files


def open_file(root: Path) -> FileExport:
    (path,) = root.iterdir()
    return FileExport(path)


def validate_closed(
    root: Path, manifest: ArtifactManifest, message: str, *, extra_directories: bool = False
) -> None:
    """Require exactly the manifest's files. The manifest, not a limit, bounds the walk."""
    expected = {item.path for item in manifest.payloads}
    folders = {
        str(parent) for path in expected for parent in PurePosixPath(path).parents if parent.name
    }
    found: set[str] = set()
    for path, details in _walk(root):
        if stat.S_ISDIR(details.st_mode) and (extra_directories or path in folders):
            continue
        if not stat.S_ISREG(details.st_mode) or path not in expected:
            raise ValueError(message)
        found.add(path)
    if found != expected:
        raise ValueError(message)


def validate_file(root: Path, manifest: ArtifactManifest) -> None:
    message = "File artifact requires exactly one top-level file"
    if len(manifest.payloads) != 1 or "/" in manifest.payloads[0].path:
        raise ValueError(message)
    validate_closed(root, manifest, message)


def validate_directory(root: Path, manifest: ArtifactManifest) -> None:
    validate_closed(root, manifest, "Directory manifest must inventory the complete directory")
