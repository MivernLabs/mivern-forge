"""Track local files as ordinary Forge artifacts."""

from __future__ import annotations

import stat
from collections.abc import Callable, Mapping
from pathlib import Path
from tempfile import mkdtemp

from pydantic import JsonValue

from mivern_forge.adapters.base import Adapter, CallBinding, current_task_context
from mivern_forge.pipeline.artifacts import digest
from mivern_forge.pipeline.files import (
    ArtifactLimits,
    DirectoryExport,
    FileExport,
    directory_sizes,
    file_size,
)
from mivern_forge.pipeline.storage import PayloadChanged, _ordinary_reader, _read_pinned

_LIMIT_ADVICE = (
    "Raise limits.max_bytes or limits.max_files on the YAML step. In Python, "
    "pass limits=ArtifactLimits(max_bytes=..., max_files=...) to Step"
)


def _source(arguments: Mapping[str, JsonValue], base_dir: Path) -> Path:
    path = arguments.get("path")
    if set(arguments) != {"path"} or not isinstance(path, str):
        raise ValueError("FilesAdapter requires a literal file or folder path. Set the path input")
    if not path.strip() or "\x00" in path:
        raise ValueError(
            f"Input path {path!r} is invalid. Pass a nonempty path without NUL characters"
        )
    return (base_dir / path).absolute()


def _input_label(source: Path, *, folder: bool) -> str:
    kind = "Folder" if folder else "File"
    return f"{kind} input {str(source)!r}"


def _inventory(source: Path, limits: ArtifactLimits, *, folder: bool) -> dict[str, int]:
    label = _input_label(source, folder=folder)
    try:
        mode = source.lstat().st_mode
    except (FileNotFoundError, NotADirectoryError) as error:
        raise ValueError(f"{label} was not found. Check the input path") from error
    if stat.S_ISLNK(mode):
        raise ValueError(f"{label} cannot be a symlink. Pass the resolved path")
    if folder:
        if not stat.S_ISDIR(mode):
            raise ValueError(f"{label} must be a folder. Check the input path")
        return directory_sizes(
            source, limits, label, limit_advice=_LIMIT_ADVICE, empty_advice="Add an ordinary file"
        )
    if not stat.S_ISREG(mode):
        raise ValueError(f"{label} must be an ordinary file. Check the input path")
    return {source.name: file_size(source, limits, label=label, limit_advice=_LIMIT_ADVICE)}


def _scan(
    root: Path,
    files: Mapping[str, int],
    *,
    destination: Path | None = None,
    check_cancelled: Callable[[], None] | None = None,
) -> dict[str, JsonValue]:
    checksums: dict[str, str] = {}
    for name, size in files.items():
        if check_cancelled is not None:
            check_cancelled()
        with _ordinary_reader(root / name) as reader:
            if destination is None:
                checksums[name] = _read_pinned(reader, size)
            else:
                target = destination / name
                target.parent.mkdir(parents=True, exist_ok=True)
                with target.open("xb") as writer:
                    checksums[name] = _read_pinned(reader, size, writer, check=check_cancelled)
    return {"sha256": digest(checksums)}


class FilesAdapter(Adapter):
    """Pin local file contents at planning and copy them into verified task outputs."""

    cache = "reuse"
    replay_safe = True

    def configuration(self) -> dict[str, JsonValue]:
        return {}

    def bind(
        self,
        method: str,
        arguments: Mapping[str, JsonValue],
        base_dir: Path,
        *,
        limits: ArtifactLimits | None = None,
    ) -> CallBinding:
        if method not in {"read", "read_folder"}:
            raise ValueError("FilesAdapter supports read and read_folder")
        folder = method == "read_folder"
        source = _source(arguments, base_dir)
        try:
            files = _inventory(source, limits or ArtifactLimits(), folder=folder)
            pin = _scan(source if folder else source.parent, files)
        except (OSError, PayloadChanged) as error:
            raise ValueError(
                f"Cannot read input {str(source)!r}. Check the file and try again"
            ) from error
        return CallBinding(
            {"path": str(source)},
            pin,
            placement={"paths": [str(source)]},
            _tracked_file_inputs=frozenset({"path"}),
        )

    def _bind_pinned(
        self, arguments: Mapping[str, JsonValue], base_dir: Path, pin: object
    ) -> CallBinding:
        """Recover call arguments without reading the source again before the copy."""
        source = _source(arguments, base_dir)
        if not isinstance(pin, dict) or not isinstance(sha256 := pin.get("sha256"), str):
            raise ValueError("File input is missing its planned digest. Start the run again")
        return CallBinding({"path": str(source)}, {"sha256": sha256})

    def read(self, path: str) -> FileExport:
        """Copy one pinned file, keeping its name."""
        source = Path(path)
        return FileExport(self._copy(source, folder=False) / source.name)

    def read_folder(self, path: str) -> DirectoryExport:
        """Copy pinned files in a folder, keeping their relative paths."""
        return DirectoryExport(self._copy(Path(path), folder=True))

    def _copy(self, source: Path, *, folder: bool) -> Path:
        context = current_task_context()
        context.check_cancelled()
        label = _input_label(source, folder=folder)
        if (
            folder
            and not source.is_symlink()
            and context.workdir.resolve().is_relative_to(source.resolve())
        ):
            raise ValueError(
                f"{label} contains the workspace, where Forge writes during the run. Pass a "
                "subfolder, or set --workspace (workspace in Python) to a folder outside it"
            )
        changed = f"{label} changed after planning. Undo the change, or start a new run"
        try:
            files = _inventory(source, context.limits, folder=folder)
        except (OSError, ValueError) as error:
            raise ValueError(f"{changed}. {error}") from error
        destination = Path(mkdtemp(prefix="files-", dir=context.workdir))
        try:
            pin = _scan(
                source if folder else source.parent,
                files,
                destination=destination,
                check_cancelled=context.check_cancelled,
            )
        except (FileNotFoundError, NotADirectoryError, PayloadChanged) as error:
            raise ValueError(changed) from error
        if pin != context.semantic_parameters.get("binding"):
            raise ValueError(changed)
        return destination
