"""Describe one attempt for a remote worker, with the files that it needs."""

from __future__ import annotations

import hashlib
import os
import re
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
from importlib.metadata import version
from pathlib import Path

from pydantic import JsonValue

import mivern_forge
from mivern_forge.compute.r2_credentials import SECRET_ACCESS_KEY_ENV
from mivern_forge.compute.records import StepSource
from mivern_forge.compute.remote import (
    CODE_FOLDER,
    FORGE_FOLDER,
    AttemptLimits,
    Content,
    RemoteJob,
    RemoteTask,
)
from mivern_forge.compute.steps import StepLaunch
from mivern_forge.compute.vast_client import saved_keys
from mivern_forge.pipeline.identity_environment import SourceInventory
from mivern_forge.pipeline.identity_imports import ImportSources
from mivern_forge.pipeline.planning import PlannedCompute, PlannedStep, existing_path_literals

_HUB_VARIABLES = ("HF_TOKEN", "HUGGING_FACE_HUB_TOKEN")
_TOKEN_VARIABLES = (*_HUB_VARIABLES, SECRET_ACCESS_KEY_ENV)


def build_remote_job(launch: StepLaunch, limits: AttemptLimits, *, workspace: Path) -> RemoteJob:
    """Build the job of one attempt.

    The path of each input of ``launch`` is its folder in the file location of the job. Raise
    ValueError if a source file changed after planning, or if the job would hold a path of the
    workspace, a token for the Hugging Face Hub, or the R2 or Vast.ai key of the user.
    """
    operation = launch.step.operation
    bundle = _source_bundle(launch.step, launch.compute)
    base, root, code = bundle.base, bundle.root, bundle.code
    counted = bundle.counted

    files: dict[str, Content] = {f"{CODE_FOLDER}/{_place(path, root)}": path for path in code}
    files.update(_forge_files())
    contents = {name: _read(content) for name, content in files.items()}
    digests = {name: hashlib.sha256(content).hexdigest() for name, content in contents.items()}
    for name, expected in counted.items():
        if digests[f"{CODE_FOLDER}/{_place((base / name).resolve(), root)}"] != expected:
            raise ValueError(f"{name} changed after planning. Undo the change, or start a new run")

    task = RemoteTask(
        attempt=launch.attempt,
        request=launch.request,
        limits=limits,
        replay_safe=operation.replay_safe,
        producer=launch.producer,
        outputs=operation.outputs,
        operation=operation.identity(),
        semantic_parameters=launch.step.parameters.semantic,
        source=bundle.source,
        inputs=dict(launch.inputs),
        files=digests,
        base_dir=_place(base, root),
        counted=counted,
        import_path=tuple(_place(folder, root) for folder in bundle.folders),
        modules={name: _place(path, root) for _, name, path in bundle.modules},
        checkpoints=launch.checkpoints,
        forge_version=version("mivern-forge"),
    )
    refuse_path = _workspace_path_check(bundle, workspace.resolve())
    refuse_path(task.model_dump(mode="json"), task.attempt.step)
    _refuse_tokens(task, contents)
    return RemoteJob(
        execution_key=launch.attempt.execution_key,
        task=task.model_dump_json(),
        request=task.request,
        limits=limits,
        files=contents,  # Not the paths, because a file can change after the checks above.
    )


@dataclass(frozen=True)
class _SourceBundle:
    base: Path
    root: Path
    code: set[Path]
    source: StepSource
    counted: dict[str, str]
    folders: list[Path]
    modules: list[tuple[Path, str, Path]]


def _source_bundle(step: PlannedStep, compute: PlannedCompute) -> _SourceBundle:
    """Locate and arrange the source files without reading their contents."""
    base = compute.base_dir.resolve()
    trace = step.operation.trace
    counted = {} if trace is None else {file.path: file.source_sha256 for file in trace.files}
    source = compute.source
    imports = ImportSources(_step_folder(source, base), SourceInventory(base), loaded=True)
    code = {(base / name).resolve() for name in counted}
    code.update((base / path).resolve() for path in source.code_dependencies)
    code.update(_referenced_files(source.document, base, imports))
    modules = _module_folders(code, imports)
    folders = list(dict.fromkeys(folder for folder, _, _ in modules))
    root = Path(os.path.commonpath([base, *folders, *(path.parent for path in code)]))
    return _SourceBundle(
        base, root, code, _portable_source(source, base, root), counted, folders, modules
    )


def check_planned_workspace(
    step: PlannedStep, workspace: Path, *, parts: Mapping[str, JsonValue] | None = None
) -> None:
    """Check the known worker task fields, with one source bundle for a step's parts."""
    compute = step.compute
    assert compute is not None and compute.target != "local"
    bundle = _source_bundle(step, compute)
    root = bundle.root
    values: dict[str, JsonValue] = {
        "request": compute.request.model_dump(mode="json"),
        "outputs": {
            name: port.model_dump(mode="json") for name, port in step.operation.outputs.items()
        },
        "operation": step.operation.identity(),
        "semantic_parameters": step.parameters.semantic,
        "source": bundle.source.model_dump(mode="json"),
        "inputs": dict.fromkeys(step.spec.inputs),
        "files": {f"{CODE_FOLDER}/{_place(path, root)}": None for path in bundle.code},
        "base_dir": _place(bundle.base, root),
        "counted": dict(bundle.counted),
        "import_path": [_place(folder, root) for folder in bundle.folders],
        "modules": {name: _place(path, root) for _, name, path in bundle.modules},
    }
    refuse_path = _workspace_path_check(bundle, workspace.resolve())
    if parts is None:
        refuse_path(values, step.name)
        return

    refuse_path(values, next(iter(parts)))
    assert step.spec.each is not None
    (name,) = step.spec.each
    # A part adds the same typed value to the semantic binding and the source arguments.
    for part, value in parts.items():
        refuse_path(value, f"{part}.semantic_parameters.binding.{name}")


# These absolute paths conventionally name directories in the worker's Linux image.
_IMAGE_DIRS = tuple(
    Path(name)
    for name in ("/bin", "/dev", "/etc", "/lib", "/lib64", "/proc", "/sbin", "/sys", "/usr")
)
# The image has these too, but a path below them can be data of this machine.
_COMMON_DIRS = tuple(
    Path(name) for name in ("/", "/home", "/mnt", "/opt", "/root", "/srv", "/tmp", "/var")
)


def remote_path_warnings(
    step: PlannedStep, *, parts: Mapping[str, JsonValue] | None = None
) -> dict[str, str]:
    """Warn once per input whose literal value could name a host file or directory."""
    compute = step.compute
    assert compute is not None and compute.target != "local"
    if step.parameters.placement:
        return {}  # The plan has a note that Forge does not send these files.
    image_paths = _IMAGE_DIRS
    if compute.target == "modal":
        from mivern_forge.compute.modal import VOLUME_MOUNT

        image_paths = (*image_paths, Path(VOLUME_MOUNT))
    base = compute.base_dir
    declared = _declared_files(compute.source.document)
    sent = {(base / path).resolve() for path in (*compute.source.code_dependencies, *declared)}
    arguments = compute.source.arguments if step.operation.trace is not None else step.spec.params

    def host_path(value: object) -> str | None:
        for text, path in existing_path_literals(value, cwd=base, track_digest=False):
            if text in (".", "..") or path in _COMMON_DIRS:
                continue
            if any(path.is_relative_to(root) for root in image_paths):
                continue
            try:
                if text.startswith("~"):
                    path = Path(text).expanduser()
                if path.exists() and path.resolve() not in sent:
                    return text
            except (OSError, RuntimeError, ValueError):
                continue
        return None

    warnings = {
        name: _remote_path_warning(name, text)
        for name, value in arguments.items()
        if (text := host_path(value)) is not None
    }
    if parts is not None:
        assert step.spec.each is not None
        (name,) = step.spec.each
        found = (text for value in parts.values() if (text := host_path(value)) is not None)
        if name not in warnings and (text := next(found, None)) is not None:
            warnings[name] = _remote_path_warning(name, text)
    return warnings


def _remote_path_warning(name: str, text: str) -> str:
    return (
        f"Input {name} has {text!r}, which is a path on this machine. The remote worker cannot "
        "reach that path. If the step reads it, read it in a FilesAdapter step without compute "
        "instead and pass that step's result."
    )


def _read(content: Content) -> bytes:
    return content if isinstance(content, bytes) else content.read_bytes()


def _place(path: Path, root: Path) -> str:
    return path.relative_to(root).as_posix()


def _references(document: Mapping[str, JsonValue]) -> Iterator[dict[str, JsonValue]]:
    """Return each object of a step document that can name Python code under ``python``."""
    for group in ("adapters", "steps"):
        entries = document.get(group)
        assert isinstance(entries, dict)
        for entry in entries.values():
            assert isinstance(entry, dict)
            yield entry
            if isinstance(operation := entry.get("operation"), dict):
                yield operation


def _declared_files(document: Mapping[str, JsonValue]) -> Iterator[str]:
    """Return each file that a step document lists in ``code_dependencies``."""
    for entry in _references(document):
        if isinstance(listed := entry.get("code_dependencies"), list):
            yield from (str(path) for path in listed)


def _locations(document: Mapping[str, JsonValue]) -> Iterator[str]:
    """Return the file or module of each Python reference in a step document."""
    values = [document.get("registry"), *(entry.get("python") for entry in _references(document))]
    for value in values:
        if isinstance(value, str):
            yield value.rpartition(":")[0]


def _step_folder(source: StepSource, base: Path) -> Path | None:
    """Return a file in the folder that Python searches first for the imports of the step."""
    for location in _locations(source.document):
        if location.endswith(".py"):
            return (base / location).resolve()
    return None


def _referenced_files(
    document: Mapping[str, JsonValue], base: Path, imports: ImportSources
) -> Iterator[Path]:
    for location in _locations(document):
        if location.endswith(".py"):
            yield (base / location).resolve()
        else:
            yield from (path for _, path in imports.reached(location))


def _module_folders(code: set[Path], imports: ImportSources) -> list[tuple[Path, str, Path]]:
    """Return each module that leads to a sent file, with the folder in which Python finds it.

    The folders are in the order in which Python searches them. The folder of a package that the
    finder of an editable installation knows comes last.
    """
    search = list(dict.fromkeys(Path(entry).resolve() for entry in imports.search_path))
    python = sorted(path for path in code if path.suffix == ".py")
    packages = [_package_folder(path) for path in python if (path.parent / "__init__.py").is_file()]
    found = []
    names: set[str] = set()
    for folder in dict.fromkeys((*search, *packages)):
        for path in python:
            if not path.is_relative_to(folder):
                continue
            parts = path.relative_to(folder).with_suffix("").parts
            if parts[-1] == "__init__":
                parts = parts[:-1]
            name = ".".join(parts)
            if name in names or not parts or not all(part.isidentifier() for part in parts):
                continue
            if imports.file(name) == path:
                names.add(name)
                found.append((folder, name, path))
    return found


def _package_folder(path: Path) -> Path:
    folder = path.parent
    while (folder / "__init__.py").is_file():
        folder = folder.parent
    return folder


def _portable_source(source: StepSource, base: Path, root: Path) -> StepSource:
    """Replace the paths of this machine. References start at the base, and files at the root."""

    def relative(path: str) -> str:
        return "./" + Path(os.path.relpath((base / path).resolve(), base)).as_posix()

    def reference(value: JsonValue) -> JsonValue:
        location, _, name = str(value).rpartition(":")
        return f"{relative(location)}:{name}" if location.endswith(".py") else value

    document = StepSource.model_validate_json(source.model_dump_json()).document  # A deep copy.
    if document.get("registry") is not None:
        document["registry"] = reference(document["registry"])
    for entry in _references(document):
        if entry.get("python") is not None:
            entry["python"] = reference(entry["python"])
        if isinstance(listed := entry.get("code_dependencies"), list):
            entry["code_dependencies"] = [relative(str(path)) for path in listed]
    return source.model_copy(
        update={
            "document": document,
            "code_dependencies": tuple(
                Path(_place((base / path).resolve(), root)) for path in source.code_dependencies
            ),
        }
    )


def _forge_files() -> dict[str, Content]:
    """Return this Forge in the form of an installed package, which the worker's image lacks."""
    package = Path(mivern_forge.__file__).resolve().parent
    files: dict[str, Content] = {
        f"{package.name}/{path.relative_to(package).as_posix()}": path
        for path in sorted(package.rglob("*"))
        if path.suffix in (".py", ".typed") and path.is_file()
    }
    # Python finds the version here, and Forge tells its own files from those of the user.
    name = f"{package.name}-{version('mivern-forge')}.dist-info"
    metadata = f"Metadata-Version: 2.1\nName: mivern-forge\nVersion: {version('mivern-forge')}\n"
    files[f"{name}/METADATA"] = metadata.encode()
    files[f"{name}/RECORD"] = "".join(f"{path},,\n" for path in files).encode()
    return {f"{FORGE_FOLDER}/{path}": content for path, content in files.items()}


def _texts(value: JsonValue, place: str) -> Iterator[tuple[str, str]]:
    """Return every text in a JSON value with its place."""
    if isinstance(value, str):
        yield place, value
    elif isinstance(value, dict):
        for name, item in value.items():
            yield place, name
            yield from _texts(item, f"{place}.{name}")
    elif isinstance(value, list):
        for item in value:
            yield from _texts(item, place)


def _workspace_path_check(
    bundle: _SourceBundle, workspace: Path
) -> Callable[[JsonValue, str], None]:
    # A project can be its own workspace. Its source files then lie in the workspace.
    if not bundle.base.is_relative_to(workspace):
        for path in sorted(bundle.code):
            if path.is_relative_to(workspace):
                raise ValueError(
                    f"Forge does not send {path}, because it is in the workspace. Move it to the "
                    "folder of the project"
                )
    end = re.compile(re.escape(str(workspace)) + r"(?![\w.-])")

    def in_workspace(text: str) -> bool:
        if end.search(text):
            return True
        # Another name of the folder, such as /tmp for /private/tmp on macOS.
        with suppress(OSError, RuntimeError, ValueError):
            return text.startswith("/") and Path(text).resolve().is_relative_to(workspace)
        return False

    def refuse_path(values: JsonValue, step: str) -> None:
        for place, text in _texts(values, step):
            if in_workspace(text):
                raise ValueError(
                    f"{place} holds a path in the workspace {workspace}, which a remote worker "
                    "cannot reach. Pass the file as an input"
                )

    return refuse_path


def _vast_keys() -> list[tuple[str, str]]:
    """Return the keys of a user of Vast.ai, who keeps them in a variable or in a file."""
    keys = []
    # Forge rents with the first key, so one after a file that it cannot read is never in use.
    with suppress(OSError, RuntimeError):
        for key in saved_keys():
            keys.append(key)
    return keys


def _refuse_tokens(task: RemoteTask, contents: Mapping[str, bytes]) -> None:
    texts: Sequence[tuple[str, str]] = list(_texts(task.model_dump(mode="json"), task.attempt.step))
    tokens = [(name, os.environ.get(name, "").strip()) for name in _TOKEN_VARIABLES]
    for origin, token in (*tokens, *_vast_keys()):
        if not token:
            continue
        places = [place for place, text in texts if token in text]
        places += [name for name, content in contents.items() if token.encode() in content]
        if places:
            message = (
                f"{places[0]} holds the value of {origin}. Forge does not send a token to a "
                "remote worker. Remove it from the step"
            )
            if origin in _HUB_VARIABLES:
                message += (
                    ". A step on Modal can get a token from a Modal Secret, which you name in "
                    "secrets of the profile"
                )
            raise ValueError(message)
