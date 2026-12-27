"""Let the body of a YAML step import the Python files beside its source file."""

from __future__ import annotations

import importlib.abc
import importlib.machinery
import sys
from collections import Counter
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from pathlib import Path
from threading import Lock
from types import ModuleType

from mivern_forge.pipeline.identity_environment import SourceInventory, module_file
from mivern_forge.pipeline.identity_imports import spec_source


def sibling_source(name: str, folder: Path) -> Path | None:
    """Find what a top-level module name stands for in this folder."""
    return spec_source(importlib.machinery.PathFinder.find_spec(name, [str(folder)]))


def module_sources(module: object) -> tuple[Path, ...]:
    """Return the Python file of a loaded module, or the folders of a package without __init__.py.

    An extension module has none, and neither has an object that took the place of its module.
    """
    if not isinstance(module, ModuleType):
        return ()
    if (file := module_file(module)) is not None:
        return (file,)
    if vars(module).get("__file__") is not None:
        return ()
    return tuple(Path(folder).resolve() for folder in vars(module).get("__path__", ()))


def sibling_conflict(name: str, other: Path, sibling: Path, advice: str = "") -> ValueError:
    return ValueError(
        f"Two sources have the module name {name!r}. The step needs {sibling}, but Python would "
        f"use {other}. Rename one of them{advice}"
    )


def modules_of_other_folders(folder: Path, base_dir: Path, *, folder_first: bool) -> set[str]:
    """Name the loaded top-level modules that hide a file of this folder.

    Python searches the folder first while it loads a step file, and last when the step runs. A
    module of the standard library or of an installed package may hide a file.
    """
    search = [str(folder), *sys.path] if folder_first else [*sys.path, str(folder)]
    inventory: SourceInventory | None = None
    names: set[str] = set()
    for name, module in sys.modules.copy().items():
        if "." in name or name in {"__main__", "__mp_main__"}:
            continue
        sources = module_sources(module)
        sibling = sibling_source(name, folder) if sources else None
        if sibling is None or sibling in sources:
            continue
        # Python takes a module from any folder before a folder of the same name without Python.
        if spec_source(importlib.machinery.PathFinder.find_spec(name, search)) != sibling:
            continue
        inventory = inventory or SourceInventory(base_dir)
        if inventory.is_user_source(sources[0]):
            names.add(name)
    return names


@dataclass(frozen=True)
class SiblingImports:
    """The modules that a step imports from the folder of its source file when it runs."""

    folder: Path
    modules: Mapping[str, Path]

    def check_other_step(self, other: SiblingImports) -> None:
        for name in self.modules.keys() & other.modules.keys():
            if self.modules[name] != other.modules[name]:
                advice = ", or give one step a compute block to run it in its own process"
                raise sibling_conflict(name, other.modules[name], self.modules[name], advice)

    def check_loaded(self) -> None:
        for name, sibling in self.modules.items():
            sources = module_sources(sys.modules.get(name))
            if sources and sibling not in sources:
                raise sibling_conflict(name, sources[0], sibling)


_running: Counter[Path] = Counter()
_running_lock = Lock()
# The folder of the step that runs here. It is empty for code that has none, and None in a thread
# that a step started.
_current: ContextVar[tuple[Path, ...] | None] = ContextVar("mivern_forge_step_folder", default=None)


class _SiblingFinder(importlib.abc.MetaPathFinder):
    """Find a module beside the running step, after every other place that Python searches.

    A step runs in its own thread, so two steps with different folders do not see each other's
    files. A thread that a step starts has no current folder and searches those of all running
    steps.
    """

    def find_spec(
        self,
        fullname: str,
        path: Sequence[str] | None = None,
        target: ModuleType | None = None,
    ) -> importlib.machinery.ModuleSpec | None:
        if path is not None:
            return None
        find = importlib.machinery.PathFinder.find_spec
        if (current := _current.get()) is not None:
            return find(fullname, [str(folder) for folder in current]) if current else None
        with _running_lock:
            folders = sorted(_running)
        found = [folder for folder in folders if find(fullname, [str(folder)]) is not None]
        if len(found) > 1:
            raise ImportError(
                f"A thread of a step imports {fullname!r}, and the running steps have it in "
                f"{' and '.join(map(str, found))}. Import it in the step function before the "
                "thread starts, or rename one of the files",
                name=fullname,
            )
        return find(fullname, [str(folder) for folder in found]) if found else None


_finder = _SiblingFinder()


def install_sibling_finder() -> None:
    if _finder not in sys.meta_path:
        sys.meta_path.append(_finder)


@contextmanager
def sibling_imports(step: SiblingImports | None) -> Iterator[None]:
    """Make the files beside the step importable. Then check that Python used those files.

    Without a step, the code does not get the files of a step around it.
    """
    if step is None:
        token = _current.set(())
        try:
            yield
        finally:
            _current.reset(token)
        return
    with _running_lock:
        _running[step.folder] += 1
    token = _current.set((step.folder,))
    try:
        yield
    finally:
        _current.reset(token)
        with _running_lock:
            _running[step.folder] -= 1
            if not _running[step.folder]:
                del _running[step.folder]
    step.check_loaded()
