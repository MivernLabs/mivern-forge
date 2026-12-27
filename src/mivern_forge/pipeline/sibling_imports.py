"""Let the body of a YAML step import the Python files beside its source file."""

from __future__ import annotations

import importlib.abc
import importlib.machinery
import sys
from collections import Counter
from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from pathlib import Path
from threading import Lock
from types import ModuleType
from typing import NamedTuple

from mivern_forge.pipeline.identity_environment import module_file


class ModuleFile(NamedTuple):
    """The first part of a dotted module name that has a file, and that file."""

    name: str
    path: Path


def find_module_file(name: str, search: Iterable[str | Path]) -> ModuleFile | None:
    """Find the Python file of a module as Python does, without loading a package.

    A folder without __init__.py has no file of its own, so the next part of the name decides.
    """
    folders = [Path(folder) for folder in search]
    parts = name.split(".")
    for count, part in enumerate(parts, start=1):
        for folder in folders:
            for path in (folder / part / "__init__.py", folder / f"{part}.py"):
                if path.is_file():
                    return ModuleFile(".".join(parts[:count]), path.resolve())
        folders = [folder / part for folder in folders if (folder / part).is_dir()]
    return None


def loaded_module_file(name: str, modules: Mapping[str, object]) -> ModuleFile | None:
    """Find the same for the modules that this process has loaded.

    An extension module has no Python file, and neither has an object that replaced its module.
    """
    parts = name.split(".")
    for count in range(1, len(parts) + 1):
        prefix = ".".join(parts[:count])
        module = modules.get(prefix)
        if not isinstance(module, ModuleType):
            return None
        if (path := module_file(module)) is not None:
            return ModuleFile(prefix, path)
        if vars(module).get("__file__") is not None or "__path__" not in vars(module):
            return None
    return None


# The folders of the step files that YAML references loaded in this process.
_step_folders: set[Path] = set()


def add_step_folder(folder: Path) -> None:
    _step_folders.add(folder)


def hidden_file(
    name: str, folder: Path, modules: Mapping[str, object]
) -> tuple[ModuleFile, Path] | None:
    """Find a file of this step folder, and the loaded file of another one that took its place.

    A file that Python finds on its normal import path before the one in this folder does not count,
    and neither does a file that the step chose by its own change of ``sys.path``.
    """
    sibling = find_module_file(name, [folder])
    if sibling is None or find_module_file(name, [*sys.path, folder]) != sibling:
        return None
    loaded = loaded_module_file(name, modules)
    if loaded is None or loaded == sibling:
        return None
    if any(find_module_file(name, [other]) == loaded for other in _step_folders.copy()):
        return sibling, loaded.path
    return None


def hidden_modules(folder: Path, modules: Mapping[str, object]) -> set[str]:
    """Name the loaded modules that hide a file of this folder, and that a new process lacks."""
    return {name for name in modules if hidden_file(name, folder, modules) is not None}


def sibling_conflict(name: str, other: Path, sibling: Path, advice: str = "") -> ValueError:
    return ValueError(
        f"Two files have the module name {name!r}. The step needs {sibling}, but Python would "
        f"use {other}. Rename one of them{advice}"
    )


OWN_PROCESS = ", or give one step a compute block to run it in its own process"


@dataclass(frozen=True)
class SiblingImports:
    """The modules that a step imports from the folder of its source file when it runs."""

    folder: Path
    modules: Mapping[str, Path]

    def check_other_step(self, other: SiblingImports) -> None:
        for name in self.modules.keys() & other.modules.keys():
            if self.modules[name] != other.modules[name]:
                raise sibling_conflict(name, other.modules[name], self.modules[name], OWN_PROCESS)

    def check_loaded(self) -> None:
        for name in self.modules:
            if (found := hidden_file(name, self.folder, sys.modules)) is not None:
                sibling, other = found
                raise sibling_conflict(name, other, sibling.path, OWN_PROCESS)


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
    install_sibling_finder()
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
