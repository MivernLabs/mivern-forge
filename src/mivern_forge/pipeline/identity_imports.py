"""Find Python source without executing imports."""

from __future__ import annotations

import importlib.machinery
import importlib.util
import sys
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from threading import RLock
from types import ModuleType

from mivern_forge.pipeline.identity_environment import SourceInventory, module_file

IMPORT_LOCK = RLock()


def import_conflict(
    name: str, expected: Path, other: Path | str, *, separate: bool, at_top: bool = False
) -> ValueError:
    advice = "Rename one helper"
    if at_top:
        advice += " or list each helper in the code_dependencies of its own step"
    if separate:
        advice += " or use a compute block to run the step in its own process"
    return ValueError(
        f"Module {name!r} would load from {other} but the step needs {expected}. {advice}"
    )


def _source_in_folder(name: str, folder: Path) -> Path | None:
    search: Sequence[str] | None = [str(folder)]
    spec = None
    for part in name.split("."):
        if search is None:
            return None
        spec = importlib.machinery.PathFinder.find_spec(part, search)
        if spec is None:
            return None
        search = spec.submodule_search_locations
    if spec is None or spec.origin is None:
        return None
    return Path(spec.origin).resolve()


@dataclass(frozen=True)
class StepImports:
    folder: Path
    modules: Mapping[str, Path]

    def check_folder(self, other: StepImports, *, concurrent: bool) -> None:
        for name, expected in self.modules.items():
            found = other.modules.get(name)
            if (
                found is None
                and concurrent
                and self.folder != other.folder
                and name not in sys.modules
            ):
                found = _source_in_folder(name, other.folder)
            if found is not None and found != expected:
                raise import_conflict(name, expected, found, separate=True)

    def check_loaded(self) -> None:
        for name, expected in self.modules.items():
            loaded = sys.modules.get(name)
            if loaded is None:
                continue
            found = vars(loaded).get("__file__", "a module without a source file")
            if not isinstance(found, str) or Path(found).resolve() != expected:
                raise import_conflict(name, expected, str(found), separate=False)


_running_imports: dict[Path, tuple[str | None, list[StepImports]]] = {}


@contextmanager
def step_import_path(imports: StepImports | None) -> Iterator[None]:
    """Put a YAML source folder first until its last running step returns."""
    if imports is None:
        yield
        return
    folder = imports.folder
    with IMPORT_LOCK:
        imports.check_loaded()
        for _, running in _running_imports.values():
            for other in running:
                imports.check_folder(other, concurrent=True)
                other.check_folder(imports, concurrent=True)
        if folder not in _running_imports:
            directory = str(folder)
            if sys.path and sys.path[0] == directory:
                _running_imports[folder] = (None, [])
            else:
                sys.path.insert(0, directory)
                _running_imports[folder] = (directory, [])
        entry, running = _running_imports[folder]
        running.append(imports)
    try:
        yield
    finally:
        with IMPORT_LOCK:
            running.remove(imports)
            if not running:
                del _running_imports[folder]
                if entry is not None:
                    for index, item in enumerate(sys.path):
                        if item is entry:
                            del sys.path[index]
                            break


class ImportSources:
    """Find modules as Python does in this process, or in a new one if not `loaded`.

    With `in_image`, the answers do not depend on the packages of the machine that plans the step.
    """

    def __init__(
        self,
        home: Path | None,
        inventory: SourceInventory,
        *,
        loaded: bool,
        in_image: bool = False,
        declared: Mapping[str, ModuleType] | None = None,
        prefer_home: bool = False,
    ) -> None:
        self.inventory = inventory
        self.in_image = in_image
        self.prefer_home = prefer_home
        self.modules: Mapping[str, ModuleType] = inventory.modules if loaded else {}
        if declared:
            self.modules = {**self.modules, **declared}
        # Python does not search the folder of a module that it imported from a package.
        packaged = (
            loaded
            and home is not None
            and any(scope.get("__package__") for scope in inventory.loaded_files.get(home, ()))
        )
        first = [] if home is None or packaged else [str(home.parent)]
        self.search_path = list(dict.fromkeys([*first, *inventory.search_path]))
        self._specs: dict[str, importlib.machinery.ModuleSpec | None] = {}
        self._inferred: dict[Path, str] = {}
        self._shadowed: dict[str, bool] = {}

    def _spec(self, name: str) -> importlib.machinery.ModuleSpec | None:
        if name in self._specs:
            return self._specs[name]
        parent, _, _ = name.rpartition(".")
        if parent:
            spec = self._spec(parent)
            search = None if spec is None else spec.submodule_search_locations
            if parent in self.modules:
                search = vars(self.modules[parent]).get("__path__", search)
        else:
            search = self.search_path
        module = self.modules.get(name)
        if module is not None:
            spec = vars(module).get("__spec__")
            if isinstance(spec, importlib.machinery.ModuleSpec):
                self._specs[name] = spec
                return spec
        spec = None
        if not parent:
            spec = importlib.machinery.BuiltinImporter.find_spec(
                name
            ) or importlib.machinery.FrozenImporter.find_spec(name)
        if spec is None and search is not None:
            # Python finds a nested namespace package only after it loaded the parent. The search
            # path names the parent already, so the last part of the name is enough.
            spec = importlib.machinery.PathFinder.find_spec(name.rpartition(".")[2], search)
            if spec is not None and spec.submodule_search_locations is not None:
                spec.submodule_search_locations = list(spec.submodule_search_locations)
        if spec is None:
            spec = _editable_spec(name, search)
        self._specs[name] = spec
        return spec

    def file(self, name: str) -> Path | None:
        module = self.modules.get(name)
        if module is not None:
            return module_file(module)
        spec = self._spec(name)
        if spec is not None and spec.origin is not None and spec.origin.endswith(".py"):
            path = Path(spec.origin)
            if path.is_file():
                return path.resolve()
        return None

    def reached(self, name: str) -> tuple[tuple[str, Path], ...]:
        parts = name.split(".")
        paths: list[tuple[str, Path]] = []
        for end in range(1, len(parts) + 1):
            module = ".".join(parts[:end])
            path = self.file(module)
            if path is not None and self.inventory.is_user_source(path):
                paths.append((module, path))
                self._inferred.setdefault(path, module)
        return tuple(paths)

    def exists(self, name: str) -> bool:
        return name in self.modules or self._spec(name) is not None

    def problem(self, name: str) -> str | None:
        spec = self._spec(name)
        if spec is None or spec.origin in {None, "built-in", "frozen"}:
            return None
        path = Path(spec.origin).resolve()
        if self.file(name) is None and self.inventory.is_user_source(path):
            return "could not read Python source for"
        # The worker checks that each module comes from the file that Forge sent.
        if not self.in_image and not self.prefer_home and self._has_search_conflict(name):
            return "found conflicting import locations for"
        return None

    def _has_search_conflict(self, name: str) -> bool:
        top, _, _ = name.partition(".")
        if top in self.modules:
            return False
        if top not in self._shadowed:
            selected = self._spec(top)
            actual = importlib.machinery.PathFinder.find_spec(top, list(self.inventory.search_path))
            self._shadowed[top] = (
                selected is not None
                and actual is not None
                and selected.origin != actual.origin
                and selected.origin not in {"built-in", "frozen"}
            )
        return self._shadowed[top]

    def is_external(self, name: str) -> bool:
        path = self.file(name)
        if path is not None:
            return not self.inventory.is_user_source(path)
        spec = self._spec(name)
        if spec is not None and spec.origin in {"built-in", "frozen"}:
            return True
        if not self.in_image:
            return False
        if spec is None:
            return not self.reached(name)
        # An installed extension module or namespace package has no Python file.
        places = [spec.origin] if spec.origin else spec.submodule_search_locations or ()
        return not any(self.inventory.is_user_source(Path(place).resolve()) for place in places)

    def inferred_package(self, path: Path) -> str | None:
        """Return the package under which an import reached the file."""
        name = self._inferred.get(path)
        if name is None or path.name == "__init__.py":
            return name
        return name.rpartition(".")[0]

    def package(self, path: Path) -> str:
        names = [] if path.name == "__init__.py" else [path.stem]
        folder = path.parent
        while (folder / "__init__.py").is_file():
            names.insert(0, folder.name)
            folder = folder.parent
        # The folders between an import root and the first __init__.py form a namespace package.
        # Take the outermost root, so that every relative import in the package stays inside it.
        roots = [Path(entry).resolve() for entry in self.search_path]
        inside = [root for root in roots if folder.is_relative_to(root)]
        if inside:
            outermost = min(inside, key=lambda root: len(root.parts))
            names = [*folder.relative_to(outermost).parts, *names]
        if path.name == "__init__.py":
            return ".".join(names)
        return ".".join(names[:-1])


def _editable_spec(
    name: str, search: Sequence[str] | None
) -> importlib.machinery.ModuleSpec | None:
    # Setuptools finds some editable packages through a finder instead of a folder on sys.path.
    for finder in sys.meta_path:
        if getattr(finder, "__module__", "").startswith("__editable__"):
            spec = finder.find_spec(name, search)
            if spec is not None:
                return spec
    return None


def absolute_import(name: str, level: int, package: str) -> str | None:
    if not level:
        return name
    try:
        return importlib.util.resolve_name("." * level + name, package)
    except ImportError:
        return None
