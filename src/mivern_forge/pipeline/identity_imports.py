"""Find Python source without executing imports."""

from __future__ import annotations

import importlib.machinery
import importlib.util
import sys
from collections.abc import Sequence
from pathlib import Path
from types import ModuleType

from mivern_forge.pipeline.identity_environment import SourceInventory


def module_file(module: ModuleType) -> Path | None:
    filename = vars(module).get("__file__")
    if isinstance(filename, str) and filename.endswith(".py"):
        return Path(filename).resolve()
    return None


class ImportSources:
    """Find modules as Python does in this process, or in a new one if not `loaded`."""

    def __init__(self, home: Path | None, inventory: SourceInventory, *, loaded: bool) -> None:
        self.inventory = inventory
        self.modules = {
            name: module
            for name, module in sys.modules.copy().items()
            if loaded and isinstance(module, ModuleType)
        }
        # Python does not search the folder of a module that it imported from a package.
        packaged = any(
            module_file(module) == home
            for module in self.modules.values()
            if vars(module).get("__package__")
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
        if self._has_search_conflict(name):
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
        return spec is not None and spec.origin in {"built-in", "frozen"}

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
