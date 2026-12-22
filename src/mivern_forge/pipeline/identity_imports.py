"""Find Python source without executing imports."""

from __future__ import annotations

import importlib.machinery
import importlib.util
import sys
from pathlib import Path
from types import ModuleType

from mivern_forge.pipeline.identity_environment import SourceInventory


def module_file(module: ModuleType) -> Path | None:
    filename = vars(module).get("__file__")
    if isinstance(filename, str) and filename.endswith(".py"):
        return Path(filename).resolve()
    return None


class ImportSources:
    def __init__(self, step_dir: Path, inventory: SourceInventory) -> None:
        self.inventory = inventory
        self.search_path = list(dict.fromkeys([str(step_dir), *inventory.search_path]))
        self.modules = {
            name: module
            for name, module in sys.modules.copy().items()
            if isinstance(module, ModuleType)
        }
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
            spec = importlib.machinery.PathFinder.find_spec(name, search)
        if spec is None and not parent:
            roots = [str(path) for path in self.inventory.editable_search_paths()]
            spec = importlib.machinery.PathFinder.find_spec(name, roots)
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

    def package(self, path: Path) -> str:
        name = self._inferred.get(path)
        if name is not None:
            return name if path.name == "__init__.py" else name.rpartition(".")[0]
        names = [] if path.name == "__init__.py" else [path.stem]
        folder = path.parent
        while (folder / "__init__.py").is_file():
            names.insert(0, folder.name)
            folder = folder.parent
        if path.name == "__init__.py":
            return ".".join(names)
        return ".".join(names[:-1])


def absolute_import(name: str, level: int, package: str) -> str | None:
    if not level:
        return name
    try:
        return importlib.util.resolve_name("." * level + name, package)
    except ImportError:
        return None
