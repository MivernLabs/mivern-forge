"""Let the body of a YAML step import the Python files beside its source file."""

from __future__ import annotations

import ast
import importlib.abc
import importlib.machinery
import sys
from collections import Counter
from collections.abc import Collection, Iterator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from pathlib import Path
from threading import Lock
from types import ModuleType

from mivern_forge.pipeline.identity_environment import SourceInventory, module_file
from mivern_forge.pipeline.identity_imports import spec_source
from mivern_forge.pipeline.identity_syntax import ImportGuards


def sibling_source(name: str, folder: Path) -> Path | None:
    """Find what a top-level module name stands for in this folder."""
    return spec_source(importlib.machinery.PathFinder.find_spec(name, [str(folder)]))


def loaded_source(module: object) -> Path | None:
    """Return the source of a loaded module. An object that took its place has none."""
    if not isinstance(module, ModuleType):
        return None
    spec = vars(module).get("__spec__")
    is_spec = isinstance(spec, importlib.machinery.ModuleSpec)
    return module_file(module) or (spec_source(spec) if is_spec else None)


def same_source(first: Path, second: Path) -> bool:
    if first == second:
        return True
    return first.is_file() and second.is_file() and first.read_bytes() == second.read_bytes()


def sibling_conflict(name: str, other: Path, sibling: Path, advice: str = "") -> ValueError:
    return ValueError(
        f"Two sources have the module name {name!r}. The step needs {sibling}, but Python would "
        f"use {other}. Rename one of them{advice}"
    )


def check_eager_imports(path: Path, content: bytes, listed: Collection[str], base: Path) -> None:
    """Refuse a file that would get the loaded module of another folder, not the one beside it.

    The files beside it that Python loads with it count too. Forge loads the ``listed`` modules
    again for each step.
    """
    seen = {path}
    pending = [ast.parse(content, filename=str(path))]
    while pending:
        for imported in _eager_imports(pending.pop()):
            name, sibling = _sibling_file(imported, path.parent)
            if sibling is None or sibling in seen:
                continue
            seen.add(sibling)
            if name not in listed and name in sys.modules:
                loaded = loaded_source(sys.modules[name])
                if loaded is None or same_source(loaded, sibling):
                    continue
                if SourceInventory(base).is_user_source(loaded):
                    advice = ", or list each file in the code_dependencies of its own step"
                    raise sibling_conflict(name, loaded, sibling, advice)
            else:
                try:
                    pending.append(ast.parse(sibling.read_bytes(), filename=str(sibling)))
                except (SyntaxError, ValueError):
                    continue  # Python reports the error if it does import the file.


def _sibling_file(name: str, folder: Path) -> tuple[str, Path | None]:
    """Find the first file that this import loads from the folder.

    Python can merge packages without __init__.py from several folders, so only their files count.
    """
    first, _, rest = name.partition(".")
    source = sibling_source(first, folder)
    if source is None or source.is_file():
        return first, source
    if not rest:
        return first, None
    found, file = _sibling_file(rest, source)
    return f"{first}.{found}", file


def _eager_imports(tree: ast.Module) -> set[str]:
    names: set[str] = set()
    unused = {"TYPE_CHECKING", "typing.TYPE_CHECKING"}
    pending: list[ast.AST] = [ImportGuards(unused, skip_main=True).visit(tree)]
    while pending:
        node = pending.pop()
        match node:
            case ast.FunctionDef() | ast.AsyncFunctionDef() | ast.Lambda():
                continue
            case ast.Import():
                names.update(alias.name for alias in node.names)
            case ast.ImportFrom(module=str(module), level=0):
                names.update(f"{module}.{alias.name}" for alias in node.names)
            case ast.Call(
                func=ast.Name("import_module") | ast.Attribute(attr="import_module"),
                args=[ast.Constant(str(module)), *_],
            ):
                names.add(module)
        pending.extend(ast.iter_child_nodes(node))
    return names


@dataclass(frozen=True)
class SiblingImports:
    """The modules that a step imports from the folder of its source file when it runs."""

    folder: Path
    modules: Mapping[str, Path]

    def check_other_step(self, other: SiblingImports) -> None:
        for name in self.modules.keys() & other.modules.keys():
            if not same_source(self.modules[name], other.modules[name]):
                advice = ", or give one step a compute block to run it in its own process"
                raise sibling_conflict(name, other.modules[name], self.modules[name], advice)

    def check_loaded(self) -> None:
        for name, sibling in self.modules.items():
            loaded = loaded_source(sys.modules.get(name))
            if loaded is not None and not same_source(loaded, sibling):
                raise sibling_conflict(name, loaded, sibling)


_running: Counter[Path] = Counter()
_running_lock = Lock()
_current: ContextVar[Path | None] = ContextVar("mivern_forge_step_folder", default=None)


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
        current = _current.get()
        if current is not None:
            folders = [current]
        else:
            with _running_lock:
                folders = list(_running)
        return importlib.machinery.PathFinder.find_spec(fullname, [str(item) for item in folders])


_finder = _SiblingFinder()


def install_sibling_finder() -> None:
    if _finder not in sys.meta_path:
        sys.meta_path.append(_finder)


@contextmanager
def sibling_imports(step: SiblingImports | None) -> Iterator[None]:
    """Make the files beside the step importable. Then check that Python used those files."""
    if step is None:
        yield
        return
    with _running_lock:
        _running[step.folder] += 1
    token = _current.set(step.folder)
    try:
        yield
    finally:
        _current.reset(token)
        with _running_lock:
            _running[step.folder] -= 1
            if not _running[step.folder]:
                del _running[step.folder]
    step.check_loaded()
