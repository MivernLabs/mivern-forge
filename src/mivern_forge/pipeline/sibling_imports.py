"""Let the body of a YAML step import the Python files beside its source file."""

from __future__ import annotations

import ast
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
from mivern_forge.pipeline.identity_syntax import ImportGuards


def sibling_source(name: str, folder: Path) -> Path | None:
    """Find the Python file that a top-level module name has in this folder."""
    spec = importlib.machinery.PathFinder.find_spec(name, [str(folder)])
    if spec is None or spec.origin is None or not spec.origin.endswith(".py"):
        return None
    return Path(spec.origin).resolve()


def same_source(first: Path, second: Path) -> bool:
    return first == second or first.read_bytes() == second.read_bytes()


def sibling_conflict(name: str, other: Path, sibling: Path, *, declarable: bool) -> ValueError:
    advice = "Rename one of the files"
    if declarable:
        advice += ", or list each file in the code_dependencies of its own step"
    return ValueError(
        f"Two files have the module name {name!r}. The step needs {sibling}, but Python would "
        f"use {other}. {advice}"
    )


def check_eager_imports(path: Path, content: bytes, base_dir: Path) -> None:
    """Refuse a file that would get the loaded module of another folder, not the file beside it."""
    for name in _eager_imports(ast.parse(content, filename=str(path))):
        module = sys.modules.get(name)
        loaded = None if module is None else module_file(module)
        sibling = None if loaded is None else sibling_source(name, path.parent)
        if loaded is None or sibling is None or same_source(loaded, sibling):
            continue
        if SourceInventory(base_dir).is_user_source(loaded):
            raise sibling_conflict(name, loaded, sibling, declarable=True)


def _eager_imports(tree: ast.Module) -> set[str]:
    names: set[str] = set()
    unused = {"TYPE_CHECKING", "typing.TYPE_CHECKING"}
    pending: list[ast.AST] = [ImportGuards(unused, skip_main=True).visit(tree)]
    while pending:
        node = pending.pop()
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
            continue
        if isinstance(node, ast.Import):
            names.update(alias.name.partition(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module and not node.level:
            names.add(node.module.partition(".")[0])
        pending.extend(ast.iter_child_nodes(node))
    return names


@dataclass(frozen=True)
class SiblingImports:
    """The files that a step imports from the folder of its source file when it runs."""

    folder: Path
    modules: Mapping[str, Path]

    def check_other_step(self, other: SiblingImports) -> None:
        for name in self.modules.keys() & other.modules.keys():
            if not same_source(self.modules[name], other.modules[name]):
                raise sibling_conflict(
                    name, other.modules[name], self.modules[name], declarable=False
                )

    def check_loaded(self) -> None:
        for name, sibling in self.modules.items():
            module = sys.modules.get(name)
            loaded = None if module is None else module_file(module)
            if loaded is not None and not same_source(loaded, sibling):
                raise sibling_conflict(name, loaded, sibling, declarable=False)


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
