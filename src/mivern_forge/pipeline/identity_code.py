"""Trace callable source for identity version 2."""

from __future__ import annotations

import ast
import hashlib
import inspect
import os
import sys
from collections import defaultdict, deque
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path
from types import FunctionType
from typing import Literal

from mivern_forge.pipeline.artifacts import digest
from mivern_forge.pipeline.identity_environment import SourceInventory
from mivern_forge.pipeline.identity_imports import ImportSources, module_file
from mivern_forge.pipeline.identity_loaded import (
    definitions,
    matching_definition,
    process_started_ns,
)
from mivern_forge.pipeline.identity_syntax import (
    ImportBinding,
    SourceSyntax,
    encode_syntax,
    statement_uses,
)


@dataclass(frozen=True)
class TracedFile:
    path: str
    sha256: str
    source_sha256: str
    definitions: tuple[str, ...]


@dataclass(frozen=True)
class CodeTrace:
    code_sha256: str
    files: tuple[TracedFile, ...]
    callable_index: int | None
    no_reuse: tuple[str, ...]
    warnings: tuple[str, ...]

    @property
    def reusable(self) -> bool:
        return not self.no_reuse


@dataclass
class _Source:
    syntax: SourceSyntax
    content: bytes
    ctime_ns: int
    kept: set[int]


def _python_function(function: Callable[..., object]) -> FunctionType:
    target = getattr(function, "__func__", function)
    if not isinstance(target, FunctionType):
        raise ValueError("Step callables must be Python functions or bound methods.")
    return target


def _function_path(function: FunctionType) -> Path:
    path = Path(function.__code__.co_filename).resolve()
    if path.suffix != ".py" or not path.is_file():
        raise ValueError("Save the step function in a readable .py file before planning.")
    return path


def _wrappers(target: FunctionType) -> Iterator[FunctionType]:
    seen: set[FunctionType] = set()
    while target not in seen:
        yield target
        seen.add(target)
        wrapped = vars(target).get("__wrapped__")
        if not isinstance(wrapped, FunctionType):
            return
        target = wrapped


def _class_functions(owner: type[object]) -> Iterator[FunctionType]:
    for value in vars(owner).values():
        if isinstance(value, (classmethod, staticmethod)):
            value = value.__func__
        if isinstance(value, property):
            for accessor in (value.fget, value.fset, value.fdel):
                if isinstance(accessor, FunctionType):
                    yield accessor
        elif isinstance(value, FunctionType):
            yield value


def trace_code(
    function: Callable[..., object],
    *,
    base_dir: Path,
    code_dependencies: Sequence[Path] = (),
    starting_files: Sequence[Path] = (),
    starting_functions: Sequence[Callable[..., object]] = (),
    execution: Literal["in-process", "new-process"] = "in-process",
    inventory: SourceInventory | None = None,
) -> CodeTrace:
    """Read callable source and imports. Compare loaded code for in-process steps."""
    base_dir = base_dir.resolve()
    target = _python_function(function)
    origin = _function_path(target)
    if inventory is None:
        inventory = SourceInventory(base_dir)
    trace = _Trace(base_dir, ImportSources(origin.parent, inventory), code_dependencies)
    for start in (function, *starting_functions):
        entry = _python_function(start)
        for wrapped in _wrappers(entry):
            trace.add_function(wrapped, required=wrapped is entry)
        owner = getattr(start, "__self__", None)
        if owner is None:
            continue
        cls = owner if isinstance(owner, type) else type(owner)
        for parent in cls.__mro__:
            try:
                filename = inspect.getsourcefile(parent)
            except TypeError:
                filename = None
            if filename:
                path = Path(filename).resolve()
                if inventory.is_user_source(path):
                    trace.enter(path)
            # A class created by a script can outlive its entry in sys.modules.
            methods = tuple(_class_functions(parent))
            for method in methods:
                trace.add_function(method)
            if not filename and not methods and parent.__module__ not in trace.imports.modules:
                trace.no_reuse.add(
                    f"Forge could not locate source for {parent.__qualname__}. "
                    "Import the class from a .py module to enable reuse."
                )
    for path in starting_files:
        trace.enter(trace.resolve(path))
    for path in sorted(trace.listed):
        trace.enter(path)

    trace.settle()
    defining_function = tuple(_wrappers(target))[-1]
    index = trace.verify(defining_function, in_process=execution == "in-process")
    return trace.result(index)


class _Trace:
    def __init__(self, base: Path, imports: ImportSources, dependencies: Sequence[Path]) -> None:
        self.base = base
        self.imports = imports
        self.listed = {self.resolve(path) for path in dependencies}
        self.sources: dict[Path, _Source] = {}
        self.other: dict[Path, str] = {}
        self.functions: dict[Path, set[FunctionType]] = defaultdict(set)
        self.scopes: dict[Path, tuple[str, bool]] = {}
        self.loaded: dict[Path, list[dict[str, object]]] = defaultdict(list)
        for module in imports.modules.values():
            path = module_file(module)
            if path is not None:
                self.loaded[path].append(vars(module))
        self.pending: deque[tuple[Path, int]] = deque()
        self.words: set[str] = set()
        self.loose: set[str] = set()
        self.bindings: dict[str, set[Path]] = defaultdict(set)
        self.whole: set[Path] = set()
        self.reflection = False
        self.no_reuse: set[str] = set()
        self.warnings: set[str] = set()

    def resolve(self, path: Path) -> Path:
        return (self.base / path).resolve()

    def relative(self, path: Path) -> str:
        return Path(os.path.relpath(path, self.base)).as_posix()

    def add_function(self, function: FunctionType, *, required: bool = False) -> None:
        if not required:
            candidate = Path(function.__code__.co_filename).resolve()
            if candidate.suffix != ".py" or not self.imports.inventory.is_user_source(candidate):
                return
        path = _function_path(function)
        if function in self.functions[path]:
            return
        self.functions[path].add(function)
        scope = function.__globals__
        if all(scope is not loaded for loaded in self.loaded[path]):
            self.loaded[path].append(scope)
        package = scope.get("__package__")
        script = scope.get("__name__") in ("__main__", "__mp_main__")
        if script or isinstance(package, str):
            self.scopes[path] = (package if isinstance(package, str) else "", script)
        self.words.add(function.__code__.co_qualname.split(".")[0])
        self.enter(path)
        closure = inspect.getclosurevars(function)
        for value in (*closure.nonlocals.values(), *closure.globals.values()):
            if isinstance(value, FunctionType):
                self.add_function(value)

    def enter(self, path: Path) -> None:
        if path in self.sources or path in self.other:
            return
        before = path.stat()
        with path.open("rb") as file:
            if path.suffix != ".py":
                checksum = hashlib.file_digest(file, "sha256").hexdigest()
                content = None
            else:
                content = file.read()
        after = path.stat()
        if (before.st_ino, before.st_ctime_ns) != (after.st_ino, after.st_ctime_ns):
            raise ValueError(
                f"Source {self.relative(path)} changed while Forge read it. Plan again."
            )
        if content is None:
            self.other[path] = checksum
            return
        package, script = self.scopes.get(path, (self.imports.package(path), False))
        packages = set()
        for scope in self.loaded.get(path, ()):
            if scope.get("__name__") in ("__main__", "__mp_main__"):
                script = True
            loaded_package = scope.get("__package__")
            if isinstance(loaded_package, str):
                packages.add(loaded_package)
        if len(packages) > 1:
            self.no_reuse.add(
                f"{self.relative(path)} is loaded under multiple packages. "
                "Import it under one package name to enable reuse."
            )
        if packages:
            package = min(packages)
        tree = ast.parse(content, filename=str(path))
        syntax = SourceSyntax(
            tree,
            package=package,
            sources=self.imports,
            script=script,
            listed=path in self.listed,
        )
        self.sources[path] = _Source(syntax, content, after.st_ctime_ns, set())
        self.pending.extend(
            (path, index) for index in range(len(syntax.statements)) if index not in syntax.optional
        )
        # Importing a callable from a package can execute its initializers even when
        # the callable has no imports of its own.
        if package:
            for _, initializer in self.imports.reached(package):
                if initializer != path and initializer.name == "__init__.py":
                    self.enter(initializer)

    def _follow(self, binding: ImportBinding, path: Path, line: int) -> None:
        hits = self.imports.reached(binding.name)
        for name, source in hits:
            if name == binding.name and binding.binding:
                self.bindings[binding.binding].add(source)
            self.enter(source)
        if not self.imports.exists(binding.name):
            # A module of the standard library can be missing on this platform.
            known = binding.name.partition(".")[0] in sys.stdlib_module_names
            if not (binding.member or binding.optional or known or self.listed):
                self.no_reuse.add(
                    f"{self.relative(path)}:{line} imports {binding.name!r}, which Forge cannot "
                    "find. List its file in code_dependencies to enable reuse."
                )
        else:
            problem = self.imports.problem(binding.name)
            if problem is not None:
                self.no_reuse.add(
                    f"{self.relative(path)}:{line} {problem} {binding.name!r}. "
                    "Make its Python source unambiguous when planning."
                )

    def settle(self) -> None:
        pending = self.pending
        while True:
            while pending:
                path, index = pending.popleft()
                source = self.sources[path]
                statement = source.syntax.statements[index]
                source.kept.add(index)
                uses = statement_uses(statement, source.syntax)
                self.words.update(uses.words)
                self.loose.update(uses.loose)
                self.reflection |= uses.reflection
                for binding in uses.imports:
                    self._follow(binding, path, statement.lineno)
                if not self.listed:
                    for notice in uses.dynamic:
                        self.no_reuse.add(
                            f"{self.relative(path)}:{notice.line} uses {notice.call}. "
                            "List every file it can load in code_dependencies to enable reuse."
                        )
                    for notice in uses.processes:
                        self.warnings.add(
                            f"{self.relative(path)}:{notice.line} starts a process with {notice.call}. "
                            "List any scripts it runs in code_dependencies."
                        )
            self.whole.update(
                path
                for binding, paths in self.bindings.items()
                if any(prefix in self.loose for prefix in _prefixes(binding))
                for path in paths
            )
            for path, source in self.sources.items():
                pending.extend(
                    (path, index)
                    for index, function in source.syntax.optional.items()
                    if index not in source.kept
                    and (self.reflection or path in self.whole or function.name in self.words)
                )

            if not pending:
                return

    def verify(self, target: FunctionType, *, in_process: bool) -> int | None:
        index: int | None = None
        started = process_started_ns() if in_process else None
        for path, source in self.sources.items():
            scopes = self.loaded.get(path, ())
            if in_process and scopes:
                self._check_change_time(path, source, scopes, started)
            candidates = set(self.functions.get(path, ()))
            if not in_process:
                candidates.intersection_update({target})
            else:
                kept_names = self._kept_names(source)
                for scope in scopes:
                    for name in kept_names & scope.keys():
                        value = scope[name]
                        if isinstance(value, FunctionType):
                            candidates.add(value)
                        elif isinstance(value, type):
                            candidates.update(_class_functions(value))
            candidates = {
                function
                for function in candidates
                if Path(function.__code__.co_filename).resolve() == path
            }
            if not candidates:
                continue
            compiled = tuple(
                definitions(
                    compile(
                        source.content,
                        str(path),
                        "exec",
                        dont_inherit=True,
                        optimize=sys.flags.optimize,
                    )
                )
            )
            for candidate in candidates:
                match, current = matching_definition(candidate, compiled, in_process=in_process)
                if candidate is target:
                    index = match
                if in_process and not current:
                    self.no_reuse.add(
                        f"Loaded code in {self.relative(path)} differs from source. "
                        "Restart Python before reusing results."
                    )
        if index is None:
            self.no_reuse.add(
                "Forge could not identify the step's callable definition. "
                "Reload its source or give the callable a distinct name to enable reuse."
            )
        return index

    def _check_change_time(
        self,
        path: Path,
        source: _Source,
        scopes: Sequence[dict[str, object]],
        started: int | None,
    ) -> None:
        if started is None:
            self.no_reuse.add(
                f"Forge could not determine whether {self.relative(path)} changed after Python "
                "started. Run the step in a fresh compute process to enable reuse."
            )
        elif source.ctime_ns > started:
            self.no_reuse.add(
                f"{self.relative(path)} changed after Python started. Restart Python to enable reuse."
            )
        for scope in scopes:
            cache = scope.get("__cached__")
            if not isinstance(cache, str):
                continue
            try:
                cached_ctime = Path(cache).stat().st_ctime_ns
            except FileNotFoundError:
                continue
            if cached_ctime < source.ctime_ns:
                self.no_reuse.add(
                    f"{self.relative(path)} is newer than its bytecode cache. "
                    "Clear the bytecode cache and restart Python to enable reuse."
                )

    @staticmethod
    def _kept_names(source: _Source) -> set[str]:
        return {
            node.name
            for index in source.kept
            if isinstance(
                node := source.syntax.statements[index],
                (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef),
            )
        }

    def result(self, index: int | None) -> CodeTrace:
        files: list[TracedFile] = []
        entries: dict[str, dict[str, object]] = {}
        for path, source in self.sources.items():
            relative = self.relative(path)
            statements = [encode_syntax(source.syntax.statements[i]) for i in sorted(source.kept)]
            entries[relative] = {"path": relative, "statements": statements}
            files.append(
                TracedFile(
                    relative,
                    digest(statements),
                    hashlib.sha256(source.content).hexdigest(),
                    tuple(sorted(self._kept_names(source))),
                )
            )
        for path, checksum in self.other.items():
            relative = self.relative(path)
            entries[relative] = {"path": relative, "sha256": checksum}
            files.append(TracedFile(relative, checksum, checksum, ()))
        return CodeTrace(
            digest({"files": [entries[name] for name in sorted(entries)]}),
            tuple(sorted(files, key=lambda file: file.path)),
            index,
            tuple(sorted(self.no_reuse)),
            tuple(sorted(self.warnings)),
        )


def _prefixes(name: str) -> Iterator[str]:
    parts = name.split(".")
    return (".".join(parts[:end]) for end in range(1, len(parts) + 1))
