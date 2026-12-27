"""Trace the source that a callable step runs."""

from __future__ import annotations

import ast
import functools
import hashlib
import inspect
import os
import sys
from collections import defaultdict, deque
from collections.abc import Callable, Collection, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path
from types import CodeType, FunctionType, MethodType, ModuleType
from typing import Literal, cast

from mivern_forge.adapters.base import Adapter
from mivern_forge.pipeline.artifacts import digest
from mivern_forge.pipeline.identity_environment import SourceInventory, module_file
from mivern_forge.pipeline.identity_imports import ImportSources, StepImports, import_conflict
from mivern_forge.pipeline.identity_loaded import (
    matching_definition,
    process_started_ns,
)
from mivern_forge.pipeline.identity_syntax import (
    ImportBinding,
    SourceSyntax,
    encode_syntax,
    statement_uses,
)

_PLAIN = (str, bytes, int, float, bool)
# A module that a YAML reference loaded holds its helper modules under this name, because Forge does
# not leave them in sys.modules.
DECLARED_MODULES = "__mivern_forge_modules__"
_RESTART = "changed after Python started. Restart Python to enable reuse."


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
    no_reuse: tuple[str, ...]
    warnings: tuple[str, ...]
    # Whether this process can run something else than the digest says.
    outdated: bool
    step_imports: StepImports | None = field(default=None, repr=False, compare=False)

    @property
    def reusable(self) -> bool:
        return not self.no_reuse


@dataclass(frozen=True)
class _DataFile:
    sha256: str
    ctime_ns: int


@dataclass
class _Source:
    syntax: SourceSyntax
    content: bytes
    ctime_ns: int
    kept: set[int]


def plain_step(name: str) -> str:
    return f"Write a plain function that calls {name}. Use the plain function as the step."


def python_function(function: Callable[..., object]) -> FunctionType:
    # Python can call a staticmethod object, but not a classmethod object.
    target = function.__func__ if isinstance(function, (MethodType, staticmethod)) else function
    if not isinstance(target, FunctionType):
        raise ValueError(
            "A step needs a Python function or a method, not an object of type "
            f"{type(target).__name__}. {plain_step('that object')}"
        )
    return target


def closure_values(function: FunctionType) -> dict[str, object]:
    return {
        name: cell.cell_contents
        for name, cell in zip(
            function.__code__.co_freevars, function.__closure__ or (), strict=True
        )
    }


def referenced_globals(function: FunctionType) -> Mapping[str, object]:
    # Python versions differ in which names getclosurevars reports. Keep that lookup but give
    # the disassembler harmless placeholders so it never formats the step's constants.
    code = function.__code__
    probe = FunctionType(
        code.replace(co_consts=(None,) * len(code.co_consts)),
        function.__globals__,
        closure=function.__closure__,
    )
    return inspect.getclosurevars(probe).globals


def _function_path(function: FunctionType) -> Path:
    path = Path(function.__code__.co_filename).resolve()
    if path.suffix != ".py" or not path.is_file():
        raise ValueError("Save the step function in a readable .py file before planning.")
    return path


def function_wrappers(target: FunctionType) -> Iterator[FunctionType]:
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


def _parents(function: Callable[..., object]) -> tuple[type[object], ...]:
    owner = getattr(function, "__self__", None)
    if owner is None:
        return ()
    return (owner if isinstance(owner, type) else type(owner)).__mro__


def _class_path(cls: type[object], declared: Mapping[str, ModuleType]) -> Path | None:
    if cls.__module__ in declared:
        return module_file(declared[cls.__module__])
    try:
        filename = inspect.getsourcefile(cls)
    except TypeError:
        # A class created by a script can outlive its entry in sys.modules.
        # A decorator from another file can wrap a method.
        methods = (tuple(function_wrappers(method))[-1] for method in _class_functions(cls))
        names = (method.__code__.co_filename for method in methods)
        filename = next((name for name in names if name.endswith(".py")), None)
    return Path(filename).resolve() if filename else None


def defining_function(function: Callable[..., object]) -> FunctionType:
    """Decorators from other files or from installed packages wrap the step's own function."""
    return tuple(function_wrappers(python_function(function)))[-1]


def declared_modules(function: FunctionType) -> Mapping[str, ModuleType]:
    """Return the helper modules that only the YAML reference to a step holds."""
    for wrapper in function_wrappers(function):
        declared = wrapper.__globals__.get(DECLARED_MODULES)
        if isinstance(declared, dict):
            return declared
    return {}


def yaml_source(function: Callable[..., object]) -> Path | None:
    """Find a YAML-loaded source file behind a decorated callable or adapter method."""
    for wrapper in function_wrappers(python_function(function)):
        scope = wrapper.__globals__
        path = scope.get("__file__")
        if DECLARED_MODULES in scope and isinstance(path, str):
            return Path(path).resolve()
    return None


def callable_index(function: Callable[..., object]) -> int | None:
    """Tell apart two functions with the same qualified name in one file."""
    return definition_index(defining_function(function))


def definition_index(function: FunctionType) -> int | None:
    path = _function_path(function)
    return matching_definition(function, _compiled(path, path.read_bytes()), in_process=True).index


def trace_code(
    function: Callable[..., object],
    *,
    base_dir: Path,
    code_dependencies: Sequence[Path] = (),
    starting_files: Sequence[Path] = (),
    execution: Literal["in-process", "new-process", "image"] = "in-process",
    inventory: SourceInventory | None = None,
    source_file: Path | None = None,
) -> CodeTrace:
    """Read callable source and imports. Compare loaded code for in-process steps.

    An in-process step whose loaded function is no longer in its file is refused.
    """
    if inventory is not None and inventory.planned_trace is not None:
        return inventory.planned_trace
    base_dir = base_dir.resolve()
    defining = defining_function(function)
    if inventory is None:
        inventory = SourceInventory(base_dir)
    starting = [(base_dir / path).resolve() for path in starting_files]
    # A parent class in another folder or in an installed package can define the function.
    declared = declared_modules(python_function(function))
    parents = (_class_path(parent, declared) for parent in _parents(function))
    candidates = [*parents, _function_path(defining), *starting]
    home = next((path for path in candidates if path and inventory.is_user_source(path)), None)
    listed = [(base_dir / path).resolve() for path in code_dependencies]
    in_process = execution == "in-process"
    trace = _Trace(
        base_dir,
        ImportSources(
            source_file or home,
            inventory,
            loaded=True,
            in_image=execution == "image",
            prefer_home=source_file is not None,
        ),
        listed,
        declared,
        in_process=in_process,
        source_file=source_file,
    )
    trace.add_value(function)
    for path in (*starting, *sorted(trace.listed)):
        trace.enter(path)

    trace.settle()
    trace.check_yaml_reference()
    trace.check_classes()
    trace.verify(defining, in_process=in_process)
    return trace.result()


class _Trace:
    def __init__(
        self,
        base: Path,
        imports: ImportSources,
        listed: Sequence[Path],
        declared: Mapping[str, ModuleType],
        *,
        in_process: bool,
        source_file: Path | None,
    ) -> None:
        self.base = base
        self.in_process = in_process
        self.declared = declared
        self.imports = imports
        self.source_file = source_file
        self.runtime_modules: dict[str, Path] = {}
        self.fresh_imports = (
            None
            if source_file is None
            else ImportSources(
                source_file,
                imports.inventory,
                loaded=False,
                in_image=imports.in_image,
                prefer_home=True,
            )
        )
        self.eager_imports = (
            imports
            if source_file is None or not declared
            else ImportSources(
                source_file,
                imports.inventory,
                loaded=True,
                in_image=imports.in_image,
                declared=declared,
                prefer_home=True,
            )
        )
        self.listed = set(listed)
        # A step can run a listed file as a script, in a new process and with the folder of the
        # script first on the import path. Forge cannot tell, so it follows both ways.
        self.scripts = [
            ImportSources(path, imports.inventory, loaded=False, in_image=imports.in_image)
            for path in sorted(self.listed)
            if path.suffix == ".py" and not (path.parent / "__init__.py").is_file()
        ]
        self.sources: dict[Path, _Source] = {}
        self.other: dict[Path, _DataFile] = {}
        self.functions: dict[Path, set[FunctionType]] = defaultdict(set)
        self.values: dict[int, object] = {}
        self.classes: dict[type[object], Path] = {}
        self.scopes: dict[Path, tuple[str, bool]] = {}
        self.loaded: dict[Path, list[dict[str, object]]] = defaultdict(list)
        for path, scopes in imports.inventory.loaded_files.items():
            self.loaded[path].extend(scopes)
        self.pending: deque[tuple[Path, int]] = deque()
        self.words: set[str] = set()
        self.loose: set[str] = set()
        self.bindings: dict[str, set[Path]] = defaultdict(set)
        self.members: dict[str, set[Path]] = defaultdict(set)
        self.renamed: dict[str, set[str]] = defaultdict(set)
        self.whole: set[Path] = set()
        self.reflection = False
        self.no_reuse: set[str] = set()
        self.outdated = False
        self.warnings: set[str] = set()

    def relative(self, path: Path) -> str:
        return Path(os.path.relpath(path, self.base)).as_posix()

    def add_value(self, value: object) -> None:
        """Follow a step, or a value that it holds, to the user's functions and classes."""
        if value is None or type(value) in _PLAIN or id(value) in self.values:
            return
        self.values[id(value)] = value
        if isinstance(value, FunctionType):
            for wrapped in function_wrappers(value):
                self.add_function(wrapped)
                # An installed decorator can hold the user's own functions.
                self._add_held(wrapped)
        elif isinstance(value, MethodType):
            self.add_value(value.__func__)
            self.add_value(value.__self__)
        elif isinstance(value, staticmethod):
            self.add_value(value.__func__)
        elif isinstance(value, functools.partial):
            self.add_value((value.func, value.args, value.keywords))
        elif isinstance(value, dict):
            self.add_value((*value.keys(), *value.values()))
        elif type(value) in (tuple, list, set, frozenset):
            for item in cast(Collection[object], value):
                self.add_value(item)
        elif isinstance(value, type):
            self._add_class(value)
        else:
            own = self._add_class(type(value))
            # Objects of installed packages can be large and hold no code of the user.
            if own or isinstance(value, Adapter):
                self.add_value(getattr(value, "__dict__", None))

    def _add_class(self, cls: type[object]) -> bool:
        """Enter the class and its parents. Return whether one of them is the user's own."""
        own = False
        for parent in cls.__mro__:
            path = _class_path(parent, self.declared)
            if path is not None and self.imports.inventory.is_user_source(path):
                own = True
                if parent is cls:
                    self.classes[cls] = path
                self.enter(path)
            for method in _class_functions(parent):
                self.add_function(method)
            if path is None and parent.__module__ not in self.imports.modules:
                self.no_reuse.add(
                    f"Forge could not locate source for {parent.__qualname__}. "
                    "Import the class from a .py module to enable reuse."
                )
        return own

    def add_function(self, function: FunctionType) -> None:
        path = Path(function.__code__.co_filename).resolve()
        if path.suffix != ".py" or not self.imports.inventory.is_user_source(path):
            return
        if function in self.functions[path]:
            return
        self.functions[path].add(function)
        scope = function.__globals__
        self._add_scope(path, scope)
        declared = scope.get(DECLARED_MODULES)
        if isinstance(declared, dict):
            for module in declared.values():
                source = module_file(module)
                if source is not None:
                    self._add_scope(source, module.__dict__)
        package = scope.get("__package__")
        script = scope.get("__name__") in ("__main__", "__mp_main__")
        if script or isinstance(package, str):
            self.scopes[path] = (package if isinstance(package, str) else "", script)
        self.words.add(function.__code__.co_qualname.split(".")[0])
        self.enter(path)
        globals_used = referenced_globals(function)
        self._add_held(function)
        # The source names the other globals, but code can replace a function while it runs.
        for value in globals_used.values():
            if isinstance(value, FunctionType):
                self.add_function(value)
            elif isinstance(value, ModuleType):
                for name in function.__code__.co_names:
                    member = vars(value).get(name)
                    if isinstance(member, FunctionType):
                        self.add_function(member)

    def _add_held(self, function: FunctionType) -> None:
        for value in (function.__defaults__, function.__kwdefaults__, closure_values(function)):
            self.add_value(value)

    def _add_scope(self, path: Path, scope: dict[str, object]) -> None:
        if all(scope is not loaded for loaded in self.loaded[path]):
            self.loaded[path].append(scope)

    def enter(self, path: Path) -> None:
        if path in self.sources or path in self.other:
            return
        with path.open("rb") as file:
            if path.suffix != ".py":
                checksum = hashlib.file_digest(file, "sha256").hexdigest()
                content = None
            else:
                content = file.read()
            ctime_ns = os.fstat(file.fileno()).st_ctime_ns
        if content is None:
            self.other[path] = _DataFile(checksum, ctime_ns)
            return
        package, script = self.scopes.get(path, (self._package(path), False))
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
            # A new process imports the file, so the code under its main guard does not run.
            script=script and self.in_process,
            listed=path in self.listed,
        )
        self.sources[path] = _Source(syntax, content, ctime_ns, set())
        self.pending.extend(
            (path, index) for index in range(len(syntax.statements)) if index not in syntax.optional
        )
        # Importing a callable from a package can execute its initializers even when
        # the callable has no imports of its own.
        if package:
            for _, initializer in self._reached(package, self.imports):
                if initializer != path and initializer.name == "__init__.py":
                    self.enter(initializer)

    def _package(self, path: Path) -> str:
        names = (
            imports.inferred_package(path)
            for imports in (self.imports, self.eager_imports, self.fresh_imports, *self.scripts)
            if imports is not None
        )
        return next((name for name in names if name is not None), self.imports.package(path))

    def _reached(self, name: str, sources: ImportSources) -> tuple[tuple[str, Path], ...]:
        hits = (hit for imports in (sources, *self.scripts) for hit in imports.reached(name))
        return tuple(dict.fromkeys(hits))

    def _binding_sources(self, binding: ImportBinding, path: Path) -> ImportSources:
        fresh = self.fresh_imports
        if fresh is None or self.source_file is None or binding.name.startswith("."):
            return self.imports
        deferred = binding.deferred or (path != self.source_file and not self.loaded.get(path))
        if deferred and not self.in_process and not self.imports.in_image:
            return fresh
        sources = self.imports if deferred else self.eager_imports
        for name in _prefixes(binding.name):
            target = fresh.file(name)
            loaded = sources.modules.get(name)
            if (
                target is not None
                and target.is_relative_to(self.source_file.parent)
                and loaded is not None
                and (deferred or name not in self.declared)
            ):
                actual = vars(loaded).get("__file__", "a module without a source file")
                if not isinstance(actual, str) or Path(actual).resolve() != target:
                    raise import_conflict(
                        name, target, str(actual), separate=False, at_top=not deferred
                    )
            if deferred and (found := sources.file(name)) is not None:
                self.runtime_modules[name] = found
        return sources

    def check_yaml_reference(self) -> None:
        # A file reference can re-export a function defined elsewhere. Its eager
        # imports still have to select the right module, even if it adds no code.
        source = self.source_file
        if source is None or source in self.sources:
            return
        syntax = SourceSyntax(
            ast.parse(source.read_bytes(), filename=str(source)),
            package="",
            sources=self.eager_imports,
            script=False,
            listed=False,
        )
        for statement in syntax.statements:
            for binding in statement_uses(statement, syntax).imports:
                if not binding.deferred:
                    self._binding_sources(binding, source)

    def _follow(self, binding: ImportBinding, path: Path) -> None:
        sources = self._binding_sources(binding, path)
        relative = binding.name.startswith(".")
        hits = () if relative else self._reached(binding.name, sources)
        member = binding.name.rpartition(".")[2]
        for name, source in hits:
            if name == binding.name and binding.binding:
                self.bindings[binding.binding].add(source)
            elif binding.binding == binding.name:
                # "import a.b" makes "a" available too.
                self.bindings[name].add(source)
            self.members[name.rpartition(".")[2]].add(source)
            self.enter(source)
        if binding.member and binding.binding != member:
            self.renamed[binding.binding].add(member)
        if relative or not sources.exists(binding.name):
            # A module of the standard library can be missing on this platform.
            known = binding.name.partition(".")[0] in sys.stdlib_module_names
            # The image digest covers every module that the user's own source does not hold.
            known |= sources.in_image and not relative and not hits
            if not (binding.member or binding.optional or known or self.listed):
                self.no_reuse.add(
                    f"{self.relative(path)}:{binding.line} imports {binding.name!r}, which Forge cannot "
                    "find. List its file in code_dependencies to enable reuse."
                )
        else:
            problem = sources.problem(binding.name)
            if problem is not None:
                self.no_reuse.add(
                    f"{self.relative(path)}:{binding.line} {problem} {binding.name!r}. "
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
                    self._follow(binding, path)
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
            self._mark_whole()
            for path, source in self.sources.items():
                pending.extend(
                    (path, index)
                    for index, function in source.syntax.optional.items()
                    if index not in source.kept
                    and (self.reflection or path in self.whole or function.name in self.words)
                )

            if not pending:
                return

    def _mark_whole(self) -> None:
        """Keep every function of a module that code can look into, as with getmembers(module)."""
        pending = list(self.loose)
        while pending:
            originals = self.renamed.get(pending.pop(), set()) - self.loose
            self.loose.update(originals)
            pending.extend(originals)
        for binding, paths in self.bindings.items():
            if any(prefix in self.loose for prefix in _prefixes(binding)):
                self.whole.update(paths)
        for name in self.loose:
            package, _, member = name.rpartition(".")
            module = package.partition(".")[0]
            if (module in self.bindings or module in self.renamed) and member in self.members:
                self.whole.update(self.members[member])

    def check_classes(self) -> None:
        """Find classes that the key cannot tell from others, because it holds only their name."""
        for cls, path in self.classes.items():
            scopes = list(self.loaded[path])
            module = sys.modules.get(cls.__module__)
            if module is not None:
                scopes.append(vars(module))
            if not any(_named(scope, cls.__qualname__) is cls for scope in scopes):
                self._add_outdated(
                    f"{self.relative(path)} does not hold the class of an object under its name "
                    f"{cls.__qualname__!r}. Define the class at the top of the module, with a name "
                    "of its own, to enable reuse."
                )

    def verify(self, target: FunctionType, *, in_process: bool) -> None:
        """Compare the loaded functions with their files."""
        target_path = _function_path(target)
        contents = {path: source.content for path, source in self.sources.items()}
        # An installed package can define the function. Its source belongs to the environment.
        contents.setdefault(target_path, target_path.read_bytes())
        if in_process:
            self._check_values()
        for path, content in contents.items():
            candidates = {target} if path == target_path else set()
            if in_process and path in self.sources:
                candidates |= self._loaded_functions(path)
            changed = (
                in_process and bool(candidates or self.loaded.get(path)) and self._changed(path)
            )
            for candidate in candidates:
                found = matching_definition(
                    candidate, _compiled(path, content), in_process=in_process
                )
                if in_process and not found.current:
                    if changed:
                        refused = candidate is target or self._runs(candidate, path)
                    else:
                        held = candidate is target or candidate in self.functions[path]
                        refused = held and not found.named
                    self._check_loaded(path, refused=refused, changed=changed)
                if candidate is target and found.index is None:
                    self.no_reuse.add(
                        "Forge could not identify the step's callable definition. "
                        "Restart Python or give the callable a distinct name to enable reuse."
                    )

    def _check_values(self) -> None:
        """Find what can have left an older value in memory, apart from the user's modules."""
        started = process_started_ns()
        if started is None:
            self._add_outdated(
                "Forge could not find out when Python started, so it cannot tell whether the "
                "loaded code is older than its files. This Python process takes and offers no "
                "saved result."
            )
            return
        # A module can read a listed file when Python loads it.
        for path, data in self.other.items():
            if data.ctime_ns > started:
                self._add_outdated(f"{self.relative(path)} {_RESTART}")
        for name, changed_ns in self.imports.inventory.loaded_packages.items():
            if changed_ns > started:
                self._add_outdated(f"The editable package {name} {_RESTART}")

    def _add_outdated(self, problem: str) -> None:
        self.outdated = True
        self.no_reuse.add(problem)

    def _changed(self, path: Path) -> bool:
        """Say whether a loaded file is newer than the process. The memory can then be older."""
        source = self.sources.get(path)
        started = process_started_ns()
        if started is None:
            return False
        if source is None:  # An installed package. The environment covers it.
            return path.stat().st_ctime_ns > started
        if source.ctime_ns <= started:
            return False
        self._add_outdated(f"{self.relative(path)} {_RESTART}")
        return True

    def _runs(self, function: FunctionType, path: Path) -> bool:
        """Say whether the step runs this function rather than one of another copy of its module."""
        copies = [used.__globals__ for used in self.functions[path]]
        if not copies and len(self.loaded[path]) == 1:
            return True
        return any(function.__globals__ is copy for copy in copies)

    def _check_loaded(self, path: Path, *, refused: bool, changed: bool) -> None:
        if refused:
            raise ValueError(f"Loaded Python code has changed source; reload it: {path}")
        # Python can also load cached bytecode that another build of the same version compiled.
        advice = (
            "Restart Python"
            if changed
            else "Delete the __pycache__ folder beside it and restart Python"
        )
        self._add_outdated(
            f"Loaded code in {self.relative(path)} differs from source. {advice} to enable reuse."
        )

    def _loaded_functions(self, path: Path) -> set[FunctionType]:
        functions = set(self.functions.get(path, ()))
        kept_names = self._kept_names(self.sources[path])
        for scope in self.loaded.get(path, ()):
            for name in kept_names & scope.keys():
                value = scope[name]
                if isinstance(value, FunctionType):
                    functions.add(value)
                elif isinstance(value, type):
                    functions.update(_class_functions(value))
        return {
            function
            for function in functions
            if Path(function.__code__.co_filename).resolve() == path
        }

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

    def result(self) -> CodeTrace:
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
        for path, data in self.other.items():
            relative = self.relative(path)
            entries[relative] = {"path": relative, "sha256": data.sha256}
            files.append(TracedFile(relative, data.sha256, data.sha256, ()))
        return CodeTrace(
            digest({"files": [entries[name] for name in sorted(entries)]}),
            tuple(sorted(files, key=lambda file: file.path)),
            tuple(sorted(self.no_reuse)),
            tuple(sorted(self.warnings)),
            self.outdated,
            StepImports(self.source_file.parent, self.runtime_modules)
            if self.source_file is not None and self.in_process
            else None,
        )


def _named(scope: dict[str, object], name: str) -> object:
    first, *members = name.split(".")
    value = scope.get(first)
    for member in members:
        value = vars(value).get(member) if isinstance(value, type) else None
    return value


@lru_cache(maxsize=128)
def _compiled(path: Path, content: bytes) -> tuple[CodeType, ...]:
    module = compile(content, str(path), "exec", dont_inherit=True, optimize=sys.flags.optimize)
    return tuple(_definitions(module))


def _definitions(code: CodeType) -> Iterator[CodeType]:
    for item in code.co_consts:
        if isinstance(item, CodeType):
            yield item
            yield from _definitions(item)


def _prefixes(name: str) -> Iterator[str]:
    parts = name.split(".")
    return (".".join(parts[:end]) for end in range(1, len(parts) + 1))
