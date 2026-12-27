"""The source statements and import uses that enter a code trace."""

from __future__ import annotations

import ast
import builtins
import re
from collections import Counter
from collections.abc import Collection, Sequence
from dataclasses import dataclass, replace
from decimal import Decimal

from pydantic import JsonValue

from mivern_forge.pipeline.identity_imports import ImportSources, absolute_import

Function = ast.FunctionDef | ast.AsyncFunctionDef
_WORD = re.compile(r"[^\W\d]\w*")
_PRIVATE = re.compile(r"_\w+__\w")
_DYNAMIC = {
    "eval",
    "exec",
    "__import__",
    "builtins.eval",
    "builtins.exec",
    "builtins.__import__",
    "runpy.run_module",
    "runpy.run_path",
    "importlib.util.spec_from_file_location",
    "importlib.machinery.SourceFileLoader",
}
_REFLECTION = {
    "sys.modules",
    *(
        prefix + name
        for prefix in ("", "builtins.")
        for name in ("globals", "locals", "vars", "dir")
    ),
}
_PROCESS = {
    "subprocess.run",
    "subprocess.Popen",
    "subprocess.call",
    "subprocess.check_call",
    "subprocess.check_output",
    "subprocess.getoutput",
    "subprocess.getstatusoutput",
    "asyncio.create_subprocess_exec",
    "asyncio.create_subprocess_shell",
    "os.system",
    "os.popen",
    "os.fork",
    "os.forkpty",
    "pty.spawn",
    "multiprocessing.Process",
}
_QUIET = (
    ast.Attribute,
    ast.Subscript,
    ast.Slice,
    ast.BinOp,
    ast.UnaryOp,
    ast.BoolOp,
    ast.Compare,
    ast.Tuple,
    ast.List,
    ast.Set,
    ast.Dict,
    ast.Constant,
    ast.Name,
    ast.expr_context,
    ast.operator,
    ast.unaryop,
    ast.boolop,
    ast.cmpop,
)


def encode_syntax(value: object) -> JsonValue:
    if isinstance(value, ast.Constant):
        constant: object = value.value
        try:
            spelling = repr(constant)
        except ValueError:
            if type(constant) is not int:
                raise
            # Decimal converts an integer exactly without Python's int-to-string digit limit.
            # Keep the same spelling used by plans made with a higher limit.
            spelling = str(Decimal(constant))
        return ["Constant", type(constant).__name__, spelling]
    if isinstance(value, ast.AST):
        fields = {
            name: encode_syntax(child)
            for name, child in ast.iter_fields(value)
            if child is not None
            and child != []
            and name not in {"ctx", "kind", "type_comment"}
            and not (name == "is_lazy" and child == 0)
        }
        return [type(value).__name__, fields]
    if isinstance(value, list):
        return [encode_syntax(item) for item in value]
    if value is None or isinstance(value, (str, int, float)):
        return value
    raise ValueError(f"Cannot encode Python syntax field {type(value).__name__}.")


def _dotted(node: ast.AST) -> str:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        base = _dotted(node.value)
        return f"{base}.{node.attr}" if base else ""
    return ""


def _bound_name(node: ast.AST) -> str | None:
    if isinstance(node, ast.Name) and isinstance(node.ctx, (ast.Store, ast.Del)):
        return node.id
    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.ExceptHandler)):
        return node.name
    if isinstance(node, (ast.MatchAs, ast.MatchStar)):
        return node.name
    if isinstance(node, ast.MatchMapping):
        return node.rest
    if isinstance(node, ast.arg):
        return node.arg
    return None


@dataclass(frozen=True)
class ImportBinding:
    name: str
    binding: str
    member: bool = False
    # The code goes on without the module, so a missing one is not a problem.
    optional: bool = False
    line: int = 0
    # The import runs when a function is called, not when Python loads the file.
    deferred: bool = False


def _imports(node: ast.Import | ast.ImportFrom, package: str) -> tuple[ImportBinding, ...]:
    if isinstance(node, ast.Import):
        return tuple(ImportBinding(alias.name, alias.asname or alias.name) for alias in node.names)
    base = absolute_import(node.module or "", node.level, package)
    if base is None:
        return (ImportBinding("." * node.level + (node.module or ""), ""),)
    return (
        ImportBinding(base, ""),
        *(ImportBinding(f"{base}.{a.name}", a.asname or a.name, True) for a in node.names),
    )


class SourceSyntax:
    def __init__(
        self,
        tree: ast.Module,
        *,
        package: str,
        sources: ImportSources,
        script: bool,
        listed: bool,
    ) -> None:
        self.package = package
        self.aliases: dict[str, set[str]] = {}
        bindings: Counter[str] = Counter()
        foreign = set(dir(builtins))
        rebound: set[str] = set()
        typing_guards: dict[str, str] = {}
        lazy_annotations = False
        for node in ast.walk(tree):
            name = _bound_name(node)
            if name is not None:
                bindings[name] += 1
                rebound.add(name)
            if not isinstance(node, (ast.Import, ast.ImportFrom)):
                continue
            for alias in node.names:
                name = alias.asname or alias.name.split(".")[0]
                bindings[name] += 1
                if isinstance(node, ast.ImportFrom):
                    module = absolute_import(node.module or "", node.level, package)
                else:
                    module = alias.name
                if module is not None and sources.is_external(module):
                    foreign.add(name)
                else:
                    rebound.add(name)
                if node not in tree.body:
                    continue
                if module == "typing" and isinstance(node, ast.Import):
                    typing_guards[f"{name}.TYPE_CHECKING"] = name
                elif module == "typing" and alias.name == "TYPE_CHECKING":
                    typing_guards[name] = name
                lazy_annotations |= module == "__future__" and name == "annotations"
            for binding in _imports(node, package):
                if binding.binding:
                    self.aliases.setdefault(binding.binding, set()).add(binding.name)
        foreign -= rebound
        if bindings["*"]:
            foreign.clear()

        if not listed:
            skipped = {test for test, name in typing_guards.items() if bindings[name] == 1}
            _ImportGuards(skipped, not script and not bindings["__name__"]).visit(tree)

        self.docstring = _docstring(tree)
        self.statements: list[ast.stmt] = []
        self.optional: dict[int, Function] = {}
        for statement in tree.body:
            if (
                not listed
                and isinstance(statement, (ast.FunctionDef, ast.AsyncFunctionDef))
                and _plain(statement, foreign, lazy_annotations)
            ):
                self.optional[len(self.statements)] = statement
            self.statements.append(statement)


class _ImportGuards(ast.NodeTransformer):
    def __init__(self, skipped: Collection[str], skip_main: bool) -> None:
        self.skipped = skipped
        self.skip_main = skip_main

    def visit_If(self, node: ast.If) -> ast.If:
        if _dotted(node.test) in self.skipped or (self.skip_main and _main_guard(node.test)):
            node.body = []
        self.generic_visit(node)
        return node


def _main_guard(node: ast.expr) -> bool:
    return (
        isinstance(node, ast.Compare)
        and len(node.ops) == 1
        and isinstance(node.ops[0], ast.Eq)
        and _dotted(node.left) == "__name__"
        and isinstance(node.comparators[0], ast.Constant)
        and node.comparators[0].value == "__main__"
    )


def _plain(node: Function, foreign: Collection[str], lazy: bool) -> bool:
    if node.decorator_list or _PRIVATE.match(node.name) or node.name.startswith("__"):
        return False
    if getattr(node, "type_params", ()):
        return False
    args = node.args
    expressions = [*args.defaults, *(expr for expr in args.kw_defaults if expr is not None)]
    if not lazy:
        annotations = [
            arg.annotation
            for arg in [*args.posonlyargs, *args.args, *args.kwonlyargs, args.vararg, args.kwarg]
            if arg is not None
        ]
        expressions.extend(expr for expr in [*annotations, node.returns] if expr is not None)
    return all(_quiet(expr, foreign) for expr in expressions)


def _quiet(node: ast.expr, foreign: Collection[str]) -> bool:
    if isinstance(node, (ast.Name, ast.Constant)):
        return True
    if isinstance(node, (ast.Tuple, ast.List)):
        return all(_quiet(item, foreign) for item in node.elts)
    return all(
        isinstance(child, _QUIET) and (not isinstance(child, ast.Name) or child.id in foreign)
        for child in ast.walk(node)
    )


def _docstring(node: ast.AST) -> ast.expr | None:
    if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
        if node.body and isinstance(node.body[0], ast.Expr):
            value = node.body[0].value
            if isinstance(value, ast.Constant) and isinstance(value.value, str):
                return value
    return None


@dataclass(frozen=True)
class CodeNotice:
    line: int
    call: str


@dataclass
class StatementUses:
    words: set[str]
    loose: set[str]
    imports: list[ImportBinding]
    dynamic: list[CodeNotice]
    processes: list[CodeNotice]
    reflection: bool = False


def statement_uses(statement: ast.stmt, source: SourceSyntax) -> StatementUses:
    nodes = list(ast.walk(statement))
    docs = {source.docstring, *(_docstring(node) for node in nodes)}
    dotted_bases = {node.value for node in nodes if isinstance(node, ast.Attribute)}
    direct_calls = {node.func for node in nodes if isinstance(node, ast.Call)}
    optional = _optional_imports(nodes)
    bodies: list[ast.AST] = []
    for node in nodes:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            bodies.extend(node.body)
        elif isinstance(node, ast.Lambda):
            bodies.append(node.body)
    deferred = {child for body in bodies for child in ast.walk(body)}
    uses = StatementUses(set(), set(), [], [], [])
    for node in nodes:
        bound = _bound_name(node)
        if bound:
            uses.words.add(bound)
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            uses.imports.extend(
                replace(
                    binding, optional=node in optional, line=node.lineno, deferred=node in deferred
                )
                for binding in _imports(node, source.package)
            )
            for alias in node.names:
                uses.words.update(_WORD.findall(alias.name))
                if alias.asname:
                    uses.words.add(alias.asname)
        elif isinstance(node, (ast.Name, ast.Attribute)):
            name = node.id if isinstance(node, ast.Name) else node.attr
            uses.words.add(name)
            qualified = _dotted(node)
            if qualified and node not in dotted_bases:
                uses.loose.add(qualified)
            targets = _aliases(qualified, source.aliases)
            if (
                node not in direct_calls
                and isinstance(node.ctx, ast.Load)
                and targets & {"importlib.import_module", *_DYNAMIC}
            ):
                uses.dynamic.append(CodeNotice(node.lineno, qualified))
                uses.reflection = True
            uses.reflection |= bool(
                name in {"__dict__", "__globals__", "f_globals"} or targets & _REFLECTION
            )
        elif isinstance(node, ast.Constant) and node not in docs and isinstance(node.value, str):
            uses.words.update(_WORD.findall(node.value))
        elif isinstance(node, (ast.Global, ast.Nonlocal)):
            uses.words.update(node.names)
        elif isinstance(node, ast.Call):
            _call_uses(
                node,
                uses,
                source.aliases,
                loose=node not in dotted_bases,
                optional=node in optional,
                deferred=node in deferred,
            )
    return uses


def _optional_imports(nodes: Sequence[ast.AST]) -> set[ast.AST]:
    """Find imports in a try block that handles a missing module."""
    return {
        child
        for node in nodes
        if isinstance(node, (ast.Try, ast.TryStar))
        and any(_handles_import_error(h) for h in node.handlers)
        for statement in node.body
        for child in ast.walk(statement)
    }


def _handles_import_error(handler: ast.ExceptHandler) -> bool:
    if handler.type is None:
        return True
    caught = handler.type.elts if isinstance(handler.type, ast.Tuple) else [handler.type]
    names = {"ImportError", "ModuleNotFoundError", "Exception", "BaseException"}
    return any(_dotted(item) in names for item in caught)


def _aliases(name: str, aliases: dict[str, set[str]]) -> set[str]:
    targets = {name}
    parts = name.split(".")
    for end in range(1, len(parts) + 1):
        binding, tail = ".".join(parts[:end]), parts[end:]
        targets.update(".".join([origin, *tail]) for origin in aliases.get(binding, ()))
    return targets


def _string_argument(
    args: Sequence[ast.expr], keywords: Sequence[ast.keyword], index: int, name: str
) -> str | None:
    node = (
        args[index]
        if len(args) > index
        else next((item.value for item in keywords if item.arg == name), None)
    )
    return node.value if isinstance(node, ast.Constant) and isinstance(node.value, str) else None


def _call_uses(
    node: ast.Call,
    uses: StatementUses,
    aliases: dict[str, set[str]],
    *,
    loose: bool,
    optional: bool,
    deferred: bool,
) -> None:
    name = _dotted(node.func)
    targets = _aliases(name, aliases)
    if "importlib.import_module" in targets:
        module = _string_argument(node.args, node.keywords, 0, "name")
        if module and module.startswith("."):
            package = _string_argument(node.args, node.keywords, 1, "package")
            module = absolute_import(
                module.lstrip("."), len(module) - len(module.lstrip(".")), package or ""
            )
        if module:
            binding = module if loose else ""
            uses.imports.append(
                ImportBinding(
                    module, binding, optional=optional, line=node.lineno, deferred=deferred
                )
            )
            if loose:
                uses.loose.add(module)
        else:
            uses.dynamic.append(CodeNotice(node.lineno, name))
            uses.reflection = True
    if targets & _DYNAMIC:
        uses.dynamic.append(CodeNotice(node.lineno, name))
        uses.reflection = True
    if targets & {"getattr", "builtins.getattr"}:
        uses.reflection |= _string_argument(node.args, node.keywords, 1, "name") is None
    if targets & _PROCESS or any(
        target.startswith(("os.exec", "os.spawn", "os.posix_spawn")) for target in targets
    ):
        uses.processes.append(CodeNotice(node.lineno, name))
