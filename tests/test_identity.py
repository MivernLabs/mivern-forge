from __future__ import annotations

import json
import platform
import subprocess
import sys
import sysconfig
from collections.abc import Callable
from functools import partial
from importlib import import_module
from importlib.machinery import EXTENSION_SUFFIXES, ModuleSpec
from importlib.util import spec_from_file_location
from pathlib import Path
from types import CodeType, FunctionType, ModuleType
from typing import cast

import pytest

from mivern_forge import Pipeline, Step
from mivern_forge.compute.records import ComputeRequest, Placement
from mivern_forge.pipeline.artifacts import digest
from mivern_forge.pipeline.identity_callable import callable_state
from mivern_forge.pipeline.identity_code import CodeTrace, callable_index, trace_code
from mivern_forge.pipeline.identity_environment import SourceInventory
from mivern_forge.pipeline.identity_keys import compute_identity


def write(root: Path, files: dict[str, str]) -> None:
    for name, source in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(source, encoding="utf-8")


def step(root: Path, *, namespace: str = "step_fixture") -> Callable[..., object]:
    path = root / "step.py"
    scope: dict[str, object] = {"__name__": namespace, "__file__": str(path)}
    exec(compile(path.read_bytes(), str(path), "exec", dont_inherit=True), scope)
    result = scope["step"]
    return cast(Callable[..., object], result)


def step_without_imports(root: Path) -> Callable[..., object]:
    """Load the step of a file whose imports cannot run on this machine."""
    path = root / "step.py"
    (code,) = (
        item
        for item in compile(path.read_bytes(), str(path), "exec", dont_inherit=True).co_consts
        if isinstance(item, CodeType)
    )
    return FunctionType(code, {"__name__": "step_fixture", "__file__": str(path)})


@pytest.fixture
def project(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Path:
    monkeypatch.setattr(sys, "dont_write_bytecode", True)
    monkeypatch.syspath_prepend(str(tmp_path))
    return tmp_path


@pytest.mark.parametrize(
    ("source", "before", "changed"),
    [
        pytest.param(
            "import trace_h\ndef step(): return trace_h.helper()\n",
            {"trace_h.py": "def helper(): return 1\n"},
            {"trace_h.py": "def helper(): return 2\n"},
            id="absolute-import",
        ),
        pytest.param(
            "def step():\n from trace_h import helper\n return helper()\n",
            {"trace_h.py": "def helper(): return 1\n"},
            {"trace_h.py": "def helper(): return 2\n"},
            id="lazy-import",
        ),
        pytest.param(
            "def step():\n from trace_pkg import helper\n return helper()\n",
            {
                "trace_pkg/__init__.py": "from .nested import helper\n",
                "trace_pkg/nested.py": "from .base import VALUE\ndef helper(): return VALUE\n",
                "trace_pkg/base.py": "VALUE = 1\n",
            },
            {"trace_pkg/base.py": "VALUE = 2\n"},
            id="transitive-relative-import",
        ),
        pytest.param(
            "def step():\n import trace_pkg.nested\n return trace_pkg.nested.VALUE\n",
            {"trace_pkg/__init__.py": "MARKER = 1\n", "trace_pkg/nested.py": "VALUE = 1\n"},
            {"trace_pkg/__init__.py": "MARKER = 2\n"},
            id="package-initializer",
        ),
        pytest.param(
            "from trace_h import Parent\nclass Child(Parent):\n"
            " def run(self): return self.value()\nstep = Child().run\n",
            {"trace_h.py": "class Parent:\n def value(self): return 1\n"},
            {"trace_h.py": "class Parent:\n def value(self): return 2\n"},
            id="bound-parent",
        ),
        pytest.param(
            "from trace_h import Base\nclass Sub(Base):\n"
            " def extra(self): return 1\nstep = Sub().run\n",
            {"trace_h.py": "class Base:\n def run(self): return self.extra()\n"},
            {
                "step.py": "from trace_h import Base\nclass Sub(Base):\n"
                " def extra(self): return 2\nstep = Sub().run\n"
            },
            id="bound-subclass",
        ),
        pytest.param(
            "from trace_h import decorate\n@decorate\ndef step(): return 1\n",
            {
                "trace_h.py": "from functools import wraps\n"
                "def decorate(f):\n @wraps(f)\n def wrapped(): return f() + 1\n return wrapped\n"
            },
            {"step.py": "from trace_h import decorate\n@decorate\ndef step(): return 2\n"},
            id="decorated",
        ),
        pytest.param(
            "def factory():\n x = 7\n def impl(): return x + 1\n return impl\nstep = factory()\n",
            {},
            {
                "step.py": "def factory():\n x = 7\n def impl(): return x + 2\n return impl\nstep = factory()\n"
            },
            id="closure",
        ),
        pytest.param(
            "def step(): return 0\ndef step(): return 1\n",
            {},
            {"step.py": "def step(): return 0\ndef step(): return 2\n"},
            id="second-definition",
        ),
        pytest.param(
            "def _C__helper(): return 1\nclass C:\n"
            " def run(self): return __helper()\nstep = C().run\n",
            {},
            {
                "step.py": "def _C__helper(): return 2\nclass C:\n"
                " def run(self): return __helper()\nstep = C().run\n"
            },
            id="mangled-name",
        ),
        pytest.param(
            "class Operand:\n def __add__(self, n):\n  changes.append(n)\n"
            "changes = []\nvalue = Operand()\ndef unused(x=value + 1): pass\n"
            "def step(): return changes\n",
            {},
            {
                "step.py": "class Operand:\n def __add__(self, n):\n  changes.append(n)\n"
                "changes = []\nvalue = Operand()\ndef unused(x=value + 2): pass\n"
                "def step(): return changes\n"
            },
            id="default-operator",
        ),
        pytest.param(
            "from typing import TYPE_CHECKING\n"
            "from trace_h import ENABLED as TYPE_CHECKING\n"
            "if TYPE_CHECKING:\n from trace_h import helper\ndef step(): return helper()\n",
            {"trace_h.py": "ENABLED = True\ndef helper(): return 1\n"},
            {"trace_h.py": "ENABLED = True\ndef helper(): return 2\n"},
            id="rebound-typing",
        ),
        pytest.param(
            "if __name__ == '__main__':\n from trace_h import helper\n"
            "def step(): return helper()\n",
            {"trace_h.py": "def helper(): return 1\n"},
            {"trace_h.py": "def helper(): return 2\n"},
            id="main-guard",
        ),
        pytest.param(
            "import trace_h\nfrom trace_registry import handlers\ndef step(): return handlers['one']()\n",
            {
                "trace_registry.py": "handlers = {}\ndef register(f):\n handlers['one'] = f\n return f\n",
                "trace_h.py": "from trace_registry import register\n@register\ndef impl(): return 1\n",
            },
            {
                "trace_h.py": "from trace_registry import register\n@register\ndef impl(): return 2\n"
            },
            id="registration",
        ),
        pytest.param(
            "import trace_h, trace_target\ndef step(): return trace_target.impl()\n",
            {
                "trace_h.py": "import trace_target\ntrace_target.impl = lambda: 1\n",
                "trace_target.py": "def impl(): return 0\n",
            },
            {"trace_h.py": "import trace_target\ntrace_target.impl = lambda: 2\n"},
            id="replacement",
        ),
        pytest.param(
            "def step(x=1): return x\n",
            {},
            {"step.py": "def step(x=2): return x\n"},
            id="default-value",
        ),
        pytest.param(
            "def step():\n import trace_h\n import trace_target\n return 3\n",
            {"trace_h.py": "", "trace_target.py": ""},
            {"step.py": "def step():\n import trace_target\n import trace_h\n return 3\n"},
            id="import-order",
        ),
        pytest.param(
            "VAL = 1\nVAL = 2\ndef step(): return VAL\n",
            {},
            {"step.py": "VAL = 2\nVAL = 1\ndef step(): return VAL\n"},
            id="assignment-order",
        ),
        pytest.param(
            "def step():\n from trace_pkg import x\n return x()\n",
            {
                "trace_pkg/__init__.py": "from .a import x\nfrom .b import x\n",
                "trace_pkg/a.py": "def x(): return 1\n",
                "trace_pkg/b.py": "def x(): return 2\n",
            },
            {"trace_pkg/__init__.py": "from .b import x\nfrom .a import x\n"},
            id="re-export-order",
        ),
        pytest.param(
            "import inspect\nimport trace_pkg.nested\ndef step(): return inspect.getmembers(trace_pkg.nested)\n",
            {"trace_pkg/__init__.py": "", "trace_pkg/nested.py": "def hidden(): return 1\n"},
            {"trace_pkg/nested.py": "def hidden(): return 2\n"},
            id="module-escape",
        ),
        pytest.param(
            "import inspect\nimport trace_pkg\ndef step(): return inspect.getmembers(trace_pkg.nested)\n",
            {
                "trace_pkg/__init__.py": "from . import nested\n",
                "trace_pkg/nested.py": "def hidden(): return 1\n",
            },
            {"trace_pkg/nested.py": "def hidden(): return 2\n"},
            id="module-escape-attribute",
        ),
        pytest.param(
            "import inspect\nimport trace_pkg.nested\ndef step(): return inspect.getmembers(trace_pkg)\n",
            {"trace_pkg/__init__.py": "def hidden(): return 1\n", "trace_pkg/nested.py": ""},
            {"trace_pkg/__init__.py": "def hidden(): return 2\n"},
            id="module-escape-parent",
        ),
        pytest.param(
            "import inspect\nfrom trace_pkg import left as right\n"
            "def step(): return inspect.getmembers(right)\n",
            {
                "trace_pkg/__init__.py": "import trace_h as left\n",
                "trace_h.py": "def hidden(): return 1\n",
            },
            {"trace_h.py": "def hidden(): return 2\n"},
            id="module-escape-renamed",
        ),
        pytest.param(
            "def step():\n from trace_ns.inner.nested import helper\n return helper()\n",
            {
                "trace_ns/inner/nested.py": "from .base import helper\n",
                "trace_ns/inner/base.py": "def helper(): return 1\n",
            },
            {"trace_ns/inner/base.py": "def helper(): return 2\n"},
            id="namespace-package",
        ),
        pytest.param(
            "import inspect\nfrom trace_pkg import left as right\n"
            "def step(): return inspect.getmembers(right.nested)\n",
            {
                "trace_pkg/__init__.py": "import trace_target as left\n",
                "trace_target/__init__.py": "from . import nested\n",
                "trace_target/nested.py": "def hidden(): return 1\n",
            },
            {"trace_target/nested.py": "def hidden(): return 2\n"},
            id="module-escape-renamed-attribute",
        ),
        pytest.param(
            "def step():\n from importlib import import_module as load\n return load('trace_h').helper()\n",
            {"trace_h.py": "def helper(): return 1\n"},
            {"trace_h.py": "def helper(): return 2\n"},
            id="literal-import",
        ),
    ],
)
def test_identity_code_trace(
    project: Path,
    monkeypatch: pytest.MonkeyPatch,
    source: str,
    before: dict[str, str],
    changed: dict[str, str],
) -> None:
    write(project, {"step.py": source, **before})
    # Imports that actually execute are discarded between the two versions.
    namespace = "__main__" if "if __name__" in source else "step_fixture"
    with monkeypatch.context() as loaded:
        for name in {*before, *changed}:
            module = name.split("/")[0].removesuffix(".py")
            if module.startswith("trace_"):
                loaded.delitem(sys.modules, module, raising=False)
        try:
            function = step(project, namespace=namespace)
            first, first_index = trace_code(function, base_dir=project), callable_index(function)
        finally:
            for name in tuple(sys.modules):
                if name.startswith("trace_"):
                    sys.modules.pop(name)
    write(project, changed)
    try:
        function = step(project, namespace=namespace)
        second, second_index = trace_code(function, base_dir=project), callable_index(function)
    finally:
        for name in tuple(sys.modules):
            if name.startswith("trace_"):
                sys.modules.pop(name)
    assert first.code_sha256 != second.code_sha256
    assert first_index is not None
    assert first_index == second_index


def test_identity_code_trace_ignores_unused_functions_and_formatting(project: Path) -> None:
    source = (
        '"""Mentions ignored."""\n'
        "from pathlib import Path\nfrom typing import TYPE_CHECKING\n"
        "if TYPE_CHECKING:\n import static_types\n"
        "else:\n from trace_else import X\n"
        "def step():\n if TYPE_CHECKING:\n  import static_types\n return X\n"
        "def ignored(x: list[Path] | None = None): return mutual()\n"
        "def mutual(): return ignored() or 5\n"
    )
    write(project, {"step.py": source, "static_types.py": "N = 1\n", "trace_else.py": "X = 3\n"})
    try:
        first = trace_code(step(project), base_dir=project)
        assert [item.path for item in first.files] == ["step.py", "trace_else.py"]
        write(
            project,
            {
                "step.py": "# comment\n\n" + source.replace("or 5", "or 6"),
                "static_types.py": "N = 2\n",
            },
        )
        second = trace_code(step(project), base_dir=project)
        assert first.code_sha256 == second.code_sha256
        assert first.files[0].source_sha256 != second.files[0].source_sha256
        assert second.files[0].definitions == ("step",)
    finally:
        sys.modules.pop("trace_else", None)


@pytest.mark.parametrize(
    "source",
    [
        "def step(model): return model.eval(), model.exec('SELECT 1'), model.run_path()\n",
        "import typing as t\nif t.TYPE_CHECKING:\n import trace_absent\ndef step(): pass\n",
        "from typing import TYPE_CHECKING as TC\nif TC:\n import trace_absent\ndef step(): pass\n",
        "import importlib\ntry:\n importlib.import_module('trace_absent')\n"
        "except ImportError: pass\ndef step(): pass\n",
        "try:\n import trace_absent\nexcept* ImportError: pass\ndef step(): pass\n",
    ],
    ids=["methods", "typing-module", "typing-alias", "import-module", "exception-group"],
)
def test_identity_code_trace_keeps_reuse(project: Path, source: str) -> None:
    write(project, {"step.py": source})
    trace = trace_code(step_without_imports(project), base_dir=project, execution="new-process")
    assert trace.reusable, trace.no_reuse


def test_identity_code_trace_package_module_named_like_the_library(project: Path) -> None:
    write(
        project,
        {
            "trace_pkg/__init__.py": "",
            "trace_pkg/step.py": "def step():\n import antigravity\n",
            "trace_pkg/antigravity.py": "",
        },
    )
    try:
        function = import_module("trace_pkg.step").step
        trace = trace_code(function, base_dir=project, execution="new-process")
    finally:
        for name in ("trace_pkg", "trace_pkg.step"):
            sys.modules.pop(name, None)
    assert trace.reusable, trace.no_reuse
    assert [file.path for file in trace.files] == ["trace_pkg/__init__.py", "trace_pkg/step.py"]


def test_identity_code_trace_starts_at_the_wrapped_function(project: Path) -> None:
    sibling = "def value(): return 1\n"
    write(
        project,
        {
            "tools/trace_decorator.py": "from functools import wraps\n"
            "def decorate(f):\n @wraps(f)\n def wrapped(): return f()\n return wrapped\n",
            "tools/trace_sibling.py": sibling,
            "steps/trace_sibling.py": sibling,
            "steps/step.py": "import sys\nsys.path.append('tools')\n"
            "from trace_decorator import decorate\n"
            "@decorate\ndef step():\n from trace_sibling import value\n return value()\n",
        },
    )
    program = """
from pathlib import Path
from step import step
from mivern_forge.pipeline.identity_code import trace_code
trace = trace_code(step, base_dir=Path.cwd())
assert trace.reusable, trace.no_reuse
print([file.path for file in trace.files])
"""
    program = f"import sys\nsys.path.insert(0, 'steps')\n{program}"
    files = ["steps/step.py", "steps/trace_sibling.py", "tools/trace_decorator.py"]
    assert child(project, program).strip() == str(files)


@pytest.mark.parametrize(
    "held",
    [
        "trace_h.helper",
        "partial(trace_h.helper, 1)",
        "trace_h.Plain().run",
        "trace_h.Plain",
        "{'items': [trace_h.Plain()]}",
        "trace_h.Data()",
        "trace_h.Kind.ONE",
    ],
)
@pytest.mark.parametrize("place", ["attribute", "default", "closure"])
def test_identity_code_trace_follows_held_values(project: Path, held: str, place: str) -> None:
    helper = (
        "from dataclasses import dataclass\nfrom enum import Enum\n"
        "def helper(x=0): return 1\n"
        "class Plain:\n def run(self): return 1\n"
        "@dataclass\nclass Data:\n def run(self): return 1\n"
        "class Kind(Enum):\n ONE = 1\n"
    )
    write(
        project,
        {
            # The step's file does not import the helper itself.
            "step.py": "from mivern_forge.adapters.base import Adapter\n"
            "class Held(Adapter):\n def __init__(self, value): self.value = value\n"
            " def configuration(self): return {}\n def step(self): return self.value\n"
            "def attribute(value): return Held(value).step\n"
            "def default(value):\n def step(value=value): return value\n return step\n"
            "def closure(value):\n def step(): return value\n return step\n"
            "step = None\n",
            "trace_h.py": helper,
        },
    )
    path = project / "step.py"
    scope: dict[str, object] = {"__name__": "step_fixture", "__file__": str(path)}
    exec(compile(path.read_bytes(), str(path), "exec", dont_inherit=True), scope)
    try:
        value = eval(held, {"trace_h": import_module("trace_h"), "partial": partial})
        function = cast(Callable[[object], Callable[..., object]], scope[place])(value)
        trace = trace_code(function, base_dir=project, execution="new-process")
    finally:
        sys.modules.pop("trace_h", None)
    assert trace.reusable, trace.no_reuse
    assert [file.path for file in trace.files] == ["step.py", "trace_h.py"]


def test_identity_code_trace_starts_at_the_class_of_a_method(project: Path) -> None:
    write(
        project,
        {
            "library/trace_base.py": "class Base:\n def run(self): return self.work()\n",
            "library/trace_sibling.py": "",
            "steps/step.py": "from trace_base import Base\nclass Own(Base):\n"
            " def work(self):\n  import trace_sibling\nstep = Own().run\n",
            "steps/trace_sibling.py": "",
        },
    )
    with pytest.MonkeyPatch.context() as patch:
        patch.syspath_prepend(str(project / "library"))
        patch.syspath_prepend(str(project / "steps"))
        try:
            trace = trace_code(step(project / "steps"), base_dir=project, execution="new-process")
        finally:
            sys.modules.pop("trace_base", None)
    assert trace.reusable, trace.no_reuse
    assert [file.path for file in trace.files] == [
        "library/trace_base.py",
        "steps/step.py",
        "steps/trace_sibling.py",
    ]


def test_identity_code_trace_installed_parent_class(project: Path) -> None:
    site = project / "site"
    distribution(site, "trace_base", "1", record="trace_base.py,sha256=abc,3\n")
    own = project / "own"
    write(site, {"trace_base.py": "class Base:\n def run(self): return self.work()\n"})
    write(
        own,
        {
            "step.py": "from trace_base import Base\nclass Own(Base):\n def work(self):\n"
            "  import trace_sibling\nstep = Own().run\n",
            "trace_sibling.py": "",
        },
    )
    inventory = SourceInventory(own, search_path=[str(site)])
    with pytest.MonkeyPatch.context() as patch:
        patch.syspath_prepend(str(site))
        try:
            function = step(own)
            trace = trace_code(function, base_dir=own, execution="new-process", inventory=inventory)
        finally:
            sys.modules.pop("trace_base", None)
    assert trace.reusable, trace.no_reuse
    assert [file.path for file in trace.files] == ["step.py", "trace_sibling.py"]
    assert callable_index(function) == 0


def test_identity_code_trace_editable_finder(
    project: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write(
        project,
        {
            "step.py": "def step():\n import trace_editable.inner\n",
            "python/trace_editable/inner.py": "N = 1\n",
        },
    )

    class Finder:
        @classmethod
        def find_spec(cls, name: str, path: object, target: object = None) -> ModuleSpec | None:
            if name == "trace_editable":
                return ModuleSpec(name, None, is_package=True)
            if name == "trace_editable.inner":
                return spec_from_file_location(name, project / "python/trace_editable/inner.py")
            return None

    # Setuptools gives the module of its finder a name of this form.
    Finder.__module__ = "__editable___trace_finder"
    monkeypatch.setattr(sys, "meta_path", [*sys.meta_path, Finder])
    trace = trace_code(step(project), base_dir=project, execution="new-process")
    assert trace.reusable, trace.no_reuse
    assert [file.path for file in trace.files] == ["python/trace_editable/inner.py", "step.py"]


def test_identity_code_trace_same_line_lambdas(project: Path) -> None:
    path = project / "step.py"
    # Python 3.12.3 compiles two equal lambdas on one line into one code object.
    write(project, {"step.py": "left, right = (lambda: 1), (lambda: 2)\n"})
    scope: dict[str, object] = {}
    exec(compile(path.read_bytes(), str(path), "exec", dont_inherit=True), scope)
    functions = [cast(FunctionType, scope[name]) for name in ("left", "right")]
    # The file is the same, and the callable index separates the functions.
    left, right = (trace_code(function, base_dir=project) for function in functions)
    assert left.code_sha256 == right.code_sha256
    assert [callable_index(function) for function in functions] == [0, 1]


def test_identity_code_digest_is_portable(project: Path) -> None:
    source = (
        '"""Docstrings count."""\nfrom importlib import import_module\n'
        "def step(value: int | None = None):\n"
        "    return {**import_module('trace_h').DEFAULTS, 'value': value, 'bytes': b'\\x01'}\n"
        "def unused(): return 1\n"
    )
    original = project / "original"
    write(
        original,
        {
            "pipeline/step.py": source,
            "pipeline/trace_h.py": "DEFAULTS = {'x': 1j}\n",
            "defaults.yaml": "tag: portable\n",
        },
    )
    moved = original.rename(project / "moved")

    def key(root: Path) -> str:
        trace = trace_code(
            step(root / "pipeline"),
            base_dir=root / "pipeline",
            code_dependencies=(Path("../defaults.yaml"),),
            execution="new-process",
        )
        assert trace.reusable, trace.no_reuse
        assert [entry.path for entry in trace.files] == [
            "../defaults.yaml",
            "step.py",
            "trace_h.py",
        ]
        return trace.code_sha256

    expected = "40418e69869cf502e31542b721a0e4d6ecba5aae9cab7e2e248a6265566a3c2c"
    assert key(moved) == expected
    assert key(moved.rename(original)) == expected


@pytest.mark.parametrize(
    "body",
    [
        "import importlib as lib\ndef step(name): return lib.import_module(name)\n",
        "from importlib import import_module as load\ndef step(name): return load(name)\n",
        "from builtins import __import__ as load\ndef step(name): return load(name)\n",
        "import importlib\nload = importlib.import_module\ndef step(name): return load(name)\n",
        "from runpy import run_path as run\ndef step(path): return run(path)\n",
        "def step(code): return eval(code)\n",
        "from importlib.util import spec_from_file_location as find\n"
        "def step(path): return find('name', path)\n",
        "import importlib.machinery\n"
        "def step(path): return importlib.machinery.SourceFileLoader('name', path)\n",
    ],
)
def test_identity_dynamic_code(project: Path, body: str) -> None:
    write(
        project,
        {
            "step.py": body,
            "script.py": "import trace_helper\nif __name__ == '__main__': print(trace_helper.N)\n",
            "trace_helper.py": "N = 1\n",
        },
    )
    function = step(project)
    blocked = trace_code(function, base_dir=project, execution="new-process")
    assert not blocked.reusable
    assert len(blocked.no_reuse) == 1
    assert "step.py:" in blocked.no_reuse[0] and "code_dependencies" in blocked.no_reuse[0]

    def with_dependency() -> CodeTrace:
        return trace_code(
            function,
            base_dir=project,
            code_dependencies=(Path("script.py"),),
            execution="new-process",
        )

    included = with_dependency()
    assert included.reusable, included.no_reuse
    assert [item.path for item in included.files] == ["script.py", "step.py", "trace_helper.py"]
    write(project, {"trace_helper.py": "N = 2\n"})
    changed = with_dependency()
    assert changed.reusable and changed.code_sha256 != included.code_sha256
    write(project, {"script.py": "import trace_helper\nprint(trace_helper.N + 1)\n"})
    assert with_dependency().code_sha256 != changed.code_sha256


def test_identity_dynamic_code_follows_listed_files(project: Path) -> None:
    write(
        project,
        {
            "step.py": "def step(): pass\n",
            "trace_model.py": "",
            "scripts/train.py": "import trace_model, statistics\n",
            "scripts/trace_model.py": "from trace_parts import one\n",
            "scripts/trace_parts/one.py": "from . import two\n",
            "scripts/trace_parts/two.py": "",
            "scripts/statistics.py": "",
            "trace_ns/step.py": "def step(): pass\n",
            "trace_ns/sibling.py": "",
            "trace_ns/inner/worker.py": "from . import base\nfrom .. import sibling\n",
            "trace_ns/inner/base.py": "",
        },
    )
    function = step(project)

    def files(path: str) -> list[str]:
        trace = trace_code(
            function, base_dir=project, code_dependencies=(Path(path),), execution="new-process"
        )
        assert trace.reusable, trace.no_reuse
        return [file.path for file in trace.files]

    assert files("scripts/train.py") == [
        "scripts/statistics.py",
        "scripts/trace_model.py",
        "scripts/trace_parts/one.py",
        "scripts/trace_parts/two.py",
        "scripts/train.py",
        "step.py",
        "trace_model.py",
    ]
    namespace = ["trace_ns/inner/base.py", "trace_ns/inner/worker.py", "trace_ns/sibling.py"]
    assert files("trace_ns/inner/worker.py") == ["step.py", *namespace]
    # The folder of the step is an import root inside the namespace package.
    function = step(project / "trace_ns")
    assert files("trace_ns/inner/worker.py") == [*namespace, "trace_ns/step.py"]


def test_identity_missing_imports(project: Path) -> None:
    optional = "try:\n import trace_absent\nexcept ImportError: pass\n"
    write(
        project,
        {
            "step.py": f"{optional}import winreg_or_not, sys\ndef step(): pass\n".replace(
                "winreg_or_not", "winreg" if sys.platform != "win32" else "pwd"
            ),
            "required.py": "def load():\n    import trace_absent\n\n\nload()\n",
            "relative.py": "from . import trace_absent\n",
        },
    )
    function = step_without_imports(project)

    def trace(*listed: str, start: str = "step.py") -> CodeTrace:
        return trace_code(
            function,
            base_dir=project,
            starting_files=(Path(start),),
            code_dependencies=tuple(map(Path, listed)),
            execution="new-process",
        )

    assert trace().reusable
    blocked = trace(start="required.py")
    assert blocked.no_reuse == (
        "required.py:2 imports 'trace_absent', which Forge cannot find. "
        "List its file in code_dependencies to enable reuse.",
    )
    assert not trace(start="relative.py").reusable
    assert trace("required.py", start="required.py").reusable
    before = trace().code_sha256
    write(project, {"trace_absent.py": "N = 1\n"})
    assert trace().code_sha256 != before


@pytest.mark.parametrize("form", ["module", "extension"])
def test_g4_controller_packages_do_not_change_a_step_in_an_image(project: Path, form: str) -> None:
    own = project / "own"
    write(
        own,
        {
            "step.py": "def step():\n import trace_gpu\n import trace_own\n",
            "trace_own.py": "import trace_gpu\ndef unused(x: trace_gpu.Tensor): pass\n",
        },
    )
    site = project / "site"
    site.mkdir()

    def trace(*search: Path, image: bool = True) -> CodeTrace:
        return trace_code(
            step(own),
            base_dir=own,
            execution="image" if image else "new-process",
            inventory=SourceInventory(own, search_path=[str(own), *map(str, search)]),
        )

    absent = trace()
    assert absent.reusable
    assert not trace(image=False).reusable
    installed = {
        "module": "trace_gpu.py",
        "extension": f"trace_gpu{EXTENSION_SUFFIXES[0]}",
    }[form]
    distribution(site, "trace_gpu", "1", record=f"{installed},,\n")
    present = trace(site)
    assert present.reusable
    assert present.code_sha256 == absent.code_sha256

    # The user's own file decides, also next to an installed module of the same name.
    write(own, {"trace_gpu.py": "N = 1\n"})
    first = trace(site)
    assert first.reusable
    assert first.code_sha256 == trace().code_sha256 != absent.code_sha256
    write(own, {"trace_gpu.py": "N = 2\n"})
    assert trace(site).code_sha256 != first.code_sha256


def test_identity_dynamic_code_process_warning(project: Path) -> None:
    write(
        project, {"step.py": "from subprocess import run as start\ndef step(): start(['tool'])\n"}
    )
    trace = trace_code(step(project), base_dir=project, execution="new-process")
    assert trace.reusable
    assert trace.warnings == (
        "step.py:2 starts a process with start. List any scripts it runs in code_dependencies.",
    )


def child(folder: Path, program: str, *options: str) -> str:
    finished = subprocess.run(
        [sys.executable, "-B", *options, "-c", program],
        cwd=folder,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert finished.returncode == 0, (finished.stdout, finished.stderr)
    return finished.stdout


def test_identity_stale_module(project: Path) -> None:
    write(
        project,
        {
            "step.py": "import trace_stale\ndef step(): return trace_stale.N\n",
            "trace_stale.py": "N = 1\n",
        },
    )
    check = """
import json, os
from pathlib import Path
from step import step
from mivern_forge.pipeline.identity_code import trace_code

path = Path('trace_stale.py')
before = path.stat()
path.write_text('N = 2\\n')
os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))
assert path.stat().st_mtime_ns == before.st_mtime_ns
trace = trace_code(step, base_dir=Path.cwd())
fresh = trace_code(step, base_dir=Path.cwd(), execution='new-process')
print(json.dumps([step(), trace.reusable, trace.no_reuse, fresh.reusable, fresh.code_sha256]))
"""
    value, reusable, reasons, fresh, key = json.loads(child(project, check))
    assert value == 1 and not reusable and fresh
    assert "trace_stale.py changed after Python started. Restart Python to enable reuse." in reasons
    restarted = """
import json
from pathlib import Path
from step import step
from mivern_forge.pipeline.identity_code import trace_code
trace = trace_code(step, base_dir=Path.cwd())
print(json.dumps([step(), trace.reusable, trace.code_sha256]))
"""
    assert json.loads(child(project, restarted)) == [2, True, key]


def test_identity_stale_module_inherits_process_start_on_fork(project: Path) -> None:
    write(
        project,
        {
            "step.py": "import trace_stale\ndef step(): return trace_stale.N\n",
            "trace_stale.py": "N = 1\n",
        },
    )
    program = """
import json
import os
import time
from pathlib import Path

from step import step

Path('trace_stale.py').write_text('N = 2\\n')
time.sleep(0.05)
pid = os.fork()
if pid:
    _, status = os.waitpid(pid, 0)
    raise SystemExit(os.waitstatus_to_exitcode(status))
from mivern_forge.pipeline.identity_code import trace_code
trace = trace_code(step, base_dir=Path.cwd())
print(json.dumps([step(), trace.reusable, trace.no_reuse]))
"""
    value, reusable, reasons = json.loads(child(project, program))
    assert value == 1 and not reusable
    assert "trace_stale.py changed after Python started. Restart Python to enable reuse." in reasons


def distribution(
    root: Path,
    name: str,
    version: str,
    *,
    origin: dict[str, object] | None = None,
    record: str = "",
) -> None:
    directory = root / f"{name}-1.dist-info"
    write(directory, {"METADATA": f"Name: {name}\nVersion: {version}\n", "RECORD": record})
    if origin is not None:
        write(directory, {"direct_url.json": json.dumps(origin)})
    # From Python 3.12, importlib.metadata lists only the files that exist.
    for line in record.splitlines():
        installed = root / line.split(",")[0]
        if not installed.exists():
            write(installed.parent, {installed.name: ""})


def test_identity_environment(project: Path) -> None:
    site = project / "site"
    later = project / "later"
    own = project / "own"
    library = project / "fork"
    write(library, {"logic.py": "VALUE = 1\n", ".gitignore": "ignored.txt\n"})
    subprocess.run(["git", "init", "-q", str(library)], check=True, timeout=5)
    write(own, {"step.py": "def step(): return 1\ndef unused(): return 2\n", "uv.lock": "one\n"})
    distribution(site, "ordinary_demo", "1")
    distribution(later, "ordinary.demo", "9")
    distribution(
        site, "fork", "1", origin={"url": library.as_uri(), "dir_info": {"editable": True}}
    )
    distribution(
        site, "mivern_forge", "1", origin={"url": library.as_uri(), "dir_info": {"editable": True}}
    )
    distribution(site, "own", "1", origin={"url": own.as_uri(), "dir_info": {"editable": True}})
    git_origin: dict[str, object] = {
        "url": "https://example.invalid/fixture",
        "vcs_info": {"vcs": "git", "commit_id": "a"},
    }
    distribution(site, "from_git", "1", origin=git_origin)
    distribution(
        site,
        "archive",
        "1",
        origin={
            "url": "https://example.invalid/fixture.tar.gz",
            "archive_info": {"hashes": {"sha256": "abc"}},
        },
    )
    distribution(
        site,
        "local_folder",
        "1",
        origin={"url": own.as_uri(), "dir_info": {}},
        record="local_folder.py,sha256=abc,3\n",
    )
    url_origin: dict[str, object] = {"url": "https://example.invalid/u.whl", "archive_info": {}}
    url_record = "url.py,sha256=abc,3\n"
    distribution(site, "url", "1", origin=url_origin, record=url_record)

    def inventory() -> SourceInventory:
        return SourceInventory(own, search_path=[str(site), str(later)])

    def environment_key() -> str:
        return inventory().environment.sha256

    packages = inventory().environment
    rows = {item.name: item for item in packages.packages}
    assert rows["ordinary-demo"].version == "1"
    assert rows["own"].origin is None
    assert rows["mivern-forge"].origin is not None
    assert rows["from-git"].origin == "a" and rows["archive"].origin == "abc"
    assert rows["local-folder"].origin is not None
    assert rows["url"].origin is not None
    assert packages.as_dict() == {
        "python": [sys.implementation.name, platform.python_version(), sys.flags.optimize],
        "system": [sys.platform, platform.machine()],
        "packages": [[entry.name, entry.version, entry.origin] for entry in rows.values()],
    }
    assert packages.sha256 == digest(packages.as_dict())
    with pytest.raises(ValueError, match="Install required package"):
        inventory().require(("missing-dist",))
    inventory().require(("Ordinary_Demo",))
    first = environment_key()
    # The script starts with the path of one machine's Python.
    script = "../../../bin/url,sha256=def,3\n"
    distribution(site, "url", "1", origin=url_origin, record=url_record + script)
    first_code = trace_code(step(own), base_dir=own, inventory=inventory()).code_sha256
    write(own, {"uv.lock": "two\n", "step.py": "def step(): return 1\ndef unused(): return 9\n"})
    write(library, {"ignored.txt": "ignored by Git"})
    assert trace_code(step(own), base_dir=own, inventory=inventory()).code_sha256 == first_code
    assert environment_key() == first
    distribution(site, "ordinary_demo", "2")
    upgraded = environment_key()
    assert upgraded != first
    write(library, {"logic.py": "VALUE = 2\n"})
    edited = environment_key()
    assert upgraded != edited
    git_origin["vcs_info"] = {"vcs": "git", "commit_id": "b"}
    distribution(site, "from_git", "1", origin=git_origin)
    assert edited != environment_key()

    program = f"""
from pathlib import Path
from mivern_forge.pipeline.identity_environment import SourceInventory
print(SourceInventory(Path({str(own)!r}), search_path=[{str(site)!r}]).environment.sha256)
"""
    normal = child(project, program)
    optimized = child(project, program, "-O")
    assert normal != optimized


def test_identity_environment_in_a_repository_of_another_user(
    project: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    subprocess.run(["git", "init", "-q", str(project)], check=True, timeout=5)
    refused = subprocess.CompletedProcess([], 128, b"", b"fatal: detected dubious ownership")
    monkeypatch.setattr(subprocess, "run", lambda *args, **options: refused)
    library = project / "library"
    write(library, {"logic.py": "VALUE = 1\n"})
    origin: dict[str, object] = {"url": library.as_uri(), "dir_info": {"editable": True}}
    distribution(project / "site", "library", "1", origin=origin)

    def key() -> str:
        inventory = SourceInventory(project / "own", search_path=[str(project / "site")])
        return inventory.environment.sha256

    first = key()
    write(library, {"logic.py": "VALUE = 2\n"})
    assert key() != first


def test_identity_environment_covers_unusual_installs(project: Path) -> None:
    site, library = project / "site", project / "fork"
    write(
        library,
        {
            "docs/v1/page.md": "one\n",
            "vendor/.keep": "",
            ".gitignore": "scratch/\n",
            "scratch/trace_h.py": "N = 1\n",
            "logic.py": "",
        },
    )
    (library / "docs/latest").symlink_to("v1", target_is_directory=True)
    (library / "broken").symlink_to("absent")
    write(library, {".conda/conda-meta/history": "", ".conda/lib/a.py": ""})
    (library / ".conda/lib64").symlink_to("lib", target_is_directory=True)
    editable: dict[str, object] = {"url": library.as_uri(), "dir_info": {"editable": True}}
    distribution(site, "mivern_forge", "1", origin=editable)
    # Conda records the build folder and leaves out the hashes.
    built: dict[str, object] = {"url": "file:///croot/numpy", "dir_info": {}}
    distribution(site, "numpy", "2", origin=built, record="numpy/__init__.py,,\n")

    def inventory() -> SourceInventory:
        return SourceInventory(library / "scratch", search_path=[str(site)])

    def origins() -> dict[str, str | None]:
        return {item.name: item.origin for item in inventory().environment.packages}

    plain = origins()
    assert plain["numpy"] is None and plain["mivern-forge"] is not None
    write(library, {".conda/lib/a.py": "changed = 1\n"})
    assert origins() == plain

    # An empty submodule folder is one entry of the index without a repository of its own.
    subprocess.run(["git", "init", "-q", str(library)], check=True, timeout=5)
    commit = "160000," + "1" * 40 + ",vendor"
    (library / "vendor/.keep").unlink()
    subprocess.run(
        ["git", "-C", str(library), "update-index", "--add", "--cacheinfo", commit],
        check=True,
        timeout=5,
    )
    tracked = origins()
    assert tracked["mivern-forge"] is not None
    (library / "docs/latest").unlink()
    (library / "docs/latest").symlink_to("..", target_is_directory=True)
    assert origins() != tracked

    # Each file belongs to the package's digest or to the code of the step.
    assert not inventory().is_user_source(library / "logic.py")
    assert inventory().is_user_source(library / "scratch/trace_h.py")


def test_compute_identity_leaves_placement_out() -> None:
    request = ComputeRequest(gpus_per_node=2, device_type="h100")
    expected = {"world_size": 2, "device_type": "h100", "precision": None}
    assert compute_identity(request) == expected
    placed = request.model_copy(
        update={"placement": Placement(region="other"), "cpu": 2.0, "max_duration": 90.0}
    )
    assert compute_identity(placed) == expected
    for change in ({"nodes": 2}, {"device_type": "a100-80gb"}, {"precision": "bf16"}):
        assert compute_identity(request.model_copy(update=change)) != expected
    assert compute_identity(ComputeRequest()) == {
        "world_size": 1,
        "device_type": "cpu",
        "precision": None,
    }


def test_identity_environment_skips_an_installation_without_a_readable_name(
    project: Path,
) -> None:
    site = project / "site"
    distribution(site, "whole", "1")
    for name, content in (("garbled", b"\xff\xfe"), ("empty", b"")):
        folder = site / f"{name}-1.dist-info"
        folder.mkdir()
        (folder / "METADATA").write_bytes(content)
    (site / "leftover-1.dist-info").mkdir()
    environment = SourceInventory(project, search_path=[str(site)]).environment
    assert [package.name for package in environment.packages] == ["whole"]


def bundle(site: Path, folder: str, *names: str) -> Path:
    """Install a package that carries version 9 of the named packages in a folder of its own."""
    record = "outer/__init__.py,,\n"
    for name in names:
        distribution(site / folder, name, "9", record=f"{name}.py,,\n")
        rows = f"{folder}/{name}.py", f"{folder}/{name}-1.dist-info/METADATA"
        record += "".join(f'"{row}",,\n' if "," in row else f"{row},,\n" for row in rows)
    write(site / "outer-1.dist-info", {"METADATA": "Name: outer\nVersion: 1\n", "RECORD": record})
    write(site / "outer", {"__init__.py": ""})
    return site / folder


def environment_of(project: Path, *search: Path) -> SourceInventory:
    return SourceInventory(project, search_path=[str(path) for path in search])


@pytest.mark.parametrize("folder", ["outer/vendored", "outer/a,b"])
def test_identity_environment_leaves_out_bundled_packages(project: Path, folder: str) -> None:
    site = project / "site"
    bundled = bundle(site, folder, "inner", "same")
    distribution(site, "same", "9")
    before = environment_of(project, site).environment
    assert {package.name for package in before.packages} == {"outer", "same"}
    for search in ((site, bundled), (bundled, site)):
        after = environment_of(project, *search)
        assert after.environment == before
        assert not after.is_user_source(bundled / "inner.py")
        with pytest.raises(ValueError, match="Install required package 'inner'"):
            after.require(("inner",))


def test_identity_environment_counts_a_bundled_package_that_hides_an_installed_one(
    project: Path,
) -> None:
    site = project / "site"
    bundled = bundle(site, "outer/vendored", "older", "from_git", "copy_from_git")
    git: dict[str, object] = {"vcs_info": {"vcs": "git", "commit_id": "a"}}
    distribution(site, "older", "1")
    # Nothing reads the origin of a hidden installation with another version.
    (site / "older-1.dist-info/direct_url.json").write_bytes(b"\xff")
    distribution(site, "from_git", "9", origin=git)
    distribution(site, "copy_from_git", "9")
    write(bundled / "copy_from_git-1.dist-info", {"direct_url.json": json.dumps(git)})

    def rows(*search: Path) -> dict[str, tuple[str, str | None]]:
        packages = environment_of(project, *search).environment.packages
        return {package.name: (package.version, package.origin) for package in packages}

    # Python now runs the copies.
    hidden = rows(bundled, site)
    assert hidden["older"] == ("9", None) and hidden["from-git"] == ("9", None)
    assert hidden["copy-from-git"] == ("9", "a")
    (site / "older-1.dist-info/direct_url.json").unlink()
    installed = rows(site, bundled)
    assert installed == rows(site)
    assert installed["older"] == ("1", None) and installed["from-git"] == ("9", "a")
    assert installed["copy-from-git"] == ("9", None)


def test_identity_keeps_an_installation_that_a_copy_hides_out_of_the_user_source(
    project: Path,
) -> None:
    site, second = project / "site", project / "second"
    bundled = bundle(site, "outer/vendored", "same")
    distribution(second, "same", "9", record="same.py,,\n")
    inventory = environment_of(project, bundled, site, second)
    assert inventory.environment == environment_of(project, site, second).environment
    assert not inventory.is_user_source(second / "same.py")


def test_identity_environment_counts_a_nested_package_that_no_other_lists(project: Path) -> None:
    site = project / "site"
    bundled = bundle(site, "outer/vendored", "inner")
    distribution(bundled, "neighbor", "1", record="neighbor.py,,\n")
    # A damaged record says nothing about the package's files.
    distribution(site, "damaged", "1")
    (site / "damaged-1.dist-info/RECORD").write_bytes(b"\xff\xfe")
    inventory = environment_of(project, site, bundled)
    names = [package.name for package in inventory.environment.packages]
    assert names == ["damaged", "neighbor", "outer"]
    inventory.require(("neighbor",))
    assert not inventory.is_user_source(bundled / "neighbor.py")


@pytest.mark.parametrize("content", ["{", "[]", '{"dir_info": {"editable": true}}'])
def test_identity_environment_names_a_package_with_damaged_metadata(
    project: Path, content: str
) -> None:
    site = project / "site"
    distribution(site, "broken", "1")
    write(site / "broken-1.dist-info", {"direct_url.json": content})
    with pytest.raises(ValueError, match="installed package broken is damaged. Reinstall"):
        _ = SourceInventory(project, search_path=[str(site)]).environment


_DECORATORS = """
from functools import wraps
from inspect import signature

def timer(f):
    @wraps(f)
    def call(*args, **kwargs): return f(*args, **kwargs)
    return call

def again(f):
    @wraps(f)
    def call(*args, **kwargs): return f(*args, **kwargs)
    return call

def retry(times=2, errors=(OSError,)):
    def decorate(f):
        @wraps(f)
        def call(*args, **kwargs):
            for _ in range(times):
                try: return f(*args, **kwargs)
                except errors: pass
        return call
    return decorate

def scaled(factor):
    def decorate(f):
        @wraps(f)
        def call(*args, _factor=factor, **kwargs): return _factor * f(*args, **kwargs)
        return call
    return decorate

def held(setting):
    def decorate(f):
        @wraps(f)
        def call(*args, **kwargs): return setting, f(*args, **kwargs)
        return call
    return decorate

def positional(setting):
    def decorate(f):
        @wraps(f)
        def call(value, extra=setting): return extra, f(value)
        return call
    return decorate

def hidden_default(setting):
    def decorate(f):
        @wraps(f)
        def call(value, *, extra=setting): return extra, f(value)
        call.__signature__ = signature(f)
        del call.__wrapped__
        return call
    return decorate

def by_attribute(f):
    @wraps(f)
    def call(value): return call.__wrapped__(value)
    return call

def adding(number):
    def step(value: int) -> int: return value + number
    return step

def factory(f):
    def step(value: int) -> int: return f(value)
    return step

def looping(f):
    def call(value, left=1): return call(value, left - 1) if left else f(value)
    @wraps(f)
    def outer(value): return call(value)
    return outer
"""
_WRAPPED = {
    "timer": "timer(one)",
    "other-decorator": "again(one)",
    "other-function": "timer(two)",
    "stacked": "timer(retry()(one))",
    "stacked-in-other-order": "retry()(timer(one))",
    "setting": "retry(3)(one)",
    "error-class": "retry(errors=(KeyError,))(one)",
    "single-class": "retry(errors=OSError)(one)",
    "class-as-text": "retry(errors='builtins:OSError')(one)",
    "wrapper-default": "scaled(2)(one)",
    "other-wrapper-default": "scaled(3)(one)",
    "tuple": "held(((1,),))(one)",
    "list-in-tuple": "held(([1],))(one)",
    "tagged-tuple-as-dict": "held({'tuple': [{'tuple': [{'value': 1}]}]})(one)",
    "dict": "held({'a': 1, 'b': 2})(one)",
    "dict-in-other-order": "held({'b': 2, 'a': 1})(one)",
    "dict-with-number-key": "held({1: 1})(one)",
    "dict-with-text-key": "held({'1': 1})(one)",
    "infinity": "held(float('inf'))(one)",
    "infinity-as-text": "held('inf')(one)",
    "true": "held(True)(one)",
    "one": "held(1)(one)",
    "positional-default": "positional(((1,),))(one)",
    "list-in-positional-default": "positional(([1],))(one)",
    "classes-in-default": "positional((OSError,))(one)",
    "text-in-default": "positional(('x',))(one)",
    "hidden-default": "hidden_default(1)(one)",
    "other-hidden-default": "hidden_default(2)(one)",
    "by-attribute": "by_attribute(adding(1))",
    "other-by-attribute": "by_attribute(adding(2))",
    "functions-in-a-list": "held([one])(one)",
    "one-list-twice": "held([[1]] * 2)(one)",
    "two-equal-lists": "held([[1], [1]])(one)",
    "list-in-itself": "held(CYCLE)(one)",
    "public-path-default": "timer(with_path)",
    "static-method": "vars(First)['still']",
    "factory": "factory(one)",
    "other-factory": "factory(two)",
    "recursive": "looping(one)",
    "class-method": "First.make",
    "class-method-of-other-class": "Second.make",
    "decorated-method": "First(1).run",
    "decorated-method-of-other-object": "First(2).run",
}


def test_identity_tells_wrapped_functions_apart(project: Path) -> None:
    write(
        project,
        {
            "trace_h.py": _DECORATORS,
            "step.py": "from pathlib import Path\nfrom trace_h import *\n"
            "def one(value: int, path: Path = Path('x')) -> int: return 1\n"
            "def two(value: int, path: Path = Path('x')) -> int: return 2\n"
            "def with_path(value: int, path: Path = Path('y')) -> int: return 1\n"
            "CYCLE = []\nCYCLE.append(CYCLE)\n"
            "class First:\n"
            " @staticmethod\n def still(value: int) -> int: return value\n"
            " def __init__(self, number): self.number = number\n"
            " @classmethod\n def make(cls, value: int) -> int: return value\n"
            " @timer\n def run(self, value: int) -> int: return self.number\n"
            "class Second(First): pass\n"
            f"STEPS = {{{', '.join(f'{name!r}: {code}' for name, code in _WRAPPED.items())}}}\n"
            "def step(): pass\n",
        },
    )

    def states() -> dict[str, str]:
        scope = step(project).__globals__
        inventory = SourceInventory(project)
        return {
            name: digest(callable_state(function, inventory))
            for name, function in scope["STEPS"].items()
        }

    try:
        first = states()
        sys.modules.pop("trace_h")
        assert states() == first
    finally:
        sys.modules.pop("trace_h", None)
    assert len(set(first.values())) == len(_WRAPPED), first


@pytest.mark.parametrize(
    ("code", "message"),
    [
        ("partial(one, 1)", "not an object of type partial"),
        ("cache(one)", "not an object of type _lru_cache_wrapper"),
        ("Call()", "not an object of type Call"),
        ("held(Call())(one)", "one uses 'extra', which has the type Call"),
        ("held([{1}])(one)", "one uses 'extra', which has the type set"),
        ("held(Model(n=1))(one)", "one uses 'extra', which has the type Model"),
        ("factory(Model.model_construct(n=Call()))", "factory.<locals>.run uses 'setting'"),
        ("typed", "typed uses the default value of 'call', which has the type Call"),
        ("held(eval('lambda: 1'))(one)", "one uses <lambda>, which has no .py file"),
        ("Owner(one).run", "Owner.run uses the attribute 'f', which has the type function"),
        ("Owner({'f': [1, one]}).run", r"the attribute 'f'\['f'\]\[1\], .* type function"),
        ("defaulted(Model(n=1))(one)", "one uses the default value of 'extra', .* type Model"),
        ("defaulted({'a'})(one)", "one uses the default value of 'extra', .* type set"),
        ("Slots().run", "Slots.run uses an object without __dict__, which has the type Slots"),
        ("classmethod(one)", "not an object of type classmethod"),
        ("default", "default uses the default value of 'f', which has the type function"),
    ],
)
def test_identity_names_what_a_step_function_cannot_hold(
    project: Path, code: str, message: str
) -> None:
    write(
        project,
        {
            "step.py": "from functools import cache, partial, wraps\n"
            "from pydantic import BaseModel\n"
            "class Model(BaseModel): n: int\n"
            "def one(value: int) -> int: return 1\n"
            "class Call:\n def __call__(self, value: int) -> int: return 1\n"
            "class Owner:\n def __init__(self, f): self.f = f\n"
            " def run(self, value: int) -> int: return self.f(value)\n"
            "def factory(setting):\n def run(value: int) -> int: return setting.n(value)\n"
            " return run\n"
            "class Slots:\n __slots__ = ()\n def run(self, value: int) -> int: return 1\n"
            "def typed(value: int, call: Call = Call()) -> int: return call(value)\n"
            "def default(value: int, f=one) -> int: return f(value)\n"
            "def defaulted(setting):\n def decorate(f):\n  @wraps(f)\n"
            "  def call(value, *, extra=setting): return extra, f(value)\n  return call\n"
            " return decorate\n"
            "def held(extra):\n def decorate(f):\n  @wraps(f)\n"
            "  def call(*args): return extra, f(*args)\n  return call\n return decorate\n"
            f"step = {code}\n"
        },
    )
    pipeline = Pipeline("x", [Step("one", step(project), {"value": 1})], base_dir=project)
    with pytest.raises(ValueError, match=message) as raised:
        pipeline.plan(project / "runs")
    assert "Write a plain function that calls " in str(raised.value)
    assert "validation error" not in str(raised.value)


def test_identity_says_that_a_decorator_hides_the_parameters(project: Path) -> None:
    write(
        project,
        {
            "step.py": "def hide(f):\n def call(*args, **kwargs): return f(*args, **kwargs)\n"
            " return call\n@hide\ndef step(value: int) -> int: return value\n"
        },
    )
    pipeline = Pipeline("x", [Step("one", step(project), {"value": 1})], base_dir=project)
    with pytest.raises(ValueError, match="must use functools.wraps"):
        pipeline.plan(project / "runs")


def test_identity_linked_file_of_the_standard_library_is_not_user_source(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    library, settings, project = (tmp_path / name for name in ("library", "etc", "project"))
    for folder in (library, settings, project):
        folder.mkdir()
        (folder / "code.py").write_text("")
    (library / "sitecustomize.py").symlink_to(settings / "code.py")
    (project / "linked.py").symlink_to(project / "code.py")
    monkeypatch.setattr(sysconfig, "get_path", lambda kind: str(library))
    for name, file in (("first", library / "sitecustomize.py"), ("second", project / "linked.py")):
        module = ModuleType(name)
        module.__file__ = str(file)
        monkeypatch.setitem(sys.modules, name, module)
    inventory = SourceInventory(project, search_path=[])
    assert not inventory.is_user_source((settings / "code.py").resolve())
    assert inventory.is_user_source((project / "code.py").resolve())
