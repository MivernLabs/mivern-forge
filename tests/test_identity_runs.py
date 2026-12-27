"""What makes a step of a real run execute again. Each command is a new Python process."""

from __future__ import annotations

import inspect
import json
import os
import sqlite3
import subprocess
import sys
from collections.abc import Callable
from contextlib import closing
from pathlib import Path
from types import FunctionType

import pytest
import yaml
from forge_state_fixture import version_1_workspace

from mivern_forge import Workspace
from mivern_forge.config import load_pipeline
from mivern_forge.explanation import StepExplanation, explain_step
from mivern_forge.pipeline import identity_callable, identity_code
from mivern_forge.pipeline.identity_environment import SourceInventory
from mivern_forge.pipeline.provenance import read_provenance
from mivern_forge.preview import StepPreview

TESTS = Path(__file__).resolve().parent
_HELPER = "OFFSET = 1\n\n\ndef add(value: int) -> int:\n    return value + OFFSET\n"
_STEPS = """
from helper import add


def count(value: int) -> int:
    return add(value)


def unused() -> int:
    return 1
"""


class Project:
    def __init__(self, folder: Path) -> None:
        self.root = folder / "project"
        self.workspace = folder / "runs"
        self.packages = folder / "packages"
        self.root.mkdir()
        self.write("helper.py", _HELPER)
        self.write("steps.py", _STEPS)
        self.package("1")
        self.declare()

    def write(self, name: str, content: str) -> None:
        (self.root / name).write_text(content, encoding="utf-8")

    def edit(self, name: str, old: str, new: str) -> None:
        content = (self.root / name).read_text(encoding="utf-8")
        assert old in content
        self.write(name, content.replace(old, new))

    def package(self, version: str) -> None:
        folder = self.packages / "fixture_demo-1.dist-info"
        folder.mkdir(parents=True, exist_ok=True)
        (folder / "METADATA").write_text(f"Name: fixture-demo\nVersion: {version}\n")

    def declare(self, **step: object) -> None:
        count = {"operation": {"python": "./steps.py:count"}, "inputs": {"value": 1}}
        self.pipeline({"count": {**count, "cache": "reuse", **step}})

    def pipeline(self, steps: dict[str, object], **document: object) -> None:
        document = {"apiVersion": "mivern.forge/v1", "kind": "Pipeline", "name": "x", **document}
        self.write("pipeline.yaml", yaml.safe_dump({**document, "steps": steps}))

    def forge(self, *args: str, code: int = 0) -> subprocess.CompletedProcess[str]:
        return self._python("-m", "mivern_forge", *args, code=code)

    def python(self, program: str) -> str:
        return self._python("-c", program).stdout

    def _python(self, *args: str, code: int = 0) -> subprocess.CompletedProcess[str]:
        path = os.pathsep.join(map(str, (self.root, self.packages, TESTS)))
        completed = subprocess.run(
            [sys.executable, "-B", *args],
            cwd=self.root,
            env={**os.environ, "PYTHONPATH": path},
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert completed.returncode == code, (completed.stdout, completed.stderr)
        return completed

    def run(self, run_id: str, *options: str, code: int = 0) -> str:
        """Run the pipeline and return what it wrote to stderr."""
        arguments = ("run", "pipeline.yaml", "--workspace", str(self.workspace))
        return self.forge(*arguments, "--run-id", run_id, *options, code=code).stderr

    def plan(self) -> tuple[StepPreview, str]:
        planned = self.forge("plan", "pipeline.yaml", "--workspace", str(self.workspace))
        preview = json.loads(planned.stdout)["reuse_preview"]["count"]
        return StepPreview.model_validate(preview), planned.stderr

    def events(self, run_id: str, step: str = "count") -> list[str]:
        return [event.event for event in Workspace(self.workspace).logs(run_id, step=step)]

    def explain(self, run_id: str) -> StepExplanation:
        return explain_step(Workspace(self.workspace), run_id, "count")


@pytest.fixture
def project(tmp_path: Path) -> Project:
    return Project(tmp_path)


@pytest.mark.parametrize("decorated", [False, True])
def test_step_with_long_integer_literal_runs_and_reuses(
    project: Project, decorated: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    decorator = _WRAPPED + "\n@decorate\n" if decorated else ""
    literal = "0x1" + "0" * 5000
    project.write(
        "steps.py",
        f"{decorator}def count(value: int) -> int:\n    return ({literal}).bit_length() + value\n",
    )
    args = ("plan", "pipeline.yaml", "--workspace", str(project.workspace))
    with monkeypatch.context() as patch:
        patch.setenv("PYTHONINTMAXSTRDIGITS", "0")
        unlimited = json.loads(project.forge(*args).stdout)
    monkeypatch.setenv("PYTHONINTMAXSTRDIGITS", "4300")
    limited = json.loads(project.forge(*args).stdout)
    assert limited["plan_key"] == unlimited["plan_key"]
    assert limited["reuse_preview"]["count"]["task_key"] is not None
    assert limited["reuse_preview"] == unlimited["reuse_preview"]
    for run_id in ("first", "second"):
        assert (
            project.python(
                "from mivern_forge.config import load_pipeline\n"
                "pipeline = load_pipeline('pipeline.yaml')\n"
                f"print(pipeline.run('../runs', run_id={run_id!r})['count'].value)"
            )
            == "20002\n"
        )
    assert project.events("second") == ["reused"]


_WRAPPED = """
from functools import wraps

def decorate(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        return fn(*args, **kwargs)
    return wrapper
"""

_CAPTURED = (
    _WRAPPED
    + """
from helper import add

def closure(value):
    def count() -> int:
        return add(value)
    return count

def nested(value):
    def helper() -> int:
        return add(value)
    def count() -> int:
        return helper()
    return count

class ClassCell:
    @classmethod
    def count(cls) -> str:
        return __class__.__name__

def cell(unset):
    captured = None
    def count() -> None:
        return captured
    if unset:
        del captured
    return count

closed = closure(1)
inner = nested(2)
wrapped = decorate(closed)
method = ClassCell.count
none = cell(False)
empty = cell(True)
"""
)


def test_closure_inspection_preserves_plan_and_task_keys(
    project: Project, monkeypatch: pytest.MonkeyPatch
) -> None:
    project.write("steps.py", _CAPTURED)
    project.pipeline(
        {
            name: {"operation": {"python": f"./steps.py:{name}"}, "cache": "reuse"}
            for name in ("closed", "inner", "wrapped", "method", "none")
        }
    )
    current = load_pipeline(project.root / "pipeline.yaml").plan(project.workspace)

    def old_nonlocals(function: FunctionType) -> dict[str, object]:
        return dict(inspect.getclosurevars(function).nonlocals)

    def old_globals(function: FunctionType) -> dict[str, object]:
        return dict(inspect.getclosurevars(function).globals)

    with monkeypatch.context() as patch:
        patch.setattr(identity_code, "closure_values", old_nonlocals)
        patch.setattr(identity_callable, "closure_values", old_nonlocals)
        patch.setattr(identity_code, "referenced_globals", old_globals)
        baseline = load_pipeline(project.root / "pipeline.yaml").plan(project.workspace)
        project.pipeline({"empty": {"operation": {"python": "./steps.py:empty"}}})
        with pytest.raises(ValueError, match="Cell is empty"):
            load_pipeline(project.root / "pipeline.yaml").plan(project.workspace)

    assert current.key == baseline.key
    assert {step.name: step.task_key({}) for step in current.steps} == {
        step.name: step.task_key({}) for step in baseline.steps
    }
    with pytest.raises(ValueError, match="Cell is empty"):
        load_pipeline(project.root / "pipeline.yaml").plan(project.workspace)


def _move(project: Project) -> None:
    project.root = project.root.rename(project.root.with_name("moved"))


@pytest.mark.parametrize(
    ("change", "changed_part"),
    [
        (lambda p: p.edit("helper.py", "value + OFFSET", "value - OFFSET"), "code_sha256"),
        (lambda p: p.edit("helper.py", "OFFSET = 1", "OFFSET = 2"), "code_sha256"),
        (lambda p: p.edit("steps.py", "return 1", "return 2"), None),
        (lambda p: p.edit("steps.py", "def count", "# A comment.\n\n\ndef count"), None),
        (lambda p: p.package("2"), "environment_sha256"),
        (_move, None),
        (lambda p: p.declare(replay_safe=True), None),
    ],
    ids=["helper", "constant", "unused", "comment", "package", "moved", "replay-safe"],
)
def test_identity_decides_what_a_new_run_reuses(
    project: Project, change: Callable[[Project], None], changed_part: str | None
) -> None:
    project.run("first")
    assert project.events("first") == ["started", "succeeded"]
    first = Workspace(project.workspace).run("first")
    assert first.identity_version == 2
    assert first.steps["count"].result is not None and first.steps["count"].result.reusable

    change(project)
    preview, _ = project.plan()
    project.run("second")
    explained = project.explain("second")
    if changed_part is None:
        assert preview.reason == "verified_saved_result"
        assert project.events("second") == ["reused"]
        assert explained.task_key == explained.previous_task_key == preview.task_key
        return
    assert preview.reason == "no_saved_result"
    assert project.events("second") == ["started", "succeeded"]
    assert explained.changed_parts == (changed_part,)
    changes = explained.source_files if changed_part == "code_sha256" else explained.packages
    assert changes is not None
    expected = "helper.py" if changed_part == "code_sha256" else "fixture-demo"
    assert [Path(item.name).name for item in changes] == [expected]


def test_identity_replay_safe_changes_only_the_plan_key(project: Project) -> None:
    project.run("run")
    project.declare(replay_safe=True)
    error = project.run("run", code=1)
    assert "Run ID already belongs to a different semantic plan; use a new run ID" in error
    project.run("other")
    first, second = (Workspace(project.workspace).run(name) for name in ("run", "other"))
    assert first.plan_key != second.plan_key
    assert first.steps["count"].task_key == second.steps["count"].task_key
    assert project.explain("other").changed_parts == ("replay_safe",)


def test_identity_result_of_uncertain_code_stays_in_its_run(project: Project) -> None:
    project.write(
        "steps.py",
        "from importlib import import_module\n\n\n"
        "def count(value: int, name: str = 'helper') -> int:\n"
        "    return import_module(name).add(value)\n",
    )
    preview, shown = project.plan()
    assert (preview.status, preview.reason) == ("runs", "code_uncertain")
    (problem,) = preview.problems
    assert "steps.py:5" in problem and "code_dependencies" in problem
    assert f"forge: Step count always runs. {problem}" in shown

    project.run("first")
    saved = Workspace(project.workspace).run("first").steps["count"].result
    assert saved is not None and saved.reusable is False
    # The run's own result still completes it.
    project.run("first", "--resume")
    assert project.events("first") == ["not-reusable", "started", "succeeded", "reused"]
    project.run("second")
    assert project.events("second") == ["not-reusable", "started", "succeeded"]
    explained = project.explain("second")
    assert explained.problems == (problem,) and explained.changed_parts == ()
    assert "did not look for results of other runs" in explained.reason
    output = project.forge("explain", "second", "count", "--workspace", str(project.workspace))
    assert f"\n  {problem}\n" in output.stdout

    project.declare(code_dependencies=["helper.py"])
    preview, shown = project.plan()
    assert preview.problems == () and "always runs" not in shown
    # The listed file changed the code of the step, so it runs once more.
    project.run("third")
    project.run("fourth")
    assert project.events("fourth") == ["reused"]
    project.edit("helper.py", "OFFSET = 1", "OFFSET = 2")
    project.run("fifth")
    assert project.events("fifth") == ["started", "succeeded"]


def test_identity_warns_about_a_started_process(project: Project) -> None:
    project.write(
        "steps.py",
        "import subprocess\n\n\ndef count(value: int) -> int:\n"
        "    subprocess.run(['true'], check=True)\n    return value\n",
    )
    preview, shown = project.plan()
    (warning,) = preview.warnings
    assert "steps.py:5 starts a process" in warning
    assert f"forge: Warning for step count. {warning}" in shown
    project.run("first")
    project.run("second")
    assert project.events("second") == ["warning", "reused"]
    explained = project.explain("second")
    assert explained.decision == "reused" and explained.warnings == (warning,)


def _function(name: str, function: str = "count", *, module: str = "steps") -> str:
    """Run a function of a module in a run of the given name, and print its result."""
    return (
        "from pathlib import Path\n"
        "from mivern_forge import Pipeline, Step\n"
        f"import {module} as steps\n"
        "{edit}"
        f"pipeline = Pipeline('x', [Step('count', steps.{function}, cache='reuse')])\n"
        f"print(pipeline.run('../runs', run_id={name!r})['count'].value)\n"
    )


def test_identity_tells_installed_functions_with_the_same_name_apart(project: Project) -> None:
    for name, number in (("draft", 1), ("final", 2)):
        (project.packages / f"fixture_{name}.py").write_text(
            f"def count() -> int: return {number}\n"
        )
    record = project.packages / "fixture_demo-1.dist-info" / "RECORD"
    record.write_text("fixture_draft.py,,\nfixture_final.py,,\n")
    for name, value in (("draft", "1\n"), ("final", "2\n")):
        program = _function(name, module=f"fixture_{name}").replace("{edit}", "")
        assert project.python(program) == value
        assert project.events(name) == ["started", "succeeded"]


def test_identity_tells_the_classes_of_an_inherited_method_apart(project: Project) -> None:
    project.write(
        "steps.py",
        "class Base:\n    VALUE = 0\n\n    def count(self) -> int:\n        return self.VALUE\n\n\n"
        "class First(Base):\n    VALUE = 1\n\n\nclass Second(Base):\n    VALUE = 2\n",
    )
    for name, value in (("First", "1\n"), ("Second", "2\n")):
        assert project.python(_function(name, f"{name}().count").replace("{edit}", "")) == value
        assert project.events(name) == ["started", "succeeded"]


_RETRY = """from functools import wraps


def retry(times):
    def decorate(function):
        @wraps(function)
        def call(*args, **kwargs):
            for _ in range(times):
                try:
                    return function(*args, **kwargs)
                except OSError:
                    pass

        return call

    return decorate
"""


@pytest.mark.parametrize(
    ("change", "events"),
    [
        (lambda p: p.edit("helper.py", "OFFSET = 1", "OFFSET = 2"), ["started", "succeeded"]),
        (lambda p: p.edit("retrying.py", "OSError", "KeyError"), ["started", "succeeded"]),
        (lambda p: p.edit("steps.py", "@retry(2)", "@retry(3)"), ["started", "succeeded"]),
        (lambda p: p.edit("steps.py", "def unused", "# A comment.\ndef unused"), ["reused"]),
        (_move, ["reused"]),
    ],
    ids=["helper", "decorator", "setting", "comment", "moved"],
)
def test_identity_of_a_decorated_step(
    project: Project, change: Callable[[Project], None], events: list[str]
) -> None:
    project.write("retrying.py", _RETRY)
    project.edit("steps.py", "def count", "@retry(2)\ndef count")
    project.edit(
        "steps.py", "from helper import add", "from helper import add\nfrom retrying import retry"
    )
    project.run("yaml")
    assert project.events("yaml") == ["started", "succeeded"]
    program = _function("python").replace("{edit}", "").replace("cache=", "{'value': 1}, cache=")
    assert project.python(program) == "2\n"
    assert project.events("python") == ["reused"]
    change(project)
    project.run("changed")
    assert project.events("changed") == events


def test_identity_of_a_plain_function_that_calls_a_decorated_one(project: Project) -> None:
    """The way out that the message about an object in a decorator gives."""
    project.write(
        "retrying.py",
        "from functools import wraps\n\n\nclass Policy:\n    def __init__(self, times):\n"
        "        self.times = times\n\n    def __call__(self, function):\n"
        "        @wraps(function)\n        def call(*args):\n"
        "            return function(*args) * self.times\n\n        return call\n",
    )
    source = (
        "from helper import add\nfrom retrying import Policy\n\n\n"
        "@Policy(2)\ndef count(value: int) -> int:\n    return add(value)\n"
    )
    project.write("steps.py", source)
    error = project.run("refused", code=1)
    assert "count uses 'self', which has the type Policy" in error
    project.write(
        "steps.py",
        source.replace("def count", "def fetch")
        + "\n\ndef count(value: int) -> int:\n    return fetch(value)\n",
    )
    project.run("first")
    project.run("second")
    assert project.events("second") == ["reused"]
    for number, (name, old, new) in enumerate(
        [
            ("helper.py", "OFFSET = 1", "OFFSET = 2"),
            ("retrying.py", "* self", "+ self"),
            ("steps.py", "Policy(2)", "Policy(3)"),
        ]
    ):
        project.edit(name, old, new)
        project.run(f"edit-{number}")
        assert project.events(f"edit-{number}") == ["started", "succeeded"]


@pytest.mark.parametrize("held", ["add", "{add: 1}", "[add]"])
def test_identity_follows_the_functions_that_an_installed_decorator_holds(
    project: Project, held: str
) -> None:
    (project.packages / "fixture_wrap.py").write_text(
        "from functools import wraps\n\n\ndef plus(extra):\n    def decorate(function):\n"
        "        @wraps(function)\n        def call(value):\n"
        "            return function(value) + (extra if callable(extra) else next(iter(extra)))(value)\n\n        return call\n\n"
        "    return decorate\n"
    )
    record = project.packages / "fixture_demo-1.dist-info" / "RECORD"
    record.write_text("fixture_wrap.py,,\n")
    project.write(
        "pipeline.py",
        "import sys\nfrom fixture_wrap import plus\nfrom helper import add\n"
        "from mivern_forge import Pipeline, Step\nimport steps\n\n"
        f"step = Step('count', plus({held})(steps.count), {{'value': 1}}, cache='reuse')\n"
        "print(Pipeline('x', [step]).run('../runs', run_id=sys.argv[1])[step].value)\n",
    )
    # The step's own file does not name the helper.
    project.write("steps.py", "def count(value: int) -> int:\n    return value\n")

    def run(run_id: str) -> str:
        return project.python(
            f"import runpy, sys; sys.argv[1:] = [{run_id!r}]; runpy.run_path('pipeline.py')"
        )

    assert (run("first"), run("second")) == ("3\n", "3\n")
    assert project.events("second") == ["reused"]
    project.edit("helper.py", "OFFSET = 1", "OFFSET = 9")
    assert run("edited") == "11\n"


def test_identity_of_a_decorator_that_holds_a_class_of_a_yaml_helper(project: Project) -> None:
    project.write("helper.py", "class Mode:\n    VALUE = 7\n")
    project.write(
        "steps.py",
        "from functools import wraps\nfrom helper import Mode\n\n\ndef scale(mode):\n"
        "    def decorate(function):\n        @wraps(function)\n        def call(value):\n"
        "            return function(value) * mode.VALUE\n\n        return call\n\n"
        "    return decorate\n\n\n"
        "@scale(Mode)\ndef count(value: int) -> int:\n    return value\n",
    )
    project.declare(code_dependencies=["helper.py"])
    project.run("yaml")
    program = _function("python").replace("{edit}", "")
    program = program.replace(
        "cache=", "{'value': 1}, code_dependencies=[Path('helper.py')], cache="
    )
    assert project.python(program) == "7\n"
    assert project.events("python") == ["reused"]


def test_identity_of_a_class_method(project: Project) -> None:
    project.write(
        "steps.py",
        "class First:\n    VALUE = 1\n\n    @classmethod\n    def count(cls) -> int:\n"
        "        return cls.VALUE\n\n\nclass Second(First):\n    VALUE = 2\n",
    )
    for name, value in (("First", "1\n"), ("Second", "2\n")):
        assert project.python(_function(name, f"{name}.count").replace("{edit}", "")) == value
        assert project.events(name) == ["started", "succeeded"]
        project.declare(operation={"python": f"./steps.py:{name}.count"}, inputs={})
        project.run(f"yaml-{name}")
        assert project.events(f"yaml-{name}") == ["reused"]
    # YAML and Python agree on a class from a helper that only the YAML pipeline holds.
    project.write("retrying.py", _RETRY)
    source = (project.root / "steps.py").read_text()
    source = source.replace("    @classmethod\n", "    @classmethod\n    @retry(1)\n", 1)
    project.write("base.py", "from retrying import retry\n\n\n" + source)
    project.write("other.py", "from base import First\n")
    project.declare(
        operation={"python": "./other.py:First.count"}, inputs={}, code_dependencies=["base.py"]
    )
    project.run("yaml-helper")
    program = _function("helper", "First.count", module="other").replace("{edit}", "")
    program = program.replace("cache=", "code_dependencies=[Path('base.py')], cache=")
    assert project.python(program) == "1\n"
    assert project.events("helper") == ["reused"]
    project.edit("steps.py", "VALUE = 1", "VALUE = 3")
    project.declare(operation={"python": "./steps.py:First.count"}, inputs={})
    project.run("edited")
    assert project.events("edited") == ["started", "succeeded"]


@pytest.mark.parametrize("held", ["object", "default"])
def test_identity_does_not_share_results_of_classes_with_one_name(
    project: Project, held: str
) -> None:
    shadowed = "\n\nclass Owner(Base):\n    VALUE = 1\n\n\nFirst = Owner\n"
    made = "\n\ndef make():\n    class Owner(Base):\n        VALUE = 1\n\n    return Owner\n\n\nMade = make()\n"
    base = "from enum import Enum\n\n\nclass Base:\n    def count(self) -> int:\n        return self.VALUE\n"
    last = "\n\nclass Owner(Base):\n    VALUE = 3\n"
    if held == "default":
        base = "from enum import Enum\n"
        shadowed = "\n\nclass Mode(Enum):\n    FAST = 'x'\n    def value_of(self): return 1\n\n\nFirst = Mode\n"
        made = ""
        last = (
            "\n\nclass Mode(Enum):\n    FAST = 'x'\n    def value_of(self): return 3\n\n\n"
            "def make(cls):\n"
            "    def count(mode=cls.FAST) -> int:\n        return mode.value_of()\n\n"
            "    return count\n\n\nfirst, final = make(First), make(Mode)\n"
        )
    project.write("steps.py", base + shadowed + made + last)
    chosen = {"final": "Owner().count", "first": "First().count", "made": "Made().count"}
    if held == "default":
        chosen = {"final": "final", "first": "first"}
    program = _function("{run}").replace("{edit}", "").replace("run_id='{run}'", "run_id=None")
    program += "print(pipeline.plan('../runs').default_run_id)\n"
    values = {
        name: project.python(program.replace("{run}", name).replace("steps.count", f"steps.{code}"))
        for name, code in (*chosen.items(), ("again", chosen["final"]))
    }
    results = {name: output.split()[0] for name, output in values.items()}
    expected = {"final": "3", "first": "1", "made": "1", "again": "3"}
    assert results == {name: expected[name] for name in results}
    assert values["again"] == values["final"]


def test_identity_of_a_default_from_a_helper_is_the_same_in_python_and_yaml(
    project: Project,
) -> None:
    project.write("helper.py", "from enum import Enum\n\n\nclass Mode(Enum):\n    FAST = 'fast'\n")
    project.write(
        "steps.py",
        "from helper import Mode\n\n\ndef count(mode: Mode = Mode.FAST) -> str:\n"
        "    return mode.value\n",
    )
    project.declare(inputs={}, code_dependencies=["helper.py"])
    project.run("yaml")
    program = _function("python").replace("{edit}", "")
    program = program.replace("cache=", "code_dependencies=[Path('helper.py')], cache=")
    assert project.python(program) == "fast\n"
    assert project.events("python") == ["reused"]


def test_identity_does_not_offer_the_result_of_an_old_listed_file(project: Project) -> None:
    project.write("settings.json", '{"value": 1}')
    project.write(
        "steps.py",
        "import json\nfrom pathlib import Path\n\n"
        "VALUE = json.loads(Path(__file__).with_name('settings.json').read_text())['value']\n\n\n"
        "def count() -> int:\n    return VALUE\n",
    )
    program = _function("{run}").replace(
        "cache='reuse'", "cache='reuse', code_dependencies=[Path('settings.json')]"
    )
    edit = "Path('settings.json').write_text('{\"value\": 2}')\n"
    assert project.python(program.replace("{run}", "stale").replace("{edit}", edit)) == "1\n"
    assert project.explain("stale").problems == (
        "settings.json changed after Python started. Restart Python to enable reuse.",
    )
    assert project.python(program.replace("{run}", "fresh").replace("{edit}", "")) == "2\n"


def test_identity_does_not_offer_the_result_of_an_old_editable_package(project: Project) -> None:
    library = project.root.parent / "library"
    library.mkdir()
    source = library / "fixture_library.py"
    source.write_text("VALUE = 1\n")
    (project.packages / "fixture.pth").write_text(f"{library}\n")
    (project.packages / "fixture_demo-1.dist-info" / "direct_url.json").write_text(
        json.dumps({"url": library.as_uri(), "dir_info": {"editable": True}})
    )
    project.write(
        "steps.py",
        f"import sys\n\nsys.path.append({str(library)!r})\nimport fixture_library\n\n\n"
        "def count() -> int:\n    return fixture_library.VALUE\n",
    )
    edit = f"Path({str(source)!r}).write_text('VALUE = 2\\n')\n"
    assert project.python(_function("stale").replace("{edit}", edit)) == "1\n"
    assert project.explain("stale").problems == (
        "The editable package fixture-demo changed after Python started. "
        "Restart Python to enable reuse.",
    )
    assert project.python(_function("fresh").replace("{edit}", "")) == "2\n"
    assert project.python(_function("again").replace("{edit}", "")) == "2\n"
    assert project.events("again") == ["reused"]


@pytest.mark.parametrize("place", ["append(", "insert(0, "], ids=["last", "first"])
def test_identity_reuses_after_a_step_imported_a_package_that_bundles_others(
    project: Project, place: str
) -> None:
    if place != "append(":
        # Ray puts its copies first, also when the same version is installed.
        separate = project.packages / "inner-9.dist-info"
        separate.mkdir()
        (separate / "METADATA").write_text("Name: inner\nVersion: 9\n")
    bundled = project.packages / "outer/vendored/inner-9.dist-info"
    bundled.mkdir(parents=True)
    (bundled / "METADATA").write_text("Name: inner\nVersion: 9\n")
    (project.packages / "outer/__init__.py").write_text(
        f"import sys\n\nsys.path.{place}__path__[0] + '/vendored')\n"
    )
    (project.packages / "fixture_demo-1.dist-info" / "RECORD").write_text(
        "outer/__init__.py,,\nouter/vendored/inner-9.dist-info/METADATA,,\n"
    )
    project.write("steps.py", "def count() -> int:\n    import outer\n    return 1\n")
    project.declare(inputs={})
    project.python(
        "from mivern_forge.config import load_pipeline\n"
        "for run_id in ('first', 'second'):\n"
        "    load_pipeline('pipeline.yaml').run('../runs', run_id=run_id)\n"
    )
    assert project.events("second") == ["reused"]


_TRAINER = """
from enum import Enum

from helper import OFFSET
from mivern_forge.adapters.base import ModelExport, TrainingAdapter, current_task_context
from mivern_forge.adapters.training.request import TrainingRequest


class Mode(Enum):
    FAST = "fast"


class Trainer(TrainingAdapter):
    @property
    def model_capability(self) -> str:
        return "demo"

    def configuration(self):
        return {}

    def train(self, request: TrainingRequest, mode: Mode = Mode.FAST) -> ModelExport:
        target = current_task_context().workdir / "model"
        target.mkdir()
        (target / "weights.txt").write_text(str(OFFSET))
        return ModelExport(target)


def unused() -> int:
    return 1
"""


def test_identity_of_a_trainer_in_a_yaml_pipeline(project: Project) -> None:
    project.write("steps.py", _TRAINER)
    project.write("data.csv", "example\none\n")
    request = {"dataset": {"from": "step://load/result"}, "recipe": {}}
    project.pipeline(
        {
            "load": {"operation": "tables.read_csv", "inputs": {"path": "data.csv"}},
            "count": {
                "operation": "trainer.train",
                "inputs": {"request": request},
                "cache": "reuse",
            },
        },
        adapters={"tables": {"type": "pandas"}, "trainer": {"python": "./steps.py:Trainer"}},
    )
    project.run("first")
    assert project.events("first") == ["started", "succeeded"]
    project.edit("steps.py", "return 1", "return 2")
    project.run("unused")
    assert project.events("unused") == ["reused"]
    _move(project)
    project.run("moved")
    assert project.events("moved") == ["reused"]
    project.edit("helper.py", "OFFSET = 1", "OFFSET = 2")
    project.run("edited")
    assert project.events("edited") == ["started", "succeeded"]


def test_identity_stale_module_is_not_reused(project: Project) -> None:
    """An edit during a session leaves the old constant in memory and shows the new one on disk."""
    observed = project.python(
        "from pathlib import Path\n"
        "from mivern_forge import Pipeline, Step\n"
        "from steps import count\n"
        f"workspace = {str(project.workspace)!r}\n"
        "pipeline = Pipeline('x', [Step('count', count, {'value': 1}, cache='reuse')])\n"
        "helper = Path('helper.py')\n"
        "helper.write_text(helper.read_text().replace('OFFSET = 1', 'OFFSET = 5'))\n"
        "print(pipeline.run(workspace, run_id='stale')['count'].value)\n"
    )
    assert observed == "2\n"
    assert project.events("stale") == ["not-reusable", "started", "succeeded"]
    (problem,) = project.explain("stale").problems
    assert problem == "helper.py changed after Python started. Restart Python to enable reuse."
    fresh = project.python(
        "from mivern_forge import Pipeline, Step\n"
        "from steps import count\n"
        f"workspace = {str(project.workspace)!r}\n"
        "pipeline = Pipeline('x', [Step('count', count, {'value': 1}, cache='reuse')])\n"
        "print(pipeline.run(workspace, run_id='fresh')['count'].value)\n"
    )
    assert fresh == "6\n"
    stale, new = (
        Workspace(project.workspace).run(name).steps["count"] for name in ("stale", "fresh")
    )
    # Both have the key of the code on disk. Only the mark keeps the old result out.
    assert stale.task_key == new.task_key


@pytest.mark.parametrize("use", ["class", "import inside", "table"])
def test_identity_refuses_an_old_function_that_the_step_reaches(project: Project, use: str) -> None:
    project.write(
        "helper.py",
        "class Counter:\n    def count(self) -> int:\n        return 1\n\n\n"
        "def _count() -> int:\n    return 1\n\n\nTABLE = {'count': _count}\n",
    )
    body = {
        "class": "from helper import Counter\n\n\ndef count() -> int:\n    return Counter().count()\n",
        "import inside": "def count() -> int:\n    from helper import _count\n\n    return _count()\n",
        "table": "from helper import TABLE\n\n\ndef count() -> int:\n    return TABLE['count']()\n",
    }[use]
    project.write("steps.py", body)
    edit = (
        "import helper\n"
        "path = Path('helper.py')\n"
        "path.write_text(path.read_text().replace('return 1', 'return 2'))\n"
    )
    program = _function("stale").replace("{edit}", edit)
    program = program.replace("cache='reuse'", "cache='never'")
    head, last = program.rsplit("print(", 1)
    observed = project.python(
        f"{head}try:\n    print({last}except ValueError as error:\n    print(error)\n"
        "import importlib\nimportlib.reload(helper)\nimportlib.reload(steps)\n"
        + _function("reloaded").replace("{edit}", "")
    )
    refused, value = observed.splitlines()
    assert refused.startswith("Loaded Python code has changed source; reload it: ")
    assert refused.endswith("helper.py") and value == "2"


def test_identity_of_a_pipeline_loaded_again_ignores_the_copy_of_another_import(
    project: Project,
) -> None:
    counter = "class Counter:\n    def count(self) -> int:\n        return 1\n"
    project.write("helper.py", counter)
    project.write(
        "steps.py",
        "from helper import Counter\n\n\ndef count() -> int:\n    return Counter().count()\n",
    )
    project.declare(inputs={}, code_dependencies=["helper.py"])
    observed = project.python(
        "from pathlib import Path\n"
        "import helper\n"
        "from mivern_forge.config import load_pipeline\n"
        "path = Path('helper.py')\n"
        "path.write_text(path.read_text().replace('return 1', 'return 2'))\n"
        "print(load_pipeline('pipeline.yaml').run('../runs')['count'].value)\n"
    )
    assert observed == "2\n"


@pytest.mark.parametrize("cache", ["reuse", "never"])
def test_identity_stale_module_does_not_use_the_default_run_of_a_later_process(
    project: Project, cache: str
) -> None:
    declare = (
        "from pathlib import Path\n"
        "from mivern_forge import Pipeline, Step\n"
        "from steps import count\n"
        f"workspace = {str(project.workspace)!r}\n"
        f"pipeline = Pipeline('x', [Step('count', count, {{'value': 1}}, cache={cache!r})])\n"
    )
    run = "result = pipeline.run(workspace)\nprint(result['count'].value, result.run_id)\n"
    planned = "assert pipeline.plan(workspace).default_run_id == result.run_id\n"
    edit = (
        "helper = Path('helper.py')\n"
        "helper.write_text(helper.read_text().replace('OFFSET = 1', 'OFFSET = 5'))\n"
    )
    # A reload changes the memory too, so each run of such a process is a new one.
    reload = "import importlib, helper\nimportlib.reload(helper)\nimportlib.reload(steps)\n"
    declare = declare.replace("from steps import count\n", "import steps\n")
    declare = declare.replace("count, {", "steps.count, {")
    construct = declare.splitlines(keepends=True)[-1]
    observed = project.python(declare + edit + run + reload + construct + run).split()
    assert observed[::2] == ["2", "6"] and observed[1] != observed[3]
    # The files are the same in the next process. Its runs do not need a suffix.
    (value, run_id), again = (project.python(declare + run + planned).split() for _ in range(2))
    assert value == "6" and again == [value, run_id]
    assert all(name.startswith(f"{run_id}-") for name in observed[1::2])
    # Without the start time of the process, Forge cannot tell whether a file changed.
    unknown = (
        "from mivern_forge.pipeline import identity_code\n"
        "identity_code.process_started_ns = lambda: None\n"
    )
    value, uncertain = project.python(declare + unknown + run).split()
    assert value == "6" and uncertain.startswith(f"{run_id}-")


@pytest.mark.parametrize("edited", ["file", "function"])
def test_identity_stops_a_step_whose_code_changed_after_planning(
    project: Project, edited: str
) -> None:
    project.write(
        "first.py",
        "from pathlib import Path\n\n\ndef edit() -> int:\n"
        "    path = Path(__file__).with_name('helper.py')\n"
        + (
            "    path.write_text(path.read_text().replace('OFFSET = 1', 'OFFSET = 2'))\n"
            if edited == "file"
            else "    path.write_text(path.read_text().replace('value +', 'value -'))\n"
        )
        + "    return 1\n",
    )
    count = {"operation": {"python": "./steps.py:count"}, "inputs": {"value": 1}}
    edit = {"operation": {"python": "./first.py:edit"}}
    project.pipeline({"edit": edit, "count": {**count, "needs": ["edit"], "cache": "reuse"}})
    error = project.run("run", code=1)
    if edited == "file":
        assert (
            "The code of step count changed after planning. Undo the change, or start a new run"
            in error
        )
    else:
        assert "Loaded Python code has changed source; reload it" in error
    run = Workspace(project.workspace).run("run")
    assert run.steps["edit"].status == "succeeded" and run.steps["count"].status == "failed"
    assert run.steps["count"].result is None


def test_identity_accepts_modules_that_an_earlier_step_imports(project: Project) -> None:
    project.write("late.py", "VALUE = 3\n")
    project.write("first.py", "def load() -> int:\n    import late\n\n    return late.VALUE\n")
    project.write(
        "steps.py", "def count(value: int) -> int:\n    import late\n\n    return late.VALUE\n"
    )
    count = {"operation": {"python": "./steps.py:count"}, "inputs": {"value": 1}}
    load = {"operation": {"python": "./first.py:load"}}
    project.pipeline({"load": load, "count": {**count, "needs": ["load"], "cache": "reuse"}})
    project.run("first")
    project.run("second")
    assert project.events("second") == ["reused"]


def test_identity_follows_bytecode_of_another_build(project: Project) -> None:
    """Python loads a cached file by the time and size of its source, whichever build wrote it."""
    observed = project.python(
        "import os, py_compile\n"
        "from pathlib import Path\n"
        "source = Path('steps.py')\n"
        "original = source.read_text()\n"
        "stat = source.stat()\n"
        "source.write_text(original.replace('return add(value)', 'return add(    9)'))\n"
        "os.utime(source, ns=(stat.st_atime_ns, stat.st_mtime_ns))\n"
        "py_compile.compile('steps.py')\n"
        "source.write_text(original)\n"
        "os.utime(source, ns=(stat.st_atime_ns, stat.st_mtime_ns))\n"
        "print(len(original) == len(original.replace('return add(value)', 'return add(    9)')))\n"
    )
    assert observed == "True\n"
    ran = project.python(
        "from mivern_forge import Pipeline, Step\n"
        "from steps import count\n"
        f"workspace = {str(project.workspace)!r}\n"
        "pipeline = Pipeline('x', [Step('count', count, {'value': 1}, cache='reuse')])\n"
        "print(pipeline.run(workspace, run_id='run')['count'].value)\n"
    )
    assert ran == "10\n"
    (problem,) = project.explain("run").problems
    assert problem == (
        "Loaded code in steps.py differs from source. Delete the __pycache__ folder beside it and "
        "restart Python to enable reuse."
    )


def test_identity_run_details_hold_the_packages_and_code(project: Project) -> None:
    project.run("run")
    details = read_provenance(Workspace(project.workspace).run("run").details)
    assert details is not None and details.distributions is not None
    packages = {package.name: package for package in details.distributions}
    assert packages["fixture-demo"].version == "1" and packages["fixture-demo"].origin is None
    environment = SourceInventory(project.root).environment
    # The test process does not have the fixture package on its path.
    assert packages.keys() - {package.name for package in environment.packages} == {"fixture-demo"}
    assert details.step_sources is not None
    files = details.step_sources[0].files
    assert [Path(file.path).name for file in files] == ["helper.py", "steps.py"]
    assert all(file.code_sha256 and file.sha256 != file.code_sha256 for file in files)


_REGISTRY = """
from forge_state_fixture import Numbers


def make_registry():
    return Numbers().registry
"""


def test_identity_moves_a_version_1_workspace(project: Project) -> None:
    version_1_workspace(project.workspace)
    # The unfinished run gets a step of a Python function. Only its operation name tells.
    with closing(sqlite3.connect(project.workspace / "control.sqlite")) as db, db:
        for run_id in ("interrupted", "executed"):
            db.execute(
                "UPDATE runs SET plan_json=replace(plan_json, 'example.number@1', ?) "
                "WHERE run_id=?",
                (f"python.{'ab' * 12}@1", run_id),
            )
        details = json.dumps({"distributions": [{"name": "mivern-forge", "version": "0.4.0"}]})
        db.execute("UPDATE run_details SET details_json=? WHERE run_id='interrupted'", (details,))
    project.write("registry.py", _REGISTRY)
    project.pipeline(
        {
            "count": {
                "operation": {"python": "./steps.py:count"},
                "inputs": {"value": 1},
                "cache": "reuse",
            },
            "number": {"operation": "example.number@1", "params": {"value": 1}, "cache": "reuse"},
        },
        registry="./registry.py:make_registry",
    )
    choice = (
        "with older step keys, so this Forge cannot continue it. Use a new run ID. Each Python "
        "function or adapter step then runs once more, and registered operations keep their results"
    )
    copy = project.workspace / "control.v1.sqlite"
    error = project.run("interrupted", "--resume", code=1)
    assert f"forge: Forge 0.4.0 made run interrupted {choice}" in error
    assert f". Or finish the run with that Forge on the copy of the old state in {copy}" in error
    # A finished run has nothing to go on with.
    assert error.count("different semantic plan") == 0
    error = project.run("executed", code=1)
    assert f"forge: An older Forge made run executed {choice}\n" in error

    project.run("new")
    assert project.events("new", "count") == ["started", "succeeded"]
    assert project.events("new", "number") == ["reused"]
    project.run("newer")
    assert project.events("newer", "count") == ["reused"]
    versions = {run.run_id: run.identity_version for run in Workspace(project.workspace).runs()}
    assert versions["executed"] == 1 and versions["new"] == versions["newer"] == 2


def test_identity_refuses_code_without_its_source(tmp_path: Path) -> None:
    project = Project(tmp_path)
    program = (
        "from mivern_forge import Pipeline, Step\n"
        "{define}"
        f"workspace = {str(project.workspace)!r}\n"
        "try:\n"
        "    Pipeline('x', [Step('count', count, cache='reuse')]).plan(workspace)\n"
        "except ValueError as error:\n"
        "    print(error)\n"
    )
    typed = "scope = {}\nexec('def count() -> int: return 1', scope)\ncount = scope['count']\n"
    absent = (
        "import steps\n"
        "code = compile('def other() -> int: return 1', steps.__file__, 'exec')\n"
        "scope = {'__name__': 'steps', '__file__': steps.__file__}\n"
        "exec(code, scope)\ncount = scope['other']\n"
    )
    assert ".py" in project.python(program.replace("{define}", typed))
    refused = project.python(program.replace("{define}", absent))
    assert refused.startswith("Loaded Python code has changed source; reload it: ")
    assert not project.workspace.exists()


def test_identity_of_a_loaded_pipeline_is_the_same_in_every_process(project: Project) -> None:
    project.declare(code_dependencies=["helper.py"])
    planned = json.loads(project.forge("plan", "pipeline.yaml").stdout)
    entry = planned["steps"]["count"]
    assert entry["replay_safe"] is False and entry["params"]["identity"] == 2
    assert entry["params"]["callable"]["index"] == 0
    assert "policy" not in entry["params"] and "implementation" not in entry["params"]["callable"]
    program = (
        "import json\n"
        "from mivern_forge.config import load_pipeline\n"
        f"plan = load_pipeline('pipeline.yaml').plan({str(project.workspace)!r})\n"
        "print(json.dumps(plan.snapshot))\n"
    )
    assert json.loads(project.python(program))["steps"]["count"] == entry
