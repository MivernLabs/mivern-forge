from __future__ import annotations

import json
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from importlib import import_module
from pathlib import Path

import pytest
import yaml

from mivern_forge import Pipeline, Step
from mivern_forge.adapters.datasets import PandasAdapter
from mivern_forge.adapters.hub import HubAdapter
from mivern_forge.config import load_pipeline
from mivern_forge.pipeline.sibling_imports import (
    SiblingImports,
    install_sibling_finder,
    sibling_imports,
)


def _pipeline(folder: Path, steps: dict[str, object]) -> Path:
    path = folder / "pipeline.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "apiVersion": "mivern.forge/v1",
                "kind": "Pipeline",
                "name": "example",
                "executor": {"concurrency": 2},
                "steps": steps,
            },
            sort_keys=False,
        )
    )
    return path


def _write(folder: Path, files: dict[str, str]) -> None:
    for name, text in files.items():
        path = folder / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)


def _forge(folder: Path, *arguments: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "mivern_forge", *arguments],
        cwd=folder,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )


@pytest.mark.parametrize("compute", [False, True])
def test_yaml_step_imports_sibling_at_runtime(tmp_path: Path, compute: bool) -> None:
    project = tmp_path / "project"
    project.mkdir()
    (project / "lane_helper.py").write_text("NUMBER = 37\n")
    (project / "operations.py").write_text(
        "def read() -> int:\n    import lane_helper\n    return lane_helper.NUMBER\n"
    )
    step: dict[str, object] = {"operation": {"python": "./operations.py:read"}}
    if compute:
        step["compute"] = {"max_duration": "1m"}
    path = _pipeline(project, {"read": step})
    trace = load_pipeline(path).plan().steps[0].operation.trace
    assert trace is not None
    assert "lane_helper.py" in {file.path for file in trace.files}
    result = _forge(tmp_path, "run", str(path))
    assert result.returncode == 0, result.stderr
    data = json.loads(result.stdout)
    assert data["status"] == "succeeded"
    value = tmp_path / ".forge" / "artifacts" / data["outputs"]["read"]["result"]["path"]
    assert json.loads((value / "payload" / "value.json").read_text()) == 37


def test_the_code_of_a_generator_can_import_beside_its_file(tmp_path: Path) -> None:
    files = {
        "generator_helper.py": "NUMBER = 37\n",
        "operations.py": "from collections.abc import Iterable\n\n\n"
        "def read() -> Iterable[int]:\n    import generator_helper\n\n"
        "    yield generator_helper.NUMBER\n",
    }
    _write(tmp_path, files)
    path = _pipeline(tmp_path, {"read": {"operation": {"python": "./operations.py:read"}}})
    assert load_pipeline(path).run(tmp_path / ".forge")["read"].value == [37]


_NAMED_IMPORTS = {
    "statement": "from lane_helper import NUMBER\ndef read() -> int:\n    return NUMBER\n",
    "call": "from importlib import import_module as load\nhelper = load(name='lane_helper')\n"
    "def read() -> int:\n    return helper.NUMBER\n",
    "reexport": "from lane_helper import read\n",
    "package": "from lane_package.numbers import read\n",
    "wrapper": "from lane_wrapper import read\n",
    "branch": "import sys\nNUMBER = 37\nif sys.platform == 'none':\n    import lane_helper\n"
    "def read() -> int:\n    return NUMBER\n",
}


def _same_named_helpers(folder: Path, operations: str, **step: object) -> Path:
    steps: dict[str, object] = {}
    helper = "NUMBER = {}\ndef read() -> int:\n    return NUMBER\n"
    for name, number in (("first", 5), ("second", 9)):
        _write(
            folder,
            {
                f"{name}/lane_helper.py": helper.format(number),
                f"{name}/lane_wrapper.py": "from lane_helper import read\n",
                f"{name}/lane_package/__init__.py": "",
                f"{name}/lane_package/numbers.py": helper.format(number),
                f"{name}/operations.py": operations,
            },
        )
        steps[name] = {"operation": {"python": f"./{name}/operations.py:read"}, **step}
    return _pipeline(folder, steps)


@pytest.mark.parametrize("how", _NAMED_IMPORTS)
def test_two_yaml_files_cannot_load_helpers_of_the_same_name(tmp_path: Path, how: str) -> None:
    path = _same_named_helpers(tmp_path, _NAMED_IMPORTS[how])
    result = _forge(tmp_path, "plan", str(path))
    assert result.returncode == 1, result.stdout
    assert "Two files have the module name 'lane_" in result.stderr
    assert str(tmp_path / "first/lane_") in result.stderr
    assert str(tmp_path / "second/lane_") in result.stderr


def test_steps_from_listed_files_of_the_same_name_stay_separate(tmp_path: Path) -> None:
    path = _same_named_helpers(tmp_path, _NAMED_IMPORTS["reexport"])
    assert "code_dependencies of its step" in _forge(tmp_path, "plan", str(path)).stderr
    document = yaml.safe_load(path.read_text())
    for name, step in document["steps"].items():
        step["code_dependencies"] = [f"{name}/lane_helper.py"]
    path.write_text(yaml.safe_dump(document, sort_keys=False))
    assert _values(tmp_path).startswith("[5, 9]")


@pytest.mark.parametrize("how", ["statement", "branch", "call"])
def test_compute_steps_can_load_helpers_of_the_same_name(tmp_path: Path, how: str) -> None:
    _same_named_helpers(tmp_path, _NAMED_IMPORTS[how], compute={})
    output = _values(tmp_path)
    assert output.startswith("[37, 37]" if how == "branch" else "[5, 9]")
    assert "first/" not in output


_FUNCTION_IMPORTS = {
    "statement": "def read() -> int:\n    from lane_helper import NUMBER\n    return NUMBER\n",
    "lambda": "from importlib import import_module\nload = lambda: import_module('lane_helper')\n"
    "def read() -> int:\n    return load().NUMBER\n",
    "package": "def read() -> int:\n    from lane_package.numbers import NUMBER\n    return NUMBER\n",
}


@pytest.mark.parametrize("how", _FUNCTION_IMPORTS)
def test_yaml_plan_refuses_same_names_in_functions(tmp_path: Path, how: str) -> None:
    path = _same_named_helpers(tmp_path, _FUNCTION_IMPORTS[how])
    result = _forge(tmp_path, "plan", str(path))
    assert result.returncode == 1, result.stdout
    name = "lane_package" if how == "package" else "lane_helper"
    assert f"Two files have the module name {name!r}" in result.stderr
    assert str(tmp_path / "first" / name) in result.stderr
    assert str(tmp_path / "second" / name) in result.stderr
    assert "Rename" in result.stderr and "compute block" in result.stderr


@pytest.mark.parametrize("inside", [False, True])
def test_a_step_file_can_choose_another_folder_on_the_import_path(
    tmp_path: Path, inside: bool
) -> None:
    choose = "import sys; sys.path.insert(0, 'shared'); import lane_helper\n"
    read = "def read() -> int:\n"
    use = "    return lane_helper.NUMBER\n"
    _write(
        tmp_path,
        {
            "shared/lane_helper.py": "NUMBER = 5\n",
            "steps/lane_helper.py": "NUMBER = 9\n",
            "steps/operations.py": f"{read}    {choose}{use}" if inside else choose + read + use,
        },
    )
    _pipeline(tmp_path, {"read": {"operation": {"python": "./steps/operations.py:read"}}})
    assert _values(tmp_path).startswith("[5]")


def test_yaml_folders_do_not_change_a_python_pipeline(tmp_path: Path) -> None:
    _write(
        tmp_path,
        {
            "library/lane_helper.py": "NUMBER = 5\n",
            "project/lane_helper.py": "NUMBER = 9\n",
            "project/lane_steps.py": "def read() -> int:\n    import lane_helper\n"
            "    return lane_helper.NUMBER\n",
            "project/other.py": "def read() -> int:\n    return 1\n",
        },
    )
    path = _pipeline(tmp_path / "project", {"read": {"operation": {"python": "./other.py:read"}}})
    script = (
        "import sys; sys.path[:0] = ['library', 'project']; import lane_helper, lane_steps; "
        "from mivern_forge import Pipeline, Step; from mivern_forge.config import load_pipeline; "
        f"load_pipeline({str(path)!r}).plan(); "
        "result = Pipeline('python', [Step('read', lane_steps.read)]).run('workspace'); "
        "assert result['read'].value == 5"
    )
    result = subprocess.run(
        [sys.executable, "-c", script],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert result.returncode == 0, result.stderr


def test_yaml_step_from_a_package_can_import_beside_its_file(tmp_path: Path) -> None:
    _write(
        tmp_path,
        {
            "project/lane_helper.py": "NUMBER = 37\n",
            "project/lane_package/__init__.py": "",
            "project/lane_package/work.py": "def read() -> int:\n    import lane_helper\n"
            "    return lane_helper.NUMBER\n",
            "project/operations.py": "from lane_package.work import read\n",
        },
    )
    path = _pipeline(
        tmp_path / "project", {"read": {"operation": {"python": "./operations.py:read"}}}
    )
    result = _forge(tmp_path, "run", str(path))
    assert result.returncode == 0, result.stderr
    trace = load_pipeline(path).plan().steps[0].operation.trace
    assert trace is not None
    assert "lane_helper.py" in {file.path for file in trace.files}


def test_listed_helpers_of_the_same_name_stay_separate(tmp_path: Path) -> None:
    steps: dict[str, object] = {}
    for name, number in (("first", 5), ("second", 9)):
        folder = tmp_path / name
        folder.mkdir()
        (folder / "lane_helper.py").write_text(f"NUMBER = {number}\n")
        (folder / "operations.py").write_text(
            "from lane_helper import NUMBER\ndef read() -> int:\n    return NUMBER\n"
        )
        steps[name] = {
            "operation": {"python": f"./{name}/operations.py:read"},
            "code_dependencies": [f"{name}/lane_helper.py"],
        }
    result = load_pipeline(_pipeline(tmp_path, steps)).run(tmp_path / "workspace")
    assert (result["first"].value, result["second"].value) == (5, 9)


def test_local_workers_can_import_same_named_helpers(tmp_path: Path) -> None:
    steps: dict[str, object] = {}
    for name, number in (("first", 5), ("second", 9)):
        folder = tmp_path / name
        folder.mkdir()
        (folder / "lane_helper.py").write_text(f"NUMBER = {number}\n")
        (folder / "operations.py").write_text(
            "def read() -> int:\n    from lane_helper import NUMBER\n    return NUMBER\n"
        )
        steps[name] = {"operation": {"python": f"./{name}/operations.py:read"}, "compute": {}}
    path = _pipeline(tmp_path, steps)
    process = _forge(tmp_path, "run", str(path))
    assert process.returncode == 0, process.stderr
    outputs = json.loads(process.stdout)["outputs"]
    for name, number in (("first", 5), ("second", 9)):
        folder = tmp_path / ".forge" / "artifacts" / outputs[name]["result"]["path"]
        assert json.loads((folder / "payload" / "value.json").read_text()) == number


def test_parallel_yaml_steps_keep_the_folder_until_the_last_call_ends(tmp_path: Path) -> None:
    project = tmp_path / "project"
    project.mkdir()
    (project / "lane_parallel_helper.py").write_text("NUMBER = 37\n")
    (project / "operations.py").write_text(
        "from threading import Barrier\n"
        "both = Barrier(2)\n"
        "def first() -> int:\n    both.wait(5)\n    return 1\n"
        "def second() -> int:\n    both.wait(5)\n"
        "    from mivern_forge.adapters.base import current_task_context\n"
        "    from time import monotonic, sleep\n"
        "    root = current_task_context().workdir.parent.parent\n"
        "    deadline = monotonic() + 5\n"
        "    while not tuple(root.rglob('artifact.json')):\n"
        "        assert monotonic() < deadline\n        sleep(0.02)\n"
        "    from concurrent.futures import ThreadPoolExecutor\n"
        "    from importlib import import_module\n"
        "    with ThreadPoolExecutor(1) as pool:\n"
        "        return pool.submit(import_module, 'lane_parallel_helper').result().NUMBER\n"
    )
    path = _pipeline(
        project,
        {
            name: {"operation": {"python": f"./operations.py:{name}"}}
            for name in ("first", "second")
        },
    )
    original_path = sys.path.copy()
    try:
        result = load_pipeline(path).run(tmp_path / "workspace")
        assert result["second"].value == 37
        assert sys.path == original_path
        assert "lane_parallel_helper" in sys.modules
    finally:
        sys.modules.pop("lane_parallel_helper", None)


@pytest.mark.parametrize("compute", [False, True])
@pytest.mark.parametrize("mode", ["pickle", "typing", "pydantic", "lazy_importlib"])
def test_yaml_keeps_normal_helper_imports(tmp_path: Path, compute: bool, mode: str) -> None:
    project = tmp_path / "project"
    project.mkdir()
    (project / "lane_helper.py").write_text(
        "from __future__ import annotations\n"
        "from dataclasses import dataclass\n"
        "@dataclass\nclass Row:\n    number: int\n"
        "@dataclass\nclass Batch:\n    rows: list[Row]\n"
    )
    eager = {
        "pickle": "import lane_helper as helper\n",
        "typing": "import lane_helper as helper\n",
        "pydantic": "from importlib import import_module\nhelper = import_module('lane_helper')\n",
        "lazy_importlib": "from importlib import import_module\n",
    }
    bodies = {
        "pickle": "    from pickle import dumps, loads\n"
        "    return loads(dumps(helper.Row(37))).number\n",
        "typing": "    from typing import get_type_hints\n"
        "    assert get_type_hints(helper.Batch)['rows'] == list[helper.Row]\n"
        "    return 37\n",
        "pydantic": "    from pydantic import TypeAdapter\n"
        "    return TypeAdapter(helper.Batch).validate_python({'rows': [{'number': 37}]}).rows[0].number\n",
        "lazy_importlib": "    helper = import_module('lane_helper')\n"
        "    from pickle import dumps, loads\n"
        "    return loads(dumps(helper.Row(37))).number\n",
    }
    (project / "operations.py").write_text(eager[mode] + "def read() -> int:\n" + bodies[mode])
    step: dict[str, object] = {"operation": {"python": "./operations.py:read"}}
    if compute:
        step["compute"] = {"max_duration": "1m"}
    path = _pipeline(project, {"read": step})
    result = _forge(tmp_path, "run", str(path))
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout)["status"] == "succeeded"


@pytest.mark.parametrize("compute", [False, True])
@pytest.mark.parametrize("at_top", [False, True])
def test_yaml_step_can_have_a_file_named_like_a_loaded_module(
    tmp_path: Path, compute: bool, at_top: bool
) -> None:
    body = "import types\ndef read() -> int:\n    return 37\n"
    if not at_top:
        body = "def read() -> int:\n    import types\n    return 37\n"
    _write(tmp_path, {"types.py": "", "operations.py": body})
    # The local worker must see the packages that the plan saw.
    _write(
        tmp_path, {"lane-1.dist-info/METADATA": "Metadata-Version: 2.1\nName: lane\nVersion: 1\n"}
    )
    step: dict[str, object] = {"operation": {"python": "./operations.py:read"}}
    if compute:
        step["compute"] = {}
    result = load_pipeline(_pipeline(tmp_path, {"read": step})).run(tmp_path / "workspace")
    assert result["read"].value == 37


def test_parallel_yaml_steps_import_from_their_own_folder(tmp_path: Path) -> None:
    waiting = "import lane_gate\ndef read() -> int:\n    lane_gate.both.wait(5)\n"
    _write(
        tmp_path,
        {
            "lane_gate.py": "from threading import Barrier\nboth = Barrier(2)\n",
            "first/lane_helper.py": "NUMBER = 5\n",
            "first/operations.py": waiting
            + "    import lane_helper\n    return lane_helper.NUMBER\n",
            "second/lane_helper.py": "NUMBER = 9\n",
            "second/operations.py": waiting + "    return 2\n",
        },
    )
    path = _pipeline(
        tmp_path,
        {
            name: {"operation": {"python": f"./{name}/operations.py:read"}}
            for name in ("first", "second")
        },
    )
    result = _forge(tmp_path, "run", str(path))
    assert result.returncode == 0, result.stderr


def test_a_thread_does_not_guess_between_the_folders_of_running_steps(tmp_path: Path) -> None:
    folders = [tmp_path / name for name in ("first", "second")]
    for folder in folders:
        _write(folder, {"lane_thread_helper.py": ""})
    install_sibling_finder()
    with sibling_imports(SiblingImports(folders[0], {})), ThreadPoolExecutor(1) as pool:
        with sibling_imports(SiblingImports(folders[1], {})):
            load = pool.submit(import_module, "lane_thread_helper")
            with pytest.raises(ImportError, match="A thread of a step imports"):
                load.result()


@pytest.mark.parametrize("run_inner", [False, True])
def test_yaml_step_can_load_another_pipeline(tmp_path: Path, run_inner: bool) -> None:
    lazy = "    import lane_helper\n    return lane_helper.NUMBER\n"
    for name, number in (("inner", 9), ("outer", 5)):
        _write(tmp_path, {f"{name}/lane_helper.py": f"NUMBER = {number}\n"})
    _write(tmp_path, {"inner/operations.py": "def read() -> int:\n" + lazy})
    inner = _pipeline(
        tmp_path / "inner", {"read": {"operation": {"python": "./operations.py:read"}}}
    )
    use = f".run({str(tmp_path / 'inner_workspace')!r})" if run_inner else ""
    _write(
        tmp_path,
        {
            "outer/operations.py": "from mivern_forge.config import load_pipeline\n"
            f"def read() -> int:\n    load_pipeline({str(inner)!r}){use}\n" + lazy
        },
    )
    path = _pipeline(
        tmp_path / "outer", {"read": {"operation": {"python": "./operations.py:read"}}}
    )
    result = _forge(tmp_path, "run", str(path))
    if run_inner:
        # The inner step left its own helper in memory, so the outer step got the wrong file.
        assert result.returncode == 1
        assert "Two files have the module name 'lane_helper'" in result.stderr
    else:
        assert result.returncode == 0, result.stderr


def _values(folder: Path, before: str = "", runs: int = 1) -> str:
    """Run the pipeline in a new process that has ``src`` on its import path, and return stdout."""
    script = (
        f"import sys; sys.path.insert(0, 'src'); {before or 'pass'}\n"
        "from mivern_forge.config import load_pipeline\n"
        "pipeline = load_pipeline('pipeline.yaml')\n"
        f"for number in range({runs}):\n"
        "    result = pipeline.run(f'workspace{number}')\n"
        "    print([result[step.name].value for step in pipeline.plan().steps])\n"
        "print([file.path for file in pipeline.plan().steps[-1].operation.trace.files])\n"
    )
    result = subprocess.run(
        [sys.executable, "-c", script],
        cwd=folder,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    return result.stdout


_OPTIONAL = (
    "def read() -> int:\n    try:\n        import lane_optional\n    except ImportError:\n"
    "        return 37\n    return lane_optional.NUMBER\n"
)


@pytest.mark.parametrize("compute", [False, True])
def test_a_plan_follows_the_same_named_helper_through_another_file(
    tmp_path: Path, compute: bool
) -> None:
    read = "from lane_helper import NUMBER\ndef read() -> int:\n    return NUMBER\n"
    _write(
        tmp_path,
        {
            "first/lane_helper.py": "NUMBER = 5\n",
            "first/operations.py": read,
            "second/lane_helper.py": "NUMBER = 9\n",
            "second/lane_only_second.py": read,
            "second/operations.py": "from lane_only_second import read\n",
        },
    )
    second: dict[str, object] = {"operation": {"python": "./second/operations.py:read"}}
    _pipeline(
        tmp_path,
        {
            "first": {"operation": {"python": "./first/operations.py:read"}},
            "second": {**second, "compute": {}} if compute else second,
        },
    )
    if not compute:
        with pytest.raises(AssertionError, match="Two files have the module name 'lane_helper'"):
            _values(tmp_path)
        return
    output = _values(tmp_path)
    assert output.startswith("[5, 9]")
    assert "second/lane_helper.py" in output and "first/lane_helper.py" not in output


def test_a_module_reference_does_not_get_the_folder_of_another_step(tmp_path: Path) -> None:
    _write(
        tmp_path,
        {
            "operations.py": "def one() -> int:\n    return 1\n",
            "lane_optional.py": "NUMBER = 99\n",
            "src/lane_package/__init__.py": "",
            "src/lane_package/work.py": _OPTIONAL,
        },
    )
    _pipeline(
        tmp_path,
        {
            "one": {"operation": {"python": "./operations.py:one"}},
            "two": {"operation": {"python": "lane_package.work:read"}},
        },
    )
    output = _values(tmp_path, "sys.path.remove('')")
    assert output.startswith("[1, 37]") and "lane_optional.py" not in output


@pytest.mark.parametrize("beside", ["lane_data/train.csv", "lane_data.py"])
@pytest.mark.parametrize("before", ["", "import lane_data"])
def test_a_step_keeps_the_module_that_python_finds_first(
    tmp_path: Path, beside: str, before: str
) -> None:
    _write(
        tmp_path,
        {
            f"project/{beside}": "",
            "src/lane_data.py": "NUMBER = 42\n",
            "project/operations.py": "def read() -> int:\n    import lane_data\n"
            "    return lane_data.NUMBER\n",
        },
    )
    _pipeline(tmp_path, {"read": {"operation": {"python": "./project/operations.py:read"}}})
    assert _values(tmp_path, before).startswith("[42]")


def test_a_step_file_shares_the_loaded_module_with_a_data_folder_beside_it(tmp_path: Path) -> None:
    _write(
        tmp_path,
        {
            "lane_data/train.csv": "",
            "src/lane_data.py": "TOKEN = object()\n",
            "operations.py": "import sys\nimport lane_data\ndef read() -> bool:\n"
            "    return lane_data is sys.modules['lane_data']\n",
        },
    )
    _pipeline(tmp_path, {"read": {"operation": {"python": "./operations.py:read"}}})
    assert _values(tmp_path, "sys.path.remove(''); import lane_data").startswith("[True]")


def test_a_compute_step_can_have_the_same_file_name_as_a_step_in_this_process(
    tmp_path: Path,
) -> None:
    path = _same_named_helpers(tmp_path, _FUNCTION_IMPORTS["statement"])
    document = yaml.safe_load(path.read_text())
    document["steps"]["second"]["compute"] = {}
    path.write_text(yaml.safe_dump(document, sort_keys=False))
    output = _values(tmp_path, runs=2)
    assert output.startswith("[5, 9]\n[5, 9]\n") and "second/lane_helper.py" in output


@pytest.mark.parametrize("inner", ["yaml", "python"])
def test_a_pipeline_in_a_step_does_not_get_the_folder_of_that_step(
    tmp_path: Path, inner: str
) -> None:
    top = "try:\n    from lane_optional import NUMBER\nexcept ImportError:\n    NUMBER = 37\n"
    _write(
        tmp_path,
        {
            "inner/operations.py": top + "def read() -> int:\n    return NUMBER\n",
            "src/lane_inner.py": _OPTIONAL,
            "outer/lane_optional.py": "NUMBER = 99\n",
            "outer/operations.py": "from pathlib import Path\nimport lane_inner\n"
            "from mivern_forge import Pipeline, Step\n"
            "from mivern_forge.config import load_pipeline\n"
            "def yaml() -> int:\n    pipeline = load_pipeline('inner/pipeline.yaml')\n"
            "    return pipeline.run('inner_workspace')['read'].value\n"
            "def python() -> int:\n    pipeline = Pipeline('x', [Step('read', lane_inner.read)])\n"
            "    return pipeline.run('inner_workspace')['read'].value\n",
        },
    )
    _pipeline(tmp_path / "inner", {"read": {"operation": {"python": "./operations.py:read"}}})
    _pipeline(tmp_path, {"outer": {"operation": {"python": f"./outer/operations.py:{inner}"}}})
    assert _values(tmp_path).startswith("[37]")


def test_only_the_file_reference_to_a_function_has_the_folder(tmp_path: Path) -> None:
    _write(
        tmp_path,
        {
            "src/lane_package/__init__.py": "",
            "project/lane_optional.py": "NUMBER = 99\n",
            "project/operations.py": _OPTIONAL,
            "src/lane_package/work.py": _OPTIONAL,
            "project/alias.py": "from lane_package.work import read\n",
        },
    )
    references = [
        "lane_package.work:read",
        "./project/alias.py:read",
        "./project/operations.py:read",
    ]
    steps: dict[str, object] = {
        f"step{n}": {"operation": {"python": item}, "needs": [f"step{n - 1}"] if n else []}
        for n, item in enumerate(references)
    }
    # Steps of one process share loaded modules, so the step that has the file runs last.
    _pipeline(tmp_path, steps)
    assert _values(tmp_path).startswith("[37, 37, 99]")


def test_an_adapter_of_a_pipeline_in_a_step_does_not_get_the_folder(tmp_path: Path) -> None:
    _write(
        tmp_path,
        {
            "outer/lane_optional.py": "NUMBER = 99\n",
            "outer/operations.py": "from mivern_forge.config import load_pipeline\n"
            "def read() -> int:\n    pipeline = load_pipeline('inner/pipeline.yaml')\n"
            "    return pipeline.run('inner_workspace')['read'].value\n",
            "inner/adapter.py": "from mivern_forge import Adapter\n"
            + _OPTIONAL
            + "class Numbers(Adapter):\n    def __init__(self) -> None:\n"
            "        self.number = read()\n"
            "    def configuration(self) -> dict[str, object]:\n        return {}\n"
            "    def value(self) -> int:\n        return self.number\n",
        },
    )
    inner = _pipeline(tmp_path / "inner", {"read": {"operation": "numbers.value"}})
    document = yaml.safe_load(inner.read_text())
    document["adapters"] = {"numbers": {"python": "./adapter.py:Numbers"}}
    inner.write_text(yaml.safe_dump(document, sort_keys=False))
    _pipeline(tmp_path, {"outer": {"operation": {"python": "./outer/operations.py:read"}}})
    assert _values(tmp_path).startswith("[37]")


def test_a_failed_load_restores_the_import_path(tmp_path: Path) -> None:
    _write(
        tmp_path,
        {
            "lane_slots.py": "import sys\nclass Slots:\n    __slots__ = ('value',)\n"
            "sys.modules[__name__] = Slots()\n",
            "operations.py": "import lane_slots\ndef read() -> int:\n    return 1\n",
        },
    )
    path = _pipeline(
        tmp_path,
        {
            "read": {
                "operation": {"python": "./operations.py:read"},
                "code_dependencies": ["lane_slots.py"],
            }
        },
    )
    before = sys.path.copy()
    load_pipeline(path)
    assert sys.path == before


@pytest.mark.parametrize("submodule", ["same", "other"])
def test_yaml_files_can_split_a_package_without_init_file(tmp_path: Path, submodule: str) -> None:
    steps: dict[str, object] = {}
    for name, number in (("first", 5), ("second", 9)):
        module = "same" if submodule == "same" else name
        _write(
            tmp_path,
            {
                f"{name}/lane_split/{module}.py": f"NUMBER = {number}\n",
                f"{name}/operations.py": f"from lane_split import {module}\n"
                f"def read() -> int:\n    return {module}.NUMBER\n",
            },
        )
        steps[name] = {"operation": {"python": f"./{name}/operations.py:read"}}
    _pipeline(tmp_path, steps)
    if submodule == "other":
        assert _values(tmp_path).startswith("[5, 9]")
        return
    with pytest.raises(AssertionError, match="Two files have the module name 'lane_split.same'"):
        _values(tmp_path)


def test_yaml_plan_refuses_conflicting_packages_without_init_files(tmp_path: Path) -> None:
    steps: dict[str, object] = {}
    for name in ("first", "second"):
        _write(
            tmp_path,
            {
                f"{name}/lane_helpers/numbers.py": f"NAME = {name!r}\n",
                f"{name}/operations.py": "def read() -> str:\n"
                "    from lane_helpers.numbers import NAME\n    return NAME\n",
            },
        )
        steps[name] = {"operation": {"python": f"./{name}/operations.py:read"}}
    result = _forge(tmp_path, "plan", str(_pipeline(tmp_path, steps)))
    assert result.returncode == 1, result.stdout
    assert "Two files have the module name 'lane_helpers.numbers'" in result.stderr


def test_yaml_steps_can_import_a_module_that_replaces_itself(tmp_path: Path) -> None:
    _write(
        tmp_path,
        {
            "lane_settings.py": "import sys\nclass Settings:\n    NUMBER = 37\n"
            "sys.modules[__name__] = Settings()\n",
            "operations.py": "def read() -> int:\n"
            "    import lane_settings\n    return lane_settings.NUMBER\n",
        },
    )
    step = {"operation": {"python": "./operations.py:read"}}
    result = _forge(tmp_path, "run", str(_pipeline(tmp_path, {"one": step, "two": step})))
    assert result.returncode == 0, result.stderr


def test_yaml_files_can_share_a_module_that_has_its_own_helper(tmp_path: Path) -> None:
    shared = "from lane_common import read\n"
    _write(
        tmp_path,
        {
            "lane_common.py": "import lane_config\n"
            "def read() -> int:\n    return lane_config.NUMBER\n",
            "lane_config.py": "NUMBER = 37\n",
            "first/operations.py": shared,
            "second/operations.py": shared,
            "second/lane_config.py": "NUMBER = 1\n",
        },
    )
    path = _pipeline(
        tmp_path,
        {
            name: {"operation": {"python": f"./{name}/operations.py:read"}}
            for name in ("first", "second")
        },
    )
    result = _forge(tmp_path, "run", str(path))
    assert result.returncode == 0, result.stderr


def test_yaml_reference_to_a_loaded_package_keeps_its_imports(tmp_path: Path) -> None:
    _write(
        tmp_path,
        {
            "library/lane_util.py": "NUMBER = 37\n",
            "library/lane_package/__init__.py": "",
            "library/lane_package/work.py": "from lane_util import NUMBER\n"
            "def read() -> int:\n    return NUMBER\n",
            "project/lane_util.py": "NUMBER = 1\n",
            "project/operations.py": "from lane_package.work import read\n",
        },
    )
    path = _pipeline(
        tmp_path / "project", {"read": {"operation": {"python": "./operations.py:read"}}}
    )
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys; sys.path.append('library'); import lane_package.work; "
            f"from mivern_forge.cli import main; sys.exit(main(['run', {str(path)!r}]))",
        ],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("digest", ["a" * 64, "a" * 63, "A" * 64])
def test_plan_uses_digest_beside_file_path(tmp_path: Path, digest: str) -> None:
    (tmp_path / "data.txt").write_text("one")
    (tmp_path / "operations.py").write_text(
        "def read(value: object, sha256: str = '') -> int:\n    return 1\n"
    )
    path = _pipeline(
        tmp_path,
        {
            "direct": {
                "operation": {"python": "./operations.py:read"},
                "cache": "reuse",
                "inputs": {"value": "data.txt", "sha256": digest},
            },
            "nested": {
                "operation": {"python": "./operations.py:read"},
                "cache": "reuse",
                "inputs": {"value": [{"path": "data.txt", "digest": digest}]},
            },
            "listed": {
                "operation": {"python": "./operations.py:read"},
                "cache": "reuse",
                "inputs": {"value": ["data.txt"], "sha256": digest},
            },
        },
    )
    result = _forge(tmp_path, "plan", str(path))
    assert result.returncode == 0, result.stderr
    warnings = json.loads(result.stdout).get("warnings", {})
    assert len(warnings) == (0 if digest == "a" * 64 else 3)


def test_plan_warns_about_literal_file_inputs(tmp_path: Path) -> None:
    project = tmp_path / "project"
    project.mkdir()
    (tmp_path / "data.txt").write_text("one")
    (project / "project-only.txt").write_text("unreachable from the working directory")
    (project / "pinned.txt").write_text("pinned")
    (project / "operations.py").write_text(
        "def read(value: dict[str, object]) -> int:\n    return 1\n"
    )
    inputs = {
        "value": {
            "paths": ["data.txt", str(project / "pinned.txt"), str(project), "project-only.txt"],
            "description": "do not print this",
        }
    }
    operation = {"python": "./operations.py:read"}
    path = _pipeline(
        project,
        {
            "read": {
                "operation": operation,
                "cache": "reuse",
                "inputs": inputs,
                "code_dependencies": ["pinned.txt"],
            },
            "uncached": {"operation": operation, "inputs": inputs},
        },
    )
    with_preview = _forge(tmp_path, "plan", str(path), "--workspace", "out")
    assert with_preview.returncode == 0, with_preview.stderr
    payload = json.loads(with_preview.stdout)
    (warning,) = payload["reuse_preview"]["read"]["warnings"]
    assert "value" in warning and "data.txt" in warning and "does not see changes" in warning
    assert "Read it with FilesAdapter" in warning
    assert "step read" in with_preview.stderr
    assert payload["reuse_preview"]["uncached"]["warnings"] == []
    assert "do not print this" not in with_preview.stderr
    assert "pinned.txt" not in warning and "project-only.txt" not in warning
    simple_plan = _forge(tmp_path, "plan", str(path))
    assert simple_plan.returncode == 0, simple_plan.stderr
    assert json.loads(simple_plan.stdout)["warnings"] == {"read": [warning]}
    (tmp_path / "data.txt").unlink()
    without_file = _forge(tmp_path, "plan", str(path), "--workspace", "out")
    assert without_file.returncode == 0, without_file.stderr
    assert json.loads(without_file.stdout)["plan_key"] == payload["plan_key"]
    assert json.loads(without_file.stdout)["steps"] == payload["steps"]


def _read_file(path: Path) -> str:
    return path.read_text()


def test_python_plan_warns_for_path_and_skips_pinned_adapter(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    csv = tmp_path / "input.csv"
    csv.write_text("value\n1\n")
    plain = Step("plain", _read_file, inputs={"path": csv}, cache="reuse")
    pinned = Step("pinned", PandasAdapter().read_csv, inputs={"path": csv.name})
    parts = Step("parts", _read_file, each={"path": (str(csv),)}, replay_safe=True, cache="reuse")
    fetched = Step(
        "fetched",
        HubAdapter().fetch_model,
        inputs={"repo_id": "org/model", "revision": "a" * 40, "include": [csv.name]},
    )
    plan = Pipeline("example", [plain, pinned, parts, fetched], base_dir=tmp_path).plan(
        tmp_path / "workspace"
    )
    steps = {step.name: step for step in plan.steps}
    assert steps["pinned"].warnings == steps["fetched"].warnings == ()
    assert any(str(csv) in warning for warning in steps["parts"].warnings)
    assert any(str(csv) in warning for warning in steps["plain"].warnings)


def test_yaml_keeps_numeric_resolution(tmp_path: Path) -> None:
    (tmp_path / "operations.py").write_text("def read(value: dict[str, object]) -> int: return 1\n")
    path = tmp_path / "pipeline.yaml"
    path.write_text(
        "apiVersion: mivern.forge/v1\nkind: Pipeline\nname: example\nsteps:\n"
        "  read:\n    operation: {python: ./operations.py:read}\n"
        "    inputs: {value: {a: 1e-5, b: 1.0e-5, c: 12:30:00, d: 010, e: '2026-01-02'}}\n"
    )
    (step,) = load_pipeline(path).steps
    assert step.inputs["value"] == {
        "a": "1e-5",
        "b": 1e-5,
        "c": 45000,
        "d": 8,
        "e": "2026-01-02",
    }


@pytest.mark.parametrize("value", ["2026-01-02", "2026-01-02T12:30:00Z"])
def test_yaml_plan_tells_user_to_quote_timestamps(tmp_path: Path, value: str) -> None:
    path = tmp_path / "pipeline.yaml"
    path.write_text(
        "apiVersion: mivern.forge/v1\nkind: Pipeline\nname: example\nsteps:\n"
        "  read:\n    operation: {python: ./operations.py:read}\n"
        f"    inputs: {{value: [{value}]}}\n"
    )
    result = _forge(tmp_path, "plan", str(path))
    assert result.returncode == 1
    assert f"{path}:7:" in result.stderr
    assert "Quote" in result.stderr
    assert "validation error" not in result.stderr


def test_yaml_plan_explains_empty_document(tmp_path: Path) -> None:
    path = tmp_path / "pipeline.yaml"
    path.write_text("# No pipeline yet\n")
    result = _forge(tmp_path, "plan", str(path))
    assert result.returncode == 1
    assert str(path) in result.stderr and "empty" in result.stderr
    assert "pipeline mapping" in result.stderr
    assert "validation error" not in result.stderr
