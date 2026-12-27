"""The order of dictionary entries, which a step sees, and of sets, which Python shuffles."""

from __future__ import annotations

import json
import re
import sqlite3
from collections.abc import Callable
from contextlib import closing
from pathlib import Path
from typing import Any

import pytest
from forge_project import ForgeProject
from pydantic import JsonValue
from test_compute_steps import Project as ComputeProject
from test_r2_worker import R2Project, r2  # noqa: F401 - a fixture
from test_r2_worker import project as r2_project  # noqa: F401 - a fixture
from test_remote_steps import Forge, Project, forge, project, remote  # noqa: F401 - fixtures

from mivern_forge import Pipeline, Step, Workspace
from mivern_forge.comparison import _with_parts
from mivern_forge.pipeline.parts import PartList

_STEPS = """
from pathlib import Path


def names(value: dict[str, int]) -> list[str]:
    return list(value)


def nested(value: list[dict[str, dict[str, int]]]) -> list[str]:
    return [name for item in value for inner in item.values() for name in inner]


def loose(value):
    return list(value)


def make() -> dict[str, int]:
    return {"b": 1, "a": 2}


def joined(parts: list[list[str]]) -> str:
    return " ".join("".join(part) for part in parts)


def tags(value: set[str]) -> list[str]:
    return sorted(value)


def groups(value: dict[str, list[frozenset[str]]]) -> dict[str, list[frozenset[str]]]:
    return value


def gate(value: set[str], folder: str) -> int:
    if not Path(folder, "ready").exists():
        raise ValueError("The gate is closed")
    return len(value)


def shuffled() -> set[str]:
    return set("abcdefgh")


def count(value: object) -> int:
    return len(value)
"""
BA: dict[str, JsonValue] = {"b": 1, "a": 2}
AB: dict[str, JsonValue] = {"a": 2, "b": 1}
LETTERS = list("hgfedcba")
_SAFE = {"cache": "reuse", "replay_safe": True}


@pytest.fixture
def files(tmp_path: Path) -> ForgeProject:
    return ForgeProject(tmp_path, _STEPS)


def _read(operation: str, value: object, **step: object) -> dict[str, Any]:
    return {"operation": operation, "inputs": {"value": value}, "cache": "reuse", **step}


@pytest.mark.parametrize(
    ("operation", "first", "second"),
    [
        ("names", BA, AB),
        ("loose", BA, AB),
        ("nested", [{"x": BA}], [{"x": AB}]),
    ],
)
def test_a_reordered_input_is_another_input(
    files: ForgeProject, operation: str, first: object, second: object
) -> None:
    files.pipeline(read=_read(operation, first))
    files.run("one")
    files.pipeline(read=_read(operation, second))
    assert "a different semantic plan" in files.run("one", "--resume", code=1)
    files.run("two")
    assert files.ran("two") == {"read"}
    assert (files.value("one", "read"), files.value("two", "read")) == (["b", "a"], ["a", "b"])

    shown = files.forge("explain", "two", "read")
    assert "Changed since run one:\n  params\n" in shown
    assert "binding.value  has the same entries in another order" in shown
    refused = files.run("three", "--carry", "read=one", code=1)
    assert "the order of the entries in params.binding.value" in refused

    # The order that ran first still has its result.
    files.pipeline(read=_read(operation, first))
    files.run("four")
    assert files.ran("four") == set()


def test_items_of_each_that_differ_only_in_order_are_two_parts(files: ForgeProject) -> None:
    steps: dict[str, dict[str, Any]] = {
        "read": {"operation": "names", "each": {"value": [BA, AB, BA]}, **_SAFE},
        "joined": {"operation": "joined", "inputs": {"parts": "step://read/result"}},
    }
    files.pipeline(**steps)
    files.run("one")
    assert files.value("one", "joined") == "ba ab ba"
    parts = files.record("one").steps["read"].parts
    assert parts is not None and set(parts.records) == {"read:0", "read:1"}

    steps["read"]["each"] = {"value": [AB, AB, BA]}
    files.pipeline(**steps)
    assert "a different semantic plan" in files.run("one", "--resume", code=1)
    files.run("two")
    assert files.value("two", "joined") == "ab ab ba"
    shown = files.forge("explain", "two", "read")
    assert "  each\n    value  has the same entries in another order" in shown
    part = json.loads(files.forge("explain", "two", "read", "--part", "0", "--json"))
    assert part["previous_task_key"] == part["task_key"] and part["changed_parts"] == []


def test_a_later_step_gets_the_order_that_the_earlier_one_returned(files: ForgeProject) -> None:
    make = {"operation": "make", "cache": "reuse"}
    files.pipeline(make=make, read=_read("names", "step://make/result"))
    files.run("one")
    assert files.value("one", "read") == ["b", "a"]
    files.write(_STEPS.replace('{"b": 1, "a": 2}', '{"a": 2, "b": 1}'))
    files.run("two")
    assert files.ran("two") == {"make", "read"}
    assert files.value("two", "read") == ["a", "b"]


def test_the_result_of_a_step_can_be_the_list_of_each(files: ForgeProject) -> None:
    files.write(_STEPS + "\n\ndef items() -> list[dict[str, int]]:\n    return [make()] * 2\n")
    files.pipeline(
        items={"operation": "items"},
        read={"operation": "names", "each": {"value": "step://items/result"}, **_SAFE},
        joined={"operation": "joined", "inputs": {"parts": "step://read/result"}},
    )
    files.run("one")
    assert files.value("one", "joined") == "ba ba"


def _key(function: Callable[..., object], inputs: dict[str, object] | None = None) -> str:
    plan = Pipeline("x", [Step("read", function, inputs=inputs or {})]).plan(".")
    return plan.steps[0].task_key({})


def _default(value: dict[str, int]) -> Callable[..., object]:
    def read(value: dict[str, int] = value) -> list[str]:
        return list(value)

    return read


def _captured(value: dict[str, int]) -> Callable[..., object]:
    def read() -> list[str]:
        return list(value)

    return read


@pytest.mark.parametrize("build", [_default, _captured])
def test_the_order_of_a_default_and_of_a_captured_value_counts(
    build: Callable[[dict[str, JsonValue]], Callable[..., object]],
) -> None:
    assert _key(build(BA)) != _key(build(AB))
    assert _key(build(BA)) == _key(build(dict(BA)))


def test_the_order_of_the_inputs_themselves_does_not_count() -> None:
    def add(a: int, b: int) -> int:
        return a + b

    assert _key(add, {"a": 1, "b": 2}) == _key(add, {"b": 2, "a": 1})


@pytest.mark.parametrize("value", [AB, 3, [1, 2], {"a": {"b": 1, "c": 2}}])
def test_a_value_in_sorted_order_adds_nothing_to_the_key(tmp_path: Path, value: object) -> None:
    def read(value: object) -> int:
        return 1

    pipeline = Pipeline("x", [Step("read", read, inputs={"value": value})])
    assert "order" not in pipeline.plan(tmp_path).snapshot["steps"]["read"]["params"]


def test_equal_parts_have_equal_order() -> None:
    parts = PartList.of([BA, AB, {"x": [BA]}, {"x": [AB]}, dict(BA)])
    assert parts.first == (0, 1, 2, 3, 0)


def test_a_local_worker_gets_the_same_order(tmp_path: Path) -> None:
    files = ForgeProject(tmp_path, _STEPS)
    files.pipeline(
        make={"operation": "make", "compute": {}},
        read={"operation": "names", "inputs": {"value": "step://make/result"}, "compute": {}},
        given={"operation": "names", "inputs": {"value": BA}, "compute": {}},
        parts={"operation": "names", "each": {"value": [BA, AB]}, "compute": {}, **_SAFE},
        joined={"operation": "joined", "inputs": {"parts": "step://parts/result"}},
    )
    files.run("one")
    assert files.value("one", "read") == files.value("one", "given") == ["b", "a"]
    assert files.value("one", "joined") == "ba ab"


def test_a_modal_worker_gets_the_same_order(
    project: Project,  # noqa: F811 - a fixture
    forge: Forge,  # noqa: F811 - a fixture
) -> None:
    steps = project.root / "steps.py"
    steps.write_text(steps.read_text() + _STEPS)
    settings = {"compute": {"max_duration": 60}, "replay_safe": True}
    project.pipeline(
        make={"operation": "make", **settings},
        read={"operation": "names", "inputs": {"value": "step://make/result"}, **settings},
        given={"operation": "names", "inputs": {"value": BA}, **settings},
        parts={"operation": "names", "each": {"value": [BA, AB]}, **settings},
        joined={"operation": "joined", "inputs": {"parts": "step://parts/result"}},
    )
    forge.run()
    assert project.value("read") == project.value("given") == ["b", "a"]
    assert project.value("joined") == "ba ab"


def test_a_worker_of_vast_gets_the_same_order(
    r2_project: R2Project,  # noqa: F811 - a fixture
) -> None:
    r2_project.write("steps.py", _STEPS)
    step = r2_project.step("names", inputs={"value": BA})
    launch = r2_project.launch(step)
    r2_project.run(launch)
    assert r2_project.value(launch) == ["b", "a"]


def test_a_set_has_one_order_in_every_process(files: ForgeProject, tmp_path: Path) -> None:
    files.pipeline(
        tags=_read("tags", LETTERS),
        groups=_read("groups", {"x": [LETTERS]}),
        gate={
            "operation": "gate",
            "inputs": {"value": LETTERS, "folder": str(tmp_path)},
            "needs": ["tags", "groups"],
            "replay_safe": True,
        },
    )
    files.run("one", code=1, seed=1)
    (tmp_path / "ready").touch()
    files.run("one", "--resume", seed=2)
    assert files.value("one", "tags") == sorted(LETTERS)
    assert files.value("one", "groups") == {"x": [sorted(LETTERS)]}
    files.run("two", seed=3)
    assert files.ran("two") == {"gate"}


def test_retry_of_a_step_with_a_set(files: ForgeProject, tmp_path: Path) -> None:
    files.pipeline(
        gate={"operation": "gate", "inputs": {"value": LETTERS, "folder": str(tmp_path)}}
    )
    files.run("one", code=1, seed=1)
    (tmp_path / "ready").touch()
    files.forge("retry", "one", "gate", seed=2)
    assert files.value("one", "gate") == 8


def test_a_returned_set_is_saved_in_one_order(files: ForgeProject) -> None:
    files.pipeline(
        shuffled={"operation": "shuffled"}, count=_read("count", "step://shuffled/result")
    )
    for seed in (1, 2):
        files.run(f"seed{seed}", seed=seed)
        assert files.value(f"seed{seed}", "shuffled") == sorted(LETTERS)
    assert files.ran("seed2") == {"shuffled"}


_SCRIPT = """
import sys

from mivern_forge import Compute, Pipeline, Step


def tags(value: frozenset[str] = frozenset("abcdefgh")) -> list[str]:
    return sorted(value)


if __name__ == "__main__":
    steps = [Step("tags", tags, cache="reuse"), Step("there", tags, compute=Compute())]
    Pipeline("x", steps).run(sys.argv[1], run_id=sys.argv[2])
"""


def test_a_set_as_a_default_works_in_every_process(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = ComputeProject(tmp_path)  # noqa: F811 - not the fixture
    project.write("script.py", _SCRIPT)
    for seed in ("1", "2"):
        monkeypatch.setenv("PYTHONHASHSEED", seed)
        project.python("script.py", str(project.workspace), f"seed{seed}")
        assert project.value(f"seed{seed}", "there") == sorted(LETTERS)
    second = Workspace(project.workspace).run("seed2").steps["tags"]
    assert second.result is not None and not second.attempts


def _forget_order(files: ForgeProject, run_id: str) -> None:
    """Turn the plan of a run into one of Forge 0.1, which says nothing about the order."""
    with closing(sqlite3.connect(files.workspace / "control.sqlite")) as db, db:
        (text,) = db.execute("SELECT plan_json FROM runs WHERE run_id=?", (run_id,)).fetchone()
        plan = json.loads(text)
        for entry in plan["steps"].values():
            del entry["order"]
            entry["params"].pop("order", None)
        text = json.dumps(plan, sort_keys=True, separators=(",", ":"))
        db.execute("UPDATE runs SET plan_json=? WHERE run_id=?", (text, run_id))


def test_a_run_without_an_order_can_still_be_read_compared_and_carried(
    files: ForgeProject,
) -> None:
    steps = {
        "read": _read("names", BA),
        "parts": {"operation": "names", "each": {"value": [BA, {"c": 1}]}, **_SAFE},
        "last": {"operation": "count", "inputs": {"value": "step://read/result"}},
    }
    files.pipeline(**steps)
    files.run("one")
    _forget_order(files, "one")
    assert "succeeded" in files.forge("show", "one")

    steps["read"] = _read("names", AB)
    files.pipeline(**steps)
    preview = files.run("two", "--carry", "read=one", code=1)
    (code,) = re.findall(r"--confirm (\w+)", preview)
    files.run("two", "--carry", "read=one", "--confirm", code, "--reason", "same")
    assert "read" not in files.ran("two")
    assert "another order" not in files.forge("explain", "two", "read", "--against", "one")
    for options in ((), ("--part", "0")):
        shown = json.loads(files.forge("explain", "two", "parts", "--json", *options))
        assert shown["changed_parts"] == [] and "reordered" not in shown
    shown = files.forge("explain", "one", "parts", "--part", "0", "--against", "two")
    assert "no part with this value" not in shown


def test_parts_that_differ_only_in_order_keep_their_own_names(files: ForgeProject) -> None:
    files.pipeline(parts={"operation": "names", "each": {"value": [BA, AB, {"c": 1}]}, **_SAFE})
    files.run("one")
    names = [name for name, _ in _with_parts(files.record("one"), ordered=False)]
    assert names == [
        "parts",
        'parts {"b":1,"a":2} in this order',
        'parts {"a":2,"b":1} in this order',
        'parts {"c":1}',
    ]


def test_two_parts_never_compare_with_one_part_of_a_run_without_an_order(
    files: ForgeProject,
) -> None:
    for name, values in (("one", [BA]), ("two", [BA, AB])):
        files.pipeline(parts={"operation": "names", "each": {"value": values}, **_SAFE})
        files.run(name)
    shown = files.forge("explain", "two", "parts", "--part", "0", "--against", "one")
    assert "no part with this value" not in shown
    _forget_order(files, "one")
    for part in ("0", "1"):
        shown = files.forge("explain", "two", "parts", "--part", part, "--against", "one")
        assert "Run one has no part with this value to compare with" in shown


def test_a_default_that_another_step_reorders_is_refused(tmp_path: Path) -> None:
    def names(value: dict[str, int] = {"a": 1, "b": 2}) -> list[str]:  # noqa: B006 - the case
        return list(value)

    def reorder() -> None:
        default = names.__defaults__
        assert default is not None
        default[0]["a"] = default[0].pop("a")

    first = Step("first", reorder)
    pipeline = Pipeline("x", [first, Step("names", names, needs=[first])])
    with pytest.raises(ValueError, match="changed after planning"):
        pipeline.run(tmp_path)
