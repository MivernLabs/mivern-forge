"""How the state of a run saves the list of a step with ``each``, and its parts."""

from __future__ import annotations

import sqlite3
import uuid
from contextlib import closing
from pathlib import Path
from typing import Any

import pytest

from mivern_forge.pipeline.parts import PartList, is_part, owning_step, part_name
from mivern_forge.pipeline.state import Location, PlanChanged, RunEvent, StateStore

STORE = Location("local", '{"path": "artifacts"}')
PLAN = {
    "steps": {
        "files": {"inputs": {}},
        "clean": {"operation": {}, "inputs": {}, "each": {"file": "step://files/result"}},
        "report": {"inputs": {"cleaned": "step://clean/result"}},
    }
}


def _key(name: str) -> str:
    return name.encode().hex().ljust(64, "0")


def _open(state: StateStore, values: list[Any]) -> list[str]:
    parts = PartList.of(values)
    names = [part_name("clean", position) for position in parts.positions]
    state.open_parts("r", "clean", parts, {n: _key(n) for n in names}, source={"artifact_id": "a"})
    return names


@pytest.fixture
def state(tmp_path: Path) -> StateStore:
    state = StateStore(tmp_path)
    state.initialize()
    state.register("r", "k", PLAN, list(PLAN["steps"]), pipeline="p")
    state.begin_run("r")
    return state


def _start(state: StateStore, name: str, **options: Any) -> str:
    attempt = uuid.uuid4().hex
    state.start_attempt("r", name, _key(name), attempt, inputs={}, store=STORE, **options)
    return attempt


def _finish(state: StateStore, name: str) -> str:
    attempt = _start(state, name)
    outputs = {"result": {"path": attempt}}
    state.accept_attempt(
        "r", name, attempt, outputs, reusable=True, event=("succeeded", ""), replaced={}
    )
    return attempt


def _statuses(state: StateStore) -> dict[str, str]:
    with state.connection() as db:
        return dict(db.execute("SELECT name, status FROM tasks").fetchall())


def test_names_of_parts() -> None:
    assert (part_name("clean", 17), owning_step("clean:17")) == ("clean:17", "clean")
    assert owning_step("clean") == "clean" and is_part("clean:0") and not is_part("clean")


def test_equal_values_share_the_first_position() -> None:
    parts = PartList.of(["b", "a", "b", {"x": 1, "y": 2}, {"y": 2, "x": 1}])
    # A step can depend on the order of the entries, so it counts.
    assert parts.first == (0, 1, 0, 3, 4)
    assert (parts.positions, parts.names("s")[2]) == ((0, 1, 3, 4), "s:0")
    assert PartList.of([1, 1.0, True, "1"]).first == (
        0,
        1,
        2,
        3,
    )  # Python calls some of them equal.
    assert PartList.of([]).positions == ()


def test_the_list_and_the_keys_are_saved_before_a_part_starts(state: StateStore) -> None:
    assert "parts" not in state.status("r")
    _open(state, ["a", "b", "a"])
    with closing(sqlite3.connect(state.path)) as db:
        (row,) = db.execute(
            "SELECT run_id, step, source_json, values_json, first_json FROM part_lists"
        )
        keys = db.execute("SELECT name, task_key FROM tasks WHERE name LIKE 'clean:%'").fetchall()
        assert db.execute("PRAGMA user_version").fetchone() == (2,)
    assert row == ("r", "clean", '{"artifact_id": "a"}', '["a","b","a"]', "[0, 1, 0]")
    assert keys == [(name, _key(name)) for name in ("clean:0", "clean:1")]


def test_status_has_the_parts_apart_from_the_steps(state: StateStore) -> None:
    _open(state, ["a", "b", "a"])
    status = state.status("r")
    assert [task["name"] for task in status["tasks"]] == ["clean", "files", "report"]
    assert [task["name"] for task in status["parts"]["clean"]] == ["clean:0", "clean:1", "clean:0"]
    assert _statuses(state)["clean"] == "running"


def test_the_list_of_a_run_does_not_change(state: StateStore) -> None:
    names = _open(state, ["a", "b"])
    _finish(state, names[0])
    before = state.status("r")
    _open(state, ["a", "b"])
    for values in (["a"], ["b", "a"], ["a", "b", "c"], []):
        with pytest.raises(PlanChanged, match="Use a new run ID"):
            _open(state, values)
    assert state.status("r") == before


def test_an_empty_list_is_a_saved_list(state: StateStore) -> None:
    assert _open(state, []) == []
    assert state.status("r")["parts"] == {"clean": []}


def test_a_new_result_detaches_only_its_readers(state: StateStore) -> None:
    def held() -> set[str]:
        return {task["name"] for task in state.status("r")["tasks"] if task["result_id"]}

    def replace(name: str) -> None:
        result = state.task("r", name)["result_id"]
        state.mark_invalid(result, "corrupt", run_id="r", step=name, detail="")
        _finish(state, name)

    names = _open(state, ["a", "b"])
    for name in ("files", *names, "clean", "report"):
        _finish(state, name)
    assert held() == {"files", "clean", "report"}
    replace(names[0])
    assert held() == {"files"}  # Forge can stop here, before the step has its next result.
    _finish(state, "clean")
    _finish(state, "report")
    assert held() == {"files", "clean", "report"}
    replace("files")
    assert held() == {"files"}
    assert all(task["result_id"] for task in state.status("r")["parts"]["clean"])


@pytest.mark.parametrize("limit", [1, 2])
def test_a_part_without_automatic_retries_needs_a_resume(state: StateStore, limit: int) -> None:
    (used, left, corrupt) = names = _open(state, list("abc"))
    outcomes = ("infrastructure-failure", "infrastructure-failure", "input-corrupt")
    for name, count, outcome in zip(names, (limit, limit - 1, limit), outcomes, strict=True):
        for cause in (None, *["automatic"] * count):
            attempt = _start(state, name, cause=cause)
            state.fail_attempt("r", name, attempt, "broke", outcome_class=outcome)
    state.begin_run("r", resume=False, retries=limit)
    found = _statuses(state)
    assert (found[used], found[left], found[corrupt]) == ("failed", "pending", "pending")
    assert list(state.failed_parts("r", "clean")) == [used]
    _start(state, used, cause="automatic")  # Forge stops here, so this attempt has no failure.
    state.begin_run("r", resume=False, retries=limit)
    assert _statuses(state)[used] == "pending"


def test_a_failed_step_detaches_its_readers(state: StateStore) -> None:
    for name in ("files", *_open(state, ["a"]), "clean", "report"):
        _finish(state, name)
    state.fail_step("r", "clean", "1 of 1 parts failed")
    assert [task["name"] for task in state.status("r")["tasks"] if task["result_id"]] == ["files"]


@pytest.mark.parametrize("resume", [True, False])
def test_only_a_resume_starts_failed_parts_again(state: StateStore, resume: bool) -> None:
    names = _open(state, list("abcd"))
    for name, outcome in zip(names, ("job-failure", "infrastructure-failure"), strict=False):
        state.fail_attempt("r", name, _start(state, name), f"{name} broke", outcome_class=outcome)
    _start(state, names[2])  # Forge stops here, and part 3 never started.
    for _ in range(2):  # A part that Forge stopped does not count as failed on the next start.
        state.begin_run("r", resume=resume)
        found = _statuses(state)
        assert [found[name] for name in names[1:]] == ["pending"] * 3
        assert found[names[0]] == ("pending" if resume else "failed")
        assert state.failed_parts("r", "clean") == ({} if resume else {names[0]: "clean:0 broke"})


def test_failed_parts_are_in_list_order(state: StateStore) -> None:
    names = _open(state, list(range(12)))
    for name in reversed(names):
        state.fail_attempt("r", name, _start(state, name), name)
    assert list(state.failed_parts("r", "clean")) == names
    assert state.failed_parts("r", "report") == {}


def test_a_failed_part_does_not_end_the_run_of_a_stopped_process(state: StateStore) -> None:
    names = _open(state, ["a", "b"])
    request = {"reusable": False, "replaced": {}}
    modal = Location("modal", "{}")
    attempts = [
        _start(state, name, adapter="modal", request=request, location=modal) for name in names
    ]
    assert [item.step for item in state.open_attempts("remote")] == names
    state.fail_attempt("r", names[0], attempts[0], "broke", outcome_class="job-failure")
    assert state.failed_attempts() == []
    state.fail_attempt("r", "files", _start(state, "files", adapter="local"), "broke")
    assert [failure.step for failure in state.failed_attempts()] == ["files"]


def test_the_end_of_a_run_counts_the_parts(state: StateStore) -> None:
    names = _open(state, ["a", "b"])
    for name in ("files", names[0], "clean", "report"):
        _finish(state, name)
    assert state.finish_run("r") == "failed"
    with state.connection() as db:
        skipped = db.execute("SELECT step FROM events WHERE event='not-started'").fetchall()
    assert skipped == []  # A part without a start is no news. Its step says how many there are.
    state.begin_run("r")
    _finish(state, names[1])
    _finish(state, "clean")
    assert state.finish_run("r") == "failed"  # The new part detached clean, and that one report.


def test_the_failure_of_the_step_is_saved(state: StateStore) -> None:
    _open(state, ["a"])
    state.fail_step("r", "clean", "1 of 1 parts failed")
    assert _statuses(state)["clean"] == "failed"
    assert state.logs("r")[-1]["detail"] == "1 of 1 parts failed"


def test_an_observer_hears_of_the_list_and_of_each_part(tmp_path: Path) -> None:
    heard: list[RunEvent] = []
    state = StateStore(tmp_path, on_event=heard.append)
    state.initialize()
    state.register("r", "k", PLAN, list(PLAN["steps"]), pipeline="p")
    state.event_run = "r"
    state.begin_run("r")
    names = _open(state, ["a", "b"])
    _finish(state, names[0])
    state.fail_attempt("r", names[1], _start(state, names[1]), "broke")
    assert [(event.step, event.event) for event in heard] == [
        (None, "run-started"),
        ("clean", "parts"),
        (names[0], "started"),
        (names[0], "succeeded"),
        (names[1], "started"),
        (names[1], "failed"),
    ]
    assert heard[1].parts == (0, 1)
    state.begin_run("r")
    assert heard[-1].steps == ("clean", "files", "report")


def test_an_open_attempt_of_a_chain_refers_to_one_part(tmp_path: Path) -> None:
    clean = {"operation": {}, "inputs": {}, "each": {"file": ["a", "b"]}}
    count = {
        "operation": {},
        "inputs": {"all": "step://clean/result"},
        "each": {"path": "step://clean/result"},
    }
    plan = {"steps": {"clean": clean, "count": count}}
    state = StateStore(tmp_path)
    state.initialize()
    state.register("r", "k", plan, list(plan["steps"]), pipeline="p")
    state.begin_run("r")
    for step in plan["steps"]:
        parts = PartList.of(["a", "b"])
        keys = {name: _key(name) for name in parts.names(step)}
        state.open_parts("r", step, parts, keys, source=None)
    request: dict[str, Any] = {"reusable": True, "replaced": {}}
    assert state.open_attempt(_start(state, "clean:1", request=request)).references == {}
    assert state.open_attempt(_start(state, "count:1", request=request)).references == {
        "all": "step://clean/result",
        "path": "step://clean:1/result",
    }


def test_the_maker_of_a_part_has_the_plan_entry_of_its_step(state: StateStore) -> None:
    (name,) = _open(state, ["a"])
    assert state.made_result(_finish(state, name)).entry == PLAN["steps"]["clean"]
