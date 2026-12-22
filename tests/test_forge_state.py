"""State version 2, its migration, and the guarantees that a local workspace gives."""

from __future__ import annotations

import json
import os
import shutil
import sqlite3
import subprocess
import sys
from collections.abc import Iterator
from contextlib import closing
from pathlib import Path
from threading import Event, Thread

import pytest
from forge_state_fixture import (
    VERSION_1_RUNS,
    Numbers,
    after,
    number,
    numbers,
    run_numbers,
    version_1_workspace,
)

from mivern_forge import Workspace
from mivern_forge.cli import main
from mivern_forge.pipeline.artifacts import ArtifactRef
from mivern_forge.pipeline.operations import TaskContext
from mivern_forge.pipeline.planning import PipelineSpec, compile_pipeline_spec
from mivern_forge.pipeline.runner import LocalRunner
from mivern_forge.pipeline.state import ControllerBusy, controller_lock
from mivern_forge.pipeline.state_schema import prepare_state
from mivern_forge.pipeline.storage import FileArtifactStore
from mivern_forge.pipeline.verification import StepCompletion
from mivern_forge.preview import preview_reuse
from mivern_forge.workspace import ResultRecord, RunRecord

TESTS = Path(__file__).resolve().parent
RESULT_FIELDS = "run_id, step, attempt_id, reusable, migrated, invalid_reason"


def _query(path: Path, sql: str) -> list[tuple[object, ...]]:
    with closing(sqlite3.connect(path / "control.sqlite")) as db:
        return db.execute(sql).fetchall()


def _change(path: Path, sql: str) -> None:
    with closing(sqlite3.connect(path / "control.sqlite")) as db, db:
        db.execute(sql)


def _dump(database: Path) -> list[str]:
    with closing(sqlite3.connect(database)) as db:
        return list(db.iterdump())


def _result(path: Path, run_id: str, step: str) -> ResultRecord:
    result = Workspace(path).run(run_id).steps[step].result
    assert result is not None
    return result


def _damage(path: Path, run_id: str, step: str, *, store: str = "artifacts") -> Path:
    """Change one byte of a saved file, without a change of its size."""
    file = path / store / _result(path, run_id, step).outputs["number"].path / "payload/number.json"
    file.write_bytes(file.read_bytes().replace(b":", b";"))
    return file


def _runner(
    path: Path, steps: Numbers, *, store: str | None = None, concurrency: int = 1
) -> LocalRunner:
    artifacts = FileArtifactStore(path / store, steps.registry.contracts) if store else None
    return LocalRunner(path, steps.registry, artifacts, concurrency=concurrency)


def _crash_copies(job: str, folder: Path) -> Iterator[Path]:
    """Yield the workspace of each killed process, in the order of its last action."""
    subprocess.run(
        [sys.executable, str(TESTS / "forge_crash_fixture.py"), job, str(folder)],
        check=True,
        capture_output=True,
        timeout=120,
    )
    copies = len(list(folder.iterdir()))
    assert copies > 10
    for index in range(1, copies):
        yield folder / str(index)


def _die(value: int, context: TaskContext) -> None:
    raise KeyboardInterrupt


_NEW_FIELDS = {
    "created_at",
    "identity_version",
    "result_id",
    "attempt_id",
    "origin_id",
    "location_id",
    "reusable",
    "migrated",
    "run_id",
    "step",
    "adapter",
}


def _without_new_fields(run: RunRecord) -> dict[str, object]:
    record = run.model_dump(mode="json", exclude={"created_at", "identity_version"})
    for step in record["steps"].values():
        for item in (*step["attempts"], *filter(None, [step["result"]])):
            for name in _NEW_FIELDS:
                item.pop(name, None)
    return dict(record)


def test_read_interface_versions_return_the_same_records(tmp_path: Path) -> None:
    path = version_1_workspace(tmp_path / "workspace")
    workspace = Workspace(path)
    order = [run.run_id for run in workspace.runs()]
    before = {run_id: workspace.run(run_id) for run_id in order}
    logs = {run_id: workspace.logs(run_id) for run_id in order}
    keys = [str(row[0]) for row in _query(path, "SELECT DISTINCT task_key FROM tasks")]
    cached = {key: found and found.outputs for key in keys if (found := workspace.reusable(key))}

    prepare_state(path / "control.sqlite")
    converted = (path / "control.sqlite").read_bytes()
    assert [run.run_id for run in workspace.runs()] == order == list(reversed(VERSION_1_RUNS))
    for run_id, old in before.items():
        new = workspace.run(run_id)
        assert _without_new_fields(new) == _without_new_fields(old)
        assert (old.identity_version, new.identity_version, new.created_at) == (None, 1, None)
        for step in new.steps.values():
            assert (step.result is None) or step.result.location_id == 1
        assert workspace.logs(run_id) == logs[run_id]
    reusable = {key: found and found.outputs for key in keys if (found := workspace.reusable(key))}
    assert reusable.keys() == cached.keys()
    assert reusable == cached
    assert (path / "control.sqlite").read_bytes() == converted


def test_workspace_migration(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    path = version_1_workspace(tmp_path / "workspace")
    original = _dump(path / "control.sqlite")
    old = {
        table: _query(path, f"SELECT * FROM {table} ORDER BY rowid")
        for table in ("runs", "attempts", "events", "run_details")
    }
    outputs = _query(path, "SELECT run_id, name, status, attempt_id, outputs_json FROM tasks")
    prepare_state(path / "control.sqlite")
    copy = path / "control.v1.sqlite"
    assert capsys.readouterr().err == (
        f"forge: Converted the workspace state to version 2. The old state is in {copy}.\n"
    )
    assert _dump(copy) == original
    assert copy.stat().st_mode == (path / "control.sqlite").stat().st_mode
    assert not (path / "control.v1.sqlite.tmp").exists()

    # Runs, attempts, events and details are the same rows.
    columns = "run_id, plan_key, plan_json, status, cancel_requested, updated_at"
    assert _query(path, f"SELECT {columns} FROM runs ORDER BY rowid") == old["runs"]
    columns = "attempt_id, run_id, step, task_key, status, error, created_at, updated_at"
    assert _query(path, f"SELECT {columns} FROM attempts ORDER BY rowid") == old["attempts"]
    columns = "sequence, run_id, step, event, detail, created_at"
    assert _query(path, f"SELECT {columns} FROM events ORDER BY sequence") == old["events"]
    assert _query(path, "SELECT * FROM run_details ORDER BY rowid") == old["run_details"]
    assert _query(path, "SELECT DISTINCT adapter, location_id FROM attempts") == [("in-process", 1)]
    assert _query(path, "SELECT * FROM locations") == [(1, "local", None)]

    # Every task keeps its status and its outputs.
    joined = "FROM tasks LEFT JOIN results USING (result_id) ORDER BY tasks.rowid"
    assert (
        _query(path, f"SELECT tasks.run_id, name, status, tasks.attempt_id, outputs_json {joined}")
        == outputs
    )
    attempts = {
        name: [row[0] for row in old["attempts"] if row[1:3] == name]
        for name in {(row[1], row[2]) for row in old["attempts"]}
    }
    executed = _query(
        path, f"SELECT {RESULT_FIELDS} FROM results WHERE origin_id IS NULL ORDER BY attempt_id"
    )
    first, first_again = attempts["first", "number"]
    assert executed == sorted(
        [
            (*name, attempts[name][-1], reusable, 1, None)
            for name, reusable in (
                (("executed", "number"), 1),
                (("first", "number"), 1),
                (("twins", "a"), 0),
                (("twins", "b"), 0),
                (("half-twins", "a"), 0),
                (("failed-reuse", "number"), 1),
                (("failed-never", "number"), 0),
                (("stuck", "number"), 1),
                (("interrupted", "a"), 0),
                (("outside", "a"), 1),
            )
        ]
        # No task holds this result any more, but `second` took it.
        + [("first", "number", first, 0, 1, None)],
        key=lambda row: str(row[2]),
    )
    assert first != first_again
    assert _query(
        path,
        "SELECT reused.run_id, reused.step, reused.reusable, reused.migrated, origin.attempt_id "
        "FROM results AS reused JOIN results AS origin ON origin.result_id = reused.origin_id "
        "ORDER BY reused.run_id",
    ) == [
        ("mixed", "a", 0, 1, attempts["executed", "number"][0]),
        ("reused", "number", 0, 1, attempts["executed", "number"][0]),
        ("second", "number", 0, 1, first),
    ]
    assert _query(path, "PRAGMA foreign_key_check") == []

    converted = (path / "control.sqlite").read_bytes()
    prepare_state(path / "control.sqlite")
    assert (path / "control.sqlite").read_bytes() == converted
    assert capsys.readouterr().err == ""


def test_workspace_migration_keeps_a_cache_row_of_an_unknown_attempt(tmp_path: Path) -> None:
    path = version_1_workspace(tmp_path / "workspace")
    (attempt,) = _query(path, "SELECT attempt_id FROM tasks WHERE run_id='executed'")
    for table in ("run_details", "attempts", "tasks", "runs"):
        _change(path, f"DELETE FROM {table} WHERE run_id IN ('executed', 'reused', 'mixed')")
    prepare_state(path / "control.sqlite")
    rows = _query(path, f"SELECT {RESULT_FIELDS} FROM results WHERE run_id IS NULL")
    assert rows == [(None, None, *attempt, 1, 1, None)]
    steps = Numbers()
    assert run_numbers(_runner(path, steps), VERSION_1_RUNS["executed"], "new") == "succeeded"
    assert not steps.calls


@pytest.mark.parametrize("job", ["convert", "copy"])
def test_workspace_migration_survives_a_crash_anywhere(tmp_path: Path, job: str) -> None:
    reference = version_1_workspace(tmp_path / "reference")
    version_1 = _dump(reference / "control.sqlite")
    records = Workspace(reference).runs()
    prepare_state(reference / "control.sqlite")
    version_2 = _dump(reference / "control.sqlite")
    new_records = Workspace(reference).runs()

    crashes = tmp_path / "crashes"
    crashes.mkdir()
    seen = set()
    for path in _crash_copies(job, crashes):
        (version,) = _query(path, "PRAGMA user_version")[0]
        seen.add(version)
        assert Workspace(path).runs() == (records if version == 1 else new_records)
        copy = path / "control.v1.sqlite"
        if copy.exists():
            assert _dump(copy) == version_1
        prepare_state(path / "control.sqlite")
        assert _dump(path / "control.sqlite") == version_2
        assert _dump(copy) == version_1
        assert not (path / "control.v1.sqlite.tmp").exists()
    assert seen == ({1, 2} if job == "convert" else {1})


def test_workspace_migration_copies_again_after_a_version_1_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = version_1_workspace(tmp_path / "workspace")

    def fail(_: sqlite3.Connection) -> None:
        raise sqlite3.OperationalError("database or disk is full")

    with monkeypatch.context() as patch:
        patch.setattr("mivern_forge.pipeline.state_schema._convert", fail)
        with pytest.raises(sqlite3.OperationalError):
            prepare_state(path / "control.sqlite")
    copy = path / "control.v1.sqlite"
    assert _dump(copy) == _dump(path / "control.sqlite")
    _change(path, "INSERT INTO runs VALUES ('legacy', 'plan', '{}', 'succeeded', 0, 'now')")
    version_1 = _dump(path / "control.sqlite")
    prepare_state(path / "control.sqlite")
    assert _dump(copy) == version_1
    assert [run.run_id for run in Workspace(path).runs(limit=1)] == ["legacy"]


def test_workspace_migration_without_run_details(tmp_path: Path) -> None:
    path = version_1_workspace(tmp_path / "workspace")
    _change(path, "DROP TABLE run_details")
    prepare_state(path / "control.sqlite")
    record = Workspace(path).run("executed")
    assert (record.pipeline, record.details, record.status) == (None, None, "succeeded")
    steps = Numbers()
    run_numbers(_runner(path, steps), VERSION_1_RUNS["executed"], "executed")
    assert Workspace(path).run("executed").pipeline == "numbers"
    assert not steps.calls


def test_workspace_migration_names_runs_that_cannot_go_on(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = version_1_workspace(tmp_path / "workspace")
    # A pipeline of Python functions differs from the fixture in its operation names only.
    names = "'interrupted', 'mixed', 'executed'"
    callable_name = f"python.{'ab' * 12}@1"
    _change(
        path,
        f"UPDATE runs SET plan_json=replace(plan_json, 'example.number@1', '{callable_name}') "
        f"WHERE run_id IN ({names})",
    )
    details = json.dumps({"distributions": [{"name": "mivern-forge", "version": "0.4.0"}]})
    _change(path, f"UPDATE run_details SET details_json='{details}' WHERE run_id='mixed'")
    prepare_state(path / "control.sqlite")
    assert capsys.readouterr().err == (
        "forge: Converted the workspace state to version 2. The old state is in "
        f"{path / 'control.v1.sqlite'}. These unfinished runs have Python function steps and "
        "cannot go on in this version of Forge: interrupted, mixed (Forge 0.4.0).\n"
    )


def test_workspace_migration_finds_results_outside_the_workspace(tmp_path: Path) -> None:
    path = version_1_workspace(tmp_path / "workspace")
    spec = VERSION_1_RUNS["outside"]
    steps = Numbers()
    default = _runner(path, steps)
    # The default store does not hold the files. That says nothing about the files.
    assert default.cancel("outside") == "cancelled"
    assert run_numbers(default, numbers(a=number(8)), "elsewhere") == "succeeded"
    assert steps.calls == {8: 1}
    assert _query(path, "SELECT 1 FROM results WHERE invalid_at IS NOT NULL") == []

    outside = _runner(path, steps, store="outside")
    assert run_numbers(outside, spec, "outside", resume=True) == "succeeded"
    assert steps.calls == {8: 1, 80: 1}
    assert _result(path, "outside", "a").migrated
    # A new result names its store, so any runner finds it.
    assert run_numbers(default, numbers(b=number(8)), "later") == "succeeded"
    assert run_numbers(default, spec, "outside", resume=True) == "succeeded"
    assert steps.calls == {8: 1, 80: 1}
    assert _query(path, "SELECT kind, identity_json FROM locations ORDER BY location_id") == [
        ("local", None),
        ("local", json.dumps({"path": "artifacts"})),
        ("local", json.dumps({"path": str(path / "outside")})),
    ]


@pytest.mark.parametrize("run_id", ["failed-reuse", "failed-never"])
@pytest.mark.parametrize("damaged", [False, True])
def test_workspace_migration_checks_a_failed_task(
    tmp_path: Path, run_id: str, damaged: bool
) -> None:
    path = version_1_workspace(tmp_path / "resumed")
    # A process that was killed later leaves the run `running`, as in the run `stuck`.
    _change(path, f"UPDATE runs SET status='running' WHERE run_id='{run_id}'")
    if damaged:
        _damage(path, run_id, "number")
    other = tmp_path / "cancelled"
    shutil.copytree(path, other)
    steps = Numbers()
    spec = VERSION_1_RUNS[run_id]
    assert run_numbers(_runner(path, steps), spec, run_id, resume=True) == "succeeded"
    assert steps.calls.total() == damaged
    assert _result(path, run_id, "number").migrated is not damaged

    assert _runner(other, Numbers()).cancel(run_id) == ("cancelled" if damaged else "succeeded")
    assert Workspace(other).run(run_id).steps["number"].status == (
        "invalid" if damaged else "succeeded"
    )


def test_migrated_result_with_a_damaged_origin_is_replaced(tmp_path: Path) -> None:
    path = version_1_workspace(tmp_path / "workspace")
    steps = Numbers()
    # Version 1 ran this step again in `first`, which has the newer result.
    assert run_numbers(_runner(path, steps), VERSION_1_RUNS["second"], "second") == "succeeded"
    assert not steps.calls
    newest = _result(path, "first", "number")
    assert _result(path, "second", "number").origin_id == newest.result_id
    assert _query(
        path, "SELECT invalid_reason, migrated FROM results WHERE invalid_at NOT NULL"
    ) == [
        ("corrupt", 1),
        ("corrupt", 1),
    ]


def test_cancel_after_the_last_acceptance_is_too_late(tmp_path: Path) -> None:
    runner = _runner(tmp_path, Numbers())

    def cancel(event: StepCompletion) -> None:
        if event.step == cancel_at:
            runner.state.cancel("run")

    spec = numbers(a=number(1, cache="never"), b=after("a", 2))
    cancel_at = "a"
    status = runner.run_spec(spec, base_dir=tmp_path, run_id="run", on_step_completed=cancel)
    assert status["status"] == "cancelled"
    assert [task["status"] for task in status["tasks"]] == ["succeeded", "pending"]
    with pytest.raises(ValueError, match="explicit pipeline resume"):
        run_numbers(runner, spec, "run")
    cancel_at = "b"
    status = runner.run_spec(
        spec, base_dir=tmp_path, run_id="run", resume=True, on_step_completed=cancel
    )
    assert status["status"] == "succeeded"
    # A finished run does not take a request.
    events = len(runner.state.logs("run"))
    assert runner.cancel("run") == "succeeded"
    assert len(runner.state.logs("run")) == events
    assert run_numbers(runner, spec, "run") == "succeeded"


def test_cancel_ordering(tmp_path: Path) -> None:
    """The process that holds the workspace acts on the requests of every run."""
    with pytest.raises(KeyboardInterrupt):
        run_numbers(_runner(tmp_path, Numbers(_die)), numbers(a=number(1)), "old")

    def cancel(value: int, _: TaskContext) -> None:
        if value == 2:
            active.state.cancel("old")

    active = _runner(tmp_path, Numbers(cancel))
    seen = []

    def observe(event: StepCompletion) -> None:
        seen.append((event.step, active.state.status("old")["status"]))

    spec = numbers(a=number(2), b=after("a", 3), c=after("b", 4))
    active.run_spec(spec, base_dir=tmp_path, run_id="new", on_step_completed=observe)
    assert seen == [("a", "running"), ("b", "cancelled"), ("c", "cancelled")]
    assert _query(
        tmp_path, "SELECT status, ended_at NOT NULL FROM attempts WHERE run_id='old'"
    ) == [("cancelled", 1)]


def test_cancel_takes_over_when_the_other_process_exits(tmp_path: Path) -> None:
    with pytest.raises(KeyboardInterrupt):
        run_numbers(_runner(tmp_path, Numbers(_die)), numbers(a=number(1)), "old")
    waiting = _runner(tmp_path, Numbers())
    requested = Event()
    request = waiting.state.cancel

    def cancel(run_id: str) -> None:
        request(run_id)
        requested.set()

    waiting.state.cancel = cancel  # type: ignore[method-assign]  # Tells when the request is in.
    answer: list[str] = []
    thread = Thread(target=lambda: answer.append(waiting.cancel("old")))
    with controller_lock(tmp_path):
        thread.start()
        assert requested.wait(10)
        run = Workspace(tmp_path).run("old")
        assert (run.status, run.cancel_requested) == ("interrupted", True)
        assert not answer
    thread.join(10)
    assert answer == ["cancelled"]


def test_cancel_command(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(KeyboardInterrupt):
        run_numbers(_runner(tmp_path, Numbers(_die)), numbers(a=number(1)), "old")

    def stop(_: float) -> None:
        raise KeyboardInterrupt

    arguments = ["cancel", "old", "--workspace", str(tmp_path)]
    with controller_lock(tmp_path), pytest.MonkeyPatch.context() as patch:
        patch.setattr("mivern_forge.pipeline.runner.time.sleep", stop)
        assert main(arguments) == 130
    assert "request for run old stays in the workspace" in capsys.readouterr().err
    # The next process that takes the workspace acts on the request.
    run_numbers(_runner(tmp_path, Numbers()), numbers(a=number(2)), "other")
    assert Workspace(tmp_path).run("old").status == "cancelled"
    assert main(arguments) == 0
    assert capsys.readouterr().out == "old  cancelled\n"
    assert main(["cancel", "unknown", "--workspace", str(tmp_path)]) == 1
    assert main(["cancel", "old", "--workspace", str(tmp_path / "absent")]) == 1
    assert not (tmp_path / "absent").exists()


def test_result_uniqueness(tmp_path: Path) -> None:
    runner = _runner(tmp_path, Numbers())
    run_numbers(runner, numbers(a=number(1)), "run")
    second = (
        "INSERT INTO results (run_id, step, task_key, attempt_id, location_id, outputs_json) "
        "SELECT run_id, step, task_key, 'other', location_id, outputs_json FROM results"
    )
    with pytest.raises(sqlite3.IntegrityError, match="UNIQUE"):
        _change(tmp_path, second)
    result_id = _result(tmp_path, "run", "a").result_id
    assert result_id is not None
    runner.state.mark_invalid(result_id, "corrupt", run_id="run", step="a", detail="")
    _change(tmp_path, second)
    assert _query(tmp_path, "SELECT attempt_id FROM results WHERE invalid_at IS NULL") == [
        ("other",)
    ]


def test_result_uniqueness_shares_a_migrated_result(tmp_path: Path) -> None:
    path = version_1_workspace(tmp_path / "workspace")
    steps = Numbers()
    run_numbers(_runner(path, steps), VERSION_1_RUNS["half-twins"], "half-twins", resume=True)
    assert not steps.calls
    assert _result(path, "half-twins", "a") == _result(path, "half-twins", "b")
    # Version 1 accepted both of these, and both stay.
    run_numbers(_runner(path, steps), VERSION_1_RUNS["twins"], "twins")
    assert _result(path, "twins", "a") != _result(path, "twins", "b")
    assert not steps.calls


def test_result_uniqueness_never_step_gets_no_files_of_another_run(tmp_path: Path) -> None:
    spec = numbers(a=number(1), b=number(1, cache="never"))
    new = tmp_path / "new"
    steps = Numbers()
    run_numbers(_runner(new, steps), numbers(a=number(1)), "earlier")
    run_numbers(_runner(new, steps), spec, "both")
    assert steps.calls == {1: 2}
    a, b = _result(new, "both", "a"), _result(new, "both", "b")
    assert a == b and (a.run_id, a.origin_id) == ("both", None)

    # In this run the reuse happened before the migration.
    path = version_1_workspace(tmp_path / "old")
    steps = Numbers()
    run_numbers(_runner(path, steps), VERSION_1_RUNS["mixed"], "mixed", resume=True)
    assert steps.calls == {1: 1}
    a, b = _result(path, "mixed", "a"), _result(path, "mixed", "b")
    assert a.origin_id is not None and b.origin_id is None
    assert (b.run_id, b.reusable) == ("mixed", False)
    assert a.outputs != b.outputs


def test_g2_one_accepted_result(tmp_path: Path) -> None:
    crashes = tmp_path / "crashes"
    crashes.mkdir()
    spec = numbers(a=number(1, cache="never"), b=after("a", 2))
    seen = set()
    for path in _crash_copies("accept", crashes):
        accepted = _query(
            path,
            "SELECT tasks.name, tasks.status, attempts.status, (SELECT COUNT(*) FROM events "
            "WHERE events.attempt_id = attempts.attempt_id AND event='succeeded') "
            "FROM results JOIN tasks USING (result_id) "
            "JOIN attempts ON attempts.attempt_id = results.attempt_id ORDER BY tasks.name",
        )
        assert accepted == [(name, "succeeded", "succeeded", 1) for name in "ab"[: len(accepted)]]
        assert _query(path, "SELECT COUNT(*) FROM results") == [(len(accepted),)]
        seen.add(len(accepted))
        steps = Numbers()
        assert run_numbers(_runner(path, steps), spec, "run", resume=True) == "succeeded"
        assert steps.calls[1] == 0
        assert _query(path, "SELECT COUNT(*) FROM results") == [(2,)]
    assert seen == {0, 1}

    steps = Numbers()
    runner = _runner(tmp_path / "workspace", steps)
    never = numbers(a=number(1, cache="never"))
    for run_id in ("one", "two"):
        run_numbers(runner, never, run_id)
    assert steps.calls == {1: 2}
    rows = _query(runner.workspace, "SELECT run_id, COUNT(DISTINCT task_key) FROM results")
    assert rows == [("one", 1)]
    assert _query(runner.workspace, "SELECT run_id FROM results") == [("one",), ("two",)]
    with controller_lock(runner.workspace), pytest.raises(ControllerBusy):
        run_numbers(runner, never, "three")


def test_g3_verify_and_reuse(tmp_path: Path) -> None:
    steps = Numbers()
    runner = _runner(tmp_path, steps)
    spec = numbers(a=number(1))
    for run_id in ("made", "reused"):
        run_numbers(runner, spec, run_id)
    assert steps.calls == {1: 1}
    assert _result(tmp_path, "reused", "a").origin_id == _result(tmp_path, "made", "a").result_id

    _damage(tmp_path, "made", "a")
    run_numbers(runner, spec, "fresh")
    assert steps.calls == {1: 2}
    workspace = Workspace(tmp_path)
    for run_id in ("made", "reused"):
        run = workspace.run(run_id)
        assert run.status == run.steps["a"].status == "invalid"
        assert _result(tmp_path, run_id, "a").invalid_reason == "corrupt"
    assert [run.run_id for run in workspace.runs(status="invalid")] == ["reused", "made"]

    # A run whose own result is damaged runs the step again if no other run has it.
    _damage(tmp_path, "fresh", "a")
    assert run_numbers(runner, spec, "made", resume=True) == "succeeded"
    assert steps.calls == {1: 3}
    assert workspace.run("made").status == "succeeded"
    assert [attempt.cause for attempt in workspace.run("made").steps["a"].attempts] == [
        "first",
        "resume",
    ]

    # A step that never reuses neither gives its result to other runs nor takes one.
    never = numbers(a=number(1, cache="never"))
    run_numbers(runner, never, "never")
    assert steps.calls == {1: 4}
    run_numbers(runner, numbers(a=number(5, cache="never")), "made-never")
    run_numbers(runner, numbers(a=number(5)), "wants-reuse")
    assert steps.calls[5] == 2


def test_g3_changed_input_marks_its_producer(tmp_path: Path) -> None:
    def damage(value: int, _: TaskContext) -> None:
        if value == 2 and steps.calls[2] == 1:
            _damage(tmp_path, "run", "a")

    steps = Numbers(damage)
    runner = _runner(tmp_path, steps)
    spec = numbers(a=number(1), b=after("a", 2))
    with pytest.raises(ValueError, match="Unverified artifact"):
        run_numbers(runner, spec, "run")
    run = Workspace(tmp_path).run("run")
    assert (run.status, run.steps["a"].status, run.steps["b"].status) == (
        "failed",
        "invalid",
        "failed",
    )
    assert run_numbers(runner, spec, "run", resume=True) == "succeeded"
    assert steps.calls == {1: 2, 2: 2}


def test_g3_run_does_not_succeed_with_an_invalid_result(tmp_path: Path) -> None:
    steps = Numbers()
    runner = _runner(tmp_path, steps)

    def damage(event: StepCompletion) -> None:
        if event.step == "a":
            _damage(tmp_path, "run", "a")

    spec = numbers(a=number(1), b=number(1, needs="a"))
    with pytest.raises(ValueError, match="failed a later check"):
        runner.run_spec(spec, base_dir=tmp_path, run_id="run", on_step_completed=damage)
    assert Workspace(tmp_path).run("run").status == "failed"
    assert run_numbers(runner, spec, "run", resume=True) == "succeeded"
    assert steps.calls == {1: 2}
    assert _result(tmp_path, "run", "a") == _result(tmp_path, "run", "b")


def test_g3_result_that_cannot_be_made_again_survives_an_unmounted_disk(tmp_path: Path) -> None:
    disk, away = tmp_path / "disk", tmp_path / "away"
    steps = Numbers()
    store = FileArtifactStore(disk, steps.registry.contracts)
    runner = LocalRunner(tmp_path / "workspace", steps.registry, store)
    spec = numbers(a=number(1, once=True))
    run_numbers(runner, spec, "run")
    disk.rename(away)
    with pytest.raises(ValueError, match="does not permit replay"):
        run_numbers(runner, spec, "run")
    away.rename(disk)
    assert run_numbers(runner, spec, "run", resume=True) == "succeeded"
    assert steps.calls == {1: 1}


@pytest.mark.parametrize("problem", ["unmounted", "unreadable"])
def test_g3_unavailable_files_are_not_marked(tmp_path: Path, problem: str) -> None:
    path, away = tmp_path / "workspace", tmp_path / "away"
    disk = tmp_path / "disk"
    steps = Numbers()
    spec = numbers(a=number(1))
    registry = steps.registry
    outside = LocalRunner(path, registry, FileArtifactStore(disk, registry.contracts))
    run_numbers(outside, spec, "made")
    file = disk / _result(path, "made", "a").outputs["number"].path / "payload/number.json"
    if problem == "unmounted":
        disk.rename(away)
    else:
        file.chmod(0)
        if os.access(file, os.R_OK):
            pytest.skip("This user can read every file")
    inside = _runner(path, steps)
    assert run_numbers(inside, spec, "meanwhile") == "succeeded"
    assert steps.calls == {1: 2}
    assert _query(path, "SELECT 1 FROM results WHERE invalid_at IS NOT NULL") == []
    if problem == "unmounted":
        away.rename(disk)
    else:
        with pytest.raises(ValueError, match="Unverified artifact"):
            run_numbers(outside, spec, "made")
        file.chmod(0o644)
    assert run_numbers(inside, spec, "made", resume=True) == "succeeded"
    assert steps.calls == {1: 2}


@pytest.mark.parametrize("concurrency", [1, 3])
def test_g5_duplicate_steps_submit_once(tmp_path: Path, concurrency: int) -> None:
    steps = Numbers()
    runner = _runner(tmp_path, steps, concurrency=concurrency)
    spec: PipelineSpec = numbers(
        a=number(1, cache="never"),
        b=number(1, cache="never"),
        other=number(2),
        needs=number(1, cache="never", needs="other"),
        end=after("b", 3),
    )
    plan = compile_pipeline_spec(spec, tmp_path, steps.registry, runner.store)
    assert {step.name for step in plan.steps} == {"a", "b", "other", "needs", "end"}
    assert run_numbers(runner, spec, "run") == "succeeded"
    assert steps.calls == {1: 1, 2: 1, 3: 1}
    results = {_result(tmp_path, "run", name).result_id for name in ("a", "b", "needs")}
    assert len(results) == 1


def _check_preview(runner: LocalRunner, spec: PipelineSpec, run_id: str) -> dict[str, str]:
    """Compare what the preview says with what a new run does."""
    plan = compile_pipeline_spec(spec, runner.workspace, runner.registry, runner.store)
    before = _dump(runner.state.path)
    preview = preview_reuse(plan, runner)
    assert _dump(runner.state.path) == before
    assert run_numbers(runner, spec, run_id) == "succeeded"
    workspace = Workspace(runner.workspace)
    for name, step in preview.items():
        events = {event.event for event in workspace.logs(run_id, step=name)}
        assert ("reused" if step.status == "reuses" else "started") in events
    return {name: step.reason for name, step in preview.items()}


def test_preview_matches_the_run(tmp_path: Path) -> None:
    steps = Numbers()
    runner = _runner(tmp_path, steps)
    one = numbers(a=number(1))
    never = numbers(a=number(1, cache="never"), b=number(1, needs="a"))
    run_numbers(runner, one, "first")
    assert _check_preview(runner, never, "never") == {"a": "cache_never", "b": "equal_step"}
    both = numbers(a=number(1), b=number(1))
    assert set(_check_preview(runner, both, "both").values()) == {"verified_saved_result"}

    # The newest result is damaged, and an older one in another store is not.
    other = _runner(tmp_path, steps, store="other")
    _change(tmp_path, "UPDATE results SET reusable=0")
    run_numbers(other, one, "other")
    _change(tmp_path, "UPDATE results SET reusable=0")
    run_numbers(runner, one, "newest")
    _change(
        tmp_path, "UPDATE results SET reusable=1 WHERE run_id IN ('other', 'newest') AND step='a'"
    )
    _damage(tmp_path, "newest", "a")
    assert _check_preview(runner, one, "older") == {"a": "verified_saved_result"}
    _damage(tmp_path, "other", "a", store="other")
    assert _check_preview(runner, one, "none") == {"a": "invalid_result"}


def test_preview_reads_version_1(tmp_path: Path) -> None:
    path = version_1_workspace(tmp_path / "version-1")
    spec = numbers(a=number(1), b=number(99))
    reasons = _check_preview(_runner(path, Numbers()), spec, "new")
    assert reasons == {"a": "verified_saved_result", "b": "no_saved_result"}


_KILLED_IN_STEP = """
import os, sys
from forge_state_fixture import Numbers, number, numbers, run_numbers
from mivern_forge.pipeline.runner import LocalRunner

steps = Numbers(lambda value, context: os._exit(9))
spec = numbers(a=number(1, once=sys.argv[2] == "once"))
run_numbers(LocalRunner(sys.argv[1], steps.registry), spec, "run")
"""


@pytest.mark.parametrize("once", [False, True])
def test_g8_replay_rules(tmp_path: Path, once: bool) -> None:
    killed = subprocess.run(
        [sys.executable, "-c", _KILLED_IN_STEP, str(tmp_path), "once" if once else "again"],
        env={**os.environ, "PYTHONPATH": str(TESTS)},
        timeout=30,
    )
    assert killed.returncode == 9
    steps = Numbers()
    runner = _runner(tmp_path, steps)
    spec = numbers(a=number(1, once=once))
    if once:
        with pytest.raises(ValueError, match="does not permit replay"):
            run_numbers(runner, spec, "run", resume=True)
    else:
        assert run_numbers(runner, spec, "run", resume=True) == "succeeded"
    attempts = Workspace(tmp_path).run("run").steps["a"].attempts
    assert [(attempt.status, attempt.cause) for attempt in attempts] == [
        ("failed", "first"),
        *([] if once else [("succeeded", "resume")]),
    ]
    assert all(attempt.ended_at for attempt in attempts)
    assert steps.calls.total() == (not once)


def test_g10_client_loss_stalls_and_recovers(tmp_path: Path) -> None:
    """Step A has published its files when the process dies. The next process goes on from them."""
    crashes = tmp_path / "crashes"
    crashes.mkdir()
    path = next(_crash_copies("accept", crashes))
    run = Workspace(path).run("run")
    assert (run.status, run.steps["a"].result, run.steps["b"].attempts) == ("interrupted", None, ())
    steps = Numbers()
    spec = numbers(a=number(1, cache="never"), b=after("a", 2))
    assert run_numbers(_runner(path, steps), spec, "run") == "succeeded"
    assert steps.calls == {2: 1}
    assert _result(path, "run", "a").attempt_id == run.steps["a"].attempt_id


def test_g14_no_partial_records(tmp_path: Path) -> None:
    crashes = tmp_path / "crashes"
    crashes.mkdir()
    published = 0
    for path in _crash_copies("publish", crashes):
        runner = _runner(path, Numbers())
        for attempt, step in _query(path, "SELECT attempt_id, step FROM attempts"):
            try:
                ref = runner.store.recover(str(attempt), "number")
            except ValueError:
                assert Workspace(path).run("run").steps[str(step)].result is None
                continue
            published += 1
            assert isinstance(ref, ArtifactRef)
            content = (runner.store.read(ref)[0] / "number.json").read_bytes()
            assert json.loads(content) == {"value": {"a": 1, "b": 2}[str(step)]}
    assert published
