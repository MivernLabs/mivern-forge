"""Finished results that the user carries into a new run after a change."""

from __future__ import annotations

import json
import shutil
import sqlite3
import subprocess
import sys
from collections.abc import Callable
from contextlib import closing
from pathlib import Path
from typing import Any

import pytest
from forge_carry_fixture import REASON, Training, step, training
from forge_number_fixture import FIXTURES, Baseline, fixture_registry, unexpected_execution
from forge_state_fixture import number, numbers, version_1_workspace

# The fixtures ``project`` and ``forge`` run the steps on the fake provider.
from test_remote_steps import (  # noqa: F401 - pytest finds a fixture by its name in this module
    IMAGE,
    Forge,
    Project,
    forge,
    project,
    remote,
)

from mivern_forge import Workspace
from mivern_forge.compute import targets
from mivern_forge.compute.profile import ModalProfile, load_profile
from mivern_forge.compute.remote import RemoteTarget
from mivern_forge.config import load_pipeline
from mivern_forge.pipeline.artifacts import ArtifactRef
from mivern_forge.pipeline.carry import CarryNotConfirmed, CarryRequest, preview_carry
from mivern_forge.pipeline.identity_environment import SourceInventory
from mivern_forge.pipeline.planning import StepSpec, compile_pipeline
from mivern_forge.pipeline.runner import LocalRunner, StepRetry
from mivern_forge.pipeline.state import PlanChanged, StateStore
from mivern_forge.pipeline.verification import StepCompletion
from mivern_forge.suggestions import UnknownRun, UnknownStep
from mivern_forge.workspace import ResultRecord

TESTS = Path(__file__).resolve().parent


def _query(path: Path, sql: str) -> list[tuple[Any, ...]]:
    with closing(sqlite3.connect(path / "control.sqlite")) as db:
        return db.execute(sql).fetchall()


def _dump(path: Path) -> list[str]:
    with closing(sqlite3.connect(path / "control.sqlite")) as db:
        return list(db.iterdump())


def _result(path: Path, run_id: str, name: str) -> ResultRecord:
    result = Workspace(path).run(run_id).steps[name].result
    assert result is not None
    return result


def _events(path: Path, run_id: str, name: str) -> list[str]:
    return [event.event for event in Workspace(path).logs(run_id, step=name)]


def _attempts(path: Path, run_id: str) -> set[str]:
    rows = _query(path, f"SELECT DISTINCT step FROM attempts WHERE run_id='{run_id}'")
    return {row[0] for row in rows}


def _damage(path: Path, run_id: str, name: str) -> None:
    """Change one byte of a saved file, without a change of its size."""
    folder = path / "artifacts" / _result(path, run_id, name).outputs["number"].path
    file = folder / "payload/number.json"
    file.write_bytes(file.read_bytes().replace(b":", b";"))


@pytest.mark.parametrize("concurrency", [1, 3])
def test_finished_training_survives_a_failed_evaluation(tmp_path: Path, concurrency: int) -> None:
    broken = Training(tmp_path, evaluate="f")
    with pytest.raises(ValueError, match="metric is not defined"):
        broken.run("first")
    fixed = Training(tmp_path, code="b", concurrency=concurrency)
    completed: list[StepCompletion] = []
    code = fixed.preview({"train": "first"}).code
    request = CarryRequest({"train": "first"}, code, REASON)
    status = fixed.run("second", carry=request, on_step_completed=completed.append)
    assert status["status"] == "succeeded"
    assert broken.calls == {"number": 1, "train": 1, "evaluate": 1}
    assert fixed.calls == {"evaluate": 1}

    model = _result(tmp_path, "first", "train").outputs["number"]
    assert _result(tmp_path, "second", "train").outputs["number"] == model
    metrics = _result(tmp_path, "second", "evaluate").outputs["number"]
    _, manifest = fixed.runner.store.read(metrics)
    assert [item.artifact_id for item in manifest.lineage] == [model.artifact_id]
    assert _attempts(tmp_path, "second") == {"evaluate"}
    assert _events(tmp_path, "second", "train") == ["carried"]
    # An observer gets the key that the saved row and the files have.
    keys = {task["name"]: task["task_key"] for task in status["tasks"]}
    assert {item.step: item.task_key for item in completed} == keys


def test_changed_packages_are_named_and_train_again_without_a_carry(tmp_path: Path) -> None:
    Training(tmp_path).run_first()
    upgraded = Training(tmp_path, environment="3")
    before = _dump(tmp_path)
    preview = upgraded.preview({"train": "first"})
    assert _dump(tmp_path) == before
    prepare, train = preview.steps
    assert (prepare.step, prepare.read_by) == ("prepare", "train")
    assert (train.step, train.read_by, train.run_id) == ("train", None, "first")
    assert prepare.changed == train.changed == ("environment_sha256",)
    assert train.files == "verified" and train.accepted_at is not None
    upgraded.run("again")
    assert upgraded.calls == {"number": 1, "train": 1, "evaluate": 1}


def test_preview_names_files_that_the_old_key_does_not_cover(tmp_path: Path) -> None:
    Training(tmp_path).run_first()
    receipt = json.dumps({"untraced_files": ["extra.py"]})
    with closing(sqlite3.connect(tmp_path / "control.sqlite")) as db, db:
        db.execute("UPDATE results SET receipt_json=? WHERE step='train'", (receipt,))
    preview = Training(tmp_path).preview({"train": "first"})
    assert [item.untraced_files for item in preview.steps] == [(), ("extra.py",)]
    _, _, train = str(preview).partition("Carry train from")
    assert "Forge found no change in the code it can follow." in train
    assert "Untraced file: extra.py" in train and "unchanged" not in train


def test_preview_leaves_out_what_has_no_effect_on_the_result(tmp_path: Path) -> None:
    Training(tmp_path).run_first()
    train = step("train", "prepare", 2, cache="reuse").model_copy(update={"needs": ("other",)})
    edited = Training(tmp_path, training(train=train, other=number(7)), code="b")
    steps = edited.preview({"train": "first"}).steps
    assert [item.changed for item in steps] == [("code_sha256",), ("code_sha256",)]


def test_step_that_is_only_in_needs_runs_as_usual(tmp_path: Path) -> None:
    train = step("train", "prepare", 2).model_copy(update={"needs": ("other",)})
    spec = training(train=train, other=number(7, cache="never"))
    Training(tmp_path, spec).run_first()
    edited = Training(tmp_path, spec, code="b")
    assert [item.step for item in edited.preview({"train": "first"}).steps] == ["prepare", "train"]
    edited.carry("second")
    assert edited.calls == {"number": 1, "evaluate": 1}


def test_carry_of_an_unchanged_step_with_cache_never(tmp_path: Path) -> None:
    Training(tmp_path).run_first()
    edited = Training(tmp_path, evaluate="b")
    assert [item.changed for item in edited.preview({"train": "first"}).steps] == [(), ()]
    edited.carry("second")
    assert edited.calls == {"evaluate": 1}


def test_nothing_starts_without_the_right_code(tmp_path: Path) -> None:
    Training(tmp_path).run_first()
    edited = Training(tmp_path, code="b")
    before = _dump(tmp_path)
    for code in (None, "0" * 12):
        with pytest.raises(CarryNotConfirmed, match="Nothing was started") as raised:
            edited.run("second", carry=CarryRequest({"train": "first"}, code, REASON))
        assert raised.value.preview == edited.preview({"train": "first"})
    code = raised.value.preview.code
    for reason in (None, " "):
        with pytest.raises(ValueError, match="Say why"):
            edited.run("second", carry=CarryRequest({"train": "first"}, code, reason))
    assert _dump(tmp_path) == before and not edited.calls

    # The code stands for the carried steps, not for the rest of the pipeline.
    assert Training(tmp_path, code="b", evaluate="c").preview({"train": "first"}).code == code
    assert Training(tmp_path, code="c").preview({"train": "first"}).code != code
    Training(tmp_path).run("other")
    assert edited.preview({"train": "other"}).code != code


def test_carried_row_keeps_the_old_key_and_no_later_run_gets_it(tmp_path: Path) -> None:
    Training(tmp_path).run_first()
    reusing = training(prepare=number(1), train=step("train", "prepare", 2, cache="reuse"))
    edited = Training(tmp_path, reusing, code="b")
    edited.carry("second")
    old, new = (_result(tmp_path, run_id, "train") for run_id in ("first", "second"))
    assert new.origin_id == old.result_id
    (row,) = _query(
        tmp_path, f"SELECT task_key, reusable FROM results WHERE result_id={new.result_id}"
    )
    tasks = {task["name"]: task for task in edited.runner.state.status("second")["tasks"]}
    key = _query(tmp_path, f"SELECT task_key FROM results WHERE result_id={old.result_id}")[0][0]
    assert row == (key, 0) and tasks["train"]["task_key"] == key

    assert (
        edited.runner.state.reusable_results(
            edited.preview({"train": "first"}).steps[1].planned_key
        )
        == []
    )
    edited.run("third")
    assert edited.calls["number"] == edited.calls["train"] == 1


@pytest.mark.parametrize(
    ("changed", "field", "named"),
    [
        ({"train": step("train", "prepare", 9)}, "params.value", "Step train cannot"),
        ({"prepare": number(9, cache="never")}, "params.value", "Step prepare cannot"),
        ({"train": step("evaluate", "prepare", 2)}, "operation.operation", "Step train cannot"),
        (
            {"other": number(1, cache="never"), "train": step("train", "other", 2)},
            "inputs.source",
            "Step train cannot",
        ),
    ],
    ids=["parameter", "parameter of an earlier step", "operation", "input"],
)
def test_other_changes_refuse_the_carry(
    tmp_path: Path, changed: dict[str, Any], field: str, named: str
) -> None:
    Training(tmp_path).run_first()
    edited = Training(tmp_path, training(**changed))
    with pytest.raises(ValueError, match=f"{named} be carried.*{field}") as raised:
        edited.preview({"train": "first"})
    assert ("Step train read its output" in str(raised.value)) == ("prepare" in named)


def test_carry_needs_a_valid_result(tmp_path: Path) -> None:
    broken = Training(tmp_path, evaluate="f")
    with pytest.raises(ValueError, match="No local pipeline state"):
        broken.run("second", carry=CarryRequest({"train": "first"}))
    with pytest.raises(ValueError, match="metric"):
        broken.run("first")
    with pytest.raises(UnknownRun):
        broken.preview({"train": "absent"})
    with pytest.raises(UnknownStep, match="The pipeline has no step tran"):
        broken.preview({"tran": "first"})
    with pytest.raises(ValueError, match="Step evaluate has no valid result in run first"):
        broken.preview({"evaluate": "first"})
    with pytest.raises(ValueError, match="at least one step"):
        broken.preview({})
    _damage(tmp_path, "first", "prepare")
    before = _dump(tmp_path)
    with pytest.raises(ValueError, match="Step prepare cannot be carried from run first"):
        broken.preview({"train": "first"})
    assert _dump(tmp_path) == before


def test_steps_read_by_two_carried_steps_come_from_one_run(tmp_path: Path) -> None:
    spec = training(evaluate=step("evaluate", "prepare", 3))
    for run_id in ("first", "other"):
        Training(tmp_path, spec).run(run_id)
    edited = Training(tmp_path, spec, code="b")
    with pytest.raises(ValueError, match="Step prepare would come from different results"):
        edited.preview({"train": "first", "evaluate": "other"})
    edited.carry("second", train="first", evaluate="first")
    assert not edited.calls
    # Both runs have the same executed results, so either name is right.
    edited.carry("third", train="first", evaluate="second")


@pytest.mark.parametrize("concurrency", [1, 3])
def test_corrupt_file_fails_the_run_and_never_trains(tmp_path: Path, concurrency: int) -> None:
    Training(tmp_path).run_first()
    edited = Training(tmp_path, code="b", concurrency=concurrency)
    request = CarryRequest({"train": "first"}, edited.preview({"train": "first"}).code, REASON)
    _damage(tmp_path, "first", "train")
    with pytest.raises(ValueError, match="Forge does not run step train in its place"):
        edited.run("second", carry=request)
    assert _query(
        tmp_path, "SELECT invalid_reason FROM results WHERE run_id='first' AND step='train'"
    ) == [("corrupt",)]
    with pytest.raises(ValueError, match="failed an earlier check"):
        edited.run("second", resume=True)
    assert not edited.calls and not _attempts(tmp_path, "second")


def test_store_that_is_away_leaves_no_mark(tmp_path: Path) -> None:
    Training(tmp_path).run_first()
    edited = Training(tmp_path, code="b")
    request = CarryRequest({"train": "first"}, edited.preview({"train": "first"}).code, REASON)
    folder = tmp_path / "artifacts"
    # The link stands for a disk that is not mounted.
    away = folder.rename(tmp_path / "away")
    folder.symlink_to(tmp_path / "disk")
    with pytest.raises(ValueError, match="Forge cannot use the result carried from run first"):
        edited.run("second", carry=request)
    folder.unlink()
    away.rename(folder)
    assert _query(tmp_path, "SELECT 1 FROM results WHERE invalid_at IS NOT NULL") == []
    assert edited.run("second", resume=True)["status"] == "succeeded"
    assert edited.calls == {"evaluate": 1}


def test_resume_after_a_kill_reads_the_choice_from_the_plan(tmp_path: Path) -> None:
    folder = tmp_path / "copies"
    folder.mkdir()
    subprocess.run(
        [sys.executable, str(TESTS / "forge_crash_fixture.py"), "carry", str(folder)],
        check=True,
        capture_output=True,
        timeout=120,
    )
    copies = len(list(folder.iterdir()))
    assert copies > 10
    rows = set()
    for index in range(1, copies):
        path = folder / str(index)
        edited = Training(path, code="b")
        rows.add(len(_query(path, "SELECT 1 FROM results WHERE run_id='second'")))
        assert edited.run("second", resume=True)["status"] == "succeeded"
        assert _attempts(path, "second") == {"evaluate"}
    assert rows == {0, 1}


def test_retry_goes_on_with_the_choice_and_refuses_the_carried_step(tmp_path: Path) -> None:
    Training(tmp_path).run_first()
    broken = Training(tmp_path, code="b", evaluate="f")
    with pytest.raises(ValueError, match="metric"):
        broken.carry("second")
    with pytest.raises(ValueError, match="carries the result of step train from run first"):
        broken.run("second", retry=StepRetry("train"))
    with pytest.raises(ValueError, match="metric"):
        broken.run("second", retry=StepRetry("evaluate"))
    assert broken.calls == {"evaluate": 2}
    # Only a resume or a retry takes the choice from the plan, and only for the same pipeline.
    with pytest.raises(PlanChanged):
        broken.run("second")
    with pytest.raises(PlanChanged):
        Training(tmp_path, code="b").run("second", resume=True)


def test_carry_from_a_run_that_carried_names_the_first_attempt(tmp_path: Path) -> None:
    Training(tmp_path).run_first()
    edited = Training(tmp_path, code="b")
    edited.carry("second")
    from_first, from_second = (edited.preview({"train": run_id}) for run_id in ("first", "second"))
    assert from_first == from_second
    assert {item.run_id for item in from_second.steps} == {"first"}

    # The choice is in the plan, so the same choice gives the same default run.
    first = edited.carry(None, train="first")
    assert first["run_id"] != edited.plan.default_run_id
    with pytest.raises(PlanChanged, match="saved carry"):
        edited.carry(None, train="second")
    assert edited.run(first["run_id"], resume=True)["plan_key"] == first["plan_key"]
    _damage(tmp_path, "second", "train")
    with pytest.raises(ValueError):
        edited.run("second", resume=True)
    marked = _query(tmp_path, "SELECT run_id FROM results WHERE invalid_reason='corrupt'")
    assert {row[0] for row in marked} == {"first", "second", first["run_id"]}


@pytest.mark.parametrize("concurrency", [1, 3])
def test_equal_steps_get_one_result(tmp_path: Path, concurrency: int) -> None:
    twins = training(twin=step("train", "prepare", 2))
    Training(tmp_path, twins).run_first()
    Training(tmp_path, twins).run("other")
    edited = Training(tmp_path, twins, code="b", concurrency=concurrency)
    with pytest.raises(ValueError, match="Step twin is equal to the carried step train"):
        edited.preview({"train": "first"})
    edited.carry("second", train="first", twin="first")
    assert edited.calls == {"evaluate": 1}
    ids = {_result(tmp_path, "second", name).result_id for name in ("train", "twin")}
    assert len(ids) == 1


def _with_source(spec: StepSpec, ref: ArtifactRef, **changed: Any) -> StepSpec:
    """Return a step that reads a saved artifact instead of the output of a step."""
    return StepSpec.model_validate({**spec.model_dump(), "inputs": {"source": ref}, **changed})


@pytest.mark.parametrize("concurrency", [1, 3])
@pytest.mark.parametrize("twin_first", [True, False])
def test_step_that_turns_out_equal_stops_the_run(
    tmp_path: Path, twin_first: bool, concurrency: int
) -> None:
    prepare = number(1)
    Training(tmp_path, numbers(prepare=prepare)).run("prepared")
    rows = _result(tmp_path, "prepared", "prepare").outputs["number"]
    train = _with_source(step("train", "prepare", 2), rows)
    Training(tmp_path, numbers(train=train)).run("first")

    # Forge finds out in the run that ``prepare`` is reused, and that ``twin`` reads the same rows.
    needs = ("twin",) if twin_first else ()
    twin = step("train", "prepare", 2, cache="reuse")
    if not twin_first:
        twin = twin.model_copy(update={"needs": ("train",)})
    spec = numbers(prepare=prepare, train=train.model_copy(update={"needs": needs}), twin=twin)
    edited = Training(tmp_path, spec, code="b", prepare="1", concurrency=concurrency)
    for resume in (False, True):
        with pytest.raises(ValueError, match="Step twin is equal to the carried step train.*both"):
            if resume:
                edited.run("second", resume=True)
            else:
                edited.carry("second")
    assert not edited.calls and not _attempts(tmp_path, "second")
    carried = _query(tmp_path, "SELECT 1 FROM events WHERE run_id='second' AND event='carried'")
    assert bool(carried) != twin_first


def test_equal_steps_that_read_different_steps(tmp_path: Path) -> None:
    spec = numbers(
        p1=number(1, cache="never"),
        p2=number(1, cache="never"),
        t1=step("train", "p1", 2),
        t2=step("train", "p2", 2),
    )
    Training(tmp_path, spec).run_first()
    edited = Training(tmp_path, spec, code="b")
    with pytest.raises(ValueError, match="equal to the carried step"):
        edited.preview({"t1": "first"})
    edited.carry("second", t1="first", t2="first")
    # A run that carried them is as good a source as the one that made them.
    edited.carry("third", t1="second", t2="second")
    assert not edited.calls
    ids = {_result(tmp_path, "third", name).result_id for name in ("t1", "t2")}
    assert len(ids) == 1
    renamed = numbers(**(spec.steps | {"t2": step("train", "p1", 2)}))
    with pytest.raises(
        ValueError, match=r"Step t2 cannot be carried from run second.*inputs\.source"
    ):
        Training(tmp_path, renamed, code="b").preview({"t1": "second", "t2": "second"})


def test_changed_artifact_input_refuses_the_carry(tmp_path: Path) -> None:
    Training(tmp_path, numbers(a=number(1), b=number(2))).run("rows")
    old, new = (_result(tmp_path, "rows", name).outputs["number"] for name in "ab")
    train = _with_source(step("train", "a", 2), old, cache="reuse")
    Training(tmp_path, numbers(train=train)).run("first")
    reused = Training(tmp_path, numbers(train=train))
    reused.run("reused")
    assert not reused.calls
    Training(tmp_path, numbers(train=train), code="b").carry("carried", train="first")
    edited = Training(tmp_path, numbers(train=_with_source(train, new)), code="b")
    for run_id in ("first", "reused", "carried"):
        with pytest.raises(ValueError, match=r"inputs\.source\.artifact_id"):
            edited.preview({"train": run_id})


def test_mark_between_the_check_and_the_write_counts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    Training(tmp_path).run_first()
    accept = StateStore.accept_carried

    def mark_first(
        state: StateStore, run_id: str, name: str, origin_id: int, detail: str
    ) -> int | None:
        if name == "train":
            state.mark_invalid(origin_id, "corrupt", run_id="first", step=name, detail="changed")
        return accept(state, run_id, name, origin_id, detail)

    monkeypatch.setattr(StateStore, "accept_carried", mark_first)
    edited = Training(tmp_path, code="b")
    with pytest.raises(ValueError, match="Step train: The result carried .* failed an earlier"):
        edited.carry("second")
    rows = _query(tmp_path, "SELECT step FROM results WHERE run_id='second'")
    assert rows == [("prepare",)] and not edited.calls
    assert _events(tmp_path, "second", "train") == ["not-started"]


def test_carry_refuses_results_with_older_keys(tmp_path: Path) -> None:
    path = version_1_workspace(tmp_path / "workspace")
    runner = LocalRunner(path, fixture_registry(unexpected_execution))
    plan = runner.plan(FIXTURES / "pipeline.json")
    for _ in range(2):
        with pytest.raises(ValueError, match="An older Forge made run executed"):
            preview_carry(plan, runner.state, {"number": "executed"}, open_store=runner.open_store)
        runner.state.initialize()


def test_plan_without_a_carry_keeps_its_key(tmp_path: Path) -> None:
    baseline = Baseline.model_validate_json((FIXTURES / "baseline.json").read_bytes())
    plan = compile_pipeline(FIXTURES / "pipeline.json", fixture_registry(unexpected_execution))
    assert (plan.key, plan.default_run_id) == (baseline.plan_key, baseline.run_id)

    first = Training(tmp_path)
    first.run_first()
    first.carry("second")
    plans = [Workspace(tmp_path).run(run_id) for run_id in ("first", "second")]
    assert plans[0].plan == first.plan.snapshot and plans[0].plan_key == first.plan.key
    assert plans[1].plan_key != first.plan.key
    steps = json.loads(json.dumps(plans[1].plan))["steps"]
    choice = steps["train"].pop("carried")
    assert (choice["run_id"], choice["step"], choice["reason"]) == ("first", "train", REASON)
    del steps["prepare"]["carried"]
    assert steps == first.plan.snapshot["steps"]


def _carry(project: Project, *, remote: bool = True, run_id: str = "two") -> dict[str, Any]:  # noqa: F811 - fixtures
    """Carry ``fit`` from run ``one`` into run ``two`` of the pipeline in the project."""
    pipeline = load_pipeline(project.root / "x.yaml")
    profile = load_profile(project.root / "profile.yaml") if remote else None
    spec, registry = pipeline._compile(SourceInventory(pipeline.base_dir), profile=profile)
    runner = LocalRunner(project.workspace, registry)

    def run(code: str | None) -> dict[str, Any]:
        request = CarryRequest({"fit": "one"}, code, REASON)
        return runner.run_spec(
            spec, base_dir=pipeline.base_dir, run_id=run_id, profile=profile, carry=request
        )

    with pytest.raises(CarryNotConfirmed) as raised:
        run(None)
    return run(raised.value.preview.code) | {"preview": raised.value.preview}


def _gated(project: Project, **compute: object) -> None:  # noqa: F811 - as above
    fit = remote("numbers")
    fit["compute"] |= compute
    inputs = {"values": "step://fit/result"}
    gate = {"value": "step://count/result", "folder": str(project.shared)}
    project.pipeline(
        fit=fit,
        count={"operation": "total", "inputs": inputs},
        evaluate={"operation": "gate", "inputs": gate},
    )


def test_remote_model_reaches_a_local_evaluation(project: Project, forge: Forge) -> None:  # noqa: F811 - fixtures
    _gated(project)
    forge.run(code=1)
    (project.shared / "ready").touch()
    project.profile(image=IMAGE.replace("a" * 64, "b" * 64))
    status = _carry(project)
    (fit,) = status["preview"].steps
    assert (fit.changed, fit.files) == (("environment_sha256",), "unchecked_remote")
    assert status["status"] == "succeeded" and project.jobs() == 1
    assert project.value("evaluate", "two") == 3
    assert project.result("fit", "two").origin_id == project.result("fit", "one").result_id
    # A resume takes the choice from the saved plan.
    forge.resume("two")
    assert project.jobs() == 1 and not project.attempts("fit", "two")


def test_remote_result_needs_a_compute_profile(
    project: Project,  # noqa: F811 - fixtures
    forge: Forge,  # noqa: F811 - fixtures
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _gated(project)
    forge.run(code=1)
    with pytest.raises(ValueError, match="The gate is closed"):
        _carry(project)
    jobs, before = project.jobs(), _dump(project.workspace)

    def refuse(profile: ModalProfile) -> RemoteTarget:
        raise AssertionError("Forge opened the provider without a profile")

    monkeypatch.setattr(targets, "open_profile", refuse)
    with pytest.raises(PlanChanged, match="different semantic plan"):
        _carry(project, remote=False)
    with pytest.raises(ValueError, match="Step fit cannot .* Give the compute profile"):
        _carry(project, remote=False, run_id="three")
    assert _dump(project.workspace) == before
    # A resume without the profile has another plan, so it stops before it reads a result.
    assert "different semantic plan" in forge.run("two", "--resume", code=1, remote=False)
    assert project.jobs() == jobs


def test_remote_result_with_other_outputs_is_corrupt(project: Project, forge: Forge) -> None:  # noqa: F811 - fixtures
    project.pipeline(fit=remote("numbers"))
    forge.run()
    with closing(sqlite3.connect(project.workspace / "control.sqlite")) as db, db:
        db.execute(
            "UPDATE results SET outputs_json=replace(outputs_json, '\"result\"', '\"other\"') "
            "WHERE step='fit'"
        )
    with pytest.raises(ValueError, match="Step fit: .* Incomplete operation output set"):
        _carry(project)
    marks = _query(project.workspace, "SELECT invalid_reason FROM results WHERE step='fit'")
    assert marks == [("corrupt",)] and project.jobs() == 1


def test_remote_file_that_changed_starts_no_job(project: Project, forge: Forge) -> None:  # noqa: F811 - fixtures
    _gated(project)
    forge.run(code=1)
    file = project.payload("fit")
    file.write_bytes(file.read_bytes().replace(b"1", b"7"))
    # Run ``one`` left a good copy. Without it, the step that reads the file finds the change.
    shutil.rmtree(project.workspace / "artifacts/copies")
    with pytest.raises(ValueError, match="Unverified artifact"):
        _carry(project)
    assert "failed an earlier check" in forge.resume("two", code=1)
    assert project.jobs() == 1


def test_changed_compute_setting_refuses_the_carry(project: Project, forge: Forge) -> None:  # noqa: F811 - fixtures
    _gated(project)
    forge.run(code=1)
    _gated(project, precision="fp32")
    with pytest.raises(ValueError, match=r"compute\.precision"):
        _carry(project)


@pytest.mark.parametrize(
    ("edit", "changed", "refused"),
    [
        (lambda text: text.replace("return [1, 2]", "return [2, 1]"), ("code_sha256",), None),
        (
            lambda text: text.replace("def numbers()", "def numbers(size: int = 2)"),
            None,
            r"params\.callable",
        ),
    ],
    ids=["body", "default value"],
)
def test_python_function_with_other_code(
    project: Project,  # noqa: F811 - fixtures
    forge: Forge,  # noqa: F811 - fixtures
    edit: Callable[[str], str],
    changed: tuple[str, ...] | None,
    refused: str | None,
) -> None:
    project.pipeline(fit={"operation": "numbers"})
    forge.run(remote=False)
    steps = project.root / "steps.py"
    steps.write_text(edit(steps.read_text()))
    if refused is not None:
        with pytest.raises(ValueError, match=refused):
            _carry(project, remote=False)
        return
    status = _carry(project, remote=False)
    assert status["preview"].steps[0].changed == changed
    assert project.value("fit", "two") == [1, 2]
