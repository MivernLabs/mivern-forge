"""Tests for the per-step ``max_failed_parts`` setting on steps with ``each``."""

from __future__ import annotations

import json
import signal
import sqlite3
from collections import Counter
from contextlib import closing
from io import StringIO
from pathlib import Path
from typing import Any

import pytest
import yaml
from each_steps import length
from forge_number_fixture import fixture_registry, unexpected_execution
from pydantic import ValidationError
from test_each_remote import JOINED, OK, _causes, _clean, _kill_after, _mark
from test_each_remote import project as project
from test_remote_steps import Forge, Project, until
from test_remote_steps import forge as forge
from test_remote_steps import project as plain_project  # noqa: F401 - pytest fixture

from mivern_forge import Compute, Pipeline, Step, Workspace
from mivern_forge.cli import main
from mivern_forge.cli_output import show_run
from mivern_forge.config import load_pipeline, load_pipeline_document
from mivern_forge.pipeline.parts import MAX_PARTS
from mivern_forge.pipeline.state import StateStore
from mivern_forge.terminal import Terminal


def _write(folder: Path, names: list[str]) -> None:
    folder.mkdir(parents=True, exist_ok=True)
    for name in names:
        (folder / name).write_text(name, encoding="utf-8")


def _made(runs: Path) -> Counter[str]:
    with closing(sqlite3.connect(runs / "control.sqlite")) as db:
        return Counter(step for (step,) in db.execute("SELECT step FROM attempts"))


def _change(runs: Path, sql: str) -> None:
    with closing(sqlite3.connect(runs / "control.sqlite")) as db, db:
        db.execute(sql)


def _out(capsys: pytest.CaptureFixture[str], *words: str, workspace: Path, code: int = 0) -> str:
    capsys.readouterr()
    assert main([*words, "--workspace", str(workspace)]) == code
    captured = capsys.readouterr()
    return captured.err if code else captured.out


def read_part(file: str) -> str:
    path = Path(file)
    if not path.exists():
        raise ValueError(f"{path.name} is missing")
    return path.read_text(encoding="utf-8")


def collect_parts(cleaned: list[str]) -> list[str]:
    return cleaned


def _pipeline(
    folder: Path,
    names: list[str],
    *,
    max_failed_parts: int | None = None,
    compute: Compute | None = None,
    cache: str = "reuse",
) -> Pipeline:
    paths = [str(folder / name) for name in names]
    clean = Step(
        "clean",
        read_part,
        each={"file": paths},
        max_failed_parts=max_failed_parts,
        compute=compute,
        replay_safe=True,
        cache="reuse" if cache == "reuse" else "never",
    )
    report = Step("report", collect_parts, inputs={"cleaned": clean.output}, replay_safe=True)
    return Pipeline("p", [clean, report])


@pytest.mark.parametrize("concurrency", [1, 4])
def test_raised_limit_finishes_good_parts_and_lists_all_failures(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], concurrency: int
) -> None:
    folder, runs = tmp_path / "data", tmp_path / "runs"
    names = [f"item-{index:02d}" for index in range(60)]
    good = [name for index, name in enumerate(names) if index % 6 == 0]
    bad = [name for index, name in enumerate(names) if index % 6 != 0]
    assert len(good) == 10 and len(bad) == 50
    _write(folder, good)

    pipeline = _pipeline(folder, names, max_failed_parts=60)
    with pytest.raises(ValueError) as caught:
        pipeline.run(runs, run_id="r", concurrency=concurrency)
    message = str(caught.value)
    assert message.startswith("50 of 60 parts of step clean failed.\n")
    assert "stops a step after" not in message
    assert "Raise max_failed_parts" not in message
    assert message.count("\n  Part ") == 10
    assert "  And 40 more. forge show lists all of them with value and error" in message
    assert "10 parts have a saved result." in message
    assert _made(runs) == Counter({f"clean:{index}": 1 for index in range(60)})

    # forge status reports counts only.
    status_text = _out(capsys, "status", "r", workspace=runs)
    assert "60 parts, 50 failed, 10 succeeded" in status_text
    status_json = json.loads(_out(capsys, "status", "r", "--json", workspace=runs))
    assert status_json["steps"] == {"clean": "failed", "report": "pending"}
    assert status_json["parts"] == {"clean": {"failed": 50, "succeeded": 10}}

    # forge show lists all 50 failed parts with value and error in piped text, TTY text and JSON.
    piped = _out(capsys, "show", "r", workspace=runs)
    tty_stream = StringIO()
    show_run(Terminal(tty_stream, color=False), Workspace(runs).run("r"), workspace=str(runs))
    tty = tty_stream.getvalue()
    shown_json = json.loads(_out(capsys, "show", "r", "--json", workspace=runs))
    parts_json = shown_json["steps"]["clean"]["parts"]
    assert len(parts_json["values"]) == 60
    failed_records = [
        record for record in parts_json["records"].values() if record["status"] == "failed"
    ]
    assert len(failed_records) == 50
    for index, name in enumerate(names):
        part_id = f"clean:{index}"
        if name in bad:
            assert f"    {part_id}  failed  value " in piped
            assert f"{name} is missing" in piped
            assert f"{part_id}, value " in tty
            assert f"{name} is missing" in tty
            record = parts_json["records"][part_id]
            assert record["status"] == "failed"
            assert f"{name} is missing" in record["attempts"][-1]["error"]
            assert parts_json["values"][index].endswith(f"/{name}")
        else:
            assert f"    {part_id}  " not in piped
            assert f"{part_id}, value " not in tty


@pytest.mark.parametrize("concurrency", [1, 4])
def test_limit_of_one_stops_after_first_failure(tmp_path: Path, concurrency: int) -> None:
    folder, runs = tmp_path / "data", tmp_path / "runs"
    names = ["bad-0", "good-1", "good-2", "good-3", "good-4"]
    _write(folder, names[1:])
    pipeline = _pipeline(folder, names, max_failed_parts=1)
    with pytest.raises(ValueError) as caught:
        pipeline.run(runs, run_id="r", concurrency=concurrency)
    message = str(caught.value)
    assert "stops a step after 1 different ones." in message
    assert "Raise max_failed_parts on step clean to let more parts finish." in message
    if concurrency == 1:
        assert _made(runs) == {"clean:0": 1}
    else:
        assert len(_made(runs)) <= concurrency + 1

    # When the only failing part is the last part left, Forge did not stop early.
    single_runs = tmp_path / "single"
    with pytest.raises(ValueError) as single:
        _pipeline(folder, ["good-1", "bad-0"], max_failed_parts=1).run(
            single_runs, run_id="s", concurrency=1
        )
    assert "stops a step after" not in str(single.value)
    assert "Raise max_failed_parts" not in str(single.value)


def test_equal_values_count_once_toward_limit(tmp_path: Path) -> None:
    folder = tmp_path / "data"
    _write(folder, ["good"])
    names = ["bad", "bad", "bad", "good"]

    # Limit 2: three equal failing values count as one different failed part, so good still runs.
    runs_two = tmp_path / "two"
    with pytest.raises(ValueError) as caught_two:
        _pipeline(folder, names, max_failed_parts=2).run(runs_two, run_id="r", concurrency=1)
    message_two = str(caught_two.value)
    assert message_two.startswith("3 of 4 parts of step clean failed.\n  Part 0 and 2 equal parts,")
    assert "stops a step after" not in message_two
    assert "1 part has a saved result." in message_two
    assert _made(runs_two) == {"clean:0": 1, "clean:3": 1}

    # Limit 1: the single distinct failing value stops before good runs.
    runs_one = tmp_path / "one"
    with pytest.raises(ValueError) as caught_one:
        _pipeline(folder, names, max_failed_parts=1).run(runs_one, run_id="r", concurrency=1)
    message_one = str(caught_one.value)
    assert "3 of 4 parts of step clean failed, and Forge stops a step after 1 different ones." in (
        message_one
    )
    assert "Raise max_failed_parts on step clean to let more parts finish." in message_one
    assert _made(runs_one) == {"clean:0": 1}


def test_resume_and_retry_after_raising_limit(tmp_path: Path) -> None:
    folder, runs = tmp_path / "data", tmp_path / "runs"
    names = [f"p-{index:02d}" for index in range(18)]
    good = names[14:]  # First 14 fail, last 4 succeed.
    _write(folder, good)

    # First run uses default limit (10) and stops before reaching the good parts.
    default_pipeline = _pipeline(folder, names)
    with pytest.raises(ValueError) as first:
        default_pipeline.run(runs, run_id="r", concurrency=1)
    assert "stops a step after 10 different ones." in str(first.value)
    assert "Raise max_failed_parts on step clean" in str(first.value)
    assert len(_made(runs)) == 10

    # Raising max_failed_parts keeps the same plan key and resumes the same run.
    raised_pipeline = _pipeline(folder, names, max_failed_parts=20)
    assert raised_pipeline.plan(runs).key == default_pipeline.plan(runs).key
    assert raised_pipeline.plan(runs).default_run_id == default_pipeline.plan(runs).default_run_id
    with pytest.raises(ValueError) as second:
        raised_pipeline.run(runs, run_id="r", resume=True, concurrency=1)
    message = str(second.value)
    assert message.startswith("14 of 18 parts of step clean failed.\n")
    assert "4 parts have a saved result." in message
    assert "And 4 more. forge show lists all of them with value and error" in (message)

    # Retry also continues after raising the limit on a separate run.
    retry_runs = tmp_path / "retry"
    small = _pipeline(folder, ["p-00", "p-01", "p-02", "p-14"], max_failed_parts=2)
    with pytest.raises(ValueError, match="stops a step after 2 different ones"):
        small.run(retry_runs, run_id="r", concurrency=1)
    assert _made(retry_runs) == {"clean:0": 1, "clean:1": 1}
    higher = _pipeline(folder, ["p-00", "p-01", "p-02", "p-14"], max_failed_parts=5)
    with pytest.raises(ValueError) as retried:
        higher.retry("clean", retry_runs, run_id="r", concurrency=1)
    assert str(retried.value).startswith("3 of 4 parts of step clean failed.\n")
    assert "1 part has a saved result." in str(retried.value)
    assert _made(retry_runs)["clean:3"] == 1


def test_earlier_invocation_failures_count_on_continue(tmp_path: Path) -> None:
    folder, runs = tmp_path / "data", tmp_path / "runs"
    names = [f"p-{index}" for index in range(6)]
    _write(folder, ["p-4", "p-5"])

    # Simulate an interrupted process that left 2 failed parts and 4 pending parts.
    with pytest.raises(ValueError, match="stops a step after 2 different ones"):
        _pipeline(folder, names, max_failed_parts=2).run(runs, run_id="r", concurrency=1)
    _change(runs, "UPDATE runs SET status='running'")
    _change(runs, "UPDATE tasks SET status='pending' WHERE name='clean'")
    before = _made(runs)
    assert before == {"clean:0": 1, "clean:1": 1}

    # With the limit already reached, continuing without resume starts no new parts and says why.
    with pytest.raises(ValueError) as blocked:
        _pipeline(folder, names, max_failed_parts=2).run(runs, run_id="r", concurrency=1)
    assert "stops a step after 2 different ones." in str(blocked.value)
    assert "Raise max_failed_parts on step clean to let more parts finish." in str(blocked.value)
    assert _made(runs) == before

    # Raising the limit keeps the 2 earlier failures counted and runs the remaining parts.
    _change(runs, "UPDATE runs SET status='running'")
    _change(runs, "UPDATE tasks SET status='pending' WHERE name='clean'")
    with pytest.raises(ValueError) as continued:
        _pipeline(folder, names, max_failed_parts=5).run(runs, run_id="r", concurrency=1)
    assert str(continued.value).startswith("4 of 6 parts of step clean failed.\n")
    assert "2 parts have a saved result." in str(continued.value)
    # clean:0 and clean:1 were NOT re-run because resume=False kept their earlier failures.
    assert _made(runs) == Counter({f"clean:{index}": 1 for index in range(6)})


def test_refused_without_each_in_python_and_yaml(tmp_path: Path) -> None:
    # Even the default value 10 is refused when each is omitted.
    for value in (1, 10, 50):
        step = Step("plain", length, inputs={"file": "a"}, max_failed_parts=value)
        pipeline = Pipeline("p", [step])
        with pytest.raises(ValueError, match="sets max_failed_parts.*only to a step with each"):
            pipeline.plan(tmp_path / "runs")

    # Empty each mapping is also refused.
    empty_each = Step("plain", length, inputs={"file": "a"}, each={}, max_failed_parts=5)
    with pytest.raises(ValueError, match="sets max_failed_parts.*only to a step with each"):
        Pipeline("p", [empty_each]).plan(tmp_path / "runs")

    # Registered operation without each is refused.
    registry = fixture_registry(unexpected_execution)
    operation = registry.require("example.number@1")
    registered = Step("num", operation, params={"value": 7}, max_failed_parts=5)
    with pytest.raises(ValueError, match="sets max_failed_parts.*only to a step with each"):
        Pipeline("p", [registered], registry=registry).plan(tmp_path / "runs")

    # YAML step without each is refused; explicit null is accepted as unset.
    (tmp_path / "steps.py").write_text("def work(x: str) -> str:\n    return x\n", encoding="utf-8")
    bad_yaml = tmp_path / "bad.yaml"
    bad_yaml.write_text(
        yaml.safe_dump(
            {
                "apiVersion": "mivern.forge/v1",
                "kind": "Pipeline",
                "name": "p",
                "steps": {
                    "work": {
                        "operation": {"python": "./steps.py:work"},
                        "inputs": {"x": "a"},
                        "max_failed_parts": 5,
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="sets max_failed_parts.*only to a step with each"):
        load_pipeline(bad_yaml).plan(tmp_path / "runs")

    null_yaml = tmp_path / "null.yaml"
    null_yaml.write_text(
        bad_yaml.read_text().replace("max_failed_parts: 5", "max_failed_parts: null")
    )
    loaded = load_pipeline(null_yaml)
    assert loaded.steps[0].max_failed_parts is None


@pytest.mark.parametrize("bad", [0, -1, MAX_PARTS + 1, True, False, 1.5, "5", [1]])
def test_wrong_values_rejected_in_python_and_yaml(tmp_path: Path, bad: Any) -> None:
    with pytest.raises(ValueError, match="integer between 1 and 10000"):
        Step("clean", length, each={"file": ["a"]}, replay_safe=True, max_failed_parts=bad)

    (tmp_path / "steps.py").write_text("def work(x: str) -> str:\n    return x\n", encoding="utf-8")
    path = tmp_path / "bad.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "apiVersion": "mivern.forge/v1",
                "kind": "Pipeline",
                "name": "p",
                "steps": {
                    "work": {
                        "operation": {"python": "./steps.py:work"},
                        "each": {"x": ["a"]},
                        "replay_safe": True,
                        "max_failed_parts": bad,
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValidationError):
        load_pipeline(path)


def test_unchanged_keys_and_yaml_round_trip(tmp_path: Path) -> None:
    base_doc: dict[str, Any] = {
        "apiVersion": "mivern.forge/v1",
        "kind": "Pipeline",
        "name": "p",
        "steps": {
            "work": {
                "operation": {"python": "each_steps:length"},
                "each": {"file": ["a", "bb"]},
                "replay_safe": True,
                "cache": "reuse",
            }
        },
    }
    plans = []
    for limit in (None, 1, 10, 500, MAX_PARTS):
        doc = json.loads(json.dumps(base_doc))
        if limit is not None:
            doc["steps"]["work"]["max_failed_parts"] = limit
        loaded = load_pipeline_document(doc, base_dir=tmp_path)
        assert loaded.steps[0].max_failed_parts == limit
        exported = Pipeline("p", loaded.steps, base_dir=tmp_path).to_document()
        assert loaded.to_document() == loaded.document
        exported_steps = exported["steps"]
        assert isinstance(exported_steps, dict)
        step_doc = exported_steps["work"]
        assert isinstance(step_doc, dict)
        if limit is None:
            assert "max_failed_parts" not in step_doc
        else:
            assert step_doc["max_failed_parts"] == limit
        restored = load_pipeline_document(exported, base_dir=tmp_path)
        assert restored.steps[0].max_failed_parts == limit
        plan = loaded.plan(tmp_path / "runs")
        assert "max_failed_parts" not in plan.snapshot["steps"]["work"]
        plans.append(plan)

    assert len({plan.key for plan in plans}) == 1
    assert len({plan.default_run_id for plan in plans}) == 1
    assert all(plan.snapshot == plans[0].snapshot for plan in plans)

    # Saved results from a run without max_failed_parts are reused when max_failed_parts is added.
    runs = tmp_path / "reuse"
    first = load_pipeline_document(base_doc, base_dir=tmp_path)
    first.run(runs, run_id="one")
    with_limit = json.loads(json.dumps(base_doc))
    with_limit["steps"]["work"]["max_failed_parts"] = 50
    second = load_pipeline_document(with_limit, base_dir=tmp_path)
    second.run(runs, run_id="two")
    assert _made(runs) == {"work:0": 1, "work:1": 1, "work": 1}
    # Part result keys also match between the two runs.
    run_one, run_two = Workspace(runs).run("one"), Workspace(runs).run("two")
    assert run_one.part("work", 0).task_key == run_two.part("work", 0).task_key
    assert run_one.part("work", 1).task_key == run_two.part("work", 1).task_key


def _gate(path: str, folder: str) -> str:
    target = Path(folder) / Path(path).name
    if not target.exists():
        raise ValueError(f"{target.name} is blocked")
    return path


def test_chain_steps_have_independent_limits(tmp_path: Path) -> None:
    folder, runs = tmp_path / "data", tmp_path / "runs"
    for stage in ("one", "two"):
        (folder / stage).mkdir(parents=True)
    names = [f"item-{index:02d}" for index in range(15)]
    _write(folder / "one", names[:3])  # 12 fail in step one.
    _write(folder / "two", names[:11])  # 4 fail in step two.

    def build(limit_one: int | None, limit_two: int | None) -> Pipeline:
        one = Step(
            "one",
            _gate,
            each={"path": names},
            inputs={"folder": str(folder / "one")},
            max_failed_parts=limit_one,
            replay_safe=True,
            cache="reuse",
        )
        two = Step(
            "two",
            _gate,
            each={"path": one.output},
            inputs={"folder": str(folder / "two")},
            max_failed_parts=limit_two,
            replay_safe=True,
            cache="reuse",
        )
        last = Step("last", collect_parts, inputs={"cleaned": two.output}, replay_safe=True)
        return Pipeline("chain", [one, two, last])

    # Step one has limit 20: all 15 parts finish (12 fail), step two never starts.
    with pytest.raises(ValueError) as first:
        build(20, 2).run(runs, run_id="r", concurrency=1)
    assert str(first.value).startswith("12 of 15 parts of step one failed.\n")
    assert "stops a step after" not in str(first.value)
    assert "And 2 more. forge show lists all" in str(first.value)
    assert Workspace(runs).run("r").steps["two"].parts is None

    # Unblock step one: step one succeeds, step two uses its own limit of 2 and stops early.
    _write(folder / "one", names)
    with pytest.raises(ValueError) as second:
        build(20, 2).run(runs, run_id="r", resume=True, concurrency=1)
    assert "stops a step after 2 different ones." in str(second.value)
    assert "Raise max_failed_parts on step two to let more parts finish." in str(second.value)
    assert _made(runs)["two:11"] == 1 and _made(runs)["two:12"] == 1 and _made(runs)["two:13"] == 0

    # Raise step two's limit and resume: step one is reused, step two finishes all 15 parts.
    before = _made(runs)
    with pytest.raises(ValueError) as third:
        build(20, 5).run(runs, run_id="r", resume=True, concurrency=1)
    assert str(third.value).startswith("4 of 15 parts of step two failed.\n")
    assert "11 parts have a saved result." in str(third.value)
    assert all(_made(runs)[f"one:{index}"] == before[f"one:{index}"] for index in range(15))

    # Step two without max_failed_parts defaults to 10, not step one's limit.
    default_runs = tmp_path / "default-chain"
    for item in names[3:]:
        (folder / "two" / item).unlink(missing_ok=True)
    with pytest.raises(ValueError, match="stops a step after 10 different ones"):
        build(20, None).run(default_runs, run_id="d", concurrency=1)


def test_local_compute_step_with_max_failed_parts(tmp_path: Path) -> None:
    folder, runs = tmp_path / "data", tmp_path / "runs"
    names = ["bad-0", "bad-1", "bad-2", "good-3"]
    _write(folder, ["good-3"])

    low = _pipeline(folder, names, max_failed_parts=2, compute=Compute())
    high = _pipeline(folder, names, max_failed_parts=5, compute=Compute())
    assert low.plan(runs).key == high.plan(runs).key

    with pytest.raises(ValueError) as first:
        low.run(runs, run_id="c", concurrency=1)
    assert "stops a step after 2 different ones." in str(first.value)
    assert "Raise max_failed_parts on step clean" in str(first.value)
    assert _made(runs) == {"clean:0": 1, "clean:1": 1}

    with pytest.raises(ValueError) as second:
        high.run(runs, run_id="c", resume=True, concurrency=1)
    assert str(second.value).startswith("3 of 4 parts of step clean failed.\n")
    assert "1 part has a saved result." in str(second.value)
    assert _made(runs)["clean:3"] == 1


def test_cli_compute_step_with_over_ten_failures_prints_forge_show(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / "steps.py").write_text(
        "def fail_item(item: str) -> str:\n"
        "    if item != 'ok':\n"
        "        raise ValueError(f'{item} failed')\n"
        "    return item\n",
        encoding="utf-8",
    )
    path = tmp_path / "pipeline.yaml"
    items = [f"bad-{index:02d}" for index in range(12)] + ["ok"]
    path.write_text(
        yaml.safe_dump(
            {
                "apiVersion": "mivern.forge/v1",
                "kind": "Pipeline",
                "name": "p",
                "executor": {"type": "local", "concurrency": 2},
                "steps": {
                    "clean": {
                        "operation": {"python": "./steps.py:fail_item"},
                        "each": {"item": items},
                        "max_failed_parts": 15,
                        "replay_safe": True,
                        "compute": {},
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    runs = tmp_path / "runs"
    err = _out(capsys, "run", str(path), "--run-id", "many", workspace=runs, code=1)
    assert "12 of 13 parts of step clean failed." in err
    assert "And 2 more. forge show lists all of them with value and error" in (err)
    assert f"forge show many --workspace {runs}" in err


def test_remote_provider_stops_at_limit_and_resumes_after_raising(
    project: Project, forge: Forge
) -> None:
    project.pipeline(
        clean=_clean(project, "abcd", max_failed_parts=2),
        report=JOINED,
    )
    _mark(project, "bad", "abc")
    first = forge.run("one", code=1)
    assert "stops a step after 2 different ones." in first
    assert "Raise max_failed_parts on step clean to let more parts finish." in first
    assert _causes(project) == {
        "clean:0": [("first", "failed")],
        "clean:1": [("first", "failed")],
    }
    assert project.jobs() == 2

    # Raise max_failed_parts in the YAML and resume the same run ID.
    project.pipeline(
        clean=_clean(project, "abcd", max_failed_parts=4),
        report=JOINED,
    )
    second = forge.resume(code=1)
    assert "3 of 4 parts of step clean failed." in second
    assert "1 part has a saved result." in second
    assert _causes(project)["clean:3"] == OK
    assert project.jobs() == 6


def test_remote_provider_reattach_uses_step_max_failed_parts(
    project: Project, forge: Forge
) -> None:
    # Start 3 remote jobs with limit 1, kill Forge, fail b, then raise limit to 2 before resume.
    project.pipeline(
        concurrency=3,
        clean=_clean(project, "abcd", max_failed_parts=1),
        report=JOINED,
    )
    _mark(project, "hold", "abc")
    _kill_after(project, 3)
    _mark(project, "bad", "b")
    _mark(project, "hold", "b", there=False)

    # Raise max_failed_parts to 2 so b's failure during reattach does NOT cancel a and c.
    project.pipeline(
        concurrency=3,
        clean=_clean(project, "abcd", max_failed_parts=2),
        report=JOINED,
    )
    _mark(project, "hold", "ac", there=False)
    shown = forge.resume(code=1)
    assert "1 of 4 parts of step clean failed." in shown
    assert "3 parts have a saved result." in shown
    assert _causes(project) == {
        "clean:0": OK,
        "clean:1": [("first", "failed")],
        "clean:2": OK,
        "clean:3": OK,
    }
    assert StateStore(project.workspace).failed_parts("one", "clean").keys() == {"clean:1"}


def test_a_lost_machine_that_starts_again_does_not_count(project: Project, forge: Forge) -> None:
    project.pipeline(
        concurrency=4, clean=_clean(project, "abcd", max_failed_parts=2), report=JOINED
    )
    _mark(project, "hold", "abcd")
    _kill_after(project, 4)
    (first,) = Workspace(project.workspace).run("one").part("clean", 0).attempts
    (call,) = project.provider.jobs(first.attempt_id)
    project.provider.signal(call, signal.SIGKILL)
    project.provider.wait(call)
    _mark(project, "bad", "b")
    _mark(project, "hold", "a", there=False)
    failed = [("first", "failed")]
    with project.start(*project.command("one", "--resume")) as process:
        # Forge learns about the lost machine first, and then about the error of the part.
        until(lambda: _causes(project)["clean:0"] == failed)
        _mark(project, "hold", "b", there=False)
        until(lambda: _causes(project)["clean:1"] == failed)
        _mark(project, "hold", "cd", there=False)
        _, err = process.communicate(timeout=60)
    assert "1 of 4 parts of step clean failed." in err
    assert _causes(project) == {
        "clean:0": [*failed, ("automatic", "succeeded")],
        "clean:1": failed,
        "clean:2": OK,
        "clean:3": OK,
    }
    assert project.jobs() == 5
