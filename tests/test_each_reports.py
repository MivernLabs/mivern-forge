"""How the commands and saved records show the parts of a step with ``each``."""

from __future__ import annotations

import json
import re
import sqlite3
from contextlib import closing
from io import StringIO
from pathlib import Path
from typing import Any

import pytest
import yaml
from each_steps import length
from terminal_program import forge

from mivern_forge import Evaluation, FileExport, Metric, Pipeline, Score, Step, Workspace
from mivern_forge.adapters.base import current_task_context
from mivern_forge.cli import main
from mivern_forge.cli_progress import RunProgress
from mivern_forge.completion import candidates
from mivern_forge.config import load_pipeline
from mivern_forge.explanation import ExplainedPart, explain_step
from mivern_forge.pipeline.parts import step_names
from mivern_forge.pipeline.state import IN_PROCESS, RunEvent
from mivern_forge.terminal import Terminal

_STEPS = """\
from pathlib import Path


def listed(names: list[str]) -> list[str]:
    return names


def clean(name: str, ready: str) -> str:
    print(f"cleaning {name}", flush=True)
    if name == "c" and not Path(ready).exists():
        raise ValueError("c is bad")
    return name.upper()


def joined(parts: list[str]) -> str:
    return ",".join(parts)
"""


def _project(folder: Path, names: object, **settings: object) -> Path:
    """Write a pipeline that cleans each name and joins the results."""
    (folder / "steps.py").write_text(_STEPS)
    clean = {
        "operation": {"python": "./steps.py:clean"},
        "each": {"name": names},
        "inputs": {"ready": str(folder / "ready")},
        "replay_safe": True,
        "cache": "reuse",
    }
    report = {
        "operation": {"python": "./steps.py:joined"},
        "inputs": {"parts": "step://clean/result"},
    }
    listed = {"operation": {"python": "./steps.py:listed"}, "inputs": {"names": ["a", "b"]}}
    steps: dict[str, object] = {"clean": {**clean, **settings}, "report": report}
    if isinstance(names, str):
        steps["files"] = listed
    document = {"apiVersion": "mivern.forge/v1", "kind": "Pipeline", "name": "p", "steps": steps}
    path = folder / "pipeline.yaml"
    path.write_text(yaml.safe_dump(document, sort_keys=False))
    return path


@pytest.fixture
def failed(tmp_path: Path) -> Path:
    """Return the workspace of a run in which the part of c failed. The value a is there twice."""
    path, runs = _project(tmp_path, ["a", "b", "c", "a"]), tmp_path / "runs"
    with pytest.raises(ValueError, match="1 of 4 parts of step clean failed"):
        load_pipeline(path).run(runs, run_id="r")
    return runs


def _out(capsys: pytest.CaptureFixture[str], *words: str, workspace: Path, code: int = 0) -> str:
    capsys.readouterr()
    assert main([*words, "--workspace", str(workspace)]) == code
    captured = capsys.readouterr()
    return captured.err if code else captured.out


def test_status_counts_the_parts(failed: Path, capsys: pytest.CaptureFixture[str]) -> None:
    counts = "4 parts, 1 failed, 3 succeeded"
    assert _out(capsys, "status", "r", workspace=failed) == (
        f"r  failed\n  clean  failed\n    {counts}\n  report  pending\n"
    )
    status = json.loads(_out(capsys, "status", "r", "--json", workspace=failed))
    assert status["steps"] == {"clean": "failed", "report": "pending"}
    assert status["parts"] == {"clean": {"failed": 1, "succeeded": 3}}
    at_terminal = forge(failed, "status", "r", tty="stdout").out.decode()
    assert counts in at_terminal and "clean:" not in at_terminal


def test_show_names_only_the_parts_without_a_result(
    failed: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    piped = _out(capsys, "show", "r", workspace=failed)
    assert "    4 parts, 1 failed, 3 succeeded\n" in piped
    assert '    clean:2  failed  value "c"\n' in piped and "ValueError: c is bad" in piped
    at_terminal = forge(failed, "show", "r", tty="stdout").out.decode()
    assert 'clean:2, value "c", 1 attempt' in at_terminal
    for text in (piped, at_terminal):
        assert "clean:0" not in text and "clean:1" not in text


def test_saved_records_have_each_part_under_its_step(
    failed: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    run = Workspace(failed).run("r")
    assert list(run.steps) == ["clean", "report"]
    assert [step.name for step in run.steps_in_plan_order()] == ["clean", "report"]
    parts = run.steps["clean"].parts
    assert (
        parts is not None and parts.values == ("a", "b", "c", "a") and parts.first == (0, 1, 2, 0)
    )
    assert list(parts.records) == ["clean:0", "clean:1", "clean:2"]
    assert [part.name for part in parts.unfinished()] == ["clean:2"]
    assert run.part("clean", 2) == parts.records["clean:2"]
    assert run.part("clean", 3) == run.part("clean", 0) == parts.records["clean:0"]

    saved = json.loads(_out(capsys, "show", "r", "--json", workspace=failed))["steps"]
    assert saved["clean"]["parts"]["records"]["clean:2"]["status"] == "failed"
    assert "parts" not in saved["report"]


def test_a_failed_run_counts_steps_and_shows_the_code_of_the_part(tmp_path: Path) -> None:
    path = _project(tmp_path, ["a", "b", "c", "a"])
    err = forge(tmp_path / "runs", "run", str(path), "--run-id", "r").err.decode()
    assert "0 steps have results" in err and "1 step did not start: report" in err
    assert "steps.py:11 in clean" in err
    assert "forge retry r clean --part 2 --workspace" in err
    lines = re.findall(r"^forge: [\d:]+Z (.*)$", err, re.MULTILINE)
    assert lines[1:4] == [
        "· clean   running   4 parts",
        "· clean   running   2 of 4 parts done",
        "· clean   running   3 of 4 parts done",
    ]
    assert lines[4].startswith("✗ clean:2  failed    after ")
    assert lines[5] == "✗ clean   failed    1 of 4 parts of step clean failed."

    (tmp_path / "ready").touch()
    again = forge(tmp_path / "runs", "run", str(path), "--run-id", "r", "--resume").err.decode()
    assert "✓ clean   done      4 parts in " in again
    assert "2 steps done" in again and "clean:" not in again


def test_logs_of_a_step_with_parts(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    path, runs = _project(tmp_path, ["a", "c"], compute={}), tmp_path / "runs"
    err = forge(runs, "run", str(path), "--run-id", "r").err.decode()
    hint = "forge logs r --step clean --part 1 --output"
    assert hint in err and hint in _out(capsys, "show", "r", workspace=runs)
    output = forge(runs, *hint.split()[1:]).out
    assert output.startswith(b"cleaning c\n")
    events = json.loads(
        _out(capsys, "logs", "r", "--step", "clean", "--part", "1", "--json", workspace=runs)
    )
    assert {event["step"] for event in events} == {"clean:1"}

    def refused(step: str, *options: str) -> str:
        return _out(capsys, "logs", "r", "--step", step, *options, workspace=runs, code=1)

    assert "Choose one with --part, such as --part 0." in refused("clean", "--output")
    assert "Unknown pipeline step: nope in run r. Valid steps: clean, report" in refused("nope")


def test_logs_of_a_part_need_its_step(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as stopped:
        main(["logs", "r", "--part", "1"])
    assert stopped.value.code == 2 and "--part requires --step STEP" in capsys.readouterr().err


_CHOOSE = {"logs": ("--step",), "explain": (), "retry": ()}


@pytest.mark.parametrize("command", _CHOOSE)
def test_commands_refuse_a_part_that_is_not_there(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], command: str
) -> None:
    path, runs = _project(tmp_path, ["c", "a"]), tmp_path / "runs"

    def refused(step: str, *part: str) -> str:
        words = [command, "r", *_CHOOSE[command], step, *part]
        return _out(capsys, *words, workspace=runs, code=1)

    with pytest.raises(ValueError, match="1 of 2 parts"):
        load_pipeline(path).run(runs, run_id="r")
    assert "Step report has no parts, because it does not use each" in refused(
        "report", "--part", "0"
    )
    for position in ("2", "-1"):
        assert (
            f"Step clean has no part {position}. The positions in its list go from 0 to 1"
        ) in refused("clean", "--part", position)
    assert "Did you mean clean?" in refused("clan", "--part", "0")
    # The hidden name of a part is no argument, whether the part exists or not.
    for position in ("0", "7"):
        assert f"Choose step clean with --part {position}" in refused(f"clean:{position}")

    path, runs = _project(tmp_path, "step://files/result"), tmp_path / "early"
    steps = tmp_path / "steps.py"
    steps.write_text(steps.read_text().replace("return names", 'raise ValueError("No list")'))
    with pytest.raises(ValueError, match="No list"):
        load_pipeline(path).run(runs, run_id="r")
    assert "The list of step clean is not known yet in run r" in refused("clean", "--part", "0")


@pytest.mark.parametrize("command", _CHOOSE)
def test_commands_say_which_part_stands_for_an_equal_value(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], command: str
) -> None:
    path, runs = _project(tmp_path, ["a", "c", "c"]), tmp_path / "runs"
    with pytest.raises(ValueError, match="2 of 3 parts"):
        load_pipeline(path).run(runs, run_id="r")
    (tmp_path / "ready").touch()
    words = [command, "r", *_CHOOSE[command], "clean", "--workspace", str(runs)]
    assert main([*words, "--part", "2"]) == 0
    captured = capsys.readouterr()
    note = "Position 2 has the same value as position 1, so part 1 stands for both."
    assert note in (captured.out if command == "explain" else captured.err)


def test_logs_of_a_step_with_an_empty_list(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    runs = tmp_path / "runs"
    load_pipeline(_project(tmp_path, [])).run(runs, run_id="r")
    err = _out(capsys, "logs", "r", "--step", "clean", "--output", workspace=runs, code=1)
    assert "The list was empty" in err
    assert "    0 parts\n" in _out(capsys, "status", "r", workspace=runs)
    assert explain_step(Workspace(runs), "r", "clean").reason.endswith("so no part ran.")


def test_completion_offers_the_parts_without_a_result(failed: Path) -> None:
    def offered(*words: str) -> list[tuple[str, str]]:
        found = candidates([words[0], "--workspace", str(failed), *words[1:]])
        return [(item.value, item.description) for item in found]

    for command in ("explain", "retry"):
        assert [name for name, _ in offered(command, "r", "")] == ["clean", "report"]
        assert offered(command, "r", "clean", "--part", "") == [("2", "failed")]
        assert offered(command, "r", "clean", "--part=") == [("--part=2", "failed")]
        assert offered(command, "r", "report", "--part", "") == []
    assert offered("logs", "r", "--step", "clean", "--part", "") == [("2", "failed")]
    assert offered("logs", "r", "--step=clean", "--part", "") == [("2", "failed")]
    assert offered("logs", "r", "--part", "") == []


def test_completion_offers_few_of_many_parts(failed: Path) -> None:
    with closing(sqlite3.connect(failed / "control.sqlite")) as db, db:
        db.executemany(
            "INSERT INTO tasks (run_id, name, status, attempt_id) VALUES ('r', ?, 'failed', 'x')",
            [(f"clean:{position}",) for position in range(4, 1_000)],
        )
    found = candidates(["retry", "--workspace", str(failed), "r", "clean", "--part", ""])
    assert [item.value for item in found][:3] == ["2", "4", "5"] and len(found) == 100


def test_prune_adds_up_the_folders_of_the_parts(tmp_path: Path) -> None:
    runs = tmp_path / "runs"
    load_pipeline(_project(tmp_path, ["a", "b", "d"])).run(runs, run_id="r")
    shown = forge(runs, "prune", tty="stdout").out.decode()
    # The step itself has a folder too, for the list of the results.
    assert "working copies (4)" in shown and "clean:" not in shown


def test_explain_counts_the_parts_that_ran(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    runs = tmp_path / "runs"
    for run_id, names in (("one", ["a", "b"]), ("two", ["b", "d", "a"]), ("three", ["d", "a"])):
        # Forge reuses no result of a file that is newer than the process.
        assert forge(runs, "run", str(_project(tmp_path, names)), "--run-id", run_id).code == 0
    workspace = Workspace(runs)
    first, second, third = (
        explain_step(workspace, name, "clean") for name in ("one", "two", "three")
    )
    assert (first.decision, first.reason) == ("ran", "The step has 2 parts. 2 ran in this run.")
    assert second.reason == "The step has 3 parts. 1 ran in this run and 2 reused a saved result."
    assert second.changed_parts == ("each",)
    assert third.decision == "reused"
    assert third.reason == "The step has 2 parts. Forge reused a verified saved result for each."
    load_pipeline(_project(tmp_path, ["a"], cache="never")).run(runs, run_id="four")
    fourth = explain_step(workspace, "four", "clean")
    assert fourth.reason == 'The step has 1 part. 1 ran in this run. The step uses cache="never".'


def test_explain_of_a_part(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    runs = tmp_path / "runs"
    for run_id, names in (("one", ["a", "b"]), ("two", ["b", "d", "a"]), ("three", ["d", "a"])):
        assert forge(runs, "run", str(_project(tmp_path, names)), "--run-id", run_id).code == 0
    workspace = Workspace(runs)

    # The part with the value a was at another position in run one.
    reused = explain_step(workspace, "two", "clean", part=2)
    assert (reused.decision, reused.against, reused.changed_parts) == ("reused", "one", ())
    assert reused.task_key == reused.previous_task_key
    assert reused.part == ExplainedPart(position=2, first=2, value="a", made_in="one")
    # Run two reused the result too, so run one still made it.
    later = explain_step(workspace, "three", "clean", part=1)
    assert later.against == "two" and later.part is not None and later.part.made_in == "one"
    text = _out(capsys, "explain", "two", "clean", "--part", "2", workspace=runs)
    assert text == (
        'two  clean:2  succeeded\nValue: "a"\nForge reused a verified saved result.\n'
        "The result comes from run one.\nThe result key is the same as in run one.\n"
    )

    new = explain_step(workspace, "two", "clean", part=1)
    assert (new.decision, new.previous_parts, new.changed_parts) == ("ran", None, ())
    assert new.part is not None and new.part.made_in == "two"
    text = _out(capsys, "explain", "two", "clean", "--part", "1", workspace=runs)
    assert "Run one has no part with this value to compare with." in text
    text = _out(capsys, "explain", "one", "clean", "--part", "1", workspace=runs)
    assert "There is no earlier run to compare with." in text

    record = json.loads(_out(capsys, "explain", "two", "clean", "--json", workspace=runs))
    assert "part" not in record


def test_explain_says_what_changed_for_a_part(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    runs, path = tmp_path / "runs", _project(tmp_path, "step://files/result")
    assert forge(runs, "run", str(path), "--run-id", "one").code == 0
    path.write_text(path.read_text().replace("- a\n", "- d\n      - a\n"))
    path.write_text(path.read_text().replace(str(tmp_path / "ready"), "elsewhere"))
    assert forge(runs, "run", str(path), "--run-id", "two").code == 0
    explanation = explain_step(Workspace(runs), "two", "clean", part=1)
    # Another list is no change for a part with the same value.
    assert explanation.decision == "ran" and explanation.parts["each"] == {"name": "a"}
    assert "each" not in explanation.changed_parts and "upstream" not in explanation.parts
    assert explanation.changed_parts
    text = _out(capsys, "explain", "two", "clean", "--part", "1", workspace=runs)
    assert "Changed since run one:" in text and "elsewhere" in text


def test_explain_of_a_part_after_a_run_that_carried_the_step(tmp_path: Path) -> None:
    def pipeline(**settings: Any) -> Pipeline:
        return Pipeline("p", [Step("clean", length, replay_safe=True, **settings)])

    plain = pipeline(inputs={"file": "a"})
    plain.run(tmp_path, run_id="one")
    carry = {"clean": "one"}
    code = plain.preview_carry(carry, workspace=tmp_path).code
    plain.run(tmp_path, run_id="two", carry=carry, confirm=code, reason="No change")
    pipeline(each={"file": ["a"]}).run(tmp_path, run_id="three")
    workspace = Workspace(tmp_path)
    explanation = explain_step(workspace, "three", "clean", part=0)
    assert explanation.against == "two" and explanation.previous_parts is None
    assert explanation.previous_carried is None
    assert explain_step(workspace, "three", "clean").previous_carried is not None


def test_explain_of_a_part_that_did_not_start(tmp_path: Path) -> None:
    runs = tmp_path / "runs"
    with pytest.raises(ValueError, match="parts of step clean failed"):
        load_pipeline(_project(tmp_path, ["c", "a"])).run(runs, run_id="r")
    with closing(sqlite3.connect(runs / "control.sqlite")) as db, db:
        db.execute("UPDATE tasks SET result_id=NULL, attempt_id=NULL, status='pending'")
        db.execute("DELETE FROM attempts WHERE step='clean:1'")
    explanation = explain_step(Workspace(runs), "r", "clean", part=1)
    assert explanation.decision == "unknown"
    assert explanation.reason == "This part did not start in this run."
    assert explanation.part is not None and explanation.part.made_in is None


def test_explain_names_the_step_that_made_another_list(tmp_path: Path) -> None:
    runs, path = tmp_path / "runs", _project(tmp_path, "step://files/result")
    load_pipeline(path).run(runs, run_id="one")
    path.write_text(path.read_text().replace("- b", "- d"))
    load_pipeline(path).run(runs, run_id="two")
    explanation = explain_step(Workspace(runs), "two", "clean")
    assert explanation.changed_parts == ("upstream", "upstream_artifacts")


def test_explain_shortens_a_long_list(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    runs = tmp_path / "runs"
    for run_id, count in (("one", 60), ("two", 61)):
        names = [f"file-{index}" for index in range(count)]
        load_pipeline(_project(tmp_path, names)).run(runs, run_id=run_id)
    text = _out(capsys, "explain", "two", "clean", workspace=runs)
    assert "name  (a list of 60 values) to (a list of 61 values)" in text


@pytest.mark.parametrize(
    ("names", "line"),
    [
        (["a", "b"], "clean runs once for each of the 2 values of name"),
        (
            ["a", "b", "a"],
            "clean runs once for each of the 3 values of name. Equal values share a run, which "
            "leaves 2",
        ),
        (["a"], "clean runs once, for the 1 value of name"),
        (
            "step://files/result",
            "clean runs once for each value of name in the result of files. Forge knows the "
            "number when files has a result",
        ),
    ],
)
def test_plan_says_how_often_the_step_runs(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], names: object, line: str
) -> None:
    assert main(["plan", str(_project(tmp_path, names))]) == 0
    assert f"forge: {line}\n" in capsys.readouterr().err


def test_plan_names_the_download_of_a_list(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = _project(tmp_path, "step://files/result")
    document = yaml.safe_load(path.read_text())
    document["steps"]["files"]["compute"] = {"max_duration": 60}
    path.write_text(yaml.safe_dump(document))
    profile = tmp_path / "modal.yaml"
    image = "example.com/image@sha256:" + "a" * 64
    profile.write_text(yaml.safe_dump({"provider": "modal", "volume": "runs", "image": image}))
    assert main(["plan", str(path), "--profile", str(profile), "--allow-modal"]) == 0
    assert "Forge downloads the list for name of clean from the Volume" in capsys.readouterr().err


def _chain(folder: Path, names: object, *, end: str = "!", **settings: object) -> Path:
    """Add a step that runs once for each cleaned name. It fails for B until a file is there."""
    path = _project(folder, names, **settings)
    with (folder / "steps.py").open("a") as steps:
        steps.write(
            "\n\ndef shout(text: str, end: str, ready: str) -> str:\n"
            "    if text == 'B' and not Path(ready).exists():\n"
            "        raise ValueError('b is bad')\n"
            "    return text + end\n"
        )
    document = yaml.safe_load(path.read_text())
    document["steps"]["shout"] = {
        "operation": {"python": "./steps.py:shout"},
        "each": {"text": "step://clean/result"},
        "inputs": {"end": end, "ready": str(folder / "shout-ready")},
        "replay_safe": True,
        "cache": "reuse",
    }
    document["steps"]["report"]["inputs"] = {"parts": "step://shout/result"}
    path.write_text(yaml.safe_dump(document, sort_keys=False))
    return path


@pytest.mark.parametrize(
    ("names", "line"),
    [
        (["a", "b"], "shout runs once for each of the 2 parts of clean"),
        (
            ["a", "b", "a"],
            "shout runs once for each of the 3 parts of clean. Equal values share a run, which "
            "leaves 2",
        ),
        (["a"], "shout runs once, for the 1 part of clean"),
        (
            "step://files/result",
            "shout runs once for each part of clean. Forge knows the number when files has a "
            "result",
        ),
    ],
)
def test_plan_says_how_often_a_chained_step_runs(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], names: object, line: str
) -> None:
    assert main(["plan", str(_chain(tmp_path, names))]) == 0
    assert f"forge: {line}\n" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("there", "line"),
    [
        ("clean", "Forge downloads input text of shout from the Volume"),
        ("shout", "Forge uploads input text of shout to the Volume, unless it is there"),
    ],
)
def test_plan_names_the_files_that_a_chain_moves(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], there: str, line: str
) -> None:
    path = _chain(tmp_path, ["a", "b"])
    document = yaml.safe_load(path.read_text())
    document["steps"][there]["compute"] = {"max_duration": 60}
    path.write_text(yaml.safe_dump(document))
    profile = tmp_path / "modal.yaml"
    image = "example.com/image@sha256:" + "a" * 64
    profile.write_text(yaml.safe_dump({"provider": "modal", "volume": "runs", "image": image}))
    assert main(["plan", str(path), "--profile", str(profile), "--allow-modal"]) == 0
    shown = capsys.readouterr().err
    assert f"forge: {line}\n" in shown and "downloads the list" not in shown


def test_commands_on_a_part_of_a_chain(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    runs = tmp_path / "runs"
    path = _chain(tmp_path, ["a", "b", "a"])
    failed = forge(runs, "run", str(path), "--run-id", "one")
    assert failed.code == 1
    assert '1 of 3 parts of step shout failed.\n  Part 1, "b". ValueError: b is bad' in (
        failed.err.decode()
    )
    assert 'shout:1  failed  value "b"' in _out(capsys, "show", "one", workspace=runs)
    assert "3 parts, 1 failed, 2 succeeded" in _out(capsys, "status", "one", workspace=runs)

    (tmp_path / "shout-ready").touch()
    assert forge(runs, "retry", "one", "shout", "--part", "1").code == 0
    assert _out(capsys, "get", "one", "shout", "--part", "1", workspace=runs) == '"B!"\n'
    assert _out(capsys, "get", "one", "report", workspace=runs) == '"A!,B!,A!"\n'
    preview = _out(capsys, "prune", "one", workspace=runs)
    confirm = re.search(r"--confirm (\w+)", preview)
    assert "\tshout\tworking copies\t" in preview and confirm is not None
    _out(capsys, "prune", "one", "--confirm", confirm[1], workspace=runs)
    # The results stay, also those that the next step of the chain read.
    for step, value in (("clean", '"B"\n'), ("shout", '"B!"\n')):
        assert _out(capsys, "get", "one", step, "--part", "1", workspace=runs) == value


def test_retry_of_a_chained_part_makes_the_missing_first_parts(tmp_path: Path) -> None:
    runs, path = tmp_path / "runs", _chain(tmp_path, ["a", "b", "d"])
    (tmp_path / "shout-ready").touch()
    assert forge(runs, "run", str(path), "--run-id", "one").code == 0
    record = Workspace(runs).run("one").part("clean", 1)
    assert record.result is not None
    with closing(sqlite3.connect(runs / "control.sqlite")) as db, db:
        db.execute("UPDATE tasks SET result_id=NULL, status='pending' WHERE name='clean:1'")
        db.execute("UPDATE tasks SET result_id=NULL, status='failed' WHERE name='shout:1'")
        db.execute(
            "UPDATE tasks SET result_id=NULL, status='pending' WHERE name IN "
            "('clean', 'shout', 'report')"
        )
        db.execute("UPDATE runs SET status='failed'")
    done = forge(runs, "retry", "one", "shout", "--part", "1")
    assert done.code == 0, done.err.decode()
    steps = Workspace(runs).run("one").steps
    assert {step.status for step in steps.values()} == {"succeeded"}


def test_explain_of_a_chained_part(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    runs = tmp_path / "runs"
    (tmp_path / "ready").touch()
    (tmp_path / "shout-ready").touch()
    assert forge(runs, "run", str(_chain(tmp_path, ["a", "b"])), "--run-id", "one").code == 0
    path = _chain(tmp_path, ["b", "d", "a"])
    assert forge(runs, "run", str(path), "--run-id", "two").code == 0
    workspace = Workspace(runs)
    # The equal part was at another position, and Forge reused it.
    moved = explain_step(workspace, "two", "shout", part=2)
    assert (moved.decision, moved.changed_parts) == ("reused", ())
    assert moved.part == ExplainedPart(position=2, first=2, value="a", made_in="one")
    assert explain_step(workspace, "two", "shout").reason == (
        "The step has 3 parts. 1 ran in this run and 2 reused a saved result."
    )

    # Another first step gives the part another input, and the explanation names that step.
    steps = tmp_path / "steps.py"
    steps.write_text(steps.read_text().replace("return name.upper()", "return name.upper() * 2"))
    assert forge(runs, "run", str(path), "--run-id", "three").code == 0
    changed = explain_step(workspace, "three", "shout", part=2)
    assert changed.decision == "ran"
    assert changed.changed_parts == ("upstream", "upstream_artifacts")
    first = [workspace.run(name).part("clean", 2) for name in ("two", "three")]
    text = _out(capsys, "explain", "three", "shout", "--part", "2", workspace=runs)
    before, after = (str(part.task_key)[:12] for part in first)
    assert f"  upstream\n    clean  {before} to {after}\n" in text
    assert "  upstream_artifacts\n    text  " in text


def test_progress_has_at_most_ten_lines_for_many_parts() -> None:
    stream = StringIO()
    progress = RunProgress(Terminal(stream, color=False))
    time = "2000-01-02T03:04:05+00:00"
    first = tuple(range(1000))
    progress.event(RunEvent("r", "clean", "parts", "1000 parts", time, parts=first))
    for position in first:
        name = f"clean:{position}"
        progress.event(RunEvent("r", name, "started", "", time, adapter=IN_PROCESS))
        # A part that ran before is there again when the run goes on.
        progress.event(RunEvent("r", name, "reused" if position % 2 else "succeeded", "", time))
    progress.event(RunEvent("r", "clean", "started", "", time, adapter=IN_PROCESS))
    progress.event(RunEvent("r", "clean", "succeeded", "", "2000-01-02T04:04:05+00:00"))
    lines = [line.split("clean")[1].split(maxsplit=1) for line in stream.getvalue().splitlines()]
    assert lines[0] == ["running", "1000 parts"]
    assert [text for _, text in lines[1:-1]] == [
        f"{count} of 1000 parts done" for count in range(100, 1000, 100)
    ]
    assert lines[-1][0] == "done" and lines[-1][1].startswith("1000 parts in 1h")


def test_progress_counts_a_step_with_a_new_part_as_done() -> None:
    """The step can still take an older list of results, because the values are the same."""

    def shown(part: str) -> str:
        stream = StringIO()
        progress = RunProgress(Terminal(stream, color=False))
        time = "2000-01-02T03:04:05+00:00"
        progress.event(RunEvent("two", None, "run-started", "", time, "p", ("clean",)))
        progress.event(RunEvent("two", "clean", "parts", "2 parts", time, parts=(0, 1)))
        progress.event(RunEvent("two", "clean:0", "reused", "", time, origin="one"))
        progress.event(RunEvent("two", "clean:1", part, "", time, origin="one"))
        progress.event(RunEvent("two", "clean", "reused", "", time, origin="one"))
        progress.event(RunEvent("two", None, "succeeded", "", time))
        progress.close()
        return stream.getvalue()

    assert "done      2 parts" in shown("succeeded") and "1 step done" in shown("succeeded")
    assert "reused    from run one" in shown("reused") and "1 step reused" in shown("reused")


def test_messages_name_several_parts_of_a_step_together() -> None:
    names = ("clean:3", "train", "clean:4", "tag:7")
    assert step_names(names) == ["clean (2 parts)", "train", "tag:7"]


def _benchmark(name: str) -> FileExport:
    path = current_task_context().workdir / "data.txt"
    path.write_text(name)
    return FileExport(path)


def _evaluate(language: str, data: Path, bonus: float) -> Evaluation:
    accuracy = {"en": 0.5, "fr": 0.25}[language] + bonus
    score = Score(Metric("accuracy", "1", True), accuracy, evaluated=4, expected=4)
    return Evaluation(benchmark="data", settings={}, scores=[score])


def test_compare_pairs_parts_by_value(tmp_path: Path) -> None:
    def run(run_id: str, languages: list[str], bonus: float) -> None:
        data = Step("data", _benchmark, inputs={"name": "x"})
        inputs = {"data": data.output, "bonus": bonus}
        each = {"language": languages}
        evaluate = Step("evaluate", _evaluate, inputs=inputs, each=each, replay_safe=True)
        Pipeline("p", [data, evaluate]).run(tmp_path, run_id=run_id)

    run("a", ["en", "fr"], 0)
    run("b", ["fr", "en"], 0.125)
    comparison = Workspace(tmp_path).compare("a", "b", step="evaluate")
    assert [(step.step, step.scores[0].difference) for step in comparison.steps] == [
        ('evaluate "en"', 0.125),
        ('evaluate "fr"', 0.125),
    ]
    assert Workspace(tmp_path).compare("a", "b") == comparison
