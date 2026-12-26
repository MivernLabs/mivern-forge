"""How the commands and saved records show the parts of a step with ``each``."""

from __future__ import annotations

import json
import re
from io import StringIO
from pathlib import Path

import pytest
import yaml
from terminal_program import forge

from mivern_forge import Evaluation, FileExport, Metric, Pipeline, Score, Step, Workspace
from mivern_forge.adapters.base import current_task_context
from mivern_forge.cli import main
from mivern_forge.cli_progress import RunProgress
from mivern_forge.completion import candidates
from mivern_forge.config import load_pipeline
from mivern_forge.explanation import explain_step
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
    assert run.find("clean:2") == parts.records["clean:2"]
    assert run.find("clean") == run.steps["clean"]
    assert run.find("clean:3") is run.find("report:0") is run.find("nope:0") is None

    saved = json.loads(_out(capsys, "show", "r", "--json", workspace=failed))["steps"]
    assert saved["clean"]["parts"]["records"]["clean:2"]["status"] == "failed"
    assert "parts" not in saved["report"]


def test_a_failed_run_counts_steps_and_shows_the_code_of_the_part(tmp_path: Path) -> None:
    path = _project(tmp_path, ["a", "b", "c", "a"])
    err = forge(tmp_path / "runs", "run", str(path), "--run-id", "r").err.decode()
    assert "0 steps have results" in err and "1 step did not start: report" in err
    assert "steps.py:11 in clean" in err
    assert "forge retry r clean " in err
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
    assert "forge logs r --step clean:1 --output" in err
    assert "forge logs r --step clean:1 --output" in _out(capsys, "show", "r", workspace=runs)
    output = forge(runs, "logs", "r", "--step", "clean:1", "--output").out
    assert output.startswith(b"cleaning c\n")

    def refused(step: str, *options: str) -> str:
        return _out(capsys, "logs", "r", "--step", step, *options, workspace=runs, code=1)

    assert "Choose a part, such as --step clean:0" in refused("clean", "--output")
    for step in ("nope", "clean:7"):
        assert f"Unknown pipeline step: {step} in run r. Valid steps: clean, report" in refused(
            step
        )


def test_logs_of_a_step_with_an_empty_list(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    runs = tmp_path / "runs"
    load_pipeline(_project(tmp_path, [])).run(runs, run_id="r")
    err = _out(capsys, "logs", "r", "--step", "clean", "--output", workspace=runs, code=1)
    assert "The list was empty" in err
    assert "    0 parts\n" in _out(capsys, "status", "r", workspace=runs)
    assert explain_step(Workspace(runs), "r", "clean").reason.endswith("so no part ran.")


def test_completion_offers_no_parts(failed: Path) -> None:
    for command in ("explain", "retry"):
        words = [command, "--workspace", str(failed), "r", ""]
        assert [item.value for item in candidates(words)] == ["clean", "report"]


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
    text = _out(capsys, "explain", "one", "clean:0", workspace=runs, code=1)
    assert "Use clean instead of clean:0" in text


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
        (["a", "b", "a"], "clean runs once for each of the 3 values of name"),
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
