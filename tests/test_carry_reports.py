"""What the reports, a release and its public card say about a carried result."""

from __future__ import annotations

import contextlib
import io
import json
import re
import shutil
import sqlite3
import time
from contextlib import closing
from pathlib import Path
from typing import Any

import pytest
from forge_carry_fixture import REASON, Training, step
from forge_state_fixture import number, numbers, version_1_workspace
from terminal_program import forge as forge_program

# The fixture ``site`` copies the workspace of ``finished_run`` below and publishes to a fake Hub.
from test_publishing import Site, hub, site  # noqa: F401 - pytest finds a fixture by its name

from mivern_forge import ReleaseBundle, Workspace
from mivern_forge.cli import main
from mivern_forge.cli_progress import RunProgress
from mivern_forge.completion import candidates
from mivern_forge.explanation import StepExplanation, explain_step
from mivern_forge.pipeline import identity_code
from mivern_forge.pipeline.artifacts import canonical_bytes
from mivern_forge.pipeline.carry import CarryNotConfirmed, CarryRequest
from mivern_forge.pipeline.runner import LocalRunner
from mivern_forge.pipeline.state import RunEvent
from mivern_forge.release import read_bundle
from mivern_forge.terminal import Terminal

_FIXTURES = Path(__file__).resolve().parent / "fixtures"
_CARD_LINE = (
    "- The model was made by an earlier version of the pipeline code or its packages than the "
    "rest of this run.\n"
)
_STEPS = """
from mivern_forge import Evaluation, FileExport, Metric, Score
from mivern_forge.adapters.base import ModelExport, current_task_context

VERSION = 1

def rows() -> FileExport:
    path = current_task_context().workdir / "rows.txt"
    path.write_text("example")
    return FileExport(path)

def train(data: FileExport) -> ModelExport:
    root = current_task_context().workdir / "model"
    root.mkdir()
    (root / "weights.bin").write_text(data.path.read_text())
    return ModelExport(root)

def evaluate(model: ModelExport, data: FileExport) -> Evaluation:
    score = Score(Metric("accuracy", "1", True), 0.5, evaluated=4, expected=4)
    return Evaluation(benchmark="data", settings={}, scores=[score])
"""
_BROKEN = _STEPS.replace(
    "    score =", "    raise ValueError('The metric is not defined')\n    score ="
)
_EDITED = _STEPS.replace("    root =", "    print('train')\n    root =").replace(
    "    path =", "    print('rows')\n    path ="
)
_PIPELINE = """
apiVersion: mivern.forge/v1
kind: Pipeline
name: carry-reports
steps:
  rows:
    operation: {python: "./steps.py:rows"}
  train:
    operation: {python: "./steps.py:train"}
    inputs: {data: "step://rows/result"}
  scores:
    operation: {python: "./steps.py:evaluate"}
    inputs: {model: "step://train/result", data: "step://rows/result"}
"""


def _run(root: Path, run_id: str, *options: str, code: int = 0, **carry: str) -> str:
    """Start a run with these carried steps, and return its progress lines."""
    real = LocalRunner.run_spec

    def run_spec(runner: LocalRunner, spec: Any, **settings: Any) -> dict[str, Any]:
        # The command line has no option for a carry yet, so the test adds it here.
        with pytest.raises(CarryNotConfirmed) as raised:
            real(runner, spec, **settings, carry=CarryRequest(carry))
        request = CarryRequest(carry, raised.value.preview.code, REASON)
        return real(runner, spec, **settings, carry=request)

    errors = io.StringIO()
    with pytest.MonkeyPatch.context() as patch, contextlib.redirect_stderr(errors):
        # Each command stands for a new process, which starts after the last edit.
        patch.setattr(identity_code, "process_started_ns", time.time_ns)
        if carry:
            patch.setattr(LocalRunner, "run_spec", run_spec)
        with contextlib.redirect_stdout(io.StringIO()):
            command = ["run", str(root / "pipeline.yaml"), "--run-id", run_id, *options]
            assert main([*command, "--workspace", str(root / "runs")]) == code, errors.getvalue()
    return errors.getvalue()


@pytest.fixture(scope="module")
def finished_run(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Runs of three versions of the steps.

    ``first`` made the model, and its evaluation failed. ``same`` and ``second`` carry the model.
    Only ``second`` has other code for it. ``third`` trained again. ``both`` carries the evaluation
    of ``second`` too.
    """
    root = tmp_path_factory.mktemp("carry reports")
    (root / "pipeline.yaml").write_text(_PIPELINE)
    steps = root / "steps.py"
    steps.write_text(_BROKEN)
    _run(root, "first", code=1)
    steps.write_text(_STEPS)
    _run(root, "same", train="first")
    steps.write_text(_EDITED)
    (root / "progress.txt").write_text(_run(root, "second", train="first"))
    _run(root, "third")
    _run(root, "both", scores="second")
    return root


@pytest.fixture
def path(finished_run: Path) -> Path:
    return finished_run / "runs"


def _output(path: Path, capsys: pytest.CaptureFixture[str], *command: str) -> str:
    capsys.readouterr()
    assert main([*command, "--workspace", str(path)]) == 0
    return capsys.readouterr().out


def _damage(path: Path, run_id: str, name: str) -> None:
    """Change one byte of a saved file, without a change of its size."""
    result = Workspace(path).run(run_id).steps[name].result
    assert result is not None
    file = path / "artifacts" / result.outputs["number"].path / "payload/number.json"
    file.write_bytes(file.read_bytes().replace(b":", b";"))


def test_progress_names_the_run_that_made_a_result(finished_run: Path, tmp_path: Path) -> None:
    lines = (finished_run / "progress.txt").read_text()
    for name in ("rows", "train"):
        assert re.search(rf"{name} +carried +from run first\n", lines)
    assert re.search(r"Run second succeeded in \S+, 2 steps carried and 1 done\n", lines)
    shutil.copytree(finished_run / "runs", tmp_path / "runs")
    command = ("run", str(finished_run / "pipeline.yaml"), "--run-id", "second", "--resume")
    resumed = forge_program(tmp_path / "runs", *command)
    assert resumed.code == 0, resumed
    lines = resumed.err.decode()
    assert re.search(r"train +carried +from run first\n", lines)
    assert re.search(r"Run second succeeded in \S+, 2 steps carried and 1 reused\n", lines)


def test_end_of_a_run_counts_each_kind_of_result() -> None:
    stream = io.StringIO()
    progress = RunProgress(Terminal(stream))
    clock = "2000-01-02T03:04:05+00:00"
    events = [("a", "carried"), ("b", "reused"), ("c", "succeeded"), ("d", "succeeded")]
    progress.event(RunEvent("run", None, "run-started", "", clock, "numbers", tuple("abcd")))
    for name, event in events:
        progress.event(RunEvent("run", name, event, "", clock, origin="first"))
    progress.event(RunEvent("run", None, "succeeded", "", clock))
    progress.close()
    assert stream.getvalue().endswith("in 0.00s, 1 step carried, 1 reused and 2 done\n")


def test_show_names_the_run_that_made_a_result(
    path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    text = _output(path, capsys, "show", "second")
    assert "\n  train  succeeded\n    carried from run first\n    result  attempts/" in text
    assert text.count("carried from run") == 2
    assert "carried" not in _output(path, capsys, "show", "third")
    # The user named run ``second`` for all of these, but the model is from run ``first``.
    text = _output(path, capsys, "show", "both")
    assert "\n  train  succeeded\n    carried from run first\n" in text
    assert "\n  scores  succeeded\n    carried from run second\n" in text

    for columns in (50, 100):
        shown = forge_program(path, "show", "second", "--no-color", tty="stdout", columns=columns)
        lines = shown.out.decode().splitlines()
        assert lines.count("    carried from run first") == 2

    # The JSON form has the plan entry, and the original of the result as for a reused one.
    saved = json.loads(_output(path, capsys, "show", "second", "--json"))
    assert saved["plan"]["steps"]["train"]["carried"]["run_id"] == "first"
    assert saved["steps"]["train"]["result"]["origin_id"] is not None


def test_explain_compares_with_the_run_that_made_the_result(
    path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    record = StepExplanation.model_validate_json(
        _output(path, capsys, "explain", "second", "train", "--json")
    )
    assert (record.decision, record.against) == ("carried", "first")
    assert record.carried is not None and record.carried.reason == REASON
    assert record.changed_parts == ("code_sha256",)
    assert record.source_files is not None
    assert [Path(change.name).name for change in record.source_files] == ["steps.py"]
    assert record.previous_parts is not None
    assert "carried" not in record.parts | record.previous_parts

    text = _output(path, capsys, "explain", "second", "train")
    assert text.startswith(
        "second  train  succeeded\n"
        "The result was carried from run first.\n"
        f"  Reason: {REASON}\n"
        "It keeps the result key that it got in run first.\n"
        "Changed since run first:\n  code_sha256\n"
    )
    text = _output(path, capsys, "explain", "same", "train")
    assert text.endswith("No compared part of the step changed since run first.\n")
    text = _output(path, capsys, "explain", "second", "train", "--against", "same")
    assert "Changed since run same:\n  code_sha256\n" in text
    assert "The result key is the same" not in text


def test_explain_of_a_later_run_says_what_the_earlier_one_had(
    path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    text = _output(path, capsys, "explain", "third", "rows")
    assert text == (
        'third  rows  succeeded\nThe step uses cache="never".\n'
        "The result in run second was carried from run first and keeps the result key that it got "
        "there.\nNo compared part of the step changed since run second.\n"
    )
    record = json.loads(_output(path, capsys, "explain", "third", "train", "--json"))
    assert "carried" not in record and record["previous_carried"]["run_id"] == "first"
    record = json.loads(_output(path, capsys, "explain", "third", "scores", "--json"))
    assert not {"carried", "previous_carried"} & record.keys()


def test_explain_names_an_equal_step_that_made_the_result(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    spec = numbers(
        p1=number(1, cache="never"),
        p2=number(1, cache="never"),
        t1=step("train", "p1", 2),
        t2=step("train", "p2", 2),
    )
    Training(tmp_path, spec).run_first()
    Training(tmp_path, spec, code="b").carry("second", t1="first", t2="first")
    records = [explain_step(Workspace(tmp_path), "second", name) for name in ("t1", "t2")]
    assert [record.reason for record in records] == [
        "The result was carried from run first.",
        "The result was carried from run first, where step t1 made it.",
    ]
    # Forge compares with step t1, which read the same artifact from a step with another name.
    assert {record.changed_parts for record in records} == {("code_sha256",)}
    assert records[1].previous_task_key == records[1].task_key

    # The two plans name different steps as the input, so the text does not call them the same.
    Training(tmp_path, spec).carry("same", t1="first", t2="first")
    text = _output(tmp_path, capsys, "explain", "same", "t2")
    assert text.endswith(
        "It keeps the result key that it got in run first.\n"
        "No compared part of the step changed since run first.\n"
    )


@pytest.mark.parametrize("noticed_by", ["second", "third"])
def test_reports_agree_on_a_carried_result_that_became_invalid(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], noticed_by: str
) -> None:
    Training(tmp_path).run_first()
    versions = {"second": Training(tmp_path, code="b"), "third": Training(tmp_path, code="c")}
    for run_id, version in versions.items():
        version.carry(run_id)
    _damage(tmp_path, "first", "train")
    with pytest.raises(ValueError, match="does not run step train in its place"):
        versions[noticed_by].run(noticed_by, resume=True)
    workspace = Workspace(tmp_path)
    logged = {
        run_id
        for run_id in ("first", *versions)
        if any(event.event == "invalidated" for event in workspace.logs(run_id))
    }
    assert logged == {noticed_by}

    # The answer is the same for the run that logged the damage and for the other one.
    for run_id in versions:
        carried = workspace.run(run_id).carried("train")
        assert carried is not None and carried.run_id == "first"
        record = explain_step(workspace, run_id, "train")
        assert (record.decision, record.status, record.carried) == ("carried", "invalid", carried)
        saved = json.loads(_output(tmp_path, capsys, "explain", run_id, "train", "--json"))
        assert (saved["decision"], saved["status"]) == ("carried", "invalid")
        assert _output(tmp_path, capsys, "explain", run_id, "train").startswith(
            f"{run_id}  train  invalid\n"
            "The result was carried from run first. Forge later found that the result is invalid.\n"
            f"  Reason: {REASON}\n"
            "It keeps the result key that it got in run first.\n"
            "Changed since run first:\n  code_sha256\n"
        )
        shown = _output(tmp_path, capsys, "show", run_id)
        assert "\n  train  invalid\n    carried from run first\n" in shown


def test_explain_does_not_say_that_a_carried_step_runs_again(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = version_1_workspace(tmp_path / "saved")
    spec = numbers(number=number(1, cache="never"))
    Training(path, spec).run("made")
    Training(path, spec, code="b").carry("again", number="made")
    versions = "Run executed has step keys of version 1, and this run has step keys of version 2."
    text = _output(path, capsys, "explain", "again", "number", "--against", "executed")
    assert "\nThe result was carried from run made.\n" in text
    assert f"\n{versions}\nChanged since run executed:\n" in text
    text = _output(path, capsys, "explain", "made", "number", "--against", "executed")
    assert f"\n{versions} Every Python function or adapter step runs once more" in text


def test_explain_names_the_carry_of_both_runs(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    Training(tmp_path).run_first()
    Training(tmp_path, code="b").run("other")
    edited = Training(tmp_path, code="c")
    edited.carry("second", train="first")
    edited.carry("third", train="other")
    text = _output(tmp_path, capsys, "explain", "third", "train", "--against", "second")
    assert text.startswith(
        "third  train  succeeded\n"
        "The result was carried from run other.\n"
        f"  Reason: {REASON}\n"
        "It keeps the result key that it got in run other.\n"
        "The result in run second was carried from run first and keeps the result key that it got "
        "there.\n"
        # The two results were made from different results of the step before.
        "Changed since run second:\n  upstream\n"
    )


def test_completion_of_retry_leaves_out_a_carried_step(tmp_path: Path) -> None:
    Training(tmp_path).run_first()
    edited = Training(tmp_path, code="b")
    request = CarryRequest({"train": "first"}, edited.preview({"train": "first"}).code, REASON)
    _damage(tmp_path, "first", "train")
    with pytest.raises(ValueError, match="does not run step train in its place"):
        edited.run("second", carry=request)
    assert Workspace(tmp_path).run("second").steps["train"].result is None

    def offered(command: str) -> list[str]:
        return [
            item.value for item in candidates([command, "--workspace", str(tmp_path), "second", ""])
        ]

    assert offered("retry") == ["evaluate"]
    assert offered("explain") == ["evaluate", "prepare", "train"]


def test_explain_does_not_say_carried_without_a_result(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    Training(tmp_path).run_first()
    edited = Training(tmp_path, code="b")
    code = edited.preview({"train": "first"}).code
    _damage(tmp_path, "first", "train")
    with pytest.raises(ValueError, match="does not run step train in its place"):
        edited.run("second", carry=CarryRequest({"train": "first"}, code, REASON))
    text = _output(tmp_path, capsys, "explain", "second", "train")
    assert text.startswith(
        "second  train  pending\n"
        "The user chose to carry the result from run first. The step does not have it.\n"
    )
    assert "keeps the result key" not in text
    assert _output(tmp_path, capsys, "show", "second").count("carried from run first") == 1


def test_compare_has_a_line_for_each_carried_step(
    path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    text = _output(path, capsys, "compare", "third", "both")
    assert text.startswith(
        "A = third, B = both\n"
        "B took rows from run first\nB took train from run first\nB took scores from run second\n"
        "scores\n"
    )
    shown = forge_program(path, "compare", "second", "third", "--no-color", tty="stdout")
    assert shown.out.decode().startswith(
        "second took rows from run first\nsecond took train from run first\nscores\n"
    )
    record = json.loads(_output(path, capsys, "compare", "second", "third", "--json"))
    assert record["carried"][1] == {
        "run": "a",
        "step": "train",
        "run_id": "first",
        "made_by_step": "train",
    }
    assert "carried" not in json.loads(_output(path, capsys, "compare", "third", "third", "--json"))


@pytest.fixture
def workspace(path: Path, tmp_path: Path) -> Workspace:
    """A copy that a test can add releases to."""
    shutil.copytree(path, tmp_path / "runs")
    return Workspace(tmp_path / "runs")


def _release(
    workspace: Workspace,
    root: Path,
    run_id: str,
    *,
    model: str | None = None,
    dataset: str | None = None,
    evaluation: str | None = None,
) -> tuple[ReleaseBundle, str]:
    card = root / "card.md"
    card.write_text("---\nlicense: mit\n---\n# My release\n")
    bundle = workspace.release(
        run_id, card=card, model=model, dataset=dataset, evaluation=evaluation
    )
    assert workspace.open_release(bundle.id) == bundle
    _, readme = read_bundle(root / "runs", bundle.id)
    return bundle, readme.decode()


def test_release_names_the_carried_steps_and_the_card_only_the_fact(
    workspace: Workspace, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    bundle, card = _release(workspace, tmp_path, "second", model="train", evaluation="scores")
    plan = json.loads(canonical_bytes(workspace.run("second").plan))["steps"]["train"]["operation"]
    (carried,) = bundle.body.carried
    assert (carried.step, carried.run_id, carried.reason) == ("train", "first", REASON)
    assert carried.planned_code_sha256 == plan["code_sha256"] != bundle.body.source.code_sha256
    assert carried.planned_environment_sha256 == bundle.body.source.environment_sha256
    assert card.count(_CARD_LINE) == 1
    how = card.split("## How this was made\n")[1].split("\n## ")[0]
    for private in ("second", "first", "carried", REASON, carried.planned_code_sha256):
        assert private not in how
    text = _output(
        tmp_path / "runs", capsys, "release", "second", "--model", "train", "--card",
        str(tmp_path / "card.md"),
    )  # fmt: skip
    assert f"\nCarried     train from run first. Reason: {REASON}\n" in text

    bundle, card = _release(workspace, tmp_path, "both", model="train", evaluation="scores")
    assert [(item.step, item.run_id) for item in bundle.body.carried] == [
        ("train", "first"),
        ("scores", "second"),
    ]
    assert _CARD_LINE in card


def test_card_says_nothing_without_a_changed_model(workspace: Workspace, tmp_path: Path) -> None:
    # The same code and packages made this model.
    bundle, card = _release(workspace, tmp_path, "same", model="train", evaluation="scores")
    assert [item.step for item in bundle.body.carried] == ["train"]
    assert "earlier version" not in card
    # Another package counts like another code.
    with closing(sqlite3.connect(tmp_path / "runs/control.sqlite")) as db, db:
        db.execute(
            "UPDATE runs SET plan_json=replace(plan_json, ?, ?) WHERE run_id='same'",
            (bundle.body.source.environment_sha256, "0" * 64),
        )
    _, card = _release(workspace, tmp_path, "same", model="train")
    assert _CARD_LINE in card


def test_card_of_a_carried_dataset_says_it_too(workspace: Workspace, tmp_path: Path) -> None:
    bundle, card = _release(workspace, tmp_path, "second", dataset="rows")
    (carried,) = bundle.body.carried
    assert carried.planned_code_sha256 != bundle.body.source.code_sha256
    assert card.count(_CARD_LINE.replace("model", "dataset")) == 1


def test_release_without_a_carry_has_the_same_record_as_before(
    workspace: Workspace, tmp_path: Path
) -> None:
    bundle, card = _release(workspace, tmp_path, "third", model="train", evaluation="scores")
    record = tmp_path / "runs" / "releases" / bundle.id / "release.json"
    assert bundle.body.carried == () and "carried" not in json.loads(record.read_bytes())["body"]
    assert "earlier version" not in card


def test_stored_release_keeps_its_id() -> None:
    (folder,) = (item for item in (_FIXTURES / "releases").iterdir() if item.is_dir())
    bundle, _ = read_bundle(_FIXTURES, folder.name)
    assert bundle.id == folder.name and bundle.body.carried == ()
    record = canonical_bytes(bundle.model_dump(mode="json"))
    assert record == (folder / "release.json").read_bytes()


def test_publish_sends_no_detail_of_a_carry(site: Site) -> None:  # noqa: F811 - a fixture
    bundle, _ = _release(site.workspace, site.root, "both", model="train", evaluation="scores")
    for finding in bundle.body.findings:
        site.workspace.override_finding(
            bundle.id, finding.id, to="acme/support", reason="The rows are synthetic"
        )
    result = site.confirm(bundle)
    assert result.code == 0, result
    assert _CARD_LINE.encode() in site.repository.files["README.md"]
    sent = b"\n".join(
        [
            *(data for data in site.hub.storage.values()),
            *(
                b"\n".join(
                    [commit.title.encode(), commit.message.encode(), path.encode(), file.data]
                )
                for commit in site.repository.commits.values()
                for path, file in commit.files.items()
            ),
            *" ".join(site.repository.branches).encode().split(),
        ]
    )
    details = [REASON, "carried"]
    for item in bundle.body.carried:
        details += [item.planned_code_sha256, item.planned_environment_sha256]
    details += [bundle.body.source.code_sha256, bundle.body.source.result_key]
    details += [f"run {name}" for name in ("first", "second", "both")]
    assert [text for text in details if text.encode() in sent] == []
