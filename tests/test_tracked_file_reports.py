"""Tracked paths belong to individual runs and describe their saved content pins."""

from __future__ import annotations

import io
import json
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest
from pydantic import JsonValue

from mivern_forge import Evaluation, Metric, Pipeline, Score, Step, Workspace
from mivern_forge.adapters.files import FilesAdapter
from mivern_forge.cli import main
from mivern_forge.cli_output import show_comparison, show_ranking, tracked_file_change_line
from mivern_forge.comparison import RunComparison
from mivern_forge.explanation import explain_step
from mivern_forge.ranking import RankedEntry, RunRanking
from mivern_forge.terminal import Terminal
from mivern_forge.tracked_files import TrackedFile, TrackedFileChange

_STEPS = """
from pathlib import Path
from mivern_forge import Evaluation, Metric, Score

def evaluate(data: Path, benchmark: Path) -> Evaluation:
    score = Score(Metric("score", "1", True), int(data.read_text()), expected=1, evaluated=1)
    return Evaluation(benchmark="benchmark", settings={}, scores=[score])
"""
_PIPELINE = """
apiVersion: mivern.forge/v1
kind: Pipeline
name: tracked
adapters: {files: {type: files}}
steps:
  data: {operation: files.read, inputs: {path: ../baseline/rows.txt}}
  benchmark: {operation: files.read, inputs: {path: ./benchmark.txt}}
  evaluate:
    operation: {python: ./steps.py:evaluate}
    inputs: {data: step://data/result, benchmark: step://benchmark/result}
"""


def _write(path: Path, value: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(value)
    return path


def test_compare_tracks_yaml_and_override_spelling(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    project = tmp_path / "project"
    yaml = _write(project / "pipeline.yaml", _PIPELINE)
    _write(project / "steps.py", _STEPS)
    _write(project / "benchmark.txt", "shared")
    original = _write(tmp_path / "baseline/rows.txt", "1")
    candidate = _write(tmp_path / "candidate/rows.txt", "2")
    other = _write(tmp_path / "other/rows.txt", "2")
    path = tmp_path / "runs"

    def cli(*args: str) -> str:
        capsys.readouterr()
        assert main([*args, "--workspace", str(path)]) == 0
        return capsys.readouterr().out

    cli("run", str(yaml), "--run-id", "baseline")
    workspace = Workspace(path)
    for name, file in (("candidate", candidate), ("alias", other)):
        cli("run", str(yaml), "--run-id", name, "--set", f"data.inputs.path={file}")
    candidate.write_text("3")
    cli("run", str(yaml), "--run-id", "changed", "--set", f"data.inputs.path={candidate}")

    first, alias = workspace.run("candidate"), workspace.run("alias")
    assert first.plan_key == alias.plan_key and first.plan == alias.plan
    assert first.identity_version == alias.identity_version == 2
    for step in ("data", "evaluate"):
        assert first.steps[step].task_key == alias.steps[step].task_key
    assert alias.steps["data"].attempts == ()
    assert workspace.compare("candidate", "alias").tracked_files == ()
    equal = workspace.rank("candidate", "alias", "candidate")
    assert all("data.sha256" not in row.inputs and not row.tracked_files for row in equal.entries)

    (change,) = workspace.compare("baseline", "candidate").tracked_files
    assert change.before is not None and change.before.path == "../baseline/rows.txt"
    assert change.after is not None and change.after.path == str(candidate)
    assert str(candidate) not in json.dumps(first.plan)
    comparison = cli("compare", "baseline", "candidate", "--step", "evaluate")
    assert f"../baseline/rows.txt ({change.before.sha256[:12]})" in comparison
    assert f"{candidate} ({change.after.sha256[:12]})" in comparison
    pair = json.loads(cli("compare", "baseline", "candidate", "--json"))
    assert pair["tracked_files"][0]["after"]["path"] == str(candidate)
    assert pair["steps"][0]["scores"][0]["better"] == "b"

    ranking = cli("compare", "baseline", "candidate", "changed", "alias")
    assert "data.path" in ranking
    assert "../baseline/rows.txt" in ranking
    assert f"{candidate} ({change.after.sha256[:12]})" in ranking
    assert f"{other} (" not in ranking
    rows = json.loads(cli("compare", "baseline", "candidate", "changed", "--json"))["entries"]
    row = next(row for row in rows if row["run_id"] == "candidate")
    assert row["inputs"]["data.sha256"] == change.after.sha256
    assert row["tracked_files"]["data.sha256"]["path"] == str(candidate)

    # Inspection uses saved records after the original files and their pipeline have gone.
    for source in (yaml, original, candidate, other):
        source.unlink()
    explained = cli("explain", "candidate", "evaluate", "--against", "baseline")
    assert f"{candidate} ({change.after.sha256[:12]})" in explained
    record = json.loads(cli("explain", "candidate", "data", "--against", "baseline", "--json"))
    assert record["tracked_files"]["data"]["path"] == str(candidate)
    assert record["previous_tracked_files"]["data"]["path"] == "../baseline/rows.txt"
    assert record["parts"]["params"]["binding"]["sha256"] == change.after.sha256

    # A pre-path run has the same plan shape and no tracked-file fields in source_json.
    with closing(sqlite3.connect(path / "control.sqlite")) as db, db:
        assert db.execute("PRAGMA user_version").fetchone() == (2,)
        db.execute("UPDATE run_details SET source_json='{}' WHERE run_id='baseline'")
    legacy = cli("compare", "baseline", "candidate", "alias")
    assert change.before.sha256[:12] in legacy
    assert "../baseline/rows.txt" not in legacy
    assert f"{candidate} ({change.after.sha256[:12]})" in legacy


_TABLE_STEPS = """
from pathlib import Path
import pandas as pd
from mivern_forge import Evaluation, Metric, Score

def evaluate(data: pd.DataFrame, benchmark: Path) -> Evaluation:
    score = Score(Metric("score", "1", True), int(data["n"].sum()), expected=1, evaluated=1)
    return Evaluation(benchmark="benchmark", settings={}, scores=[score])
"""
_TABLE_PIPELINE = """
apiVersion: mivern.forge/v1
kind: Pipeline
name: table
adapters: {files: {type: files}, tables: {type: pandas}}
steps:
  benchmark: {operation: files.read, inputs: {path: benchmark.txt}}
  data: {operation: tables.read_csv, inputs: {path: first.csv}}
  evaluate:
    operation: {python: ./steps.py:evaluate}
    inputs: {data: step://data/result, benchmark: step://benchmark/result}
"""


@pytest.mark.parametrize("method", ["read_csv", "read_parquet"])
def test_reports_show_the_path_of_a_pandas_source(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], method: str
) -> None:
    pandas = pytest.importorskip("pandas")
    yaml = _write(tmp_path / "pipeline.yaml", _TABLE_PIPELINE.replace("read_csv", method))
    _write(tmp_path / "steps.py", _TABLE_STEPS)
    _write(tmp_path / "benchmark.txt", "shared")
    for number, name in enumerate(("first", "second", "third")):
        table = pandas.DataFrame({"n": [number]})
        if method == "read_csv":
            table.to_csv(tmp_path / f"{name}.csv", index=False)
        else:
            table.to_parquet(tmp_path / f"{name}.csv")
    workspace = ["--workspace", str(tmp_path / "runs")]

    def cli(*args: str) -> str:
        capsys.readouterr()
        assert main([*args, *workspace]) == 0
        return capsys.readouterr().out

    for name in ("first", "second", "third"):
        cli("run", str(yaml), "--run-id", name, "--set", f"data.inputs.path={name}.csv")

    ranking = cli("compare", "first", "second", "third")
    assert "data.path" in ranking and "data.source" not in ranking
    assert "third.csv" in ranking and "sha256" not in ranking
    assert "first.csv (" in cli("compare", "first", "second")
    explained = cli("explain", "second", "data", "--against", "first")
    assert "first.csv (" in explained and "binding.source" not in explained

    with closing(sqlite3.connect(tmp_path / "runs/control.sqlite")) as db, db:
        db.execute("UPDATE run_details SET source_json='{}' WHERE run_id='first'")
    legacy = cli("compare", "first", "second", "third")
    assert "data.path" in legacy and "sha256" not in legacy and "third.csv (" in legacy


def _entry(run: str, inputs: dict[str, JsonValue], name: str, path: str, pin: str) -> RankedEntry:
    return RankedEntry(
        run_id=run,
        part=None,
        rank=None,
        inputs=inputs,
        scores=(),
        reasons=(),
        read_failed=False,
        code_sha256=None,
        code_changed=False,
        tracked_files={name: TrackedFile(path=path, sha256=pin * 64)},
    )


def _table(*entries: RankedEntry, columns: int = 200) -> str:
    stream = io.StringIO()
    terminal = Terminal(stream, color=False)
    terminal.interactive, terminal.columns = True, columns
    ranking = RunRanking(
        run_ids=tuple(entry.run_id for entry in entries),
        step=None,
        metric=None,
        scope=None,
        reference_part=None,
        entries=entries,
        notices=(),
        carried=(),
    )
    show_ranking(terminal, ranking)
    return stream.getvalue()


def test_a_terminal_shows_a_path_as_the_user_wrote_it() -> None:
    odd = 'a "b"\\c.txt'
    long = "/a/very/long/folder/name/that/does/not/fit/rows.txt"
    shown = _table(
        _entry("one", {}, "data.sha256", odd, "1"), _entry("two", {}, "data.sha256", long, "2")
    )
    assert odd in shown and f"{long[:14]}...{long[-14:]}" in shown

    stream = io.StringIO()
    terminal = Terminal(stream, color=False)
    terminal.interactive, terminal.columns = True, 40
    before = TrackedFile(path="two  spaces/rows of data.txt", sha256="1" * 64)
    after = TrackedFile(path="other  spaces/rows of data.txt", sha256="2" * 64)
    change = TrackedFileChange(step="data", before=before, after=after)
    show_comparison(
        terminal, RunComparison(run_a="a", run_b="b", steps=(), tracked_files=(change,))
    )
    assert f"  {tracked_file_change_line(change)}\n" in stream.getvalue()


def test_two_inputs_of_one_step_keep_different_headers() -> None:
    mixed = _table(
        _entry("one", {}, "data.sha256", "a.txt", "1"),
        _entry("two", {}, "data.source", "b.csv", "2"),
    )
    assert "data.sha256" in mixed and "data.source" in mixed and "data.path" not in mixed
    literal = _table(
        _entry("one", {}, "data.sha256", "a.txt", "1"),
        _entry("two", {"data.path": "b.txt"}, "data.sha256", "c.txt", "2"),
    )
    assert literal.count("data.path") == 1 and "data.sha256" in literal


def _files(data: Path) -> list[str]:
    return sorted(file.name for file in data.iterdir())


def _fit(data: Path, file: str) -> int:
    return int((data / file).read_text())


def _score(model: int, benchmark: Path) -> Evaluation:
    score = Score(Metric("score", "1", True), model, expected=1, evaluated=1)
    return Evaluation(benchmark="benchmark", settings={}, scores=[score])


def test_a_chained_ranking_shows_a_tracked_folder_used_by_its_first_parts(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    files = FilesAdapter()
    _write(tmp_path / "data/first.txt", "1")
    _write(tmp_path / "data/second.txt", "3")
    _write(tmp_path / "benchmark.txt", "shared")
    data = Step("read", files.read_folder, inputs={"path": "./data/"})
    benchmark = Step("benchmark", files.read, inputs={"path": "benchmark.txt"})
    listed = Step("files", _files, inputs={"data": data.output})
    fit = Step(
        "fit", _fit, inputs={"data": data.output}, each={"file": listed.output}, replay_safe=True
    )
    score = Step(
        "score",
        _score,
        inputs={"benchmark": benchmark.output},
        each={"model": fit.output},
        replay_safe=True,
    )
    workspace = tmp_path / "runs"
    Pipeline("chain", [data, benchmark, listed, fit, score], base_dir=tmp_path).run(
        workspace, run_id="sweep"
    )
    reader = Workspace(workspace)
    rank = reader.rank("sweep")
    assert [(row.part, row.inputs) for row in rank.entries] == [
        (1, {"fit.file": "second.txt"}),
        (0, {"fit.file": "first.txt"}),
    ]
    assert [row.tracked_files["read.sha256"].path for row in rank.entries] == ["./data/"] * 2
    assert explain_step(reader, "sweep", "score", part=1).tracked_files["read"].path == "./data/"
    capsys.readouterr()
    assert main(["compare", "sweep", "--workspace", str(workspace)]) == 0
    shown = capsys.readouterr().out
    # Every part reads the same folder, so its path is above the table and not in a column.
    assert "Tracked file read  ./data/" in shown.splitlines()
    assert "read.path" not in shown and '"second.txt"' in shown


def _needs_file(data: Path) -> int:
    # The gate is not part of the key, so retry can run the same code after it becomes available.
    return int(Path("tracked-file-retry-gate").read_text()) + int(data.read_text())


def test_resume_retry_and_carry_keep_each_runs_label(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _write(tmp_path / "first/rows.txt", "1")
    _write(tmp_path / "second/rows.txt", "1")
    monkeypatch.chdir(tmp_path)
    workspace = tmp_path / "runs"

    def pipeline(path: str) -> Pipeline:
        data = Step("data", FilesAdapter().read, inputs={"path": path})
        consume = Step("consume", _needs_file, inputs={"data": data.output}, replay_safe=True)
        return Pipeline("retry", [data, consume], base_dir=tmp_path)

    first, second = pipeline("first/rows.txt"), pipeline("./second/rows.txt")
    with pytest.raises(FileNotFoundError, match="tracked-file-retry-gate"):
        first.run(workspace, run_id="resume")
    with pytest.raises(FileNotFoundError, match="tracked-file-retry-gate"):
        second.run(workspace, run_id="retry")
    _write(tmp_path / "tracked-file-retry-gate", "0")
    second.run(workspace, run_id="resume", resume=True)
    first.retry("consume", workspace, run_id="retry", confirmed=True)

    reader = Workspace(workspace)
    assert explain_step(reader, "resume", "consume").tracked_files["data"].path == "first/rows.txt"
    assert (
        explain_step(reader, "retry", "consume").tracked_files["data"].path == "./second/rows.txt"
    )

    carry = {"data": "resume"}
    preview = second.preview_carry(carry, workspace=workspace)
    second.run(workspace, run_id="carry", carry=carry, confirm=preview.code, reason="Same bytes")
    record = explain_step(reader, "carry", "data")
    assert record.decision == "carried"
    assert record.tracked_files["data"].path == "./second/rows.txt"
    assert record.previous_tracked_files["data"].path == "first/rows.txt"
