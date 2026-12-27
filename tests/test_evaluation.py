"""Callable evaluation artifacts and comparisons through saved runs."""

from __future__ import annotations

import json
import sqlite3
import subprocess
import sys
from contextlib import closing
from pathlib import Path
from typing import TypedDict

import pandas as pd
import pytest
import yaml
from remote_fakes import install_fake_location
from test_remote_steps import Project

from mivern_forge import DatasetBinding, Evaluation, Metric, Pipeline, Score, Step, Workspace
from mivern_forge.cli import main
from mivern_forge.cli_output import show_ranking
from mivern_forge.config import load_pipeline
from mivern_forge.pipeline.artifacts import ArtifactIdentity, ArtifactManifest, canonical_bytes
from mivern_forge.pipeline.evaluation import read_evaluation, validate_evaluation
from mivern_forge.pipeline.identity_environment import LocalEnvironment, SourceInventory
from mivern_forge.pipeline.state import StateStore
from mivern_forge.terminal import Terminal

_SOURCE = """
from pathlib import Path
from mivern_forge import Evaluation, FileExport, Metric, Score
from mivern_forge.adapters.base import current_task_context

def benchmark(content: str, filename: str) -> FileExport:
    path = current_task_context().workdir / filename
    path.write_text(content, encoding="utf-8")
    return FileExport(path)

def evaluate(
    data: Path,
    accuracy: float | None,
    latency: float,
    protocol: int,
    version: str,
    higher: bool,
    evaluated: int,
    expected: int,
    scope: str,
    input_name: str,
    extra: str,
) -> Evaluation:
    if data.is_file():
        assert data.read_text(encoding="utf-8")
    metric = Metric("accuracy", version=version, higher_is_better=higher)
    reason = "unavailable" if accuracy is None or evaluated < expected else None
    score = Score(metric, accuracy, evaluated=evaluated, expected=expected, reason=reason)
    scores = [
        score,
        Score(Metric("latency", version="1", higher_is_better=False), latency, evaluated=5, expected=5),
        Score(Metric("exact", version="1", higher_is_better=True), 1, evaluated=5, expected=5, scope=scope),
    ]
    if extra == "duplicate":
        scores.append(score)
    if extra == "conflict":
        other = Metric("accuracy", "other", True)
        scores.append(Score(other, 1, evaluated=5, expected=5, scope="subset"))
    return Evaluation(benchmark=input_name, settings={"limit": protocol}, scores=scores)

def consume(result: Evaluation) -> float | None:
    return result.scores[0].value

def optional() -> Evaluation | None:
    return None

def nested() -> dict[str, list[Evaluation]]:
    return {}
"""


class _Overrides(TypedDict, total=False):
    content: str
    data: str
    accuracy: float | None
    protocol: int
    version: str
    higher: bool
    evaluated: int
    expected: int
    input_name: str
    extra: str


def _document(
    folder: Path,
    *,
    content: str = "benchmark\n",
    filename: str = "benchmark.txt",
    compute: bool = False,
    reuse: bool = False,
    consume: bool = True,
    step: str = "evaluate",
    **settings: object,
) -> Path:
    inputs = {
        "data": "step://benchmark/result",
        "accuracy": 0.5,
        "latency": 2,
        "protocol": 256,
        "version": "1",
        "higher": True,
        "evaluated": 5,
        "expected": 5,
        "scope": "subset",
        "input_name": "data",
        "extra": "",
        **settings,
    }
    evaluation = {
        "operation": {"python": "./steps.py:evaluate"},
        "inputs": inputs,
    }
    if compute:
        evaluation["compute"] = {"max_duration": 60}
    steps: dict[str, dict[str, object]] = {
        "benchmark": {
            "operation": {"python": "./steps.py:benchmark"},
            "inputs": {"content": content, "filename": filename},
        },
        step: evaluation,
    }
    if consume:
        steps["consume"] = {
            "operation": {"python": "./steps.py:consume"},
            "inputs": {"result": f"step://{step}/result"},
        }
    if reuse:
        for name in ("benchmark", step):
            steps[name].update(cache="reuse", replay_safe=True)
    if not (folder / "steps.py").exists():
        (folder / "steps.py").write_text(_SOURCE, encoding="utf-8")
    path = folder / "pipeline.yaml"
    path.write_text(
        yaml.safe_dump(
            {"apiVersion": "mivern.forge/v1", "kind": "Pipeline", "name": "x", "steps": steps}
        ),
        encoding="utf-8",
    )
    return path


def test_compare_uses_content_and_notes_changed_code(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    runs = tmp_path / "runs"
    path = _document(tmp_path)
    a = load_pipeline(path).run(runs, run_id="a")
    assert a["consume"].value == 0.5
    assert isinstance(a["evaluate"].value, Evaluation)
    assert a["evaluate"].ref.contract == "mivern.forge.evaluation/v1"

    source = tmp_path / "steps.py"
    source.write_text(_SOURCE.replace('data.read_text(encoding="utf-8")', "data.read_bytes()"))
    path = _document(tmp_path, filename="renamed.txt", accuracy=0.75, latency=1)
    b = load_pipeline(path).run(runs, run_id="b")
    assert a["benchmark"].ref.artifact_id != b["benchmark"].ref.artifact_id
    stored_a = read_evaluation(a["evaluate"].path)
    stored_b = read_evaluation(b["evaluate"].path)
    assert stored_a.benchmark == a["benchmark"].ref.identity()
    assert stored_b.benchmark == b["benchmark"].ref.identity()
    assert stored_a.benchmark_sha256 == stored_b.benchmark_sha256

    path.write_text("comparison does not reload this file")
    source.write_text('raise AssertionError("comparison imported step code")')
    before = (runs / "control.sqlite").read_bytes()
    comparison = Workspace(runs).compare("a", "b", step="evaluate")
    (step,) = comparison.steps
    assert step.code_changed and step.code_sha256_a != step.code_sha256_b
    assert [(s.metric, s.better, s.difference) for s in step.scores] == [
        ("accuracy", "b", 0.25),
        ("exact", "tie", 0),
        ("latency", "b", -1),
    ]
    assert [s.better for s in Workspace(runs).compare("b", "a").steps[0].scores] == [
        "a",
        "tie",
        "a",
    ]

    arguments = ["compare", "a", "b", "--workspace", str(runs)]
    capsys.readouterr()
    assert main([*arguments, "--json"]) == 0
    assert json.loads(capsys.readouterr().out) == comparison.model_dump(mode="json")
    assert main(arguments) == 0
    output = capsys.readouterr().out
    assert "Step code differs" in output
    assert "accuracy [all]  A 0.5  B 0.75" in output
    assert "Run B is better by 0.25" in output and "Tie" in output
    ranking = Workspace(runs).rank("a", "b", step="evaluate", metric="accuracy")
    winner, reference = ranking.entries
    assert winner.run_id == "b" and winner.rank == 1 and winner.code_changed
    assert reference.code_sha256 != winner.code_sha256 and not reference.code_changed
    show_ranking(Terminal(sys.stdout, color=False), ranking)
    output = capsys.readouterr().out
    assert output.index("accuracy (all)") < output.index("Step code differs for b")

    assert (runs / "control.sqlite").read_bytes() == before


@pytest.mark.parametrize(
    ("options", "reasons"),
    [
        ({"content": "different"}, ("Benchmark content differs",)),
        ({"protocol": 128}, ("Protocol settings differ: limit",)),
        ({"version": "2"}, ("Metric definitions differ",)),
        ({"higher": False}, ("Metric definitions differ",)),
        ({"evaluated": 4}, ("Coverage counts differ (A 5/5, B 4/5)",)),
        ({"accuracy": None}, ("Score unmeasured in run B: unavailable",)),
        (
            {
                "content": "different",
                "protocol": 128,
                "version": "2",
                "expected": 6,
                "accuracy": None,
            },
            (
                "Benchmark content differs",
                "Protocol settings differ: limit",
                "Metric definitions differ",
                "Coverage counts differ (A 5/5, B 5/6)",
                "Score unmeasured in run B: unavailable",
            ),
        ),
    ],
)
def test_refuses_to_rank_with_each_reason(
    tmp_path: Path, options: _Overrides, reasons: tuple[str, ...]
) -> None:
    runs = tmp_path / "runs"
    load_pipeline(_document(tmp_path)).run(runs, run_id="a")
    load_pipeline(_document(tmp_path, **options)).run(runs, run_id="b")
    score = Workspace(runs).compare("a", "b").steps[0].scores[0]
    assert score.metric == "accuracy"
    assert score.a is not None and score.a.value == 0.5
    assert score.b is not None and score.b.value == options.get("accuracy", 0.5)
    assert score.better is None and score.difference is None
    assert score.reasons == reasons
    reversed_reasons = Workspace(runs).compare("b", "a").steps[0].scores[0].reasons
    assert len(reversed_reasons) == len(reasons)
    if "accuracy" in options:
        assert "Score unmeasured in run A: unavailable" in reversed_reasons


def test_a_difference_too_large_for_a_float_still_ranks(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    runs = tmp_path / "runs"
    load_pipeline(_document(tmp_path, accuracy=1.7e308)).run(runs, run_id="a")
    load_pipeline(_document(tmp_path, accuracy=-1.7e308)).run(runs, run_id="b")
    score = Workspace(runs).compare("a", "b").steps[0].scores[0]
    assert score.better == "a" and score.difference is None and score.reasons == ()
    capsys.readouterr()
    assert main(["compare", "a", "b", "--workspace", str(runs)]) == 0
    assert "Run A is better\n" in capsys.readouterr().out


def test_partial_coverage_and_missing_scopes(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    runs = tmp_path / "runs"
    load_pipeline(_document(tmp_path, evaluated=4)).run(runs, run_id="a")
    load_pipeline(_document(tmp_path, evaluated=4, scope="another")).run(runs, run_id="b")
    accuracy, only_b, only_a, _ = Workspace(runs).compare("a", "b").steps[0].scores
    assert accuracy.reasons == ("Coverage is partial (4/5) and the evaluated items may differ",)
    assert only_b.scope == "another" and only_b.a is None and only_b.b is not None
    assert only_a.scope == "subset" and only_a.b is None and only_a.a is not None
    capsys.readouterr()
    assert main(["compare", "a", "b", "--workspace", str(runs)]) == 0
    assert "exact [another]  A missing  B 1.0" in capsys.readouterr().out


def test_step_names_control_matching(tmp_path: Path) -> None:
    runs = tmp_path / "runs"
    load_pipeline(_document(tmp_path)).run(runs, run_id="a")
    load_pipeline(_document(tmp_path, step="other")).run(runs, run_id="b")
    a, b = Workspace(runs).compare("a", "b").steps
    assert a.step == "evaluate" and a.scores[0].reasons == ("Score missing in run B",)
    assert b.step == "other" and b.scores[0].reasons == ("Score missing in run A",)
    with pytest.raises(ValueError, match="no evaluation for step 'evaluate'"):
        Workspace(runs).compare("a", "b", step="evaluate")


@pytest.mark.parametrize(
    ("settings", "message"),
    [
        ({"input_name": "unknown"}, "benchmark 'unknown' must name a step artifact input"),
        ({"data": "literal"}, "benchmark 'data' must name a step artifact input"),
        ({"extra": "duplicate"}, "Duplicate score for metric 'accuracy'"),
        ({"extra": "conflict"}, "Conflicting definitions for metric 'accuracy'"),
        ({"evaluated": 6}, "Evaluated count exceeds expected count"),
    ],
)
def test_invalid_evaluation_does_not_publish(
    tmp_path: Path, settings: _Overrides, message: str
) -> None:
    runs = tmp_path / "runs"
    with pytest.raises(ValueError, match=message):
        load_pipeline(_document(tmp_path, **settings)).run(runs, run_id="bad")
    assert not any(runs.glob("artifacts/attempts/*/result/payload/evaluation.json"))
    assert Workspace(runs).run("bad").steps["evaluate"].result is None


@pytest.mark.parametrize("entry", ["optional", "nested"])
def test_evaluation_must_be_whole_return_annotation(tmp_path: Path, entry: str) -> None:
    path = _document(tmp_path)
    path.write_text(
        f"apiVersion: mivern.forge/v1\nkind: Pipeline\nname: x\n"
        f"steps: {{evaluate: {{operation: {{python: './steps.py:{entry}'}}}}}}\n"
    )
    with pytest.raises(ValueError, match="Evaluation must be the whole return annotation"):
        load_pipeline(path).plan()


def test_score_validation() -> None:
    metric = Metric("accuracy", version="1", higher_is_better=True)
    for value, evaluated in ((None, 5), (0.5, 4)):
        with pytest.raises(ValueError, match="requires a reason"):
            Score(metric, value=value, evaluated=evaluated, expected=5)
    with pytest.raises(ValueError, match="at least one evaluated item"):
        Score(metric, value=0.5, evaluated=0, expected=0)
    for value in (float("inf"), float("nan")):
        with pytest.raises(ValueError, match="finite"):
            Score(metric, value=value, evaluated=5, expected=5)
    for name in ("", "  "):
        with pytest.raises(ValueError, match="pattern"):
            Metric(name, version="1", higher_is_better=True)
        with pytest.raises(ValueError, match="pattern"):
            Score(metric, None, evaluated=0, expected=5, reason=name)
    settings = {"limit": 1}
    evaluation = Evaluation("benchmark", settings, [Score(metric, 1, evaluated=5, expected=5)])
    settings["limit"] = 2
    assert evaluation.settings == {"limit": 1}
    with pytest.raises(ValueError, match="Out of range float values"):
        Evaluation(
            "benchmark", {"protocol": float("nan")}, [Score(metric, 1, evaluated=5, expected=5)]
        )


def test_export_reload_and_reuse(tmp_path: Path) -> None:
    runs = tmp_path / "runs"
    pipeline = load_pipeline(_document(tmp_path, reuse=True))
    export = tmp_path / "export.yaml"
    export.write_text(yaml.safe_dump(pipeline.to_document()))
    loaded = load_pipeline(export)
    assert loaded.plan(runs).key == pipeline.plan(runs).key
    for run_id, path in (("a", pipeline.base_dir / "pipeline.yaml"), ("b", export)):
        completed = subprocess.run(
            [
                sys.executable,
                "-m",
                "mivern_forge",
                "run",
                str(path),
                "--workspace",
                str(runs),
                "--run-id",
                run_id,
            ],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        assert completed.returncode == 0, completed.stderr
    workspace = Workspace(runs)
    first = workspace.run("a").steps["evaluate"].result
    second = workspace.run("b").steps["evaluate"].result
    assert first is not None and second is not None and first.outputs == second.outputs
    assert not workspace.run("b").steps["evaluate"].attempts
    assert workspace.compare("a", "b").steps[0].scores[0].better == "tie"


def test_comparison_refuses_missing_and_corrupt_artifacts(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    runs = tmp_path / "runs"
    pipeline = load_pipeline(_document(tmp_path))
    a = pipeline.run(runs, run_id="a")
    pipeline.run(runs, run_id="b")
    capsys.readouterr()
    args = ["compare", "a", "missing", "--workspace", str(runs)]
    assert main(args) == 1
    assert "Unknown pipeline run: missing" in capsys.readouterr().err

    number = tmp_path / "number.py"
    number.write_text("def number() -> int:\n    return 17\n")
    path = _number_document(tmp_path, number.name)
    load_pipeline(path).run(runs, run_id="plain")
    args[2] = "plain"
    assert main(args) == 1
    assert "Run 'plain' has no evaluation" in capsys.readouterr().err

    folder = a["evaluate"].path
    payload = folder / "evaluation.json"
    manifest = ArtifactManifest.model_validate_json((folder.parent / "artifact.json").read_bytes())
    unrelated = ArtifactIdentity(artifact_id="0" * 64, kind="file", contract="mivern.forge.file/v1")
    with pytest.raises(ValueError, match="benchmark does not match artifact lineage"):
        validate_evaluation(folder, manifest.model_copy(update={"lineage": (unrelated,)}))

    payload.write_bytes(payload.read_bytes().replace(b"0.5", b"0.7"))
    before = (runs / "control.sqlite").read_bytes()
    args[2] = "b"
    assert main(args) == 1
    assert "digest/size mismatch" in capsys.readouterr().err
    assert (runs / "control.sqlite").read_bytes() == before


def test_evaluation_size_is_bounded(tmp_path: Path) -> None:
    runs = tmp_path / "runs"
    path = _document(tmp_path)
    (tmp_path / "steps.py").write_text(
        _SOURCE.replace('{"limit": protocol}', '{"limit": "a" * 2**20}')
    )
    with pytest.raises(ValueError, match="Evaluation exceeds 1 MiB"):
        load_pipeline(path).run(runs, run_id="bad")
    assert not any(runs.glob("artifacts/attempts/*/result/payload/evaluation.json"))


_BENCHMARKS = """
from mivern_forge import DirectoryExport, Evaluation, Metric, Score
from mivern_forge.adapters.base import current_task_context

def folder(path: str) -> DirectoryExport:
    root = current_task_context().workdir / "folder"
    (root / path).parent.mkdir(parents=True, exist_ok=True)
    (root / path).write_text('{"k":1}')
    return DirectoryExport(root)

def facts() -> dict[str, int]:
    return {"k": 1}

def evaluate(data: object) -> Evaluation:
    metric = Metric("accuracy", version="1", higher_is_better=True)
    return Evaluation("data", {}, [Score(metric, 1, evaluated=2, expected=2)])
"""


@pytest.mark.parametrize(
    ("path", "operation", "inputs", "reasons"),
    [
        ("cat/value.json", "folder", {"path": "cat/value.json"}, ()),
        ("cat/value.json", "folder", {"path": "dog/value.json"}, ("Benchmark content differs",)),
        # The same path with the same bytes, but another kind of artifact.
        ("value.json", "facts", {}, ("Benchmark content differs",)),
    ],
)
def test_the_kind_and_the_paths_of_a_benchmark_count(
    tmp_path: Path, path: str, operation: str, inputs: dict[str, str], reasons: tuple[str, ...]
) -> None:
    (tmp_path / "steps.py").write_text(_BENCHMARKS)
    choices = (("a", "folder", {"path": path}), ("b", operation, inputs))
    for run_id, name, values in choices:
        steps: dict[str, dict[str, object]] = {
            "data": {"operation": {"python": f"./steps.py:{name}"}, "inputs": values},
            "evaluate": {
                "operation": {"python": "./steps.py:evaluate"},
                "inputs": {"data": "step://data/result"},
            },
        }
        _pipeline(tmp_path, steps).run(tmp_path / "runs", run_id=run_id)
    (score,) = Workspace(tmp_path / "runs").compare("a", "b").steps[0].scores
    assert score.better == (None if reasons else "tie")
    assert score.reasons == reasons


def _labels() -> pd.DataFrame:
    return pd.DataFrame({"old": [0, 0], "new": [1, 1]})


def _score_labels(data: pd.DataFrame) -> Evaluation:
    metric = Metric("accuracy", version="1", higher_is_better=True)
    value = float(data["label"].mean())
    return Evaluation("data", {}, [Score(metric, value, evaluated=2, expected=2)])


def test_the_columns_that_a_binding_chose_count(tmp_path: Path) -> None:
    for run_id, column in (("a", "old"), ("b", "new"), ("c", "new")):
        labels = Step("labels", _labels)
        data = DatasetBinding(labels.output, fields={"label": column})
        steps = [labels, Step("evaluate", _score_labels, {"data": data})]
        Pipeline("x", steps).run(tmp_path, run_id=run_id)
    (changed,) = Workspace(tmp_path).compare("a", "b").steps[0].scores
    assert changed.better is None and changed.reasons == ("Benchmark fields differ",)
    (same,) = Workspace(tmp_path).compare("b", "c").steps[0].scores
    assert same.better == "tie"


def _pipeline(folder: Path, steps: dict[str, dict[str, object]]) -> Pipeline:
    path = folder / "x.yaml"
    document = {"apiVersion": "mivern.forge/v1", "kind": "Pipeline", "name": "x", "steps": steps}
    path.write_text(yaml.safe_dump(document))
    return load_pipeline(path)


def _number_document(folder: Path, source: str) -> Path:
    path = folder / "number.yaml"
    path.write_text(
        f"apiVersion: mivern.forge/v1\nkind: Pipeline\nname: number\n"
        f'steps:\n  number:\n    operation: {{python: "./{source}:number"}}\n'
    )
    return path


def test_existing_json_step_keeps_its_result_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "steps.py").write_text("def number() -> int:\n    return 17\n")
    path = _number_document(tmp_path, "steps.py")
    # This environment also generated the expected key using the pre-evaluation compiler.
    environment = LocalEnvironment(("cpython", "3.11", 0), ("test", "test"), ())
    monkeypatch.setattr(SourceInventory, "environment", environment)
    (step,) = load_pipeline(path).plan(tmp_path / "runs").steps
    assert step.task_key({}) == "f6f1d599fed876f190f93ee75ef37d55176428c30ceaf92771beb48a5d493825"


def test_compute_evaluation_in_new_process(tmp_path: Path) -> None:
    runs = tmp_path / "runs"
    path = _document(tmp_path, compute=True)
    pipeline = load_pipeline(path)
    a = pipeline.run(runs, run_id="a")
    b = pipeline.run(runs, run_id="b")
    assert a["consume"].value == b["consume"].value == 0.5
    assert Workspace(runs).compare("a", "b").steps[0].scores[0].better == "tie"


def test_compare_remote_evaluation_with_explicit_profile(tmp_path: Path) -> None:
    project = Project(tmp_path)
    try:
        steps = project.root / "steps.py"
        steps.write_text(_SOURCE)
        path = _document(project.root)
        load_pipeline(path).run(project.workspace, run_id="local")
        path = _document(project.root, compute=True, accuracy=0.75)
        profile = str(project.root / "profile.yaml")
        options = ["--profile", profile, "--allow-modal"]
        command = [
            "run",
            str(path),
            "--workspace",
            str(project.workspace),
            "--run-id",
            "remote",
            *options,
        ]
        with project.start(*command) as forge:
            out, err = forge.communicate(timeout=60)
            assert forge.returncode == 0, (out, err)
        assert project.value("consume", "remote") == 0.75
        remote = project.result("evaluate", "remote")
        assert remote.location is not None
        # The local downstream step left a verified copy, which needs no provider.
        Workspace(project.workspace).compare("local", "remote")
        copy = project.workspace / "artifacts" / "copies" / remote.outputs["result"].artifact_id
        copy.rename(tmp_path / "previous-copy")

        args = ["compare", "local", "remote", "--workspace", str(project.workspace), "--json"]
        before = (project.workspace / "control.sqlite").read_bytes()
        with project.start(*args) as forge:
            out, err = forge.communicate(timeout=30)
            assert forge.returncode == 1, (out, err)
        assert "is on Modal" in err and "add --profile FILE --allow-modal" in err

        with project.start(*args, *options) as forge:
            out, err = forge.communicate(timeout=30)
            assert forge.returncode == 0, (out, err)
        assert json.loads(out)["steps"][0]["scores"][0]["better"] == "b"
        assert not copy.exists()
        assert (project.workspace / "control.sqlite").read_bytes() == before

        payload = project.payload("evaluate", "remote")
        decoded = json.loads(payload.read_bytes())
        decoded["evaluation"]["scores"][0]["value"] = 0.76
        payload.write_bytes(canonical_bytes(decoded))
        with project.start(*args, *options) as forge:
            out, err = forge.communicate(timeout=30)
            assert forge.returncode == 1, (out, err)
        assert "digest/size mismatch" in err
        assert (project.workspace / "control.sqlite").read_bytes() == before
    finally:
        project.close()


def _change_result_key(workspace: Path) -> None:
    with closing(sqlite3.connect(workspace / "control.sqlite")) as db, db:
        # Turned around, each key is another one and still unique.
        for key in db.execute("SELECT DISTINCT task_key FROM results").fetchall():
            db.execute("UPDATE results SET task_key=? WHERE task_key=?", (key[0][::-1], key[0]))


def test_compare_refuses_the_files_of_another_result(tmp_path: Path) -> None:
    runs = tmp_path / "runs"
    load_pipeline(_document(tmp_path, consume=False)).run(runs, run_id="a")
    _change_result_key(runs)
    with pytest.raises(ValueError, match="step 'evaluate' in run 'a' has another producer"):
        Workspace(runs).compare("a", "a")


def test_compare_refuses_an_invalid_result(tmp_path: Path) -> None:
    runs = tmp_path / "runs"
    load_pipeline(_document(tmp_path)).run(runs, run_id="a")
    result = Workspace(runs).run("a").steps["evaluate"].result
    assert result is not None and result.result_id is not None
    StateStore(runs).mark_invalid(
        result.result_id, "corrupt", run_id="a", step="evaluate", detail="damaged"
    )
    with pytest.raises(ValueError, match="step 'evaluate' in run 'a' is invalid: corrupt"):
        Workspace(runs).compare("a", "a")


def test_a_remote_evaluation_is_checked_before_it_is_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = Project(tmp_path)
    install_fake_location(monkeypatch)
    monkeypatch.setattr("mivern_forge.compute.targets.open_profile", project.open_profile)
    profile = project.root / "profile.yaml"
    try:
        (project.root / "steps.py").write_text(_SOURCE)
        path = _document(project.root, compute=True, reuse=True, consume=False)
        for run_id in ("one", "again"):
            command = ["run", str(path), "--workspace", str(project.workspace), "--run-id", run_id]
            with project.start(*command, "--profile", str(profile), "--allow-modal") as forge:
                out, err = forge.communicate(timeout=60)
                assert forge.returncode == 0, (out, err)
        assert project.jobs() == 1
        reused = project.result("evaluate", "again")
        assert reused.location is not None and reused.receipt is None
        workspace = Workspace(project.workspace)

        def refused(message: str) -> None:
            with pytest.raises(ValueError, match=message):
                workspace.compare("one", "again", profile=profile, allow_modal=True)

        assert (
            workspace.compare("one", "again", profile=profile, allow_modal=True)
            .steps[0]
            .scores[0]
            .better
            == "tie"
        )
        with pytest.raises(ValueError, match="both a profile and allow_modal"):
            workspace.compare("one", "again", profile=profile)
        with pytest.raises(ValueError, match="both a profile and allow_modal"):
            workspace.compare("one", "again", allow_modal=True)

        project.profile(volume="other")
        refused("step 'evaluate' in run 'one' is on the Volume 'data' .* the Volume 'other'")
        project.profile(environment="staging")
        refused("in the default environment, .* in the environment 'staging'")
        project.profile()

        payload = project.payload("evaluate", "one")
        manifest = payload.parent.parent / "artifact.json"
        # The size of the payload is checked first. Its digest is checked in a temporary copy.
        damage = ((payload, "payload digest/size mismatch"), (manifest, "manifest digest mismatch"))
        for file, changed in damage:
            content = file.read_bytes()
            file.write_bytes(content.replace(b"evaluation", b"evaluatiom"))
            refused(changed)
            file.unlink()
            refused(f"{file.name} is missing or has the wrong size")
            file.write_bytes(content)

        volume_id = project.provider.root / "volume-id"
        saved = volume_id.read_text()
        volume_id.write_text("vo-another")
        refused("Volume 'data' with the evaluation .* was deleted or created again")
        volume_id.write_text(saved)
        workspace.compare("one", "again", profile=profile, allow_modal=True)

        _change_result_key(project.workspace)
        refused("step 'evaluate' in run 'one' does not match its saved receipt")
    finally:
        project.close()
