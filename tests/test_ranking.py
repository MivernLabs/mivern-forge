"""Rank through verified saved plans and evaluation artifacts."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest
from terminal_program import forge

from mivern_forge import (
    Evaluation,
    FileExport,
    Metric,
    Pipeline,
    RunRanking,
    Score,
    Step,
    Workspace,
    current_task_context,
)
from mivern_forge.cli import main
from mivern_forge.cli_output import show_ranking
from mivern_forge.pipeline.parts import shown_value
from mivern_forge.terminal import Terminal


def _benchmark(content: str) -> FileExport:
    path = current_task_context().workdir / "benchmark.txt"
    path.write_text(content, encoding="utf-8")
    return FileExport(path)


def _evaluate(
    data: Path, value: int, labels: list[str], version: str = "1", include_subset: bool = False
) -> Evaluation:
    assert data.is_file()
    if value == -2:
        raise ValueError("The trial failed")
    partial = value == -1
    metric = Metric("errors", version, higher_is_better=False)
    scores = [
        Score(
            metric,
            value,
            expected=5,
            evaluated=4 if partial else 5,
            reason="Skipped one row" if partial else None,
        )
    ]
    if include_subset:
        scores.append(Score(metric, value, expected=3, evaluated=3, scope="subset"))
    return Evaluation(benchmark="data", settings={"target": len(labels)}, scores=scores)


def _run(
    workspace: Path,
    name: str,
    value: int | list[int],
    *,
    content: str = "shared",
    version: str = "1",
    labels: list[str] | None = None,
    include_subset: bool = False,
) -> None:
    data = Step("data", _benchmark, {"content": content})
    options = {"version": version, "labels": labels or ["a"], "include_subset": include_subset}
    inputs = {"data": data.output, **options}
    if isinstance(value, list):
        evaluate = Step("evaluate", _evaluate, inputs, each={"value": value}, replay_safe=True)
    else:
        evaluate = Step("evaluate", _evaluate, {**inputs, "value": value})
    Pipeline("rank", [data, evaluate]).run(workspace, run_id=name)


def _evaluate_order(data: Path, setting: dict[str, int]) -> Evaluation:
    return _evaluate(data, next(iter(setting.values())), ["a"])


def _train(rate: int) -> FileExport:
    return _benchmark(str(rate))


def _evaluate_model(data: Path, model: Path) -> Evaluation:
    return _evaluate(data, int(model.read_text()), ["a"])


def test_a_chained_evaluation_shows_the_value_that_the_user_wrote(tmp_path: Path) -> None:
    def run(run_id: str, rates: list[int]) -> None:
        data = Step("data", _benchmark, {"content": "shared"})
        train = Step("train", _train, each={"rate": rates}, replay_safe=True)
        evaluate = Step(
            "evaluate",
            _evaluate_model,
            {"data": data.output},
            each={"model": train.output},
            replay_safe=True,
        )
        Pipeline("rank", [data, train, evaluate]).run(tmp_path, run_id=run_id)

    run("sweep", [4, 1, 3])
    run("again", [3, 5])
    ranking = Workspace(tmp_path).rank("sweep")
    assert [(row.part, row.inputs) for row in ranking.entries] == [
        (1, {"train.rate": 1}),
        (2, {"train.rate": 3}),
        (0, {"train.rate": 4}),
    ]
    comparison = Workspace(tmp_path).compare("sweep", "again", step="evaluate")
    differences = {step.step: step.scores[0].difference for step in comparison.steps}
    assert differences["evaluate 3"] == 0
    assert set(differences) == {f"evaluate {rate}" for rate in (1, 3, 4, 5)}


def test_each_inputs_with_different_dictionary_order_stay_visible(tmp_path: Path) -> None:
    data = Step("data", _benchmark, {"content": "shared"})
    evaluate = Step(
        "evaluate",
        _evaluate_order,
        {"data": data.output},
        each={"setting": [{"a": 2, "b": 1}, {"b": 1, "a": 2}]},
        replay_safe=True,
    )
    Pipeline("rank", [data, evaluate]).run(tmp_path, run_id="sweep")

    ranking = Workspace(tmp_path).rank("sweep")
    assert [row.part for row in ranking.entries] == [1, 0]
    assert [
        list(row.inputs["evaluate.setting"])
        for row in ranking.entries
        if isinstance(row.inputs["evaluate.setting"], dict)
    ] == [["b", "a"], ["a", "b"]]


def test_run_ranking_keeps_missing_and_incompatible_entries(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _run(tmp_path, "base", 5)
    _run(tmp_path, "ahead", 1)
    _run(tmp_path, "tie", 1)
    _run(tmp_path, "other", 0, content="changed", version="2", labels=["a", "b"])
    data = Step("data", _benchmark, {"content": "shared"})
    Pipeline("rank", [data]).run(tmp_path, run_id="no-evaluation")

    arguments = ["compare", "--workspace", str(tmp_path), "base", "ahead", "tie"]
    capsys.readouterr()
    assert main([*arguments, "--metric", "errors", "other", "no-evaluation", "--json"]) == 0
    ranking = RunRanking.model_validate_json(capsys.readouterr().out)
    assert [(entry.run_id, entry.rank) for entry in ranking.entries] == [
        ("ahead", 1),
        ("tie", 1),
        ("base", 3),
        ("other", None),
        ("no-evaluation", None),
    ]
    assert ranking.entries[0].inputs == {
        "data.content": "shared",
        "evaluate.include_subset": False,
        "evaluate.labels": ["a"],
        "evaluate.value": 1,
        "evaluate.version": "1",
    }
    assert ranking.entries[3].reasons == (
        "Benchmark content differs",
        "Protocol settings differ: target",
        "Metric definitions differ",
    )
    assert "no evaluation" in ranking.entries[4].reasons[0]
    direct = Workspace(tmp_path).rank("base", "ahead", "tie", "other", "no-evaluation")
    assert direct == ranking

    missing_baseline = Workspace(tmp_path).rank("no-evaluation", "ahead", "base")
    assert [entry.rank for entry in missing_baseline.entries] == [None, None, None]
    assert missing_baseline.entries[1].reasons == ("Score missing in reference",)


def test_each_reference_is_first_complete_score_and_failed_parts_are_rows(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(ValueError, match="parts of step evaluate failed"):
        _run(tmp_path, "sweep", [-1, 4, 0, -2, 0, 2], include_subset=True)

    arguments = ["compare", "sweep", "--workspace", str(tmp_path)]
    capsys.readouterr()
    assert main([*arguments, "--json"]) == 0
    ambiguous = RunRanking.model_validate_json(capsys.readouterr().out)
    assert ambiguous.notices == ("Choose --scope from: 'all', 'subset'",)
    assert all(entry.rank is None for entry in ambiguous.entries)
    assert main([*arguments, "--scope", "all", "--json"]) == 0
    ranking = RunRanking.model_validate_json(capsys.readouterr().out)
    assert ranking.reference_part == 1
    assert [(entry.part, entry.rank) for entry in ranking.entries] == [
        (2, 1),
        (5, 2),
        (1, 3),
        (0, None),
        (3, None),
    ]
    assert [entry.inputs["evaluate.value"] for entry in ranking.entries] == [0, 2, 4, -1, -2]
    assert "Coverage counts differ" in ranking.entries[-2].reasons[0]
    assert "Part status is failed" in ranking.entries[-1].reasons[0]


def test_rank_prints_remaining_rows_and_fails_for_missing_evaluation_file(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _run(tmp_path, "sweep", [4, 0, 2])
    workspace = Workspace(tmp_path)
    record = workspace.run("sweep").part("evaluate", 1)
    assert record.result is not None
    (ref,) = record.result.outputs.values()
    (tmp_path / "artifacts" / ref.path / "artifact.json").unlink()

    capsys.readouterr()
    assert main(["compare", "sweep", "--workspace", str(tmp_path), "--json"]) == 1
    ranking = RunRanking.model_validate_json(capsys.readouterr().out)
    assert [(entry.part, entry.rank, entry.read_failed) for entry in ranking.entries] == [
        (2, 1, False),
        (0, 2, False),
        (1, None, True),
    ]
    assert "Could not verify the evaluation" in ranking.entries[-1].reasons[0]


def test_terminal_shortens_inputs_and_json_keeps_them(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    labels = ["beginning", "middle" * 50, "end"]
    _run(tmp_path, "base", 5, labels=labels)
    _run(tmp_path, "other", 3, labels=["beginning", "difference", "end"])
    ranking = Workspace(tmp_path).rank("base", "other")
    assert json.loads(ranking.model_dump_json())["entries"][0]["inputs"]["evaluate.labels"] == [
        "beginning",
        "difference",
        "end",
    ]
    assert any(row.inputs["evaluate.labels"] == labels for row in ranking.entries)
    terminal = Terminal(sys.stdout, color=False)
    monkeypatch.setattr(terminal, "interactive", True)
    capsys.readouterr()
    show_ranking(terminal, ranking)
    output = capsys.readouterr().out
    assert "middle" * 50 not in output
    assert "..." in output


def test_compare_of_one_ordinary_run_names_the_requirement(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _run(tmp_path, "base", 5)
    capsys.readouterr()
    assert main(["compare", "base", "--workspace", str(tmp_path)]) == 1
    assert "needs an evaluation step with each" in capsys.readouterr().err


def test_two_run_cli_accepts_a_run_after_options_and_the_end_of_options(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _run(tmp_path, "base", 5)
    _run(tmp_path, "other", 1)
    options = ["--workspace", str(tmp_path), "--step", "evaluate", "--json"]
    capsys.readouterr()
    assert main(["compare", "base", *options, "--", "other"]) == 0
    result = Workspace(tmp_path).compare("base", "other", step="evaluate")
    assert json.loads(capsys.readouterr().out) == result.model_dump(mode="json")


@pytest.mark.parametrize("flags", [[], ["--step", "evaluate"]])
def test_compare_requires_run_id_once(flags: list[str], capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as error:
        main(["compare", *flags])
    assert error.value.code == 2
    result = capsys.readouterr()
    assert result.out == ""
    assert result.err.splitlines()[0] == "forge: the following arguments are required: run"


@pytest.mark.parametrize("length", [28, 29, 30, 31, 32, 100])
def test_shown_value_never_lengthens(length: int) -> None:
    full = '"' + "x" * (length - 2) + '"'
    actual = shown_value("x" * (length - 2), end=14)
    if length <= 31:
        assert actual == full
    else:
        assert len(actual) == 31 and "..." in actual


@pytest.mark.parametrize(
    ("flag", "name", "choices"),
    [
        ("--metric", "absent", "'errors' ('all')"),
        ("--scope", "absent", "'errors' ('all')"),
        ("--step", "data", "Choose --step from: evaluate"),
    ],
)
def test_rank_rejects_explicit_selection_without_scores(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], flag: str, name: str, choices: str
) -> None:
    _run(tmp_path, "base", 3)
    _run(tmp_path, "two", 2)
    _run(tmp_path, "three", 1)
    runs = ("base", "two", "three")
    with pytest.raises(ValueError, match="No score matches"):
        Workspace(tmp_path).rank(
            *runs,
            step=name if flag == "--step" else None,
            metric=name if flag == "--metric" else None,
            scope=name if flag == "--scope" else None,
        )
    capsys.readouterr()
    assert main(["compare", *runs, "--workspace", str(tmp_path), flag, name]) == 1
    captured = capsys.readouterr()
    assert captured.out == "" and choices in captured.err


def test_rank_keeps_read_failure_when_metric_matches_nothing(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _run(tmp_path, "sweep", [4, 0, 2])
    record = Workspace(tmp_path).run("sweep").part("evaluate", 1)
    assert record.result is not None
    (ref,) = record.result.outputs.values()
    (tmp_path / "artifacts" / ref.path / "artifact.json").unlink()

    capsys.readouterr()
    assert main(["compare", "sweep", "--workspace", str(tmp_path), "--metric", "absent"]) == 1
    output = capsys.readouterr().out
    assert "No score matches the selection" in output and "RANK  PART" in output
    assert "Could not verify the evaluation" in output


def _evaluate_with_two_metrics(data: Path, value: int) -> Evaluation:
    result = _evaluate(data, value, ["a"])
    accuracy = Score(Metric("accuracy", "1", True), 1.0, evaluated=5, expected=5)
    return Evaluation(
        benchmark=result.benchmark, settings=result.settings, scores=[*result.scores, accuracy]
    )


def test_rank_shows_carry_after_scores(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    _run(tmp_path, "base", 3)
    _run(tmp_path, "third", 2)
    data = Step("data", _benchmark, {"content": "shared"})
    evaluate = Step("evaluate", _evaluate_with_two_metrics, {"data": data.output, "value": 1})
    pipeline = Pipeline("rank", [data, evaluate])
    carry = {"data": "base"}
    preview = pipeline.preview_carry(carry, workspace=tmp_path)
    pipeline.run(tmp_path, run_id="carried", carry=carry, confirm=preview.code, reason="Test carry")

    result = Workspace(tmp_path).rank("base", "carried", "third", metric="errors")
    (source,) = result.carried
    assert (source.run_id, source.step, source.source_run_id, source.source_step) == (
        "carried",
        "data",
        "base",
        "data",
    )
    assert result.entries[0].run_id == "carried"
    capsys.readouterr()
    assert (
        main(
            [
                "compare",
                "base",
                "carried",
                "third",
                "--workspace",
                str(tmp_path),
                "--metric",
                "errors",
            ]
        )
        == 0
    )
    output = capsys.readouterr().out
    assert output.index("errors (all)") < output.index("carried took data from run base")


def test_compare_rejects_metric_with_two_runs(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as error:
        main(["compare", "base", "two", "--metric", "errors"])
    assert error.value.code == 2
    result = capsys.readouterr()
    assert result.out == "" and "need one run ID or at least three" in result.err


def test_rank_several_evaluation_steps_and_suggests_unknown_step(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    data = Step("data", _benchmark, {"content": "shared"})
    inputs = {"data": data.output, "value": 1, "labels": ["a"]}
    evaluate = Step("evaluate", _evaluate, inputs)
    check = Step("check", _evaluate, inputs)
    Pipeline("rank", [data, evaluate, check]).run(tmp_path, run_id="base")
    _run(tmp_path, "two", 2)
    _run(tmp_path, "three", 3)
    args = ["compare", "base", "two", "three", "--workspace", str(tmp_path)]

    capsys.readouterr()
    assert main(args) == 1
    result = capsys.readouterr()
    assert result.out == "" and "Choose --step from: check, evaluate" in result.err
    assert main([*args, "--step", "evalute"]) == 1
    result = capsys.readouterr()
    assert result.out == "" and "Did you mean evaluate?" in result.err
    assert main([*args, "--step", "evaluate", "--json"]) == 0
    assert RunRanking.model_validate_json(capsys.readouterr().out).step == "evaluate"


def _two_metrics_sweep(workspace: Path) -> None:
    data = Step("data", _benchmark, {"content": "shared"})
    evaluate = Step(
        "threshold_evaluation",
        _evaluate_with_two_metrics,
        {"data": data.output},
        each={"value": [4, 1]},
        replay_safe=True,
    )
    Pipeline("rank", [data, evaluate]).run(workspace, run_id="sweep")


def test_rank_ambiguous_metric_and_terminal_columns(tmp_path: Path) -> None:
    _two_metrics_sweep(tmp_path)
    args = ("compare", "sweep", "--no-color")
    piped = forge(tmp_path, *args)
    fitted = forge(tmp_path, *args, tty="stdout", columns=60)
    stacked = forge(tmp_path, *args, tty="stdout", columns=36)
    for result in (piped, fitted, stacked):
        assert result.code == 0
        assert b"accuracy (all)" in result.out
        assert b"Choose --metric from: 'accuracy', 'errors'" in result.out.replace(b"\n", b" ")
        assert b"Reference part:" not in result.out
    assert b"errors (all)" in piped.out
    assert b"errors (all)" not in fitted.out
    assert b"errors (all)  4.0" in stacked.out


@pytest.mark.parametrize(
    ("flags", "environment"),
    [
        (("--color",), {}),
        ((), {"FORCE_COLOR": "1"}),
    ],
)
def test_rank_color_depends_on_terminal(
    tmp_path: Path, flags: tuple[str, ...], environment: dict[str, str]
) -> None:
    _two_metrics_sweep(tmp_path)
    args = ("compare", "sweep", "--metric", "errors", *flags)
    piped = forge(tmp_path, *args, environment=environment)
    terminal = forge(tmp_path, *args, tty="stdout", environment=environment)
    assert piped.code == terminal.code == 0
    assert b"\x1b[" not in piped.out and b"\x1b[" in terminal.out


def test_rank_without_a_full_reference_part(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="parts of step evaluate failed"):
        _run(tmp_path, "sweep", [-1, -2])
    ranking = Workspace(tmp_path).rank("sweep")
    assert ranking.reference_part is None
    assert [entry.rank for entry in ranking.entries] == [None, None]
    assert "No part has a measured score with full coverage" in ranking.entries[0].reasons


def _echo(value: int) -> int:
    return value


def _values(start: int) -> list[int]:
    return [start, start + 1]


def _evaluate_from_lists(data: Path, literal: list[int], dynamic: list[int]) -> Evaluation:
    return _evaluate(data, sum(literal) + sum(dynamic), ["a"])


def test_rank_shows_literal_each_inputs_and_omits_upstream_lists(tmp_path: Path) -> None:
    for start, name in enumerate(("base", "two")):
        data = Step("data", _benchmark, {"content": "shared"})
        values = Step("values", _values, {"start": start})
        literal = Step("literal", _echo, each={"value": [start, start + 2]}, replay_safe=True)
        dynamic = Step("dynamic", _echo, each={"value": values.output}, replay_safe=True)
        evaluation = Step(
            "evaluate",
            _evaluate_from_lists,
            {"data": data.output, "literal": literal.output, "dynamic": dynamic.output},
        )
        Pipeline("rank", [data, values, literal, dynamic, evaluation]).run(tmp_path, run_id=name)
    ranking = Workspace(tmp_path).rank("base", "two")
    assert [entry.inputs for entry in ranking.entries] == [
        {"literal.value": [0, 2], "values.start": 0},
        {"literal.value": [1, 3], "values.start": 1},
    ]


def test_rank_many_each_runs_explains_parts_mode(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    for name in ("one", "two", "three"):
        _run(tmp_path, name, [1, 2])
    capsys.readouterr()
    args = ["compare", "one", "two", "three", "--workspace", str(tmp_path)]
    for flags in ([], ["--step", "evaluate"]):
        assert main([*args, *flags]) == 1
        result = capsys.readouterr()
        assert result.out == ""
        assert "Step 'evaluate' uses each. Supply one run ID to rank its parts" in result.err


def test_rank_reports_failed_step_and_each_in_mixed_runs(tmp_path: Path) -> None:
    _run(tmp_path, "base", 4)
    with pytest.raises(ValueError, match="The trial failed"):
        _run(tmp_path, "failed", -2)
    _run(tmp_path, "sweep", [1, 2])
    ranking = Workspace(tmp_path).rank("base", "failed", "sweep")
    assert ranking.entries[1].reasons == (
        "Step 'evaluate' status is failed. It has no saved evaluation",
    )
    assert ranking.entries[2].reasons == (
        "Step 'evaluate' uses each. Supply one run ID to rank its parts",
    )
    assert not any(entry.read_failed for entry in ranking.entries)


def test_rank_terminal_shows_differences_hidden_by_shortening(tmp_path: Path) -> None:
    prefix, suffix = "beginning" * 4, "end" * 12
    for run_id, middle, value in (
        ("base", "FIRST", 4),
        ("two", "SECOND", 2),
        ("three", "FIRST", 3),
    ):
        _run(tmp_path, run_id, value, labels=[f"{prefix}{middle}{suffix}"])
    terminal = forge(tmp_path, "compare", "base", "two", "three", "--no-color", tty="stdout")
    assert terminal.code == 0
    assert f"{prefix}FIRST{suffix}".encode() in terminal.out
    assert f"{prefix}SECOND{suffix}".encode() in terminal.out
