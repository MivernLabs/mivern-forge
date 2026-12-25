# Compare two runs

Use this guide when you want to score two trainings and find out which run performed better. Return an [`Evaluation`](../reference/python-api.md#evaluation-results) from an evaluation step, then run `forge compare` on two saved runs. Forge verifies the saved artifacts before it reads any score. It names a better run only when both runs share the same benchmark content and fields, protocol settings, metric definitions and complete coverage.

## Prerequisites

- Install the base Forge package by following [Installation](../getting-started/installation.md).
- Run the commands below from `examples/how-to/compare-evaluations` with your virtual environment active.

## Step 1. Write the evaluation step

Open [`examples/how-to/compare-evaluations/compare.py`](../../examples/how-to/compare-evaluations/compare.py):

```python title="examples/how-to/compare-evaluations/compare.py"
from __future__ import annotations

import argparse
from pathlib import Path

from mivern_forge import Evaluation, FileExport, Metric, Pipeline, Score, Step
from mivern_forge.adapters.base import current_task_context

ACCURACY = Metric("accuracy", version="1", higher_is_better=True)
ERRORS = Metric("errors", version="1", higher_is_better=False)


def benchmark() -> FileExport:
    path = current_task_context().workdir / "benchmark.csv"
    path.write_text("2,0\n4,0\n5,1\n6,1\n", encoding="utf-8")
    return FileExport(path)


def evaluate(benchmark_file: Path, threshold: int) -> Evaluation:
    rows = [line.split(",") for line in benchmark_file.read_text(encoding="utf-8").splitlines()]
    total = len(rows)
    errors = sum(int(int(feature) >= threshold) != int(label) for feature, label in rows)
    return Evaluation(
        benchmark="benchmark_file",
        settings={"averaging": "per_row"},
        scores=[
            Score(ACCURACY, (total - errors) / total, evaluated=total, expected=total),
            Score(ERRORS, errors, evaluated=total, expected=total),
        ],
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("run_id")
    parser.add_argument("threshold", type=int)
    parser.add_argument("--workspace", type=Path, default=Path(".forge"))
    args = parser.parse_args()

    data = Step("benchmark", benchmark)
    scores = Step(
        "evaluate", evaluate, {"benchmark_file": data.output, "threshold": args.threshold}
    )
    pipeline = Pipeline(
        "compare-evaluations", [data, scores], base_dir=Path(__file__).resolve().parent
    )
    pipeline.run(args.workspace, run_id=args.run_id)


if __name__ == "__main__":
    main()
```

Follow these rules in your evaluation step function:

1. Annotate the whole return type as `Evaluation`. Forge rejects wrapped annotations such as `Evaluation | None` or `dict[str, list[Evaluation]]`.
2. Set `benchmark` to the exact parameter name of a step artifact input. Forge records the benchmark identity and content digest from that verified input. Forge does not compare the other inputs, so put questions and answers in one artifact, such as a directory with both files.
3. Put every scoring setting that affects the numbers into `settings` as a JSON object. Forge trusts the settings and counts that your step reports. The type of a number counts, so `1` and `1.0` differ.
4. Define each `Metric` with a nonempty `name`, a nonempty `version`, and `higher_is_better` set to `True` or `False`. Bump `version` whenever the metric formula changes.
5. Pass at least one `Score` in `scores`. Each `(metric.name, scope)` pair must be unique. Every score with the same metric name must share one `Metric` definition.
6. Set `scope` to name a subset such as one language. It defaults to `"all"`.
7. Pass finite numbers for `value`, or pass `None` if your step could not compute the score. A score with a numeric value requires `evaluated >= 1`.
8. Set `reason` to a nonempty string whenever `evaluated < expected` or `value is None`.
9. Pass the evaluation output to a later step by annotating that step's parameter as `Evaluation`.

## Step 2. Run two pipelines and compare them

Run the example twice with different thresholds in the same workspace:

```bash
python compare.py baseline 6
python compare.py candidate 5
forge compare baseline candidate --step evaluate
```

At a terminal, the comparison prints both values and names the better run for each metric:

```text
evaluate
  METRIC    SCOPE  baseline  candidate  DIFFERENCE  RESULT
  accuracy  all    0.75      1.0        +0.25       ✓ candidate is better
  errors    all    1.0       0.0        -1          ✓ candidate is better
```

Both runs used the same benchmark file bytes and the same `settings`. `accuracy` sets `higher_is_better=True`, so `1.0` beats `0.75`. `errors` sets `higher_is_better=False`, so `0.0` beats `1.0`.

Pass `--workspace PATH` to all three commands if you want a workspace other than `.forge`. Omit `--step` to compare every evaluation step across both runs. Forge matches evaluation steps by step name. Within a step, it matches scores by metric name and scope.

If the evaluation step code changed between the two runs, Forge prints a note with both code digests. Forge still ranks the scores when the benchmark, settings, metric definitions, and coverage match.

## Step 3. Read the comparison as JSON or in Python

Pass `--json` to print the structured comparison record on one line:

```bash
forge compare baseline candidate --step evaluate --json
```

Call `Workspace.compare` to read the same typed [`RunComparison`](../reference/python-api.md#evaluation-results) in Python without loading the pipeline or user code:

```python
from mivern_forge import Workspace

comparison = Workspace(".forge").compare("baseline", "candidate", step="evaluate")
for step in comparison.steps:
    for score in step.scores:
        print(score.metric, score.scope, score.better, score.difference)
```

Running that snippet against the workspace from Step 2 prints:

```text
accuracy all b 0.25
errors all b -1.0
```

`difference` is `B - A`, so an improved lower-is-better metric has a negative `difference`. It is `None` when Forge cannot rank the scores, and when the difference is too large for a float. When both scores are equal, `better` is `"tie"` and the CLI prints `tie` (`Tie` in a pipe).

If an evaluation step ran on Modal and your workspace does not already hold a verified local copy, pass both `--profile FILE` and `--allow-modal` to `forge compare`. In Python, pass `profile=FILE` and `allow_modal=True` together. The profile must name the Volume and environment of every evaluation that Forge reads there, so Forge cannot compare evaluations on two Volumes without local copies. Forge verifies a temporary copy and does not modify your workspace.

## When Forge refuses to name a better run

`forge compare` still exits with status `0` when it cannot rank a score. It prints both values and lists every reason that blocked ranking. Fix each reason as follows:

| Reason printed by Forge | Why Forge refused to rank | How to fix it |
| --- | --- | --- |
| `Benchmark content differs` | The two runs have different benchmark content digests. Single files compare bytes only. Directories and other artifacts compare the kind of artifact, relative paths and file bytes. | Evaluate both models on the exact same benchmark artifact or bytes. |
| `Benchmark fields differ` | The two runs bound the same table with other [dataset fields](../reference/python-api.md#datasetbinding), so they read other columns. | Bind the same `fields` in both runs. |
| `Protocol settings differ: <names>` | The named settings differ between the two runs. | Run both evaluations with the same `settings` keys and values. |
| `Metric definitions differ` | The two scores share a metric name, but their `version` or `higher_is_better` fields differ. | Evaluate both runs with the same `Metric` definition. |
| `Coverage counts differ (A <counts>, B <counts>)` | The `(evaluated, expected)` pair differs between the two runs. | Evaluate both runs over the same complete item count. |
| `Coverage is partial (<counts>) and the evaluated items may differ` | Both runs report the same counts, but `evaluated < expected`. Forge cannot prove that both runs skipped the same items. | Re-run both evaluations so `evaluated == expected`. |
| `Score unmeasured in run A: <reason>` or `Score unmeasured in run B: <reason>` | One or both runs recorded `value=None`. | Fix the cause named in `<reason>` and re-run the affected evaluation. |
| `Score missing in run A` or `Score missing in run B` | That step name or `(metric, scope)` pair exists in only one run. | Emit the same step name, metric name, and scope in both runs. |

## Common errors

Forge exits with status `1` when it cannot run a valid evaluation or read a verified evaluation artifact.

### Benchmark does not name an artifact input

Setting `benchmark` to an unknown name or a plain JSON parameter raises:

```text
Evaluation benchmark '<name>' must name a step artifact input
```

Pass the benchmark as an upstream step output or `ArtifactRef`, and set `benchmark` to that parameter name. Forge commits no evaluation file when this fails.

### Wrapped `Evaluation` return annotation

Returning `Evaluation | None`, `list[Evaluation]`, or another wrapper around `Evaluation` fails at plan time with:

```text
Evaluation must be the whole return annotation
```

Change the return annotation to `-> Evaluation`.

### Invalid score coverage or duplicate metrics

Constructing `Score` or `Evaluation` with invalid counts or definitions raises one of these errors before any artifact commits:

- `Evaluated count exceeds expected count` when `evaluated > expected`.
- `A score with a value requires at least one evaluated item` when `value` is not `None` and `evaluated == 0`.
- `A partial or unmeasured score requires a reason` when `evaluated < expected` or `value is None` without a nonempty `reason`.
- `Duplicate score for metric '<name>', scope '<scope>'` when two scores repeat the same metric name and scope.
- `Conflicting definitions for metric '<name>'` when two scores reuse a metric name with a different `version` or `higher_is_better`.

### Missing run or missing evaluation step

Passing a run ID that does not exist in the workspace fails with:

```text
forge: Unknown pipeline run: missing
```

Passing a run that has no evaluation artifact, or naming a step that did not produce one, fails with:

```text
forge: Run 'baseline' has no evaluation for step 'unknown'
```

Check the run IDs and step names with `forge runs` and `forge show RUN`.

### Missing Modal options or mismatched profile

Comparing a remote evaluation without a verified local copy fails when you omit the profile and authorization:

```text
forge: The evaluation of step 'evaluate' in run 'baseline' is on Modal. Reading it needs a profile and allow_modal. On the command line, add --profile FILE --allow-modal
```

Passing only one of `--profile` or `--allow-modal` fails with:

```text
forge: Reading an evaluation on Modal needs both a profile and allow_modal. On the command line, add --profile FILE --allow-modal
```

Passing a profile that names a different Modal Volume or environment fails with:

```text
forge: The evaluation of step 'evaluate' in run 'baseline' is on the Volume 'data' in the default environment, and the profile names the Volume 'other' in the default environment. One profile must match the evaluations of both runs
```

Pass the same Modal profile that ran the remote evaluation together with `--allow-modal`.

### Damaged or modified evaluation file

If `evaluation.json` changed on disk after publication, `forge compare` refuses to read the run and fails with an error containing `Artifact payload digest/size mismatch: evaluation.json`. Run the evaluation again with a new run ID.

## Limits

- Forge stores each evaluation artifact in one `evaluation.json` file of at most 1 MiB, including the benchmark identity. Exceeding that limit raises `Evaluation exceeds 1 MiB`.
- `forge compare` compares two runs in one workspace. It does not compute statistical tests, apply thresholds, draw plots, or rank more than two runs.
- See [Limits](../reference/limits.md) for all artifact and codec bounds.

## Related pages

- [Post-train a model and publish it](post-train-and-publish.md)
- [Artifacts](../concepts/artifacts.md)
- [CLI reference](../reference/cli.md)
- [Python API reference](../reference/python-api.md)
- [Inspect a run and its artifacts](inspect-a-run.md)
- [Limits](../reference/limits.md)
