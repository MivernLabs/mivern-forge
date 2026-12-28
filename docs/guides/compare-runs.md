---
title: Compare and rank runs
description: Verify saved Evaluation scores and rank several runs or the parts of one each step.
---

Comparing two models by eyeballing printed numbers makes it easy to miss a changed benchmark file, a different scoring setting, or skipped examples. Return an `Evaluation` from your evaluation step so `forge compare` verifies both runs match before naming a winner.

## Write and compare two runs

From your [copy of the repository](https://docs.mivern.ai/forge/getting-started/install#get-the-examples), copy `examples/how-to/compare-evaluations` to a working folder and run every command below from there.

[`examples/how-to/compare-evaluations/compare.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/compare-evaluations/compare.py)
```python
from __future__ import annotations

import argparse
from pathlib import Path

from mivern_forge import Evaluation, FileExport, Metric, Pipeline, Score, Step, current_task_context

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
    parser.add_argument("threshold", type=int, nargs="+")
    parser.add_argument("--workspace", type=Path, default=Path(".forge"))
    args = parser.parse_args()

    data = Step("benchmark", benchmark)
    if len(args.threshold) == 1:
        scores = Step(
            "evaluate", evaluate, {"benchmark_file": data.output, "threshold": args.threshold[0]}
        )
    else:
        scores = Step(
            "evaluate",
            evaluate,
            {"benchmark_file": data.output},
            each={"threshold": args.threshold},
            replay_safe=True,
        )
    pipeline = Pipeline(
        "compare-evaluations", [data, scores], base_dir=Path(__file__).resolve().parent
    )
    pipeline.run(args.workspace, run_id=args.run_id)


if __name__ == "__main__":
    main()
```

Run the pipeline twice with different thresholds and compare them:

```bash
python compare.py baseline 6
python compare.py candidate 5
forge compare baseline candidate --step evaluate
```

```text
evaluate
  METRIC    SCOPE  baseline  candidate  DIFFERENCE  RESULT
  accuracy  all    0.75      1.0        +0.25       ✓ candidate is better
  errors    all    1.0       0.0        -1          ✓ candidate is better
```

Omit `--step` to compare all evaluation steps. If only one run has a step, Forge says that the other score is missing. Pass `--workspace PATH` if your runs are not in `.forge`.

## Rank a sweep

Pass several thresholds to the example. The evaluation uses `each` and saves one result per distinct threshold. It runs locally with the same four-row benchmark for every part.

```bash
python compare.py sweep 6 5 4 7
forge compare sweep --step evaluate --metric accuracy
```

```text
evaluate
Reference part: 0
RANK  PART  evaluate.threshold  accuracy (all)  errors (all)
1     1     5                   1.0             0.0
2     0     6                   0.75            1.0
2     2     4                   0.75            1.0
4     3     7                   0.5             2.0
```

Parts use zero-based positions in the original list. Part 0 is the reference because it is the first part with a measured accuracy score and full coverage. Part 1 scored best. Parts 0 and 2 tied at rank 2, so the next rank is 4.

Give `forge compare` three or more run IDs to rank saved runs in one table. The first run is the baseline. Forge shows literal step inputs from the saved plans that differ across runs, including changes in earlier steps. In the sweep, Forge shows the varying step input of `each`. When one step with `each` trains a model per learning rate and a second step evaluates each model, the column lists the learning rates under a header such as `train.lr`.

If a step named `data` used `FilesAdapter` or `PandasAdapter` to read three different tracked files for the same evaluation protocol, Forge shows their paths under `data.path`:

~~~bash
forge compare baseline candidate third --workspace runs
~~~

~~~text
evaluate
Baseline: baseline
RANK  RUN        data.path             score (all)
1     third      ./third/rows.txt      3.0
2     candidate  ./candidate/rows.txt  2.0
3     baseline   ./private/rows.txt    1.0
~~~

When one path has different content across runs, Forge adds the short digest. If the column includes a run from before Forge saved paths, that row shows its digest, and the other rows show both path and digest. Forge omits the column when all runs have the same tracked file digest, even if their paths differ. When you rank the parts of one run, Forge prints each tracked file they read once above the table, such as `Tracked file data  ./candidate/rows.txt`. Use `--json` to read the full paths and digests.

Forge picks the metric and scope when only one of each is available. If several are available, the table keeps its input order and lists the names to use with `--metric` or `--scope`. Rows with missing or incompatible scores follow the ranked rows and show the reason. Forge prints the table and exits with code 1 when a saved evaluation file is missing or damaged. A failed or unfinished part gets a row and leaves the exit code at 0.

### Sweep learning rates

To train a small model at each learning rate, copy `examples/how-to/sweep-learning-rates` to a working folder. Each part starts with the same weight, fits one coefficient over eight gradient steps on three training rows, and scores that model on the same held-out file in one function. To score each model in a step of its own, [run a second step for each result](https://docs.mivern.ai/forge/guides/run-a-step-for-each-file#run-a-second-step-for-each-result).

[`sweep.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/sweep-learning-rates/sweep.py)
```python
from math import fsum
from pathlib import Path

from mivern_forge import Evaluation, FileExport, Metric, Pipeline, Score, Step, current_task_context

MSE = Metric("mean_squared_error", version="1", higher_is_better=False)


def write_benchmark() -> FileExport:
    path = current_task_context().workdir / "held-out.csv"
    path.write_text("0.25,0.5\n0.75,1.5\n1.25,2.5\n", encoding="utf-8")
    return FileExport(path)


def fit_and_score(benchmark: Path, learning_rate: float) -> Evaluation:
    training = [(0.5, 1.1), (1.0, 1.9), (1.5, 3.1)]
    weight = 0.0
    for _ in range(8):
        gradient = fsum(2 * x * (weight * x - y) for x, y in training) / len(training)
        weight -= learning_rate * gradient

    rows = [line.split(",") for line in benchmark.read_text(encoding="utf-8").splitlines()]
    errors = [(weight * float(x) - float(y)) ** 2 for x, y in rows]
    count = len(errors)
    return Evaluation(
        benchmark="benchmark",
        settings={"averaging": "per_row"},
        scores=[Score(MSE, fsum(errors) / count, evaluated=count, expected=count)],
    )


if __name__ == "__main__":
    benchmark = Step("benchmark", write_benchmark)
    trials = Step(
        "trials",
        fit_and_score,
        {"benchmark": benchmark.output},
        each={"learning_rate": [0.05, 0.2, 0.8]},
        replay_safe=True,
    )
    pipeline = Pipeline("sweep-learning-rates", [benchmark, trials], base_dir=Path(__file__).parent)
    pipeline.run(".forge", run_id="rates")
```

```bash
python sweep.py
forge compare rates --step trials
```

```text
trials
Reference part: 0
RANK  PART  trials.learning_rate  mean_squared_error (all)
1     1     0.2                   0.000170512
2     2     0.8                   0.27767
3     0     0.05                  0.381553
```

On these rows, `0.2` gave the lowest mean squared error.

## Read the comparison in scripts or Python

Pass `--json` to `forge compare` for one-line JSON, or use `Workspace.compare` in Python without loading the pipeline:

```python
from mivern_forge import Workspace

comparison = Workspace(".forge").compare("baseline", "candidate", step="evaluate")
for step in comparison.steps:
    for score in step.scores:
        print(score.metric, score.scope, score.better, score.difference)
```

```text
accuracy all b 0.25
errors all b -1.0
```

`difference` is `B - A`, so a lower-is-better improvement is negative. Tied scores report `better == "tie"`.

For ranking in Python, call `Workspace.rank` with one or more run IDs. See [Evaluation results](https://docs.mivern.ai/forge/reference/python/workspace#evaluation-results) for the ranking record.

If an evaluation ran on Modal or Vast.ai and is not cached locally, pass `--profile FILE` with `--allow-modal` or `--allow-vast` (one profile must fit every evaluation that Forge still has to download).

## Rules for `Evaluation` steps

- Annotate the return type as `Evaluation` directly, not wrapped in `Optional` or a container.
- Point `benchmark` at the parameter name of one artifact input. Put questions and answers in one folder so Forge hashes both.
- Put the scoring rules into `settings`, because both runs must agree on them. What you compare, such as the threshold above, stays an input of the step. Number types matter (`1` differs from `1.0`).
- Bump `Metric.version` whenever the metric formula changes.
- Keep each metric and scope pair unique (`scope` defaults to `"all"`). Set `reason` whenever `evaluated < expected` or `value is None`.

## When Forge refuses to name a winner

`forge compare` still exits with code 0 when it cannot rank a score. It prints both values and why ranking stopped:

| Reason printed by Forge | Cause | Fix |
| --- | --- | --- |
| `Benchmark content differs` | Benchmark file hashes differ. | Evaluate both runs on identical benchmark bytes. |
| `Benchmark fields differ` | Dataset bindings mapped different columns. | Use the same `fields` in both runs. |
| `Protocol settings differ` | Keys or values in `settings` differ. | Run both evaluations with matching `settings`. |
| `Metric definitions differ` | `version` or `higher_is_better` changed. | Use the same `Metric` definition. |
| `Coverage counts differ` | Evaluated or expected counts differ. | Evaluate the same full item count. |
| `Coverage is partial` | Fewer items evaluated than expected. | Re-run so `evaluated == expected`. |
| `Score unmeasured` | One run recorded `value=None`. | Fix the printed reason and re-run. |
| `Score missing` | Metric or scope exists in one run only. | Emit matching step, metric, and scope names. |

## Limits

Each saved evaluation is capped at 1 MiB. All runs must be in one workspace. See [Limits](https://docs.mivern.ai/forge/reference/limits) and [Troubleshoot Forge](https://docs.mivern.ai/forge/troubleshooting) for error details.

Next, see [Post-train a model and publish it](https://docs.mivern.ai/forge/guides/post-train-and-publish) to pair comparison with a checked release bundle.
