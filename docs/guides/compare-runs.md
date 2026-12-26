---
title: Compare two runs
description: Return typed Evaluation artifacts and compare scores across two runs with forge compare or Workspace.compare.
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

Each saved evaluation is capped at 1 MiB. `forge compare` compares two runs in one workspace and does not run statistical tests or draw plots. See [Limits](https://docs.mivern.ai/forge/reference/limits) and [Troubleshoot Forge](https://docs.mivern.ai/forge/troubleshooting) for error details.

Next, see [Post-train a model and publish it](https://docs.mivern.ai/forge/guides/post-train-and-publish) to pair comparison with a checked release bundle.
