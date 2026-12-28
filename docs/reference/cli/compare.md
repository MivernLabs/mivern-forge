---
title: forge compare
description: Verify saved Evaluation scores and compare two runs or rank runs and parts.
---

Verify saved `Evaluation` artifacts in a workspace. Give two run IDs to compare their scores, three or more run IDs to rank those runs, or one run ID to rank the parts of an evaluation step with `each`.

```bash
forge compare <run> [<run> ...] [--workspace DIR] [--json] [--step STEP] [--metric NAME] [--scope NAME] [--profile FILE] [--allow-modal] [--allow-vast]
```

## Arguments and options

| Argument or option | Description |
| --- | --- |
| `<run>` | Baseline run ID, or the run whose parts to rank. |
| `[<run> ...]` | Additional saved run IDs. |
| `--workspace DIR` | Folder with the saved run state. |
| `--json` | Print the full comparison or ranking record as one JSON line. |
| `--step STEP` | Compare or rank the named evaluation step. |
| `--metric NAME` | Rank by this metric. Applies to one run ID or at least three. |
| `--scope NAME` | Rank by this scope. Applies to one run ID or at least three. |
| `--profile FILE` | YAML profile of the remote artifact store. Needs `--allow-modal` or `--allow-vast`. |
| `--allow-modal` | Allow reading Modal evaluation artifacts when no verified local copy exists. Needs `--profile`. |
| `--allow-vast` | Allow reading evaluation artifacts of Vast.ai steps from their R2 bucket when no verified local copy exists. Needs `--profile`. |

The default for `--workspace` is `.forge`.

This command also accepts the [general options](https://docs.mivern.ai/forge/reference/cli#general-options).

## Examples

Compare runs `baseline` and `candidate` from a copy of `examples/how-to/compare-evaluations/`:

```bash
forge compare baseline candidate
```

Output at a terminal:

```text
evaluate
  METRIC    SCOPE  baseline  candidate  DIFFERENCE  RESULT
  accuracy  all    0.75      1.0        +0.25       ✓ candidate is better
  errors    all    1.0       0.0        -1          ✓ candidate is better
```

In a pipe without `--json`, Forge prints plain text lines labeling the runs `A` and `B` with full score precision. At a terminal, long numbers display with six significant digits.

When the tracked input of a step named `data` changes, the comparison includes its paths and short digests. For example, `forge compare baseline candidate --workspace runs` includes this line:

~~~text
  data  ./private/rows.txt (7885008b4e76) to ./candidate/rows.txt (53002a13080a)
~~~

Rank the parts of one evaluation step from the same example folder:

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

## Exit codes and option rules

| Exit code | Meaning |
| --- | --- |
| `0` | Comparison or ranking completed. Scores can be incompatible, and a ranking can have missing evaluations or failed parts. |
| `1` | Invalid selection, missing workspace, or an evaluation file could not be read or verified. A two-run comparison also fails when a run has no evaluation. |
| `2` | CLI usage error. |
| `130` | Ctrl-C interrupted Forge. |

- To read an evaluation that has no verified local copy, pass `--profile FILE` with `--allow-modal` for a Modal profile or `--allow-vast` for a Vast.ai profile. The command rents no machine.
- One profile must match all evaluations that Forge needs to download, by Volume and environment on Modal, or by account, bucket, root and jurisdiction in R2. Forge cannot compare or rank evaluations in different storages without local copies, such as one on Modal and one in R2.
- Forge verifies evaluation artifacts before comparing them. It reads saved runs without loading pipeline code or changing run state.
- Forge ranks scores against the reference only when their benchmark content and fields, protocol settings, metric definition, and coverage agree. Otherwise it prints every reason ranking was refused and still exits `0`.
- When ranking runs, the first run is the reference. When ranking parts of one run, the reference is the first part with a measured, full-coverage score for the selected metric and scope.
- When the evaluation step takes the saved results of another step with `each`, the table lists the values from the first list under a header naming their step, such as `train.lr`.
- A tracked file or folder column shows its saved path. For the parts of one run, the path is above the table. Rows include a short digest when the same path has different content or when the column includes an older run with no saved path.
- With `--json`, a pair's `tracked_files` entries give the step and its `before` and `after` file records. In a ranking, each row's `tracked_files` maps input names such as `data.sha256` (`data.source` for `PandasAdapter`) to file records with `path` and `sha256`. Older runs have a null path. The digests under `inputs` keep their existing values.
- If you omit `--metric` or `--scope` and several names match, Forge lists the choices and keeps the rows in input order.
- If verified scores exist and an explicit `--metric`, `--scope`, or `--step` matches none, Forge lists the available names and exits with code `1`. If an evaluation could not be read and the metric or scope matches no verified score, Forge prints the table with the read failure and exits with code `1`.
- For a step with `each`, Forge says how many parts were carried, such as `B took 3 of 4 parts of evaluate from run first`.
- In a ranking, Forge prints carried steps and changes in evaluation code below the table. If several parts have the same changed code, one line counts them. The JSON record includes carry sources and evaluation code digests.
- See [Compare and rank runs](https://docs.mivern.ai/forge/guides/compare-runs) for the full list of ranking checks and Python access.
