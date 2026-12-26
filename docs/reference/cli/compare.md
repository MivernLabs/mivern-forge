---
title: forge compare
description: Verify and compare Evaluation scores across two saved runs in a workspace.
---

Verify saved `Evaluation` artifacts from two runs in a workspace and compare their scores by metric name and scope.

```bash
forge compare <run_a> <run_b> [--workspace DIR] [--json] [--step STEP] [--profile FILE] [--allow-modal] [--allow-vast]
```

## Arguments and options

| Argument or option | Description |
| --- | --- |
| `<run_a>` | First saved run ID (baseline). |
| `<run_b>` | Second saved run ID (candidate). |
| `--workspace DIR` | Folder with the saved run state. |
| `--json` | Print the full comparison record as one JSON line with full numeric precision. |
| `--step STEP` | Compare only the named evaluation step present in both runs. |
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

## Exit codes and option rules

| Exit code | Meaning |
| --- | --- |
| `0` | Comparison completed, including when one or more scores cannot be ranked. |
| `1` | Missing workspace, unknown run ID, missing evaluation artifact, damaged payload, or missing or mismatched profile options. |
| `2` | CLI usage error. |
| `130` | Ctrl-C interrupted Forge. |

- To read an evaluation that has no verified local copy, pass `--profile FILE` with `--allow-modal` for a Modal profile or `--allow-vast` for a Vast.ai profile. The command rents no machine.
- One profile must match both evaluations, by Volume and environment on Modal, or by account, bucket, root and jurisdiction in R2. Forge cannot compare two evaluations in different storages without local copies, such as one on Modal and one in R2.
- Forge verifies both evaluation artifacts before comparing them without loading pipeline code or changing run state. If the evaluation step's code changed between the two runs, Forge prints a note.
- Forge ranks two scores only when their benchmark content and fields, protocol settings, metric definition, and coverage agree. Otherwise it prints every reason ranking was refused and still exits `0`.
- If either run carried a step, Forge prints each carried step and its source run above the scores, and includes a `carried` list in `--json` output.
- See [Compare two runs](https://docs.mivern.ai/forge/guides/compare-runs) for the full list of ranking checks and Python access through `Workspace.compare()`.
