---
title: forge status
description: Print the current status of a saved run and each of its steps, including interrupted and invalid states.
---

Print the current status of a saved run and each of its steps without loading pipeline code or modifying the workspace.

```bash
forge status <run> [--workspace DIR] [--json]
```

While an active run waits for a [locked Modal image](https://docs.mivern.ai/forge/guides/build-a-modal-image), `forge status` names the waiting steps, and `--json` lists their task names in `waiting_for_image`.

## Arguments and options

| Argument or option | Description |
| --- | --- |
| `<run>` | Saved run ID in the workspace. |
| `--workspace DIR` | Folder with the saved run state. |
| `--json` | Print one sorted JSON object containing `run_id`, `status`, and `steps`. If a step uses `each`, a top-level `parts` object has the number of its parts by status, under the name of the step. |

The default for `--workspace` is `.forge`.

This command also accepts the [general options](https://docs.mivern.ai/forge/reference/cli#general-options).

## Examples

Check run `first` from a copy of `examples/getting-started/`:

```bash
forge status first
```

Output at a terminal:

```text
Run first  ✓ succeeded
  STEP     STATUS
  sum      ✓ succeeded
  doubled  ✓ succeeded
```

Print the same status as JSON for scripts:

```bash
forge status first --json
```

```json
{"run_id": "first", "status": "succeeded", "steps": {"doubled": "succeeded", "sum": "succeeded"}}
```

## Exit codes and option rules

| Exit code | Meaning |
| --- | --- |
| `0` | Status printed, regardless of whether the run succeeded, failed, was cancelled, or was interrupted. |
| `1` | Missing workspace, unknown run ID, or unreadable SQLite state. |
| `2` | CLI usage error. |
| `130` | Ctrl-C interrupted Forge. |

- At a terminal, steps print in plan order. In a pipe without `--json`, Forge prints `<run>  <status>` followed by indented `<step>  <status>` lines.
- Below a step with `each`, Forge prints an indented line with the number of its parts and how many have each status, such as `4 parts, 1 failed, 3 succeeded`.
- If a crash left a SQLite journal in `--workspace`, the first read needs write access to recover it.
- To see attempt history, output paths, and errors, run [`forge show`](https://docs.mivern.ai/forge/reference/cli/show).
