---
title: forge show
description: Inspect one saved run, its step attempts, artifact paths, plan key and recorded provenance.
---

Inspect one saved run in a workspace, showing its pipeline, step statuses, attempt history, artifact paths, and recorded provenance.

```bash
forge show <run> [--workspace DIR] [--json] [--all]
```

Attempts that ran in a [locked Modal image](https://docs.mivern.ai/forge/guides/build-a-modal-image) include its `modal-image` ID.

## Arguments and options

| Argument or option | Description |
| --- | --- |
| `<run>` | Saved run ID in the workspace. |
| `--workspace DIR` | Folder with the saved run state. |
| `--json` | Print the full run record as one JSON line, including everything `--all` shows. |
| `--all` | Show every attempt, output path, plan key, and recorded source detail in text output. |

The default for `--workspace` is `.forge`.

This command also accepts the [general options](https://docs.mivern.ai/forge/reference/cli#general-options).

## Examples

Show a summary of run `first` from a copy of `examples/getting-started/`:

```bash
forge show first
```

Output at a terminal:

```text
Run first  ✓ succeeded
Pipeline  quickstart
Started   today 19:47, last change today 19:47

  STEP     STATUS       TIME   WHERE
  sum      ✓ succeeded  0.01s  this machine
  doubled  ✓ succeeded  0.01s  this machine

→ forge show first --all
  Also shows result paths, keys and saved code.
```

Add `--all` to print the plan key, pipeline path, recorded `--set` options when used, Python version, output paths, and every attempt (pipeline path shortened here):

```bash
forge show first --all
```

```text
first  quickstart  succeeded
Plan key  a528b555757353bed1d9a2d0c9174215f7d1b5c197f9e08166451f01dbc116c6
Updated   today 19:47
Pipeline  .../quickstart.yaml
Python    3.11.15
Not recorded  git: not_a_git_repository
  sum  succeeded
    result  attempts/2cb9df5e84ac4789bfe914330302acad/result
    2cb9df5e84ac4789bfe914330302acad  succeeded
  doubled  succeeded
    result  attempts/e3702f42601f481dbf27e9ef9a390cc7/result
    e3702f42601f481dbf27e9ef9a390cc7  succeeded
```

## Exit codes and option rules

| Exit code | Meaning |
| --- | --- |
| `0` | Run details printed. |
| `1` | Missing workspace, unknown run ID, or unreadable SQLite state. |
| `2` | CLI usage error. |
| `130` | Ctrl-C interrupted Forge. |

- `--json` always outputs the complete run record (including saved plan, attempts, paths, and [provenance details](https://docs.mivern.ai/forge/concepts/pipelines-steps-runs#what-forge-records-about-a-run)) whether or not you pass `--all`.
- At a terminal without `--all`, Forge lists steps in plan order and expands failed, running, or retried steps. When stdout is piped without `--json`, Forge uses the detailed plain-text format.
- For a step with `each`, Forge counts the parts by status and expands only the parts that started and have no valid result. `--json` has every part under `steps.<step>.parts`.
- For a step that used [Modal Secrets](https://docs.mivern.ai/forge/guides/run-on-modal#give-a-step-an-api-key-or-token), Forge prints the Modal Secret names under the step (or the names its parts received for `each`) and stores them in each attempt's `request.secrets` in `--json`. Forge never has values to show.
- Carried steps show `carried from run <id>` under the step in both summary and `--all` output, with no attempts of their own. In `--json`, the saved plan records the carry choice and reason under `plan.steps.<step>.carried`.
- A step with `each` whose parts were carried prints their count, such as `3 parts carried from run first`. In `--json`, `plan.steps.<step>.carried_parts` holds one record per earlier code and environment with the run, reason and saved results.
- If a crash left a SQLite journal in `--workspace`, the first read needs write access to recover it. See [Inspect a run](https://docs.mivern.ai/forge/guides/inspect-a-run) for how interrupted runs appear.
