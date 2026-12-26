---
title: forge logs
description: Read saved run events or follow live output from a local compute step, Modal job or Vast.ai machine.
---

Read saved lifecycle events for a run, or inspect and follow captured stdout and stderr from a local compute step, Modal job, or Vast.ai machine.

```bash
forge logs <run> [--workspace DIR] [--json] [--step STEP] [--part N] [--output] [--follow] [--after SEQUENCE] [--limit LIMIT] [--profile FILE] [--allow-modal] [--allow-vast]
```

## Arguments and options

| Argument or option | Description |
| --- | --- |
| `<run>` | Saved run ID in the workspace. |
| `--workspace DIR` | Folder with the saved run state. |
| `--json` | Print events as a single sorted JSON array. Cannot be used with `--output` or `--follow`. |
| `--step STEP` | Filter events to `STEP`, or choose the step whose captured output `--output` shows. |
| `--part N` | Select one part of a step with `each`. `N` is its position in the list, from `0`. Requires `--step`. |
| `--output` | Show what the newest attempt of `--step` printed. Requires `--step`. |
| `--follow` | Keep streaming new events until the run ends, or step output until the watched attempt ends. |
| `--after SEQUENCE` | Show only events with a sequence number greater than `SEQUENCE` (defaults to `0`, not negative). Cannot be used with `--output`. |
| `--limit LIMIT` | Maximum number of events to list (defaults to `100`, at least 1). Cannot be used with `--output` or `--follow`. |
| `--profile FILE` | YAML profile of the remote artifact store. Requires `--output`, and `--allow-modal` or `--allow-vast`. |
| `--allow-modal` | Allow reading Modal logs and Volume `log.txt`. Requires `--profile` and `--output`. |
| `--allow-vast` | Allow reading the output of a Vast.ai step from its R2 bucket. Requires `--profile` and `--output`. |

The default for `--workspace` is `.forge`.

This command also accepts the [general options](https://docs.mivern.ai/forge/reference/cli#general-options).

## Examples

Read saved events for step `sum` in run `first` from a copy of `examples/getting-started/`:

```bash
forge logs first --step sum
```

Output (tab-separated sequence, UTC timestamp, step, event, and detail):

```text
2	2026-12-26T00:47:31.414736+00:00	sum	started	2cb9df5e84ac4789bfe914330302acad
3	2026-12-26T00:47:31.428346+00:00	sum	succeeded	2cb9df5e84ac4789bfe914330302acad
```

Read the captured output of a local compute step `model` in run `train-1` from a copy of `examples/how-to/save-checkpoints/` (middle traceback frames omitted):

```bash
forge logs train-1 --step model --output
```

```text
Training starts after step 0
Traceback (most recent call last):
  ...
RuntimeError: Waiting for ready.txt
forge: Saved checkpoint attempts/0a4c89b437b849408269c08e5487f1b5/gen-e09ac2addffd/checkpoints/step-50
```

Read the events of part `1` of step `clean`, in a run `one` of `examples/how-to/run-a-step-for-each-file/` in which `b.txt` was empty:

```bash
forge logs one --step clean --part 1
```

```text
6	2026-12-26T06:13:58.795902+00:00	clean:1	started	3f018a3e7664465584db2cf0e5c388d5
7	2026-12-26T06:13:58.808539+00:00	clean:1	failed	b.txt has no text
```

## Exit codes and option rules

| Exit code | Meaning |
| --- | --- |
| `0` | Events or output printed, or `--follow` finished when the run or attempt ended (even if it failed, was cancelled, or was interrupted). |
| `1` | Missing workspace, unknown run, step or part, missing `log.txt`, `--output` on an in-process step, or mismatched provider profile. With `--follow`, a missing `log.txt` gives a note and exit code `0`. |
| `2` | CLI usage error or incompatible option combination. |
| `130` | Ctrl-C stopped following. Any active step keeps running. |

Forge enforces these option rules at parse time (exit `2`):

- `--output` requires `--step STEP` and cannot combine with `--after`, `--limit`, or `--json`.
- `--part N` requires `--step STEP`.
- `--follow` cannot combine with `--limit` or `--json`.
- `--profile FILE` requires `--output` and the matching `--allow-modal` or `--allow-vast` flag.

Behavior details:

- In-process steps print directly to the terminal of `forge run` and save no `log.txt`, so `--output` exits `1` for them.
- Each part of a step with `each` has its own events and its own output. `--output` needs `--part` for such a step. Forge writes a part as `clean:17` in its output, but takes it only as `--step clean --part 17`.
- Equal values share the part at the first position. If you give a later position with the same value, Forge shows that first part and says so on stderr.
- For local compute steps, `--output` streams raw bytes in a pipe and strips terminal control sequences at a terminal.
- For a running Modal step, Forge polls the Modal function call log every 2 seconds. Lines delivered late by Modal can appear out of order. For a finished Modal step, Forge reads `log.txt` from the Modal Volume named in `--profile`. If a killed worker left no `log.txt`, Forge prints the `modal app logs` command for that call.
- For a running Vast.ai step, the worker uploads live output pieces to R2 every 10 seconds and `forge logs --output --follow` polls R2 every 5 seconds. For a finished Vast.ai step, Forge reads `log.txt` from the R2 bucket named in `--profile`. If a worker failed before saving `log.txt`, Forge prints the last lines and reason from `error.json` saved by the container supervisor.
- While a step runs on several nodes, its log has the lines of every node. Lines from nodes other than 0 start with a prefix such as `[node 1]`. After the step ends, Forge prints the log of node 0 and writes the Volume paths of the other logs to stderr.
- With `--output --follow`, watching ends when the watched attempt ends. If Forge started a newer attempt, stderr tells you to run the command again.
- To see why a step ran or reused a result instead of its logs, use [`forge explain`](https://docs.mivern.ai/forge/reference/cli/explain).
