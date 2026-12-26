---
title: forge cancel
description: Request cancellation of a local or Modal run and wait until active work stops.
---

Record a cancellation request for a saved run, wait until active local or Modal work stops, and print the run's final status.

```bash
forge cancel <run> [--workspace DIR]
```

## Arguments and options

| Argument or option | Description |
| --- | --- |
| `<run>` | Saved run ID in the workspace. |
| `--workspace DIR` | Folder with the saved run state. |

The default for `--workspace` is `.forge`.

This command also accepts the [general options](https://docs.mivern.ai/forge/reference/cli#general-options).

## Examples

Cancel a run in the default workspace (or check a run that already finished):

```bash
forge cancel first
```

Output on stdout:

```text
first  succeeded
```

When the run is still active and stops on the request, stdout prints `<run>  cancelled` once all active attempts settle.

## Exit codes and option rules

| Exit code | Meaning |
| --- | --- |
| `0` | The run ended with status `cancelled`, or was already finished and kept its recorded status. |
| `1` | Missing workspace, unknown run ID, an older Forge is running in an unconverted workspace, or a Modal job still reports active 10 minutes after cancellation was requested. |
| `2` | CLI usage error. |
| `130` | Ctrl-C stopped the wait. The cancel request remains saved in the workspace so the next Forge process acts on it. |

- Steps with a compute request (and any child processes they spawned) stop immediately. In-process steps stop at their next cancellation check (`current_task_context().check_cancelled()`). See [Reuse and recovery](https://docs.mivern.ai/forge/concepts/reuse-and-recovery#cancellation-and-current-limits).
- If `<run>` is interrupted while another run holds the workspace lock, `forge cancel` may wait until the active step of that run ends.
- If a Modal job is still active after 10 minutes, `forge cancel` fails with exit `1` and names the job so you can inspect it in Modal or rerun `forge cancel`.
