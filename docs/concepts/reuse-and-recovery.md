---
title: Reuse and recovery
description: Understand cache policies, replay safety, explicit resume, step retries and cancellation rules.
---

Sharing a finished result and repeating a failed step carry different risks. A `cache="reuse"` step shares verified results across runs in the same workspace, while `cache="never"` keeps them inside one run. A `replay_safe=True` step lets Forge run a fresh attempt automatically after a failure or interruption, while `replay_safe=False` stops until you approve one. Training steps default to `replay_safe=False` so Forge never silently burns GPU budget or repeats side effects twice.

| Operation | Default `cache` | Default `replay_safe` |
| --- | --- | --- |
| Plain Python function | `never` | `False` |
| `FilesAdapter` and `HubAdapter` | `reuse` | `True` |
| `PandasAdapter` and `ParquetAdapter` | `reuse` | `True` |
| `SentenceTransformersAdapter` | `never` | `False` |
| Generated dataset describe and validate steps | `reuse` | `True` |

## A step failed

Suppose you set `replay_safe: false` on `doubled` in the [YAML quickstart](https://docs.mivern.ai/forge/getting-started/quickstart-yaml), and it crashes during run `r1`. `sum` keeps its result, `doubled` fails, and `forge run` exits with code `1`.

Rerunning `r1` without `--resume` stops immediately with `Run needs an explicit pipeline resume` so you never continue a failed run by mistake. Passing `--resume` reuses `sum` and stops before repeating `doubled`:

```bash
forge run quickstart.yaml --workspace rec-runs --run-id r1 --resume
```

```text
forge: 19:47:51 Run r1 of pipeline quickstart, 2 steps
forge: 19:47:51 ✓ sum      reused    verified result of this run
forge: 19:47:51 ✗ Run r1 failed in 0.02s, 1 step reused
forge: Step doubled: No verified output. This step does not permit replay without explicit approval
forge: If it is safe to run the step again, approve one more attempt with: forge retry r1 doubled --workspace rec-runs
```

When repeating `doubled` is safe, approve one replacement attempt with `forge retry` (or `Pipeline.retry` in Python):

```bash
forge retry r1 doubled --workspace rec-runs
```

```text
forge: 19:47:53 Run r1 of pipeline quickstart, 2 steps
forge: 19:47:53 ✓ sum      reused    verified result of this run
forge: 19:47:53 ! doubled  retrying  One more attempt approved
forge: 19:47:53 · doubled  started   in this process
forge: 19:47:53 ✓ doubled  done      in 0.02s
forge: 19:47:53 ✓ Run r1 succeeded in 0.05s, 1 step reused and 1 done
```

If you fixed step code instead of a transient glitch, the plan changed. Start a new `run_id` in the same workspace to reuse unchanged `cache="reuse"` steps from `r1`.

Sometimes you edit a finished step in a way that cannot alter its result, such as fixing a typo in a log message. You can carry that result into a new run with `--carry` instead of running the step again. Forge previews what changed, checks the saved files, and records your reason with the run. For a step with `each`, you can carry the finished parts even from a failed or interrupted run, and Forge runs only the remaining parts. See [Carry a finished result into a new run](https://docs.mivern.ai/forge/guides/carry-a-result).

For compute steps with `replay_safe=True`, Forge performs up to 2 automatic retries for local and Modal steps, and at most 1 automatic retry for Vast.ai steps, after machine or helper failures. Code errors, out-of-memory kills, timeouts, and cancellations never retry automatically.

## The machine stopped or you pressed Ctrl-C

Pressing Ctrl-C exits with code `130` and prints the `--resume` command. Because Forge exited before recording a final state, `forge status` shows the run as interrupted:

```text
Run stop1  ! interrupted
  STEP     STATUS
  sum      ✓ succeeded
  doubled  ! interrupted
```

For a compute step, Ctrl-C also stops its child processes. If Forge itself was killed, the next `forge run` or `forge retry` cleans up leftover compute processes first. If Forge cannot tell whether an earlier attempt finished cleanly, `forge retry` asks for confirmation (`--yes` without a terminal, or `confirmed=True` in Python).

Reopening a `succeeded` run needs no `--resume`. Forge checks every saved artifact and reuses what passes.

## You deleted or changed a file

If a saved output file is missing or edited when you reattach, Forge catches the mismatch:

- With `replay_safe=True`, Forge marks the output `invalid` and uses another cached match or runs a fresh attempt.
- With `replay_safe=False`, Forge marks the step `invalid`, exits with code `1`, and waits for `forge retry`.

If an external store is unmounted or unreadable, Forge leaves saved state alone until the store returns.

## Cancellation and current limits

Run `forge cancel RUN` to stop a local, Modal, or Vast.ai run. It records the request, waits for active work to stop, and exits `0`. On an interrupted run with no live controller, it settles the run as `cancelled` right away. There is no public `Pipeline.cancel()` method yet.

Compute steps stop immediately on `forge cancel`, `max_duration`, or another step's failure. In-process steps stop between steps or at `current_task_context().check_cancelled()`. A cancelled `forge run` keeps earlier verified outputs and exits with code `3`.

## A job is on Modal or Vast.ai

Rerun with the same pipeline, workspace, `run_id`, `--profile FILE`, `--resume`, and the matching approval flag (`--allow-modal` for Modal, `--allow-vast` for Vast.ai). Forge checks recorded remote jobs before launching new work and marks unsettled jobs as `unresolved` so you can decide whether to run `forge retry`. Automatic retries on Modal and recovery from a real preemption are verified only against a stand-in. See [Run a step on Modal](https://docs.mivern.ai/forge/guides/run-on-modal) and [Run a step on Vast.ai](https://docs.mivern.ai/forge/guides/run-on-vast).

For specific error messages, see [Troubleshoot Forge](https://docs.mivern.ai/forge/troubleshooting). For the formal fault model, see [the maintainer guarantees design](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/guarantees.md). Next, read [Datasets](https://docs.mivern.ai/forge/concepts/datasets) to see how Forge checks tabular data before training.
