---
title: Resume or retry a run
description: Recover failed or interrupted runs with --resume and approve replacement attempts with forge retry.
---

When a late step fails or stops on Ctrl-C, you want to recover without repeating the finished steps before it. Forge keeps every verified upstream result in the run. Use `--resume` for steps marked safe to replay, or `forge retry` to approve one more attempt when replay is blocked.

If you change code to fix the failure, start a new run. It takes over only the finished steps that have `cache="reuse"`. To keep a finished step whose code also changed, see [Carry a finished result into a new run](https://docs.mivern.ai/forge/guides/carry-a-result).

## Set up the example

From your [copy of the repository](https://docs.mivern.ai/forge/getting-started/install#get-the-examples), copy `examples/how-to/resume-a-run` to a working folder and run every command below from there. Keep code, inputs, and packages unchanged while recovering a run.

[`examples/how-to/resume-a-run/recovery.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/resume-a-run/recovery.py)
```python
import signal
from pathlib import Path


def prepare() -> int:
    print("Preparing input")
    return 6


def double(value: int) -> int:
    readiness = Path("ready.txt")
    if not readiness.is_file():
        raise ValueError("Waiting for ready.txt")
    if readiness.read_text(encoding="utf-8").strip() == "interrupt":
        signal.raise_signal(signal.SIGINT)
    print("Doubling input")
    return value * 2
```

[`examples/how-to/resume-a-run/retry.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/resume-a-run/retry.yaml)
```yaml
apiVersion: mivern.forge/v1
kind: Pipeline
name: retry-locally
steps:
  prepare:
    operation: {python: ./recovery.py:prepare}
  double:
    operation: {python: ./recovery.py:double}
    inputs: {value: step://prepare/result}
    cache: never
    replay_safe: true
```

[`examples/how-to/resume-a-run/blocked.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/resume-a-run/blocked.yaml)
```yaml
apiVersion: mivern.forge/v1
kind: Pipeline
name: blocked-locally
steps:
  prepare:
    operation: {python: ./recovery.py:prepare}
  double:
    operation: {python: ./recovery.py:double}
    inputs: {value: step://prepare/result}
    cache: never
    replay_safe: false
```

## Resume a replay-safe step

Run `retry.yaml` without `ready.txt`:

```bash
forge run retry.yaml --workspace retry-runs --run-id first
```

`prepare` finishes, then `double` fails and exits with code 1 (timestamps vary):

```text
forge: 19:47:38 Run first of pipeline retry-locally, 2 steps
forge: 19:47:38 · prepare  started   in this process
Preparing input
forge: 19:47:38 ✓ prepare  done      in 0.01s
forge: 19:47:38 · double   started   in this process
forge: 19:47:38 ✗ double   failed    after 0.01s
forge: 19:47:38 ✗ Run first failed in 0.03s, 1 step done
forge: Step double failed. ValueError: Waiting for ready.txt
```

Create `ready.txt` and try the same command again without `--resume`:

```bash
printf 'ready\n' > ready.txt
forge run retry.yaml --workspace retry-runs --run-id first
```

```text
forge: Run needs an explicit pipeline resume
```

Forge never replays a failed run silently. Pass `--resume` to continue run `first`:

```bash
forge run retry.yaml --workspace retry-runs --run-id first --resume
```

```text
forge: 19:47:43 Run first of pipeline retry-locally, 2 steps
forge: 19:47:43 ✓ prepare  reused    verified result of this run
forge: 19:47:43 · double   started   in this process
Doubling input
forge: 19:47:43 ✓ double   done      in 0.03s
forge: 19:47:43 ✓ Run first succeeded in 0.06s, 1 step reused and 1 done

Results of the last steps
  double  result  retry-runs/artifacts/attempts/4d7c90b4ada64e15862d376377e76c29/result
→ forge show first --workspace retry-runs
```

`prepare` is reused inside `first` even though it defaults to `cache: never`. In Python, call `Pipeline.run(workspace, run_id="first", resume=True)`.

## Approve a retry when replay is blocked

By default, steps set `replay_safe: false` so Forge will not repeat work with side effects without asking. Delete `ready.txt`, run `blocked.yaml`, create `ready.txt`, and try `--resume`:

```bash
rm -f ready.txt
forge run blocked.yaml --workspace blocked-runs --run-id first
printf 'ready\n' > ready.txt
forge run blocked.yaml --workspace blocked-runs --run-id first --resume
```

```text
forge: Step double: No verified output. This step does not permit replay without explicit approval
forge: If it is safe to run the step again, approve one more attempt with: forge retry first double --workspace blocked-runs
```

Once you confirm repeating `double` is safe, approve one more attempt:

```bash
forge retry first double --workspace blocked-runs
```

```text
forge: 19:47:48 Run first of pipeline blocked-locally, 2 steps
forge: 19:47:48 ✓ prepare  reused    verified result of this run
forge: 19:47:48 ! double   retrying  One more attempt approved
forge: 19:47:48 · double   started   in this process
Doubling input
forge: 19:47:48 ✓ double   done      in 0.01s
forge: 19:47:48 ✓ Run first succeeded in 0.18s, 1 step reused and 1 done
```

Forge reloads the saved pipeline, keeps `prepare`, and runs `double` once more. In Python, call `Pipeline.retry("double", "blocked-runs", run_id="first")`. To start fresh instead, choose a new run ID without `--resume`.

## Recover after Ctrl-C (`SIGINT`)

Write `interrupt` to `ready.txt` so the example sends `SIGINT` to itself:

```bash
printf 'interrupt\n' > ready.txt
forge run retry.yaml --workspace interrupt-runs --run-id first
```

Forge exits with code 130 and prints the exact resume command (path shortened):

```text
forge: Run first interrupted. To resume:
forge run .../retry.yaml --workspace .../interrupt-runs --run-id first --resume
```

Replace `ready.txt` and resume:

```bash
printf 'ready\n' > ready.txt
forge run retry.yaml --workspace interrupt-runs --run-id first --resume
```

Forge keeps `prepare` and reruns `double`. If an interrupted step has `replay_safe: false`, Forge names it in the exit message so you can approve it with `forge retry`.

## Choices and problems

`--resume` starts a failed step over from the beginning unless that step saves checkpoints. See [Save and resume checkpoints](https://docs.mivern.ai/forge/guides/checkpoints) to resume mid-training.

For a remote run on Modal or Vast.ai, Ctrl-C stops local Forge while the remote job keeps running and billing. Pass `--profile FILE` with `--allow-modal` or `--allow-vast` when resuming or retrying, or run `forge cancel` to stop the remote job. See [Run a step on Modal](https://docs.mivern.ai/forge/guides/run-on-modal) and [Run a step on Vast.ai](https://docs.mivern.ai/forge/guides/run-on-vast).

See [Reuse and recovery](https://docs.mivern.ai/forge/concepts/reuse-and-recovery) for `cache` and `replay_safe` rules, [Identity](https://docs.mivern.ai/forge/concepts/identity) for why code edits need a new run ID, and [Troubleshoot Forge](https://docs.mivern.ai/forge/troubleshooting) for resume errors.
