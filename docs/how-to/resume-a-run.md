# Resume a failed or interrupted local run

Use this guide when a local run fails or stops on `SIGINT` and you want to recover without repeating verified upstream steps. It shows when `--resume` replays a failed step, when Forge refuses replay, and how an interrupted `running` state behaves.

## Prerequisites

- Install the base Forge package by following [Installation](../getting-started/installation.md).
- Keep the step source code, Python environment, inputs, and compiled plan unchanged when resuming an existing `run_id`.
- Run the commands below from `examples/how-to/resume-a-run` with your virtual environment active.

## Step 1. Inspect the fixture functions and pipelines

[`examples/how-to/resume-a-run/recovery.py`](../../examples/how-to/resume-a-run/recovery.py) defines two steps where `ready.txt` gates when `double` can return without changing the successful output value:

```python title="examples/how-to/resume-a-run/recovery.py"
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

[`examples/how-to/resume-a-run/retry.yaml`](../../examples/how-to/resume-a-run/retry.yaml) marks `double` as `replay_safe: true`:

```yaml title="examples/how-to/resume-a-run/retry.yaml"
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

[`examples/how-to/resume-a-run/blocked.yaml`](../../examples/how-to/resume-a-run/blocked.yaml) marks `double` as `replay_safe: false`:

```yaml title="examples/how-to/resume-a-run/blocked.yaml"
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

## Step 2. Fail and resume a replay-safe step

Start in a fresh directory without `ready.txt` and run `retry.yaml`:

```bash
forge run retry.yaml --workspace retry-runs --run-id first
```

The command exits with status `1`. Its stderr includes:

```text
Preparing input
forge: Step double failed. ValueError: Waiting for ready.txt
```

Create `ready.txt`:

```bash
printf 'ready\n' > ready.txt
```

Run the exact same command without `--resume`:

```bash
forge run retry.yaml --workspace retry-runs --run-id first
```

Forge refuses to resume implicitly, exits with status `1`, and prints on stderr:

```text
forge: Run needs an explicit pipeline resume
```

Pass `--resume` to continue run `first`:

```bash
forge run retry.yaml --workspace retry-runs --run-id first --resume
```

Forge writes `Doubling input` on stderr and prints JSON on stdout with `"status": "succeeded"` and the output reference at `outputs.double.result.path`. Set `RESULT_PATH` to that reference path and read `retry-runs/artifacts/<path>/payload/value.json` to see `12`:

```bash
cat "retry-runs/artifacts/$RESULT_PATH/payload/value.json"
```

Forge reuses the verified `prepare` output owned by `first` even though `prepare` defaults to `cache: never`.

Running `forge run retry.yaml --workspace retry-runs --run-id first` again succeeds with empty stderr because Forge reattaches to the completed run.

In Python, call `Pipeline.run(workspace, run_id="first", resume=True)` and mark steps that can safely retry with `Step(..., replay_safe=True)`. Use `replay_safe=True` only when repeating work after a partial or failed attempt is safe. `replay_safe` allows replacement attempts when verified owned outputs are missing, while `cache="reuse"` controls cross-run shared hits in the same workspace. The default local pipeline provides no checkpoint publisher, and `resume=True` does not restore optimizer state.

## Step 3. Recover when a failed step is not replay-safe

Delete `ready.txt` and run `blocked.yaml` in a fresh workspace:

```bash
rm -f ready.txt
forge run blocked.yaml --workspace blocked-runs --run-id first
```

The command exits with status `1` and prints `forge: Step double failed. ValueError: Waiting for ready.txt` on stderr. Create `ready.txt` and attempt `--resume`:

```bash
printf 'ready\n' > ready.txt
forge run blocked.yaml --workspace blocked-runs --run-id first --resume
```

Forge exits with status `1` and prints on stderr:

```text
forge: Step double: No verified output/checkpoint; operation does not permit replay
forge: If it is safe to run the step again, approve one more attempt with: forge retry first double --workspace blocked-runs
```

If you check that running `double` again is safe, approve one more attempt and finish run `first`:

```bash
forge retry first double --workspace blocked-runs
```

Forge finds `blocked.yaml` from the saved run, keeps the verified `prepare` output, and runs `double` once more. It writes `Doubling input` on stderr, prints result JSON on stdout with `"status": "succeeded"`, and writes `12` to `blocked-runs/artifacts/<path>/payload/value.json`. In Python, call `Pipeline.retry("double", "blocked-runs", run_id="first")`.

To start over instead of continuing run `first`, run under a new run ID without `--resume`:

```bash
forge run blocked.yaml --workspace blocked-runs --run-id second
```

Forge runs both `prepare` and `double`, writes `Preparing input` and `Doubling input` on stderr, and writes `12` to `blocked-runs/artifacts/<path>/payload/value.json`.

## Step 4. Recover after a `SIGINT` interruption

Use a separate `interrupt-runs` workspace, write `interrupt` to `ready.txt`, and run `retry.yaml`:

```bash
printf 'interrupt\n' > ready.txt
forge run retry.yaml --workspace interrupt-runs --run-id first
```

The fixture sends `SIGINT` to itself during `double`. The command exits `130` without a traceback. It prints `forge: Run first interrupted. To resume:` and a command with absolute paths on stderr. The run and the `double` task remain `running` in `interrupt-runs/control.sqlite`.

Replace `ready.txt` with `ready` and paste the resume command Forge printed. From the example directory, the following command does the same thing:

```bash
printf 'ready\n' > ready.txt
forge run retry.yaml --workspace interrupt-runs --run-id first --resume
```

Forge replays the replay-safe `double` step, writes `Doubling input` on stderr, and writes `12` to `interrupt-runs/artifacts/<path>/payload/value.json`.

If an interrupted step is not replay-safe, Forge names it in the interruption message, warns that resume will refuse to replay it without verified outputs or a checkpoint, and notes that `forge retry` approves one more attempt of a step. Run `forge retry RUN STEP` to continue the interrupted run when repeating the step is safe, or use a new run ID to start over.

## Common errors

Try each error below in a fresh copy of `examples/how-to/resume-a-run`, or undo the edit before trying the next one.

### Resuming without existing local state

Passing `--resume` against a fresh workspace that has no `control.sqlite` exits with status `1` and prints on stderr:

```text
forge: Cannot resume a run without existing local state
```

Omit `--resume` to start a new run, or point `--workspace` to the existing workspace directory.

### Resuming after changing the plan

Editing `retry.yaml` (for example changing `cache: never` to `cache: reuse`) and running `--resume` with the old `run_id` exits with status `1` and prints on stderr:

```text
forge: Run ID already belongs to a different semantic plan; use a new run ID
```

Revert the edit to resume the existing run, or choose a new `--run-id`.

## Limits

See [Limits](../reference/limits.md) for all local cancellation, replay, and checkpoint bounds.

## Related pages

- [Reuse and recovery](../concepts/reuse-and-recovery.md)
- [Identity](../concepts/identity.md)
- [CLI reference](../reference/cli.md)
- [Limits](../reference/limits.md)
