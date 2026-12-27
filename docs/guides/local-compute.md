---
title: Run a step on a local GPU
description: Request local NVIDIA GPUs, host resource minimums and step time limits with Compute.
---

Heavy training code can hang, leak memory, or fight another step for the same GPU. Add a `compute` request so Forge checks host resources first and isolates the step in its own process. Forge also reserves NVIDIA GPUs and kills the process if its time limit expires.

## Run a local compute step in Python

From your [copy of the repository](https://docs.mivern.ai/forge/getting-started/install#get-the-examples), copy `examples/how-to/request-compute` to a working folder and run every command below from there. The first two examples run on any CPU machine.

[`examples/how-to/request-compute/fit.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/request-compute/fit.py)
```python
import os
from pathlib import Path

from mivern_forge import Compute, Pipeline, Step


def load() -> list[float]:
    return [1.0, 2.0, 3.0, 6.0]


def fit(values: list[float]) -> dict[str, float | str]:
    gpus = os.environ["CUDA_VISIBLE_DEVICES"] or "none"
    print(f"Fitting {len(values)} values, GPUs: {gpus}")
    return {"mean": sum(values) / len(values), "gpus": gpus}


def main() -> None:
    data = Step("data", load)
    model = Step(
        "model",
        fit,
        inputs={"values": data.output},
        compute=Compute(cpu=1, memory=256, max_duration="10m"),
    )
    pipeline = Pipeline("request-compute", [data, model], base_dir=Path(__file__).parent)
    print(pipeline.run("compute-runs")[model].value)


if __name__ == "__main__":
    main()
```

Run the script:

```bash
python fit.py
```

```text
Fitting 4 values, GPUs: none
{'mean': 3.0, 'gpus': 'none'}
```

`data` has no `compute` block, so it runs inside Forge. `model` sets `compute`, so Forge runs it in its own local process group. Because `model` asks for no GPUs, Forge clears `CUDA_VISIBLE_DEVICES`. If `max_duration` expires, Forge kills the processes of the step.

## Plan and run in YAML

[`examples/how-to/request-compute/fit.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/request-compute/fit.yaml)
```yaml
apiVersion: mivern.forge/v1
kind: Pipeline
name: request-compute
steps:
  data:
    operation: {python: ./fit.py:load}
  model:
    operation: {python: ./fit.py:fit}
    inputs: {values: step://data/result}
    compute: {cpu: 1, memory: 256, max_duration: 10m}
```

Check host resources without running any step, then run:

```bash
forge plan fit.yaml
forge run fit.yaml --run-id first
```

`forge plan` prints where the step will run on stderr (and plan JSON on stdout):

```text
forge: model runs on this machine in its own process (CPU only)
```

`forge run` streams step output live (timestamps and path vary):

```text
forge: 19:46:49 Run first of pipeline request-compute, 2 steps
forge: 19:46:49 · data   started   in this process
forge: 19:46:49 ✓ data   done      in 0.01s
forge: 19:46:49 · model  started   on this machine in its own process, at most 10m
Fitting 4 values, GPUs: none
forge: 19:46:52 ✓ model  done      in 2s
forge: 19:46:52 ✓ Run first succeeded in 2s, 2 steps done

Results of the last steps
  model  result  .forge/artifacts/attempts/d188f087fa6e470f956a59394adf314d/gen-832bd5f43f69/outputs/result
→ forge show first
```

## Request a local NVIDIA GPU

[`examples/how-to/request-compute/fit-gpu.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/request-compute/fit-gpu.yaml)
```yaml
apiVersion: mivern.forge/v1
kind: Pipeline
name: request-compute-gpu
executor: {type: local, concurrency: 2}
steps:
  data:
    operation: {python: ./fit.py:load}
  model:
    operation: {python: ./fit.py:fit}
    inputs: {values: step://data/result}
    compute: {gpus: 1, max_duration: 4h}
```

Plan and run on an NVIDIA GPU host with `nvidia-smi`:

```bash
forge plan fit-gpu.yaml
forge run fit-gpu.yaml
```

On a machine without NVIDIA GPUs, `forge plan` stops before running anything:

```text
forge: This machine cannot meet the compute request of each step:
  model  gpus: No GPUs are visible
```

On an NVIDIA host, Forge reserves a free GPU by UUID and sets `CUDA_VISIBLE_DEVICES`. Two steps in the same workspace never share a GPU. If every GPU is busy, a ready step waits, and wait time does not count against `max_duration`.

## Local compute options

| Field | Local effect |
| --- | --- |
| `cpu`, `memory`, `local_disk` | Host minimums checked at plan time (cores, MiB, free GiB). |
| `max_duration` | Kills the processes of the step when time expires (`s`, `m`, `h`, or `d`). |
| `gpus`, `device_type` | Reserves up to 8 NVIDIA GPUs. Set `device_type` on mixed hosts. |
| `precision` | Passed to the step in `FORGE_PRECISION`. |

Forge does not cap local CPU or RAM. It also starts one process per step, even when `gpus > 1`. Launch multi-GPU workers inside your step with `torchrun --nproc-per-node $FORGE_PROCS_PER_NODE` and the absolute path of your script. See [Environment variables](https://docs.mivern.ai/forge/reference/environment) for worker variables and [YAML schema](https://docs.mivern.ai/forge/reference/yaml-schema) for all `compute` fields.

When a step ends, Forge also kills every process that the step started and that still runs. That includes background processes of a step that succeeded. Forge finds them by the variable `FORGE_EXECUTION_KEY`, which child processes inherit. A program goes on only if it has a process group of its own and was started without this variable.

## Logs, failures, and limits

Forge streams step output live and saves it to `log.txt`. Run `forge show RUN` (add `--all` for passing steps) to inspect failure reasons, outcome classes, and log paths.

Automatic retries apply only to `infrastructure-failure` on `replay_safe: true` steps, with a cap of 2 per step locally and on Modal, or 1 per step on Vast.ai. Code errors, out-of-memory kills, and timeouts never retry on their own. Recover them with `forge run --resume` or `forge retry` (see [Reuse and recovery](https://docs.mivern.ai/forge/concepts/reuse-and-recovery)).

Local GPU discovery uses `nvidia-smi` and supports NVIDIA GPUs only, not Apple or AMD GPUs. See [Limits](https://docs.mivern.ai/forge/reference/limits) and [Troubleshoot Forge](https://docs.mivern.ai/forge/troubleshooting) for host errors.

To run the same `compute` block on a remote GPU instead, pass a profile as shown in [Run a step on Modal](https://docs.mivern.ai/forge/guides/run-on-modal) or [Run a step on Vast.ai](https://docs.mivern.ai/forge/guides/run-on-vast). To save training progress across timeouts, see [Save and resume checkpoints](https://docs.mivern.ai/forge/guides/checkpoints).
