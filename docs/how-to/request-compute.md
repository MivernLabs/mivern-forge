# Run a step on a GPU or with a time limit

Use this guide when a local step needs NVIDIA GPUs, minimum CPU, memory, or disk space, or a time limit. It shows how to declare a compute request in Python and YAML, check the machine before running, and inspect step logs and failures.

## Prerequisites

- Install the base Forge package by following [Installation](../getting-started/installation.md).
- Run the commands below from `examples/how-to/request-compute` with your virtual environment active.
- Step 3 requires an NVIDIA GPU and `nvidia-smi`. Steps 1 and 2 run without a GPU.

## Step 1. Run a step with a compute request in Python

Open [`examples/how-to/request-compute/fit.py`](../../examples/how-to/request-compute/fit.py):

```python title="examples/how-to/request-compute/fit.py"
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

Run the script from `examples/how-to/request-compute`:

```bash
python fit.py
```

The script prints the step log live and then prints the returned dictionary:

```text
Fitting 4 values, GPUs: none
{'gpus': 'none', 'mean': 3.0}
```

How Forge executes these two steps:

- `data` has no compute request and runs inside the Forge process.
- `model` declares `compute=Compute(cpu=1, memory=256, max_duration="10m")`, so Forge runs it on the same machine in its own Python process. Starting that process adds about a second on a laptop.
- `cpu` (cores), `memory` (MiB), and `local_disk` (GiB of free space) are lower limits that Forge checks at planning time. Forge does not cap or reserve them.
- `max_duration` stops the step and any processes it started once the limit expires.
- Because `model` does not ask for GPUs, Forge sets `CUDA_VISIBLE_DEVICES` to an empty string for that process.

## Step 2. Plan and run the YAML pipeline

Open [`examples/how-to/request-compute/fit.yaml`](../../examples/how-to/request-compute/fit.yaml):

```yaml title="examples/how-to/request-compute/fit.yaml"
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

Check whether the machine meets each compute request without running any step:

```bash
forge plan fit.yaml
```

`forge plan` prints `forge: model runs on this machine in its own process (CPU only)` on stderr and prints the compiled plan JSON on stdout.

Run the pipeline:

```bash
forge run fit.yaml
```

`forge run` prints `Fitting 4 values, GPUs: none` alongside the step progress on stderr. It shows the result path on stdout at a terminal. Pass `--json` for a JSON reference.

## Step 3. Request an NVIDIA GPU

Open [`examples/how-to/request-compute/fit-gpu.yaml`](../../examples/how-to/request-compute/fit-gpu.yaml):

```yaml title="examples/how-to/request-compute/fit-gpu.yaml"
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

Plan and run on a machine with an NVIDIA GPU:

```bash
forge plan fit-gpu.yaml
forge run fit-gpu.yaml
```

On a machine with an `h100`, `forge plan` prints `forge: model runs on this machine in its own process (1 h100 GPU)` on stderr. During `forge run`, Forge selects a free GPU, sets `CUDA_VISIBLE_DEVICES` to its UUID, and `fit` prints that UUID in place of `none`.

Key GPU behaviors:

- Omit `device_type` to use the GPU model on the machine. Set `device_type` when the machine has more than one GPU model.
- Set `precision` to pass its value to the step in `FORGE_PRECISION`. Forge does not change your training code.
- Inside one workspace, two steps never hold the same GPU at the same time. If every GPU is busy, a ready step waits, `forge logs` records a `waiting` event, and waiting time does not count against `max_duration`.
- Forge starts one process for the step, not one per GPU. A multi-GPU step starts its own launcher, such as `torchrun` with `--nproc-per-node $FORGE_PROCS_PER_NODE`. Forge also sets `FORGE_MAIN_ADDR`, `FORGE_MAIN_PORT`, `FORGE_WORLD_SIZE`, `FORGE_PROCS_PER_NODE`, `FORGE_NUM_NODES`, and `FORGE_NODE_RANK`.

See [Python API reference](../reference/python-api.md#compute) and [YAML schema reference](../reference/yaml-schema.md#stepsnamecompute) for all `Compute` fields, supported GPU models, and allowed precisions.

## Inspect logs and failures

Forge streams step output live to the terminal and saves it in `log.txt`. If the step fails, the step error from `forge run` includes `The step printed to <path of log.txt>`.

Run `forge show RUN` to see the log path, the failure reason and an outcome class
(`code-failure`, `timed-out`, `infrastructure-failure`, `cancelled`, `input-corrupt` or
`receipt-invalid`).
For a timed-out step, Forge lists its attempt under the step table. The block
includes the attempt ID, a line such as `✗ failed after 2s, timed-out`, the
reason `The local step reached max_duration` and the path to `log.txt`.
Use `forge show RUN --all` to include details of successful attempts.

Forge automatically starts a new attempt only when a step has a compute request, sets `replay_safe: true`, and ends with `infrastructure-failure` (the machine or a Forge helper process failed, not the step code). Each step gets at most 2 automatic attempts in one run, and this limit has no setting. Forge records a `retrying` event in `forge logs` for each automatic attempt.

A failure of the step code, a timeout, or a cancel gets no automatic attempt. A step killed by a signal, for example when it runs out of memory, counts as `code-failure` and gets no automatic attempt. To run a failed step again later, use `forge run --resume` when `replay_safe: true`, or approve one more attempt with `forge retry RUN STEP`.

## Common errors

### Machine cannot meet the compute request

Running `forge plan fit-gpu.yaml` on a machine without NVIDIA GPUs exits with code `1` and prints one line per missing requirement:

```text
forge: This machine cannot meet the compute request of each step:
  model  gpus: No GPUs are visible
```

Run the pipeline on a machine that satisfies the request, or adjust the `compute` fields.

### Nested or private step function

The step process loads the step function from its `.py` file by name. Define it at the top level of a `.py` file with a public name (no leading underscore). A function defined inside another function fails with:

```text
Step function main.<locals>.f has a compute request, so a new Python process loads it from its file by name. Define it at the top level of a .py file, under a public name that nothing else replaces.
```

### Custom adapter without a declaration

The step process builds a custom adapter again from its `declaration()`. An adapter without that method fails with:

```text
MyAdapter has to define declaration(), because another process builds this adapter. Return {"python": "module:Class", "config": {...}}
```

Return the public class or factory and the arguments that create it. See [`Adapter`](../reference/python-api.md#adapter).

### Script runs the pipeline at import time

A script that calls `pipeline.run()` outside `if __name__ == "__main__":` runs again when the step process imports the file and fails with:

```text
The file of step s runs a pipeline while a new process loads it. Put that call under if __name__ == "__main__":
```

Put the `pipeline.run()` call inside an `if __name__ == "__main__":` block.

### Changed global state or edited code

The step process does not see global state that your script changed before `pipeline.run()`. Pass values through `inputs`. If a source file of the step or an installed package changes after planning, the step fails instead of running old or mixed code.

### Registered operation without a registry

A registered operation with `compute` works only in YAML with a top-level `registry`.

## Limits

Compute requests run on the local machine by default and require NVIDIA GPUs for `gpus`. Apple GPUs and AMD GPUs are not supported. To run the steps with a request on Modal instead, pass a [profile](../reference/cli.md#run-steps-at-a-provider) as shown in [Run a step on a Modal GPU](run-a-step-on-modal.md). See [Limits](../reference/limits.md#compute-requests) for GPU caps, multi-workspace isolation, concurrency slots, and process cleanup rules.

## Related pages

- [Save and resume checkpoints](save-checkpoints.md)
- [Run a step on a Modal GPU](run-a-step-on-modal.md)
- [Python API reference](../reference/python-api.md#compute)
- [YAML schema reference](../reference/yaml-schema.md#stepsnamecompute)
- [Identity](../concepts/identity.md)
- [Reuse and recovery](../concepts/reuse-and-recovery.md)
- [Limits](../reference/limits.md#compute-requests)
