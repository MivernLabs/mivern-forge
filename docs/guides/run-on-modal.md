---
title: Run a step on Modal
description: Configure a Modal compute profile and Volume v2 to run GPU steps remotely while keeping run state local.
---

You do not need Modal to use Forge. By default, every step runs on your laptop or local workstation. When a step needs a cloud GPU, pass a Modal profile to send only `compute` steps to Modal while keeping state and other steps local.

Live Modal runs have verified CPU, T4 and A10 steps, `forge retry` from a checkpoint, `forge cancel`, and a resume after Forge was killed. Automatic retries and recovery from a real preemption are verified against a stubbed Modal server only.

## Set up Modal, an image, and a Volume

Install the `modal` extra, sign in with `modal setup`, and create a version 2 Volume:

```bash
uv pip install "mivern-forge[modal]"
modal setup
modal volume create --version=2 my-forge-files
```

Never delete and recreate a Volume under the same name while runs refer to it. Forge tracks the Volume ID and treats a recreated Volume as different storage.

Every remote step runs in a Linux `amd64` image. For public wheels, [build the image on Modal from your uv project](https://docs.mivern.ai/forge/guides/build-a-modal-image). For custom system packages or a private index, [build and pin a registry image](https://docs.mivern.ai/forge/guides/build-a-gpu-image). Forge ships itself and your step files with each job. When you supply a registry image, it needs:

- A digest pin (`@sha256:` plus 64 lowercase hex digits).
- Python 3.11 or later, Pydantic, PyYAML, and your step's third-party packages.
- `python` and `pip` on `PATH` (Modal requires both).
- An `ENTRYPOINT` that ends with `exec "$@"`, if one is set.

For a private registry, name a Modal Secret with pull credentials in `registry_secret`. Modal uses it only to pull the image, and the step does not get it. Forge uploads inputs from your machine and cannot read files already placed on a Volume as step inputs.

## Write the pipeline and profile

From your [copy of the repository](https://docs.mivern.ai/forge/getting-started/install#get-the-examples), copy `examples/how-to/run-a-step-on-modal` to a working folder and run every command below from there.

[`examples/how-to/run-a-step-on-modal/train.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/run-a-step-on-modal/train.py)
```python
import os


def load() -> list[float]:
    return [1.0, 2.0, 3.0, 6.0]


def fit(values: list[float]) -> dict[str, float | str]:
    gpus = os.environ["CUDA_VISIBLE_DEVICES"] or "none"
    precision = os.environ.get("FORGE_PRECISION") or "default"
    print(f"Fitting {len(values)} values on {gpus} ({precision})")
    return {"mean": sum(values) / len(values), "gpus": gpus, "precision": precision}


def report(model: dict[str, float | str]) -> str:
    return f"mean={model['mean']} gpus={model['gpus']} precision={model['precision']}"
```

[`examples/how-to/run-a-step-on-modal/train.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/run-a-step-on-modal/train.yaml)
```yaml
apiVersion: mivern.forge/v1
kind: Pipeline
name: modal-step-train
steps:
  data:
    operation: {python: ./train.py:load}
  model:
    operation: {python: ./train.py:fit}
    inputs: {values: step://data/result}
    compute: {gpus: 1, device_type: h100, precision: bf16, max_duration: 30m}
  summary:
    operation: {python: ./train.py:report}
    inputs: {model: step://model/result}
```

[`examples/how-to/run-a-step-on-modal/modal.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/run-a-step-on-modal/modal.yaml)
```yaml
provider: modal
volume: my-forge-files
image: example.invalid/train@sha256:0000000000000000000000000000000000000000000000000000000000000000
max_queue_time: 1h
```

`data` and `summary` omit `compute` and stay local. `model` requests a GPU with an exact `device_type` and `max_duration`, so it runs on Modal. See [YAML schema](https://docs.mivern.ai/forge/reference/yaml-schema) for all profile fields and allowed GPU models.

## Plan offline before spending money

Plan with `--profile` first. It validates the pipeline and profile locally, makes no network calls, and costs nothing:

```bash
forge plan train.yaml --profile modal.yaml
```

```text
forge: model runs on Modal, with its files in Volume my-forge-files (1 h100 GPU)
forge: Note for step model. A Modal preemption may end this step with replay-refused.
forge: Forge uploads input values of model to the Volume, unless it is there
forge: Forge downloads input model of summary from the Volume
```

Plan with the same `--workspace` you will use for the run. Forge refuses an absolute path inside the workspace for a Modal step and warns when a literal step input matches a file or folder on your machine. To send local data, [read it with FilesAdapter](https://docs.mivern.ai/forge/guides/files-and-models#track-local-inputs) in a step without `compute` and pass its saved result to the remote step.

Running without `--allow-modal` stops before contacting Modal and exits with code 1:

```bash
forge run train.yaml --profile modal.yaml
```

```text
forge: With the profile modal.yaml, steps run on Modal and cost money. Add --allow-modal to allow that
```

## Run and watch logs

Replace the placeholder `example.invalid` image in `modal.yaml` with a real digest-pinned image (such as `huggingface/trl@sha256:4dec08e6d80261199276434749ef4256016f34db9a2d594b1b1853d7fc246c90`). Then run with `--allow-modal`:

```bash
forge run train.yaml --profile modal.yaml --workspace modal-runs --run-id first --allow-modal
```

Forge runs `data` locally and uploads its output to your Volume. It launches a detached Modal job for `model`, polls until outputs verify, stops the app, downloads the output, and runs `summary` locally.

To follow live output from another terminal, run the command Forge prints under `sent`:

```bash
forge logs first --step model --output --follow --workspace modal-runs --profile modal.yaml --allow-modal
```

Omit `--follow` afterwards to read `log.txt` from the Volume. Anyone in your Modal workspace can read these logs, including exception tracebacks.

## Follow, interrupt and resume a run

Pressing Ctrl-C or closing your laptop stops local Forge (exit code 130), not the Modal container. The job keeps running and billing until it ends, hits its limit, or you cancel it. Reconnect with the printed command:

```bash
forge run train.yaml --workspace modal-runs --run-id first --resume --profile modal.yaml --allow-modal
```

You can edit `placement.region`, `volume` or `secrets` before resuming, because none of them changes step identity. Already-running jobs keep their original settings. Keep the same Volume if the step has checkpoints, because Forge looks for them only on the Volume of the new attempt.

## Stop a job with `forge cancel`

Stop the remote container and end billing:

```bash
forge cancel first --workspace modal-runs
```

Forge cancels the Modal call, stops the app, and waits until zero containers remain active. If containers stay active after 10 minutes, `forge cancel` exits with code 1 and prints the job IDs so you can check Modal or cancel again.

## Recover a failed or unsettled step with `forge retry`

If a step with `replay_safe: false` fails, times out, gets cancelled, or is preempted, inspect attempts and Modal job IDs first:

```bash
forge show first --workspace modal-runs --all
```

If an attempt shows `unresolved`, run `forge run ... --resume` once more to check for the job. Once you confirm no old job is still running and repeating is safe, approve one more attempt:

```bash
forge retry first model --workspace modal-runs --allow-modal
```

`forge retry` refuses to launch a duplicate while a prior job is active. For `unresolved` attempts, Forge warns that repeating can bill twice and prompts (pass `--yes` in scripts).

## Read the output on this machine

Remote outputs stay on the Modal Volume until fetched locally. You can read them in three ways:

- Add a local downstream step (like `summary`) so Forge downloads and verifies the files automatically.
- Run from Python with `load_profile("modal.yaml")` and read `result["model"].value` or `.path`.
- Copy the verified saved result into a new local folder with [`forge get`](https://docs.mivern.ai/forge/reference/cli/get).

  ```bash
  forge get first model --workspace modal-runs --profile modal.yaml --allow-modal --to model
  ```

## Give a step an API key or token

A step on Modal can log to a tracker or read a gated model with a [Modal Secret](https://modal.com/docs/guide/secrets). Modal puts the Modal Secret's variables into the container. Forge reads only the variable names and never a value. A [live run](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-secrets-run.md) covered this for steps on one machine. On several machines, it is tested against a stubbed Modal server only.

Create the Modal Secret once. With `-` as the value, `modal secret create` asks for Enter and opens an editor, so the key stays out of your shell history:

```bash
modal secret create wandb WANDB_API_KEY=-
```

If the profile sets `environment`, add `--env` with its name. Then list the Modal Secret in `modal.yaml`:

```yaml
provider: modal
volume: my-forge-files
image: example.invalid/train@sha256:0000000000000000000000000000000000000000000000000000000000000000
max_queue_time: 1h
secrets: [wandb]
```

The step finds each variable in its environment. In this example, the `wandb` package reads `WANDB_API_KEY` itself, and it has to be in your image. The example is not tested live:

```python
def fit(values: list[float]) -> dict[str, float | str]:
    import wandb

    gpus = os.environ["CUDA_VISIBLE_DEVICES"] or "none"
    precision = os.environ.get("FORGE_PRECISION") or "default"
    mean = sum(values) / len(values)
    with wandb.init(project="modal-step-train") as run:
        run.log({"mean": mean})
    return {"mean": mean, "gpus": gpus, "precision": precision}
```

`forge plan` lists the Modal Secrets of each Modal step without contacting Modal:

```bash
forge plan train.yaml --profile modal.yaml
```

```text
forge: model runs on Modal, with its files in Volume my-forge-files and with the Modal Secret wandb (1 h100 GPU)
forge: Note for step model. A Modal preemption may end this step with replay-refused.
forge: Forge uploads input values of model to the Volume, unless it is there
forge: Forge downloads input model of summary from the Volume
```

`forge show` lists the Modal Secrets that an attempt received.

### What step code can do with a value

Step code and any package it imports can read every value. Forge does not scan step outputs for Modal Secret values, so a value can end up in these places:

- Printed lines appear in `log.txt` on the Volume and in the Modal app logs.
- Exception messages containing the value appear in the log and in your workspace state.
- Values returned or written to a saved result or checkpoint stay in those files. A release built from that workspace can then contain them.

`forge release` flags only tokens with a [known prefix](https://docs.mivern.ai/forge/reference/limits#release-bundle-limits). Give each Modal Secret a key with only the permissions the step needs.

### Rules for Secrets

- Every step that runs with the profile receives every Modal Secret in `secrets`, on every node.
- Forge checks each Modal Secret once before uploading inputs for a new attempt. If one does not exist, the run fails before starting an attempt and prints the `modal secret create` command so you can create the Modal Secret and resume.
- Forge refuses a Modal Secret before upload if it has no variables, or if it sets a variable the worker needs, such as `PATH` or a name starting with `FORGE_`, `MODAL_`, or `PYTHON`. See [Variables from Modal Secrets](https://docs.mivern.ai/forge/reference/environment#variables-from-modal-secrets).
- Forge checks a Modal Secret only before upload. Forge does not recheck later edits, and a container that Modal restarts receives the updated values.
- Do not delete a Modal Secret while a job uses it. If Modal restarts the container, startup fails and Forge waits until the step deadline to stop the job.
- Forge does not check for duplicate variable names across Modal Secrets. In the live run, the last Modal Secret in the list won. Give each variable a unique name.
- Modal Secret names do not enter reuse keys. Changing the list or a value does not rerun finished steps.
- A running job keeps the Modal Secrets it started with, while a new attempt uses the current profile list.
- `HubAdapter` ignores tokens from a Modal Secret. See [Private or gated repositories](https://docs.mivern.ai/forge/guides/fetch-from-the-hub#private-or-gated-repositories).
- Vast.ai profiles have no `secrets`, because the machine belongs to another person.

## Train on several machines

A step can run on 2 to 32 Modal machines at once. Forge calls them nodes. Set `nodes` in `compute`, and start your own launcher in the step, such as `torchrun`.

A [live run](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-nodes-run.md) trained this example on two Modal nodes with 4 A10 GPUs each. It also covered a node that fails, a node that dies, a killed Forge process and `forge cancel`. More than two nodes, other GPU models and a real preemption are `unverified`.

Copy `examples/how-to/train-on-several-machines` to a working folder. It has a step that starts `torchrun`, and the training loop that `torchrun` runs.

[`examples/how-to/train-on-several-machines/train.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/train-on-several-machines/train.py)
```python
import json
import os
import subprocess
import sys
from pathlib import Path

from mivern_forge import FileExport, current_task_context


def load() -> list[float]:
    return [1.0, 2.0, 3.0, 6.0]


def fit(values: list[float], steps: int) -> FileExport:
    """Train on every node. Forge calls this once on each of them."""
    env = os.environ
    workdir = current_task_context().workdir
    data, model = workdir / "values.json", workdir / "model.pt"
    data.write_text(json.dumps(values), encoding="utf-8")
    launcher = [
        *(sys.executable, "-m", "torch.distributed.run"),
        f"--nnodes={env['FORGE_NUM_NODES']}",
        f"--node-rank={env['FORGE_NODE_RANK']}",
        f"--nproc-per-node={env['FORGE_PROCS_PER_NODE']}",
        f"--master-addr={env['FORGE_MAIN_ADDR']}",
        f"--master-port={env['FORGE_MAIN_PORT']}",
        "--run-path",  # Keeps the processes in the group that Forge stops.
    ]
    loop = str(Path(__file__).with_name("loop.py"))
    subprocess.run([*launcher, loop, str(data), str(model), str(steps)], check=True)
    # Only node 0 has the file, and Forge keeps only what node 0 returns.
    return FileExport(model)
```

[`examples/how-to/train-on-several-machines/loop.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/train-on-several-machines/loop.py)
```python
"""The training loop. torchrun starts one process of it for each GPU of each node."""

import json
import os
import sys
from pathlib import Path

import torch
import torch.distributed as dist
from torch.nn.parallel import DistributedDataParallel

from mivern_forge import complete_checkpoint


def main(data: Path, model_file: Path, steps: int) -> None:
    local_rank = int(os.environ["LOCAL_RANK"])
    device = torch.device("cuda", local_rank)
    torch.cuda.set_device(device)
    dist.init_process_group("nccl", device_id=device)
    rank, world_size = dist.get_rank(), dist.get_world_size()
    values = json.loads(data.read_text(encoding="utf-8"))
    target = torch.tensor([values[rank % len(values)]], device=device)

    model = DistributedDataParallel(torch.nn.Linear(1, 1, bias=False).to(device))
    optimizer = torch.optim.SGD(model.parameters(), lr=0.1)
    start = 0
    if resume := os.environ.get("FORGE_RESUME_DIR"):
        state = torch.load(Path(resume, f"rank-{rank}.pt"), map_location=device)
        model.module.load_state_dict(state["model"])
        optimizer.load_state_dict(state["optimizer"])
        start = state["step"]
    print(f"Process {rank} of {world_size} starts after step {start}")

    for step in range(start + 1, steps + 1):
        optimizer.zero_grad()
        loss = (model(torch.ones(1, device=device)) - target).square().mean()
        loss.backward()
        optimizer.step()
        if step % 50 == 0:
            state = {"model": model.module.state_dict(), "optimizer": optimizer.state_dict()}
            save({**state, "step": step}, rank, local_rank)

    if rank == 0:
        torch.save(model.module.state_dict(), model_file)
    dist.destroy_process_group()


def save(state: dict[str, object], rank: int, local_rank: int) -> None:
    """Write one file for each process, then complete the checkpoint once on each node."""
    folder = Path(os.environ["FORGE_CHECKPOINT_DIR"], f"step-{state['step']}")
    folder.mkdir(exist_ok=True)
    torch.save(state, folder / f"rank-{rank}.pt")
    dist.barrier()  # Every process on every node has written its file.
    if local_rank == 0:
        complete_checkpoint(folder)


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]), int(sys.argv[3]))
```

[`examples/how-to/train-on-several-machines/train.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/train-on-several-machines/train.yaml)
```yaml
apiVersion: mivern.forge/v1
kind: Pipeline
name: two-node-train
steps:
  data:
    operation: {python: ./train.py:load}
  model:
    operation: {python: ./train.py:fit}
    inputs: {values: step://data/result, steps: 100}
    # torchrun starts loop.py by its path, so Forge has to know the file.
    code_dependencies: [loop.py]
    # A repeat only writes a new result, and it goes on from the last checkpoint.
    replay_safe: true
    compute: {nodes: 2, gpus: 4, device_type: a10, max_duration: 1h}
```

[`examples/how-to/train-on-several-machines/modal.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/train-on-several-machines/modal.yaml)
```yaml
provider: modal
volume: my-forge-files
image: example.invalid/train@sha256:0000000000000000000000000000000000000000000000000000000000000000
max_queue_time: 1h
```

Set `image` in `modal.yaml` to the digest of an image with a CUDA build of PyTorch. With a CPU build, the example fails when it starts. [Build a GPU image from a lock file](https://docs.mivern.ai/forge/guides/build-a-gpu-image) shows how to check this first. Then plan the pipeline:

```bash
forge plan train.yaml --profile modal.yaml
```

```text
forge: model runs on Modal, with its files in Volume my-forge-files (2 nodes with 4 a10 GPUs each)
forge: Forge uploads input values of model to the Volume, unless it is there
```

### What to request

- `gpus` and every other amount in `compute` is for one node.
- `gpus` has to be the full GPU count of a node. That is `4` for `a10` and `8` for the other models. Modal [requires this](https://modal.com/docs/guide/multi-node-clusters).
- `rtx-pro-6000` and steps without a GPU run on one node only.
- Registered operations, training adapters and steps on your own machine run on one node only.
- Each node bills all its GPUs for the whole attempt. Two nodes with 4 GPUs cost as much as 8 GPUs. Modal also [limits the GPUs](https://modal.com/pricing) that an account can use at once, to 10 on the Starter plan and 50 on the Team plan.
- If a node fails before Forge starts on it, node 0 waits until the time limit of the step, and Modal bills the nodes that still run.
- The nodes use Modal's private network without RDMA.

### What the step gets

Forge calls the step function once on each node, with the same inputs. These [environment variables](https://docs.mivern.ai/forge/reference/environment) tell the nodes apart:

| Variable | Value in this example |
| --- | --- |
| `FORGE_NUM_NODES` | `2` |
| `FORGE_NODE_RANK` | `0` on the first node and `1` on the second |
| `FORGE_PROCS_PER_NODE` | `4` |
| `FORGE_WORLD_SIZE` | `8` |
| `FORGE_MAIN_ADDR`, `FORGE_MAIN_PORT` | The address and port of node 0 |
| `FORGE_NODE_ADDRS` | The addresses of all nodes in the order of their ranks, joined by commas |

The addresses are private IPv6 addresses. `torchrun` takes one as it is. In a URL such as `tcp://[ADDRESS]:PORT`, an IPv6 address needs the brackets.

Forge keeps only what the function returns on node 0. It ignores the return value of the other nodes, so they do not need the file. The step succeeds when the function has returned on every node. If it fails on one node, Forge ends the attempt on all of them, and the error names the node.

### Checkpoints of several nodes

Call `complete_checkpoint` once on every node, with the same folder name, after a barrier over all processes. The barrier makes sure that every process has written its files. A node without files of its own calls it too. Forge joins the files of all nodes into one checkpoint, and each node finds all of them in `FORGE_RESUME_DIR`.

If only node 0 calls `complete_checkpoint`, Forge saves no checkpoint. Forge waits about 30 seconds for the files of the other nodes. If the step completes another checkpoint and the files are still missing after that time, the log names the missing nodes. A step that succeeds earlier ends without this message.

### Logs of several nodes

`forge logs RUN --step model --output --follow` shows the output of all nodes while the step runs. Lines of the other nodes start with `[node 1]`, `[node 2]` and so on. After the step ends, run the same command without `--follow`. It shows the log of node 0 and names the log files of the other nodes on the Volume. Read one of them with `modal volume get`.

## Costs, limits, and what stays on the Volume

### When money is spent

`forge plan` starts nothing on Modal, and `forge run` needs `--allow-modal`. In Python, passing a profile to `Pipeline.run` is that permission. Modal then bills:

- GPU and CPU runtime while containers run, for every node of a step.
- New image imports, even if Modal later refuses the job.
- Volume storage and outgoing network traffic for checkpoints and outputs written to the Volume. See [Modal's prices](https://modal.com/pricing).
- Extra memory billed when requesting `local_disk`, plus `placement.region` price multipliers.

### How to set time limits

Set `max_duration` on the step and `max_queue_time` in the profile (default 1 hour). `max_duration` must exceed 30 seconds and fit within Modal's 24-hour cap (with a 30-second finish margin). Total queue time plus duration plus 30 seconds must stay under 7 days.

Automatic retries stop at 2 per step in a run and apply only to `infrastructure-failure` on `replay_safe: true` steps.

Neither `max_duration` nor `max_queue_time` is a dollar cap. Remember that Ctrl-C leaves jobs billing until you run `forge cancel`. Modal also resets its timeout on container restarts, so a hung worker while Forge is offline can bill another `max_duration` plus 30 seconds. Save large checkpoints less often to limit egress charges.

### What stays on the Volume

Uploaded inputs, step outputs, `log.txt`, and saved checkpoints remain on your Volume after a run ends. Forge never deletes Volume files on its own. A checkpoint that the step writes just before it ends may not be saved, because Forge stops saving once it has the result.

Run `forge prune --profile modal.yaml --allow-modal` to list the checkpoints of finished steps. Nothing is deleted until you repeat the command with the `--confirm` code that it prints. Remove finished artifacts in Modal when you no longer need them.

See [Limits](https://docs.mivern.ai/forge/reference/limits) for Modal hardware caps and [Troubleshoot Forge](https://docs.mivern.ai/forge/troubleshooting) for profile, Volume, and image errors.
