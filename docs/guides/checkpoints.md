---
title: Save and resume checkpoints
description: Persist verified training checkpoints with complete_checkpoint and resume PyTorch or Hugging Face Trainer runs.
---

Use this guide to save checkpoints from a training step so a later attempt resumes from the last good checkpoint after a failure or time limit.

## Prerequisites

- Install the base Forge package by following [Installation](https://docs.mivern.ai/forge/getting-started/install).
- Run the commands below from `examples/how-to/save-checkpoints` with your virtual environment active.

## Step 1. Write the trainer

Open [`examples/how-to/save-checkpoints/train.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/save-checkpoints/train.py):

[`examples/how-to/save-checkpoints/train.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/save-checkpoints/train.py)
```python
import json
import os
from pathlib import Path

from mivern_forge import complete_checkpoint

READY = Path(__file__).with_name("ready.txt")


def train(values: list[float], steps: int) -> float:
    weight, start = 0.0, 0
    if resume := os.environ.get("FORGE_RESUME_DIR"):
        state = json.loads(Path(resume, "state.json").read_text(encoding="utf-8"))
        weight, start = state["weight"], state["step"]
    print(f"Training starts after step {start}")
    for step in range(start + 1, steps + 1):
        if step == 60 and not READY.exists():
            raise RuntimeError("Waiting for ready.txt")
        weight -= 0.1 * (weight - sum(values) / len(values))
        if step % 25 == 0:
            save(step, weight)
    return round(weight, 3)


def save(step: int, weight: float) -> None:
    folder = Path(os.environ["FORGE_CHECKPOINT_DIR"], f"step-{step}")
    folder.mkdir()
    state = {"step": step, "weight": weight}
    (folder / "state.json").write_text(json.dumps(state), encoding="utf-8")
    complete_checkpoint(folder)
```

Open [`examples/how-to/save-checkpoints/train.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/save-checkpoints/train.yaml):

[`examples/how-to/save-checkpoints/train.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/save-checkpoints/train.yaml)
```yaml
apiVersion: mivern.forge/v1
kind: Pipeline
name: save-checkpoints
steps:
  model:
    operation: {python: ./train.py:train}
    inputs: {values: [1.0, 2.0, 3.0, 6.0], steps: 100}
    compute: {max_duration: 10m}
```

How Forge handles checkpoints for this step:

- A step needs a compute request (`compute` in YAML or `Compute(...)` in Python) to get `FORGE_CHECKPOINT_DIR`. Setting `max_duration` alone is enough.
- Forge passes an empty local folder in `FORGE_CHECKPOINT_DIR`. Your code must write each checkpoint to a new folder inside it and call `complete_checkpoint(folder)`.
- Forge checks for completed checkpoints every 0.5 seconds and saves them in the background while your code continues.
- Your trainer can delete its own old folders. Forge keeps the files of a checkpoint until its save ends, even if your trainer deletes the folder.
- A checkpoint counts only after `complete_checkpoint` finishes and every byte verifies. If the newest checkpoint fails its byte check, Forge logs a line, skips it, and uses the one before it.
- On a later attempt, Forge passes the read-only folder of the chosen checkpoint in `FORGE_RESUME_DIR`. Forge leaves `FORGE_RESUME_DIR` unset when no good checkpoint exists.

See [Python API reference](https://docs.mivern.ai/forge/reference/python/pipelines#checkpoints-of-a-step) for `complete_checkpoint` details and the `checkpoint.json` format.

## Step 2. Fail and resume

Run the pipeline:

```bash
forge run train.yaml --workspace runs --run-id first
```

The command exits with code `1`. Stderr includes `Training starts after step 0`, a traceback ending with `RuntimeError: Waiting for ready.txt`, a line `forge: Saved checkpoint attempts/c642732a.../gen-72373d75e22b/checkpoints/step-50`, and `forge: Step model failed. Waiting for ready.txt. The step printed to <path>/log.txt`.

Do not edit `train.py` or change `steps` between attempts. Forge then refuses `forge retry`, and a new run does not use the old checkpoints.

Create `ready.txt` and retry the step:

```bash
printf 'ready\n' > ready.txt
forge retry first model --workspace runs
```

The command exits with code `0`. Forge prints `Training starts after step 50` on stderr and shows the result path on stdout at a terminal. Pass `--json` for a JSON reference. Forge can also print `forge: Saved checkpoint .../checkpoints/step-100` on stderr. That line is not certain because a step that succeeds does not wait for its last save.

Inspect the run with `forge show --all`:

```bash
forge show first --workspace runs --all
```

Under `model  succeeded`, Forge prints the checkpoint path that the attempt resumed from:

```text
    resumed from  attempts/<attempt>/gen-<start>/checkpoints/step-50
```

After a time limit or a code failure, start the next attempt with `forge retry` (or `forge run --resume` when `replay_safe: true`). An automatic second attempt after a machine failure (`replay_safe: true`) resumes from the checkpoint too.

The same step code works on Modal with a [profile](https://docs.mivern.ai/forge/guides/run-on-modal). Forge then saves checkpoints to the Volume. In one [run on Modal](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-qwen-run.md), a killed training resumed from a checkpoint of 5.9 GB. Each checkpoint that a worker sends counts as outgoing network traffic there. See [what limits cost](https://docs.mivern.ai/forge/guides/run-on-modal#what-limits-cost-and-what-does-not).

## Step 3. Pick one checkpoint

To resume from one specific checkpoint instead of the newest one, pass `--checkpoint` with the path from the log:

```bash
forge retry first model --workspace runs --checkpoint attempts/<attempt>/gen-<start>/checkpoints/step-50
```

This option works only while the step has no result. Once a step has a verified result, `forge retry` refuses another attempt. See [CLI reference](https://docs.mivern.ai/forge/reference/cli/retry) for all `forge retry` options.

## Use it with PyTorch or the Hugging Face Trainer

With Hugging Face `Trainer`, pass `FORGE_CHECKPOINT_DIR` as `output_dir`, pass `FORGE_RESUME_DIR` to `resume_from_checkpoint`, and complete each checkpoint in a callback. This pattern ran with `transformers` 5.27.1 in one process on a CPU and resumed from `checkpoint-6`:

```python
class CompleteCheckpoints(TrainerCallback):
    def on_save(self, args, state, control, **kwargs):
        if torch.distributed.is_initialized():
            torch.distributed.barrier()
        if state.is_world_process_zero:
            complete_checkpoint(Path(args.output_dir, f"checkpoint-{state.global_step}"))


args = TrainingArguments(output_dir=os.environ["FORGE_CHECKPOINT_DIR"], save_steps=500, save_total_limit=2)
trainer = Trainer(model, args, train_dataset=data, callbacks=[CompleteCheckpoints()])
trainer.train(resume_from_checkpoint=os.environ.get("FORGE_RESUME_DIR"))
```

`save_total_limit` deletes old folders of the trainer, not the checkpoints that Forge saved. Save the final model in another folder.

With multi-process PyTorch, write one file per rank into a shared step folder, call `dist.barrier()`, and call `complete_checkpoint` only on rank 0. A test with `torchrun`, two processes, and `gloo` on a CPU killed one process at step 7. The retry resumed both processes from step 6 and ended with the same weight as a run without the kill:

```python
folder = Path(os.environ["FORGE_CHECKPOINT_DIR"], f"step-{step}")
folder.mkdir(exist_ok=True)
torch.save({"model": model.state_dict(), "optimizer": optimizer.state_dict(), "step": step}, folder / f"rank-{rank}.pt")
dist.barrier()  # Every process has written its file.
if rank == 0:
    complete_checkpoint(folder)
```

When Forge sets `FORGE_RESUME_DIR`, read it into `resume` and load each rank's file with `torch.load(Path(resume, f"rank-{rank}.pt"))`. The retry must use the same number of processes.

## Free the disk space

Checkpoints stay after the step has its result. List what Forge no longer needs:

```bash
forge prune --workspace runs
```

The list has the checkpoints of finished steps and the working copies in `runs/work/`. To delete exactly that list, run the command that the last line prints. The checkpoints of a step without a result stay, so you can still retry it.

For checkpoints on a Volume, add `--profile FILE --allow-modal`. See [`forge prune`](https://docs.mivern.ai/forge/reference/cli/prune) for the rules.

See [common errors](https://docs.mivern.ai/forge/troubleshooting#save-and-resume-checkpoints-errors).

## Limits

Forge keeps every checkpoint until you delete it. See [Limits](https://docs.mivern.ai/forge/reference/limits#checkpoints) for upload timeouts, storage duplication, verification timing, and adapter rules.

## Related pages

- [Post-train a model and publish it](https://docs.mivern.ai/forge/guides/post-train-and-publish)
- [Train an embedding model](https://docs.mivern.ai/forge/guides/train-embeddings)
- [Run a step on a GPU or with a time limit](https://docs.mivern.ai/forge/guides/local-compute)
- [Run a step on a Modal GPU](https://docs.mivern.ai/forge/guides/run-on-modal)
- [Python API reference](https://docs.mivern.ai/forge/reference/python/pipelines#checkpoints-of-a-step)
- [CLI reference](https://docs.mivern.ai/forge/reference/cli/retry)
- [Limits](https://docs.mivern.ai/forge/reference/limits#checkpoints)
