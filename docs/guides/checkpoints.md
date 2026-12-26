---
title: Save and resume checkpoints
description: Persist verified training checkpoints with complete_checkpoint and resume PyTorch or Hugging Face Trainer runs.
---

If a long training step crashes or hits its time limit, starting over from step 0 wastes compute. Save verified checkpoints as training runs so the next attempt picks up right after the last completed checkpoint.

## Write a checkpointing step

From your [copy of the repository](https://docs.mivern.ai/forge/getting-started/install#get-the-examples), copy `examples/how-to/save-checkpoints` to a working folder and run every command below from there.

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

## Fail, retry, and inspect

Run the pipeline without `ready.txt`:

```bash
forge run train.yaml --workspace runs --run-id first
```

It saves `step-50` and then fails at step 60 (traceback trimmed, timestamps and IDs vary):

```text
forge: 19:46:55 Run first of pipeline save-checkpoints, 1 step
forge: 19:46:55 · model  started   on this machine in its own process, at most 10m
Training starts after step 0
...
RuntimeError: Waiting for ready.txt
forge: Saved checkpoint attempts/2a833b1b13034e60b80e6b21294ab6af/gen-b7ad86baa785/checkpoints/step-50
forge: 19:46:58 ✗ model  failed    after 2s
forge: 19:46:58 ✗ Run first failed in 2s, 0 steps done
```

Create `ready.txt` and retry `model`, keeping the step code and YAML unchanged:

```bash
printf 'ready\n' > ready.txt
forge retry first model --workspace runs
```

```text
forge: 19:47:00 Run first of pipeline save-checkpoints, 1 step
forge: 19:47:00 ! model  retrying  One more attempt approved
forge: 19:47:00 · model  started   on this machine in its own process, at most 10m
Training starts after step 50
forge: Saved checkpoint attempts/1b56f0f69e1f4425a6c6cf96316f6bf2/gen-5c12bc14dc28/checkpoints/step-100
forge: 19:47:03 ✓ model  done      in 2s
forge: 19:47:03 ✓ Run first succeeded in 2s, 1 step done

Results of the last steps
  model  result  runs/artifacts/attempts/1b56f0f69e1f4425a6c6cf96316f6bf2/gen-5c12bc14dc28/outputs/result
→ forge show first --workspace runs
```

Run `forge show first --workspace runs --all` to see which checkpoint the retry loaded:

```text
    resumed from  attempts/2a833b1b13034e60b80e6b21294ab6af/gen-b7ad86baa785/checkpoints/step-50
```

How Forge saves and restores checkpoints:

- A step needs a `compute` block (even `max_duration` alone) to receive `FORGE_CHECKPOINT_DIR`.
- Write each checkpoint to a new subfolder inside `FORGE_CHECKPOINT_DIR`, then call `complete_checkpoint(folder)`.
- Forge polls every 0.5 seconds, copies completed folders in the background, and verifies every byte.
- On the next attempt, Forge sets `FORGE_RESUME_DIR` to the newest verified checkpoint (read-only). If none exists, it leaves `FORGE_RESUME_DIR` unset.
- A checkpoint belongs to one run. If you change the code or the inputs, the new run starts from step 0.
- If the newest checkpoint fails verification, Forge logs a warning and falls back to the previous verified checkpoint.

## Pick a specific checkpoint

`forge retry` takes the newest checkpoint. To take an earlier one, add `--checkpoint` with a path from a `Saved checkpoint` line. In this example, you would run this in place of the retry above:

```bash
forge retry first model --workspace runs --checkpoint attempts/<attempt>/gen-<start>/checkpoints/step-50
```

Once the step has a verified result, `forge retry` refuses another attempt. See [forge retry](https://docs.mivern.ai/forge/reference/cli/retry) for all options.

## Use with Hugging Face Trainer or PyTorch

For Hugging Face `Trainer`, pass `FORGE_CHECKPOINT_DIR` as `output_dir` and `FORGE_RESUME_DIR` to `resume_from_checkpoint`. Complete each saved folder in a callback (verified on CPU with `transformers` 5.27.1):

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

`save_total_limit` deletes only the trainer's working folders, not checkpoints Forge already saved. Write the final exported model to a separate folder.

For multi-process PyTorch, write one file per rank into a shared step folder and sync with `dist.barrier()`. Call `complete_checkpoint` from local rank 0 on each machine (verified on CPU with 2-process `torchrun` and `gloo`):

```python
folder = Path(os.environ["FORGE_CHECKPOINT_DIR"], f"step-{step}")
folder.mkdir(exist_ok=True)
torch.save({"model": model.state_dict(), "optimizer": optimizer.state_dict(), "step": step}, folder / f"rank-{rank}.pt")
dist.barrier()
if int(os.environ["LOCAL_RANK"]) == 0:
    complete_checkpoint(folder)
```

On one machine, this is the same as global rank 0. A step on [several Modal machines](https://docs.mivern.ai/forge/guides/run-on-modal#train-on-several-machines) needs the call on every machine, so check `state.is_local_process_zero` in a `Trainer` callback.

On resume, load each rank's file from `FORGE_RESUME_DIR` with the same number of processes.

## Free checkpoint disk space

Forge keeps saved checkpoints until you prune them. Preview removable checkpoints and working copies:

```bash
forge prune --workspace runs
```

```text
Forge can delete
  RUN ID  STEP   FILES               SIZE    PLACE
  first   model  working copies (2)  6.4 kB  this machine
  first   model  checkpoints (2)     1.1 kB  this machine

Add --json to list each folder and file.
Total: 7.5 kB in 4 folders.
Nothing has been deleted. To delete exactly this list, run:
→ forge prune --workspace runs --confirm f96d8518f924
```

Checkpoints of unfinished steps stay so you can still retry them.

The same step code works with a Modal or Vast.ai profile. On Modal, checkpoints save to the Volume and count as outgoing network traffic. On Vast.ai, checkpoints save to the Cloudflare R2 bucket and count toward transfer. Add `--profile FILE --allow-modal` (or `--allow-vast` for Vast.ai) to `forge prune` to clean remote checkpoints. See [Run a step on Modal](https://docs.mivern.ai/forge/guides/run-on-modal), [Run a step on Vast.ai](https://docs.mivern.ai/forge/guides/run-on-vast), [Limits](https://docs.mivern.ai/forge/reference/limits) and [Troubleshoot Forge](https://docs.mivern.ai/forge/troubleshooting).
