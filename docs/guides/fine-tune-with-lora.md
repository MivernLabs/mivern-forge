---
title: Fine-tune a language model with LoRA and TRL
description: Train a PEFT adapter with TRL on a laptop, resume from a checkpoint, and evaluate it against the base model.
---

Fine-tune SmolLM2-135M on eight bundled instruction and answer pairs using TRL's `SFTTrainer` and PEFT's LoRA adapter. The `evaluate` step measures answer loss on four separate rows with and without the adapter.

## Run on CPU

Copy `examples/how-to/fine-tune-with-lora` from your [copy of the repository](https://docs.mivern.ai/forge/getting-started/install#get-the-examples). Run the commands from the copied folder in an environment with Forge installed.

Download four files from the pinned model revision (271 MB). Copy them out of the Hub cache, because the cache holds symlinks and `files.read_folder` reads only ordinary files.

```bash
uv pip install -r requirements.txt
snapshot=$(HF_HUB_DISABLE_IMPLICIT_TOKEN=1 hf download --quiet HuggingFaceTB/SmolLM2-135M \
  --revision 93efa2f097d58c2a74874c7e644dbc9b0cee75a2 \
  config.json tokenizer.json tokenizer_config.json model.safetensors)
mkdir -p base
cp "$snapshot"/{config.json,tokenizer.json,tokenizer_config.json,model.safetensors} base/
HF_HUB_OFFLINE=1 forge run train.yaml --run-id tiny
```

`files.read` tracks the bundled `train.jsonl` and `held-out.jsonl`. The training step reads the first file into a dataset of prompt and completion pairs. TRL trains on the completion tokens.

[`train.yaml` (excerpt)](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/fine-tune-with-lora/train.yaml)
```yaml
  train:
    operation: {python: ./steps.py:train}
    inputs:
      base: step://base/result
      training_data: step://training_data/result
      steps: 20
      save_steps: 5
    packages: [torch, transformers, datasets, accelerate, trl, peft]
    replay_safe: true
    compute: {max_duration: 10m}
```

## Save and resume checkpoints

The trainer writes to `FORGE_CHECKPOINT_DIR`. Its save callback calls `complete_checkpoint` after the trainer has written the adapter, optimizer and training state. The trainer reads `FORGE_RESUME_DIR` when Forge restores a saved checkpoint.

[`steps.py` (excerpt)](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/fine-tune-with-lora/steps.py)
```python
        def on_save(
            self,
            args: TrainingArguments,
            state: TrainerState,
            control: TrainerControl,
            **kwargs: object,
        ) -> None:
            complete_checkpoint(checkpoint_dir / f"checkpoint-{state.global_step}")
```

If training stops, keep the code and step inputs unchanged and retry from the latest verified checkpoint:

```bash
HF_HUB_OFFLINE=1 forge retry tiny train
```

Look for `Training starts after step 5` in `forge logs tiny --step train --output` if step 5 was the last saved checkpoint. See [Save and resume checkpoints](https://docs.mivern.ai/forge/guides/checkpoints) for how to select an earlier one.

## Read the adapter and scores

The training step returns the final PEFT adapter directory as a `ModelExport`. To load the adapter elsewhere, attach it to the same base weights with `PeftModel.from_pretrained(base_model, adapter_path)`.

```bash
forge get tiny train --to adapter
forge get tiny evaluate --to scores
python - <<'PY'
import json
from pathlib import Path

report = json.loads(Path("scores/evaluation.json").read_text())
for score in report["evaluation"]["scores"]:
    print(f'{score["scope"]}: {score["value"]:.4f} ({score["evaluated"]}/{score["expected"]} answers)')
PY
```

The CPU run took 43 seconds on an Apple Silicon Mac and produced:

```text
base: 6.3709 (4/4 answers)
lora: 2.2457 (4/4 answers)
```

`evaluate` returns one `Evaluation` for `held-out.jsonl` with two scopes, `base` and `lora`. It averages answer token loss within each row, then averages across rows. Lower is better on these four rows.

## Plan a Modal GPU run

`train-gpu.yaml` puts training on one A10 using BF16. Forge prepares the step inputs and evaluates the models locally.

[`train-gpu.yaml` (excerpt)](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/fine-tune-with-lora/train-gpu.yaml)
```yaml
    compute: {gpus: 1, device_type: a10, memory: 16384, precision: bf16, max_duration: 10m}
```

Use a Linux GPU image with the packages in `requirements.txt`. Replace the example image and Volume with yours, as described in [Run a step on Modal](https://docs.mivern.ai/forge/guides/run-on-modal).

[`modal.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/fine-tune-with-lora/modal.yaml)
```yaml
provider: modal
volume: my-forge-files
image: example.invalid/train@sha256:0000000000000000000000000000000000000000000000000000000000000000
max_queue_time: 15m
```

```bash
forge plan train-gpu.yaml --profile modal.yaml
```

The offline plan printed:

```text
forge: train runs on Modal, with its files in Volume my-forge-files (1 a10 GPU)
forge: Forge uploads input base of train to the Volume, unless it is there
forge: Forge uploads input training_data of train to the Volume, unless it is there
forge: Forge downloads input adapter of evaluate from the Volume
```

This example was verified on CPU. The Modal profile was planned offline and has not been run on a GPU.

For full-model fine-tuning, comparing two run IDs, and publishing a release bundle, see [Post-train a model and publish it](https://docs.mivern.ai/forge/guides/post-train-and-publish).
