---
title: Post-train a model and publish it
description: Fine-tune a language model on CPU or Modal, compare against a baseline, build a release bundle and publish to the Hub.
---

Fine-tune a pinned Hugging Face model on CPU with checkpoints, compare it against the untouched baseline, and publish a checked release bundle. Everything runs locally with no Modal account and no Hub login until publish. An optional section at the end moves training to a Modal GPU with Qwen.

## Install extras and copy the example

Install Forge with the `hub` extra plus the libraries `steps.py` imports (see [Install Forge](https://docs.mivern.ai/forge/getting-started/install)):

```bash
uv pip install "mivern-forge[hub] @ git+https://github.com/MivernLabs/mivern-forge" \
  torch transformers accelerate pyarrow
```

From your [copy of the repository](https://docs.mivern.ai/forge/getting-started/install#get-the-examples), copy `examples/how-to/post-train-and-publish` to a working folder and run every command below from there:

```bash
cp -R examples/how-to/post-train-and-publish my-post-train
cd my-post-train
```

Budget about 7 GB of disk space in `.forge` across both CPU runs. Each saved checkpoint takes 1.6 GB, and the trained model takes 269 MB. `forge prune` can delete the checkpoints later. It keeps the model.

## Score the baseline and train on CPU

Both CPU pipelines pin `HuggingFaceTB/SmolLM2-135M` and `openai/gsm8k`. `baseline.yaml` scores `mean_answer_loss` (lower is better) on the first 16 GSM8K test questions:

[`examples/how-to/post-train-and-publish/baseline.yaml` (excerpt)](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/post-train-and-publish/baseline.yaml)
```yaml
  evaluate:
    operation: {python: ./steps.py:evaluate}
    inputs: {model: step://base/result, benchmark: step://benchmark/result}
    packages: [torch, transformers, pyarrow]
    compute: {max_duration: 10m}
```

`train.yaml` reuses the fetched base model and test split, trains on 64 questions for 8 steps, and evaluates the fine-tuned model:

[`examples/how-to/post-train-and-publish/train.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/post-train-and-publish/train.yaml)
```yaml
apiVersion: mivern.forge/v1
kind: Pipeline
name: post-train-on-cpu
adapters:
  hub: {type: hub}
steps:
  base:
    operation: hub.fetch_model
    inputs:
      repo_id: HuggingFaceTB/SmolLM2-135M
      revision: 93efa2f097d58c2a74874c7e644dbc9b0cee75a2
      exclude: [README.md, .gitattributes]
    limits: {max_bytes: 300000000, max_files: 16}
  training_data:
    operation: hub.fetch_dataset
    inputs:
      repo_id: openai/gsm8k
      revision: 740312add88f781978c0658806c59bc2815b9866
      include: [main/train-00000-of-00001.parquet]
    limits: {max_bytes: 5000000, max_files: 1}
  benchmark:
    operation: hub.fetch_dataset
    inputs:
      repo_id: openai/gsm8k
      revision: 740312add88f781978c0658806c59bc2815b9866
      include: [main/test-00000-of-00001.parquet]
    limits: {max_bytes: 1000000, max_files: 1}
  train:
    operation: {python: ./steps.py:train}
    # A repeat only writes a new result, and it goes on from the last checkpoint.
    replay_safe: true
    inputs:
      base: step://base/result
      training_data: step://training_data/result
      steps: 8
      save_steps: 4
    packages: [torch, transformers, accelerate, pyarrow]
    limits: {max_bytes: 300000000, max_files: 16}
    compute: {max_duration: 30m}
  evaluate:
    operation: {python: ./steps.py:evaluate}
    inputs: {model: step://train/result, benchmark: step://benchmark/result}
    packages: [torch, transformers, pyarrow]
    compute: {max_duration: 10m}
```

Inside `steps.py`, a callback marks each checkpoint complete and passes `FORGE_RESUME_DIR` to `Trainer`. In new step files, import `ModelExport` and `current_task_context` from `mivern_forge`.

[`examples/how-to/post-train-and-publish/steps.py` (excerpt)](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/post-train-and-publish/steps.py)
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

[`examples/how-to/post-train-and-publish/steps.py` (excerpt)](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/post-train-and-publish/steps.py)
```python
    trainer = Trainer(model, arguments, train_dataset=examples, callbacks=[Checkpoints()])
    trainer.train(resume_from_checkpoint=os.environ.get("FORGE_RESUME_DIR"))
```

Run both pipelines and compare them:

```bash
forge run baseline.yaml --run-id baseline
forge run train.yaml --run-id first
forge compare baseline first --step evaluate
```

In a recorded Apple silicon Mac CPU run with no Hub token, `forge compare` printed:

```text
evaluate
  METRIC            SCOPE  baseline  first    DIFFERENCE  RESULT
  mean_answer_loss  all    3.10882   1.34423  -1.7646     ✓ first is better
```

Training on 64 questions for 8 steps checks the workflow only and does not prove model quality.

To test checkpoint recovery, run with `--run-id resumed` and press Ctrl-C when Forge prints `Saved checkpoint` with `checkpoint-4` (exit code 130). Then run `forge run train.yaml --run-id resumed --resume`. Forge resumes from `checkpoint-4` and logs `Training starts after step 4`. See [Save and resume checkpoints](https://docs.mivern.ai/forge/guides/checkpoints) for `forge retry`.

## Build a checked release bundle

Build a local release bundle from `first` using `card.md`:

```bash
forge release first --model train --evaluation evaluate --card card.md
```

In the recorded CPU run, Forge printed (workspace path shortened):

```text
Release 77e09ebdf485  model  from run first, step train
Files       5 payload files, 272,584,818 bytes
Card        .../.forge/releases/77e09ebdf485ef0047ef04c98831b74c345c28f287ec3b5da5ff70b42dab7406/README.md
Licence     apache-2.0
Source      dataset openai/gsm8k at 740312add88f781978c0658806c59bc2815b9866  licence mit
Source      model HuggingFaceTB/SmolLM2-135M at 93efa2f097d58c2a74874c7e644dbc9b0cee75a2  licence apache-2.0
Score       mean_answer_loss [all] 1.344228819012642 (16 of 16)
```

`forge release` verifies the model and evaluation, checks pinned Hub source licenses, and scans files for known secret prefixes. Open the printed `Card` path and review the generated `README.md` before publishing.

## Preview and publish to the Hub

Automated tests run the real Hub client against a local stand-in. Live Hub publishing has been exercised once to a new private repository (see [Limits](https://docs.mivern.ai/forge/reference/limits) for unverified edge cases).

Sign in with the Hub client (or set `HF_TOKEN`) using a write token. Preview the upload without sending any files (add `--files` to list each file):

```bash
forge publish <release> --to <owner>/<name>
```

```text
Repository  https://huggingface.co/<owner>/<name>  (model, new)
Visibility  private
Release     <release>, all files
Uploads     <bytes> bytes
Adds        <count> files (list them with --files)
Replaces    0 files
Deletes     0 files
Unchanged   0 files
Scan        finds secrets with known prefixes. It cannot find passwords or personal data.
Nothing has been sent. To publish exactly this, add: --confirm <code>
```

Confirm the exact previewed upload using the code on the last line:

```bash
forge publish <release> --to <owner>/<name> --confirm <code>
```

Forge creates a private repository if needed, uploads to a temporary branch, verifies every file, promotes to `main` in one commit, and records a receipt. Run `forge releases` to inspect bundles and receipts. See [forge publish](https://docs.mivern.ai/forge/reference/cli/publish) for `--public` and `--override`.

## Run Qwen on a Modal GPU

`train-qwen.yaml` runs the same training code on `Qwen/Qwen2.5-0.5B-Instruct` for 40 steps on a Modal T4 GPU. It pairs with `modal.yaml`:

[`examples/how-to/post-train-and-publish/train-qwen.yaml` (excerpt)](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/post-train-and-publish/train-qwen.yaml)
```yaml
  train:
    operation: {python: ./steps.py:train}
    # A repeat only writes a new result, and it goes on from the last checkpoint.
    replay_safe: true
    inputs:
      base: step://base/result
      training_data: step://training_data/result
      steps: 40
      save_steps: 20
    packages: [torch, transformers, accelerate, pyarrow]
    limits: {max_bytes: 1100000000, max_files: 16}
    compute: {gpus: 1, device_type: t4, cpu: 4, memory: 24576, max_duration: 30m}
```

[`examples/how-to/post-train-and-publish/modal.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/post-train-and-publish/modal.yaml)
```yaml
provider: modal
volume: my-forge-files
image: huggingface/trl@sha256:4dec08e6d80261199276434749ef4256016f34db9a2d594b1b1853d7fc246c90
max_queue_time: 15m
```

Check placement offline without spending money:

```bash
forge plan train-qwen.yaml --profile modal.yaml
```

```text
forge: train runs on Modal, with its files in Volume my-forge-files (1 t4 GPU)
forge: Forge uploads input base of train to the Volume, unless it is there
forge: Forge uploads input training_data of train to the Volume, unless it is there
forge: evaluate runs on Modal, with its files in Volume my-forge-files (1 t4 GPU)
forge: Note for step evaluate. A Modal preemption may end this step with replay-refused.
forge: Forge uploads input benchmark of evaluate to the Volume, unless it is there
```

Read the setup, cost, and stop rules in [Run a step on Modal](https://docs.mivern.ai/forge/guides/run-on-modal) before running with `--allow-modal`:

```bash
forge run train-qwen.yaml --profile modal.yaml --run-id qwen-first --allow-modal
```

Pass `--profile modal.yaml --allow-modal` to `forge compare` and `forge release` as well if the remote outputs are not cached locally. In one recorded Modal T4 run, training and evaluation took 3 minutes, lowered `mean_answer_loss` from `7.365` to `1.700`, and billed $0.33 before Modal allowances.

That comparison used a Qwen baseline, not `baseline.yaml`, which scores SmolLM2. To make one, copy `train-qwen.yaml` and remove the steps `training_data` and `train`. Set the input `model` of `evaluate` to `step://base/result`, and run it with the same profile under its own run ID.

## Free disk space and limits

Run `forge prune` (add `--profile modal.yaml --allow-modal` for Modal checkpoints) to list the working copies and checkpoints of finished steps. Add the `--confirm` code that it prints to delete them. Models, evaluations and releases stay.

- `forge release` checks source licenses for pinned `HubAdapter` inputs only. Its secret scan catches known token prefixes and private key blocks, not passwords or personal data.
- `forge publish` creates private repositories only and never changes repository visibility.
- See [Compare two runs](https://docs.mivern.ai/forge/guides/compare-runs) and [Limits](https://docs.mivern.ai/forge/reference/limits) for comparison and publish bounds.
