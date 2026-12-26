---
title: Post-train a model and publish it
description: Fine-tune a language model on CPU or Modal, compare against a baseline, build a release bundle and publish to the Hub.
---

Use this guide to take a public model from the Hugging Face Hub, fine-tune it on a pinned dataset,
compare it with the original model, build a checked release bundle, and publish it to a private
repository of your own on the Hub.

The local walkthrough runs on CPU with `HuggingFaceTB/SmolLM2-135M` and `openai/gsm8k`. It needs no
Hub login until the publish step. The last section shows how to run the same training code on a
Modal GPU with `Qwen/Qwen2.5-0.5B-Instruct`.

## What you need

- Install the base Forge package by following [Installation](https://docs.mivern.ai/forge/getting-started/install) on
  macOS or Linux with Python 3.11 or later.
- From the Forge package root, install the `hub` extra and the packages that `steps.py` imports and
  `train.yaml` declares in `packages`:

  ```bash
  uv pip install --exclude-newer '7 days' --python .venv/bin/python \
    '.[hub]' torch transformers accelerate pyarrow
  source .venv/bin/activate
  ```

  `HubAdapter` and `forge publish` need the `hub` extra. `steps.py` imports `torch`,
  `transformers`, and `pyarrow`. Hugging Face `Trainer` also needs `accelerate`. Install the `modal`
  extra only if you plan to run the Qwen pipeline on Modal. See
  [Optional extras](https://docs.mivern.ai/forge/getting-started/install) for what each Forge extra installs.
- Budget disk space for the workspace and the Hub cache. On an Apple silicon Mac, the baseline run
  and the training run together left 7 GB in `.forge`. Each saved checkpoint is 1.6 GB. The trained
  model file is 269 MB. Forge keeps every saved checkpoint, and the trainer's own copy stays in
  `.forge/work`, until you run [`forge prune`](https://docs.mivern.ai/forge/guides/post-train-and-publish#free-the-disk-space). See
  [Artifacts](https://docs.mivern.ai/forge/concepts/artifacts#why-the-store-copies-files) for why Forge keeps both copies,
  [Save and resume checkpoints](https://docs.mivern.ai/forge/guides/checkpoints#limits) for local checkpoint storage, and [Fetch
  files from Hugging Face Hub](https://docs.mivern.ai/forge/guides/fetch-from-the-hub#limits) for `HF_HOME` cache space.
- You need no Hub token to fetch the public model and dataset, train, compare, or build a release.
  You need a Hub login on this machine only for `forge publish`, using a token that can write to
  your target repository.

## Copy the example folder

Copy `examples/how-to/post-train-and-publish/` to a new folder and run every command from that copy.
Working in a copy keeps `.forge` out of the Forge checkout.

```bash
cp -R examples/how-to/post-train-and-publish my-post-train
cd my-post-train
```

The folder holds six files:

- [`baseline.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/post-train-and-publish/baseline.yaml) fetches
  `HuggingFaceTB/SmolLM2-135M` and the `openai/gsm8k` test split, then scores the original model.
- [`train.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/post-train-and-publish/train.yaml) fetches the same model
  and dataset, trains for 8 steps with a checkpoint every 4 steps, and scores the trained model.
- [`steps.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/post-train-and-publish/steps.py) defines `train` and
  `evaluate` for both pipelines.
- `card.md` provides the model card for `forge release`.
- [`train-qwen.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/post-train-and-publish/train-qwen.yaml) runs the same
  `steps.py` functions on `Qwen/Qwen2.5-0.5B-Instruct` for 40 steps on a T4 GPU.
- [`modal.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/post-train-and-publish/modal.yaml) holds the Modal compute
  profile for `train-qwen.yaml`.

Both CPU pipelines pin `HuggingFaceTB/SmolLM2-135M` at commit
`93efa2f097d58c2a74874c7e644dbc9b0cee75a2` and `openai/gsm8k` at commit
`740312add88f781978c0658806c59bc2815b9866`. See
[Fetch files from Hugging Face Hub](https://docs.mivern.ai/forge/guides/fetch-from-the-hub) for how `HubAdapter` pins revisions and
checks download limits.

`train` fine-tunes on the first 64 questions of the GSM8K train split for 8 steps and returns a
[`ModelExport`](https://docs.mivern.ai/forge/guides/files-and-models). Import `ModelExport` and `current_task_context` from
`mivern_forge` in new step files. This example keeps the imports of the recorded Modal run.

`evaluate` scores the first 16 questions of the GSM8K test
split, which `train` does not see. The metric is `mean_answer_loss`, the mean loss on the answer
tokens. Lower is better.

## Score the original model

Run `baseline.yaml` first to score the untouched model:

```bash
forge run baseline.yaml --run-id baseline
```

Its last step scores the fetched model:

[`examples/how-to/post-train-and-publish/baseline.yaml` (excerpt)](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/post-train-and-publish/baseline.yaml)
```yaml
  evaluate:
    operation: {python: ./steps.py:evaluate}
    inputs: {model: step://base/result, benchmark: step://benchmark/result}
    packages: [torch, transformers, pyarrow]
    compute: {max_duration: 10m}
```

Forge fetches the pinned model and test split, verifies their checksums, and runs `evaluate`.
At a terminal, stdout shows the path to the evaluation result under `.forge`. Pass `--json` for
the output references and `"status": "succeeded"`. On an Apple silicon Mac on CPU with no Hub
token, `baseline` measured a `mean_answer_loss` of `3.108823925256729`.

Run `forge show baseline --all` to inspect the saved run and its artifact paths. See
[Inspect a run and its artifacts](https://docs.mivern.ai/forge/guides/inspect-a-run) for details.

## Train the model

Run `train.yaml` in the same workspace:

```bash
forge run train.yaml --run-id first
```

The pipeline fetches three inputs, trains and scores the result:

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

`HubAdapter` reuses the verified `base` model and `benchmark` test split from `baseline` and
downloads only the GSM8K train split. Alongside the step progress, stderr includes the start of
training and the saved checkpoint paths:

```text
Training starts after step 0
forge: Saved checkpoint attempts/<attempt>/gen-<start>/checkpoints/checkpoint-4
forge: Saved checkpoint attempts/<attempt>/gen-<start>/checkpoints/checkpoint-8
```

`train` sets `compute: {max_duration: 30m}` so Forge provides `FORGE_CHECKPOINT_DIR`. Inside
`steps.py`, a Hugging Face `TrainerCallback` calls `complete_checkpoint` after each save. See
[Save and resume checkpoints](https://docs.mivern.ai/forge/guides/checkpoints) for the checkpoint protocol.

The callback marks each checkpoint as complete, and the trainer starts from `FORGE_RESUME_DIR` when
Forge sets it:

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

On the same Apple silicon Mac on CPU with no Hub token, `first` measured a `mean_answer_loss` of
`1.344228819012642`.

## Stop and resume training

To test checkpoint recovery yourself, start another run under a new run ID and press Ctrl-C after
Forge prints the `checkpoint-4` line:

```bash
forge run train.yaml --run-id resumed
```

Forge exits with code `130`. After the step progress and the checkpoint notice, stderr ends with
the interruption notice and the full resume command:

```text
Training starts after step 0
forge: Saved checkpoint attempts/<attempt>/gen-<start>/checkpoints/checkpoint-4
forge: Run resumed interrupted. To resume:
forge run <path>/train.yaml --workspace <path>/.forge --run-id resumed --resume
```

Run the printed command, or run the short form from your copied folder:

```bash
forge run train.yaml --run-id resumed --resume
```

`train` sets `replay_safe: true` in `train.yaml`. That setting fits here because a repeat only
writes a new result. `--resume` therefore continues from the newest verified checkpoint without
asking a question. Forge passes the read-only checkpoint directory in `FORGE_RESUME_DIR`. `steps.py`
then prints `Training starts after step 4` and finishes training and evaluation.

Run `forge show resumed --all` to see the `resumed from` checkpoint path recorded for `train`. See
[Resume a failed or interrupted local run](https://docs.mivern.ai/forge/guides/resume-and-retry) and
[Save and resume checkpoints](https://docs.mivern.ai/forge/guides/checkpoints) for `replay_safe: false`, `forge retry`, and
choosing a specific checkpoint.

## Compare the two runs

Compare `baseline` and `first` on the `evaluate` step:

```bash
forge compare baseline first --step evaluate
```

On the Apple silicon Mac runs above, Forge printed:

```text
evaluate
  METRIC            SCOPE  baseline  first    DIFFERENCE  RESULT
  mean_answer_loss  all    3.10882   1.34423  -1.7646     ✓ first is better
```

Forge verifies both evaluation artifacts before reading them. It names a better run only when both
runs share the same benchmark content, protocol settings, metric definition, and complete coverage.
See [Compare two runs](https://docs.mivern.ai/forge/guides/compare-runs) for JSON output, Python access, and the checks that
block ranking.

## Build a release bundle

Build a local release bundle from run `first` with its model, evaluation, and card:

```bash
forge release first --model train --evaluation evaluate --card card.md
```

On the Apple silicon Mac run above, Forge printed (with the workspace path shortened):

```text
Release 77e09ebdf485  model  from run first, step train
Files       5 payload files, 272,584,818 bytes
Card        .../.forge/releases/77e09ebdf485ef0047ef04c98831b74c345c28f287ec3b5da5ff70b42dab7406/README.md
Licence     apache-2.0
Source      dataset openai/gsm8k at 740312add88f781978c0658806c59bc2815b9866  licence mit
Source      model HuggingFaceTB/SmolLM2-135M at 93efa2f097d58c2a74874c7e644dbc9b0cee75a2  licence apache-2.0
Score       mean_answer_loss [all] 1.344228819012642 (16 of 16)
```

Forge verifies the model and evaluation artifacts and reads the pinned Hub cards to check source
licenses. It scans the selected files and card for secrets with known prefixes and writes a
`README.md` with the base model, dataset lineage, and score. Open the printed `Card` path and read
the generated `README.md` before you publish.

Your own run prints a different release ID. Pass that ID (or an unambiguous prefix) to the publish
commands below. See [Release bundles](https://docs.mivern.ai/forge/reference/cli/release#release-bundles) and
[Release bundle limits](https://docs.mivern.ai/forge/reference/limits#release-bundle-limits) for `--include`,
`--card-only`, and what the checks cover.

## Preview the publish

Sign in with the Hub client on this machine, or set `HF_TOKEN` in this shell, using a token that
can write to `<owner>/<name>`. Then preview the publish without sending any files:

```bash
forge publish <release> --to <owner>/<name>
```

Add `--files` to list each added and replaced file in the preview. For a new repository on the
public Hub, the preview has this shape:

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

This command sends nothing and creates no repository. Check the repository name, visibility, file
counts, and scan notice. Copy the confirmation code from the last line.

## Publish to the Hub

Run the same command with `--confirm <code>` to send exactly what the preview showed:

```bash
forge publish <release> --to <owner>/<name> --confirm <code>
```

Forge creates `<owner>/<name>` as a private repository if it does not exist yet. It uploads the
files to a temporary branch, verifies every file there, and moves them to `main` in one commit. It
then reads that commit back, saves a receipt in `.forge`, and deletes the temporary branch.

Progress prints on stderr in this shape:

```text
forge: Created the private repository <owner>/<name>
forge: Uploading <count> files, <bytes> bytes
forge: Moving the checked files to main
```

Stdout prints the published revision and receipt summary in this shape:

```text
Published <owner>/<name> at <revision>  (private)
Receipt   publish <publish-id>, verified <count> files
```

Run `forge releases` to list your saved bundles and their publish receipts. See
[`forge publish`](https://docs.mivern.ai/forge/reference/cli/publish) for `--public`, overriding findings, and
resuming an interrupted upload.

The automatic tests run the real Hub client against a local stand-in. One
[run with Qwen](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-qwen-publish-run.md) published to a new private repository on the
real Hub. See [Publish limits](https://docs.mivern.ai/forge/reference/limits#publish-limits) for the points that are still
unverified.

## Run Qwen on Modal

`train-qwen.yaml` runs the same `steps.py` functions on `Qwen/Qwen2.5-0.5B-Instruct` at commit
`7ae557604adf67be50417f59c2c2f167def9a775` for 40 steps (`save_steps: 20`) on a Modal T4 GPU.
`modal.yaml` configures the Modal provider, the `my-forge-files` version 2 Volume, the
digest-pinned `huggingface/trl` image, and a `15m` queue limit.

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

Install the `modal` extra, sign in to Modal, and create the version 2 Volume named in `modal.yaml`
(or edit `volume` to name your own Volume). Follow
[Run a step on a Modal GPU](https://docs.mivern.ai/forge/guides/run-on-modal) for the setup steps and profile rules.

Plan the pipeline offline first. Planning makes no network calls, needs no `--allow-modal`, and
costs nothing:

```bash
forge plan train-qwen.yaml --profile modal.yaml
```

Running steps on Modal bills your Modal account, including outgoing network traffic for checkpoints
and outputs written to the Volume. Read
[What limits cost and what does not](https://docs.mivern.ai/forge/guides/run-on-modal#what-limits-cost-and-what-does-not)
before you pass `--allow-modal`.

When you are ready to run on Modal, pass `--profile` and `--allow-modal`:

```bash
forge run train-qwen.yaml --profile modal.yaml --run-id qwen-first --allow-modal
```

To score the original Qwen model, copy `baseline.yaml` and give it the `repo_id`, `revision`, and
`limits` of `base` and the `compute` block of `evaluate` from `train-qwen.yaml`. Run that copy with
`--profile modal.yaml --allow-modal`. Pass `--profile modal.yaml --allow-modal` to `forge compare`
and `forge release` as well if this machine does not yet hold verified local copies of the remote
outputs.

One [run on Modal](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-qwen-publish-run.md) took 3 minutes and lowered
`mean_answer_loss` from 7.365 to 1.700. It cost $0.33 before Modal's allowances. An earlier run with
a different Qwen pipeline
[was killed and resumed from a checkpoint](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-qwen-run.md).

## Free the disk space

The checkpoints of the finished training and the working copies take most of the space in `.forge`.
List them with their sizes:

```bash
forge prune
```

The last line prints the command that deletes exactly this list. The models, scores, receipts and
releases stay. For the checkpoints of a run on Modal, use
`forge prune --profile modal.yaml --allow-modal`.

## What this does not do

- Training on 64 questions for 8 steps and evaluating on 16 questions exercises the full workflow.
  It does not establish model quality or production readiness.
- `forge compare` compares two runs in one workspace. It does not run statistical tests, apply
  thresholds, draw plots, or rank more than two runs.
- `forge release` checks source licenses only for pinned Hub repositories fetched through
  `HubAdapter`. Its secret scan finds only known prefixes and private key blocks, not passwords,
  personal data, or unknown key formats.
- `forge publish` creates only private repositories and never changes repository visibility. Create
  a public repository or change visibility on the Hub.
- Forge deletes nothing on its own. Checkpoints and working copies stay until you run
  [`forge prune`](https://docs.mivern.ai/forge/reference/cli/prune).

## Related pages

- [Train an embedding model](https://docs.mivern.ai/forge/guides/train-embeddings)
- [Fetch files from Hugging Face Hub](https://docs.mivern.ai/forge/guides/fetch-from-the-hub)
- [Publish files from a step](https://docs.mivern.ai/forge/guides/files-and-models)
- [Save and resume checkpoints](https://docs.mivern.ai/forge/guides/checkpoints)
- [Resume a failed or interrupted local run](https://docs.mivern.ai/forge/guides/resume-and-retry)
- [Inspect a run and its artifacts](https://docs.mivern.ai/forge/guides/inspect-a-run)
- [Compare two runs](https://docs.mivern.ai/forge/guides/compare-runs)
- [Run a step on a Modal GPU](https://docs.mivern.ai/forge/guides/run-on-modal)
- [CLI reference](https://docs.mivern.ai/forge/reference/cli)
- [Artifacts](https://docs.mivern.ai/forge/concepts/artifacts)
- [Limits](https://docs.mivern.ai/forge/reference/limits)
