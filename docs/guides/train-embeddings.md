---
title: Train an embedding model
description: Fine-tune Sentence Transformers on CPU or Modal with checkpoints, evaluation and a checked release bundle.
---

Use this guide to fine-tune a public Sentence Transformers model on your own question and answer
pairs. You fetch a pinned model from the Hugging Face Hub, train it on CPU with checkpoints,
score it on held-out questions, and prepare a release bundle.

The local walkthrough runs on CPU with `sentence-transformers/all-MiniLM-L6-v2` and a small CSV
file of tool-library questions. It needs no Hub token until you publish. A later section shows
how to plan the same pipeline for a GPU at Modal.

## What you need

- Install the base Forge package by following [Installation](https://docs.mivern.ai/forge/getting-started/install) on
  macOS or Linux with Python 3.11 or later.
- From the Forge package root, install the `hub` and `sentence-transformers` extras:

  ```bash
  uv pip install --exclude-newer '7 days' --python .venv/bin/python \
    '.[hub,sentence-transformers]'
  source .venv/bin/activate
  ```

  `HubAdapter` and `forge publish` need the `hub` extra. `SentenceTransformersAdapter` needs the
  `sentence-transformers` extra, which also installs `pandas` and `pyarrow` for reading CSV files.
  Install the `modal` extra only if you plan to run on Modal. See
  [Optional extras](https://docs.mivern.ai/forge/getting-started/install) for what each extra installs.
- Plan for local disk space. On an Apple silicon Mac, one CPU training run left 1.4 GB in
  `.forge`. The trained model takes 87 MB, each saved checkpoint takes 260 MB, and the trainer's
  working copy takes 607 MB. Forge keeps every checkpoint and working copy until you run
  `forge prune`. See [Artifacts](https://docs.mivern.ai/forge/concepts/artifacts#why-the-store-copies-files),
  [Save and resume checkpoints](https://docs.mivern.ai/forge/guides/checkpoints#limits), and
  [Fetch files from Hugging Face Hub](https://docs.mivern.ai/forge/guides/fetch-from-the-hub#limits).
- You need no Hub token to fetch the public model, train, score, or build a release bundle. You
  need a Hub login on this machine only when you run `forge publish`.

## Copy the example folder

Copy `examples/how-to/train-an-embedding-model/` to a new folder outside the Forge checkout.
Running from a copy keeps `.forge` out of the repository.

```bash
cp -R examples/how-to/train-an-embedding-model my-embeddings
cd my-embeddings
```

The folder holds six files:

- [`train.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/train-an-embedding-model/train.yaml) fetches the model,
  reads the CSV files, trains on CPU for 40 steps with a checkpoint every 20 steps, and scores
  the result.
- [`steps.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/train-an-embedding-model/steps.py) defines `evaluate`, which
  computes `mean_reciprocal_rank` on the held-out questions.
- [`pairs.csv`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/train-an-embedding-model/pairs.csv) holds 48 training
  question and answer pairs for a fictional tool library.
- [`benchmark.csv`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/train-an-embedding-model/benchmark.csv) holds 16
  held-out questions that match the same 16 distinct answers.
- [`train-gpu.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/train-an-embedding-model/train-gpu.yaml) runs the same
  steps on a CUDA T4 GPU.
- [`modal.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/train-an-embedding-model/modal.yaml) holds the Modal
  compute profile for `train-gpu.yaml`.

The local commands in this guide ran on an Apple silicon Mac with Python 3.11.15,
`mivern-forge` 0.1.0, `sentence-transformers` 5.7.0, `torch` 2.16.0, `transformers` 5.27.1,
`datasets` 5.2.0, `accelerate` 1.16.0, `pandas` 3.1.2, `pyarrow` 24.0.0, and
`huggingface-hub` 2.8.0.

## How the model comes from an earlier step

`SentenceTransformersAdapter` never downloads weights from the network. In `train.yaml`, an
earlier `base` step fetches `sentence-transformers/all-MiniLM-L6-v2` at commit
`1110a243fdf4706b3f48f1d95db1a4f5529b4d41` with `hub.fetch_model`.

The repository on the Hub also holds weights in other formats such as ONNX and OpenVINO. The
`include` list keeps only the 8 files that `SentenceTransformersAdapter` needs. The `train` step
then receives the verified artifact through `model: step://base/result` inside `request`.

Passing the model from an earlier step gives you three things:

- Forge verifies the model files before training starts and caches them across runs.
- `forge release` records the pinned Hub repository and commit in the generated model card.
- Forge uploads the model artifact to Modal when `train` runs on a remote GPU.

You can also point `SentenceTransformersAdapter` at a local folder with `config: {model: ...}`.
That folder works only on this machine. Forge does not upload it to Modal. `forge release` also
cannot name a Hub base model for it. See
[Fetch files from Hugging Face Hub](https://docs.mivern.ai/forge/guides/fetch-from-the-hub) and
[`SentenceTransformersAdapter`](https://docs.mivern.ai/forge/reference/python/adapters#sentencetransformersadapter).

## Train and score on a CPU

`train.yaml` connects all five authored steps:

[`examples/how-to/train-an-embedding-model/train.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/train-an-embedding-model/train.yaml)
```yaml
apiVersion: mivern.forge/v1
kind: Pipeline
name: train-embeddings-on-cpu
adapters:
  hub: {type: hub}
  tables: {type: pandas}
  trainer: {type: sentence_transformers}
steps:
  base:
    operation: hub.fetch_model
    inputs:
      repo_id: sentence-transformers/all-MiniLM-L6-v2
      revision: 1110a243fdf4706b3f48f1d95db1a4f5529b4d41
      # The repository also has the weights in other formats. The trainer needs only these files.
      include:
        - modules.json
        - config.json
        - config_sentence_transformers.json
        - sentence_bert_config.json
        - tokenizer.json
        - tokenizer_config.json
        - model.safetensors
        - 1_Pooling/config.json
    limits: {max_bytes: 100000000, max_files: 8}
  pairs:
    operation: tables.read_csv
    inputs: {path: pairs.csv}
  benchmark:
    operation: tables.read_csv
    inputs: {path: benchmark.csv}
  train:
    operation: trainer.train
    # A repeat only writes a new result, and it goes on from the last checkpoint.
    replay_safe: true
    inputs:
      request:
        model: step://base/result
        dataset:
          from: step://pairs/result
          fields: {query: question, positive: answer}
        recipe: {objective: mnrl, batch_size: 8, max_steps: 40, save_steps: 20}
    limits: {max_bytes: 100000000, max_files: 16}
    compute: {max_duration: 30m}
  evaluate:
    operation: {python: ./steps.py:evaluate}
    inputs: {model: step://train/result, benchmark: step://benchmark/result}
    packages: [sentence-transformers, torch, transformers]
    compute: {max_duration: 10m}
```

When Forge compiles `train.yaml`, it inserts a sixth step named `train.dataset.validate`. That
step checks that every row in `pairs.csv` has nonempty text in the mapped `query` and `positive`
columns before training starts.

After training finishes, `evaluate` in `steps.py` encodes each held-out question and each unique
answer. It ranks the answers by similarity and returns `mean_reciprocal_rank`, where higher is
better. Import `ModelExport` from `mivern_forge` in new step files. This example
keeps the imports used in the recorded GPU run.

[`examples/how-to/train-an-embedding-model/steps.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/train-an-embedding-model/steps.py)
```python
"""Measure how well an embedding model finds the answer to a held-out question."""

from __future__ import annotations

from pandas import DataFrame

from mivern_forge import Evaluation, Metric, Score
from mivern_forge.adapters.base import ModelExport

RECIPROCAL_RANK = Metric("mean_reciprocal_rank", version="1", higher_is_better=True)


def evaluate(model: ModelExport, benchmark: DataFrame) -> Evaluation:
    import torch
    from sentence_transformers import SentenceTransformer

    device = "cuda" if torch.cuda.is_available() else "cpu"
    encoder = SentenceTransformer(str(model.path), device=device, local_files_only=True)
    answers = list(dict.fromkeys(benchmark["answer"]))
    similarity = encoder.similarity(
        encoder.encode(list(benchmark["question"])), encoder.encode(answers)
    )
    total = 0.0
    for scores, answer in zip(similarity, benchmark["answer"], strict=True):
        rank = 1 + int((scores > scores[answers.index(answer)]).sum())
        total += 1 / rank
    count = len(benchmark)
    return Evaluation(
        benchmark="benchmark",
        settings={"candidates": len(answers)},
        scores=[Score(RECIPROCAL_RANK, total / count, evaluated=count, expected=count)],
    )
```

Plan the pipeline first to check the YAML and compute requests without running any step:

```bash
forge plan train.yaml
```

On CPU, stderr reports that both compute steps run locally:

```text
forge: train runs on this machine in its own process (CPU only)
forge: evaluate runs on this machine in its own process (CPU only)
```

Now run `train.yaml`:

```bash
forge run train.yaml --run-id first
```

Forge fetches the pinned model, validates the pairs, runs 40 steps on CPU, and scores the trained
model. Alongside the step progress lines, stderr prints the training start and each saved
checkpoint path:

```text
Training 48 local examples with mnrl on cpu
Training starts after step 0
forge: Saved checkpoint attempts/<attempt>/gen-<start>/checkpoints/checkpoint-20
forge: Saved checkpoint attempts/<attempt>/gen-<start>/checkpoints/checkpoint-40
```

At a terminal, stdout shows the output path for `evaluate`. Pass `--json` to print every output
reference and `"status": "succeeded"`. On an Apple silicon Mac with no Hub token, `first`
finished in 42 seconds. It measured a `mean_reciprocal_rank` of `0.9375` across 16 of 16
questions.

The folder has no separate pipeline for the untouched base model. To score the base model on the
same benchmark, copy `train.yaml`, remove `pairs` and `train`, and pass `model: step://base/result`
to `evaluate`. Running that copy as `--run-id baseline` reused `base` and `benchmark`. It
measured `0.698958` (`0.6989583333333333`). Comparing both runs with
`forge compare baseline first --step evaluate` printed:

```text
evaluate
  METRIC                SCOPE  baseline  first   DIFFERENCE  RESULT
  mean_reciprocal_rank  all    0.698958  0.9375  +0.238542   ✓ first is better
```

Sixteen held-out questions show only that the workflow works. They say nothing about model
quality.

Run `forge show first --all` to inspect every step, its artifact path, and its log file. See
[Inspect a run and its artifacts](https://docs.mivern.ai/forge/guides/inspect-a-run) and [Compare two runs](https://docs.mivern.ai/forge/guides/compare-runs).

## Stop with Ctrl-C and resume

`train` sets `compute: {max_duration: 30m}` so Forge provides `FORGE_CHECKPOINT_DIR` and
`FORGE_RESUME_DIR`. In the recipe, `save_steps: 20` tells `SentenceTransformersAdapter` to save a
checkpoint every 20 steps.

Start a second run under a new run ID and press Ctrl-C after Forge prints the `checkpoint-20`
line:

```bash
forge run train.yaml --run-id resumed
```

Forge reuses `base`, `benchmark`, `pairs`, and `train.dataset.validate` from `first`. After
Ctrl-C, Forge exits with code `130` and prints the resume command on stderr:

```text
Training starts after step 0
forge: Saved checkpoint attempts/<attempt>/gen-<start>/checkpoints/checkpoint-20
forge: Run resumed interrupted. To resume:
forge run <path>/train.yaml --workspace <path>/.forge --run-id resumed --resume
```

Run the printed command, or use the short form from your copied folder:

```bash
forge run train.yaml --run-id resumed --resume
```

`train` sets `replay_safe: true` because a repeat writes a new result and resumes from the last
good checkpoint. `--resume` therefore continues without asking a question. Forge verifies the
checkpoint, passes it in `FORGE_RESUME_DIR`, and `train` prints `Training starts after step 20`.

On the Apple silicon Mac run above, the resumed `train` step finished in 17 seconds. Its exported
`model.safetensors` matched `first` byte for byte. Comparing both runs with
`forge compare first resumed --step evaluate` printed:

```text
evaluate
  METRIC                SCOPE  first   resumed  DIFFERENCE  RESULT
  mean_reciprocal_rank  all    0.9375  0.9375   0           tie
```

Run `forge show resumed --all` to see the `resumed from` line under `train`:

```text
    resumed from  attempts/<attempt>/gen-<start>/checkpoints/checkpoint-20
```

See [Save and resume checkpoints](https://docs.mivern.ai/forge/guides/checkpoints) and
[Resume a failed or interrupted local run](https://docs.mivern.ai/forge/guides/resume-and-retry) for `replay_safe: false`,
`forge retry`, and choosing a specific checkpoint.

## Use your own CSV

Replace `pairs.csv` and `benchmark.csv` with your own files, or change `path` in the `pairs` and
`benchmark` steps. Keep your evaluation questions out of the training file. If your benchmark
uses column names other than `question` and `answer`, update those column names in `steps.py`.

Tell Forge which training CSV columns match each training role under `fields` in `train.yaml`.
Each key in `fields` names a role that `SentenceTransformersAdapter` expects. Each value names a
column in your CSV. For example, if your file has `prompt` and `passage` columns, write:

```yaml
        dataset:
          from: step://pairs/result
          fields: {query: prompt, positive: passage}
```

Choose the `objective` in `recipe` based on the columns you have:

- `mnrl` uses Multiple Negatives Ranking Loss. Use it when each row has a `query` and a matching
  `positive` answer, and other positives in the same batch can act as negatives. It needs
  `query`, `positive`, and at least 2 rows.
- `mnrl_hard_negatives` also uses Multiple Negatives Ranking Loss, with an extra wrong answer per
  row. Use it when you have close distractors that the model confuses with the right answer. It
  needs `query`, `positive`, `negative`, and at least 2 rows.
- `triplet` uses Triplet Loss. Use it when you want each row to compare its `query` directly
  against one `positive` and one `negative` without relying on in-batch negatives. It needs
  `query`, `positive`, `negative`, and at least 1 row.

Every mapped column must hold one nonempty string per row. If your dataset stores a list of
negatives per row, add a preparation step to pick one negative per row before training. See
[Bind a dataset to a consumer](https://docs.mivern.ai/forge/guides/bind-a-dataset) and
[`SentenceTransformersTrainConfig`](https://docs.mivern.ai/forge/reference/python/adapters#sentencetransformerstrainconfig).

`PandasAdapter` defaults to 1 MiB per CSV file and allows `max_source_bytes` up to 64 MiB. For
larger datasets, store shards in Parquet and read them with `ParquetAdapter`.

## Run on a GPU at Modal

`train-gpu.yaml` runs the same training and evaluation steps on a Modal T4 GPU. Two settings
differ from `train.yaml`. First, the `trainer` adapter sets `device: cuda` because requesting a
GPU in `compute` does not change the adapter device on its own:

[`examples/how-to/train-an-embedding-model/train-gpu.yaml` (excerpt)](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/train-an-embedding-model/train-gpu.yaml)
```yaml
  trainer: {type: sentence_transformers, config: {device: cuda}}
```

Second, `train` requests a T4 GPU, CPU cores, and memory in `compute`. The `evaluate` step
requests a T4 GPU too:

[`examples/how-to/train-an-embedding-model/train-gpu.yaml` (excerpt)](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/train-an-embedding-model/train-gpu.yaml)
```yaml
    compute: {gpus: 1, device_type: t4, cpu: 4, memory: 16384, max_duration: 30m}
```

`modal.yaml` names the Modal provider, the version 2 Volume, a digest-pinned GPU container image,
and a queue time limit:

[`examples/how-to/train-an-embedding-model/modal.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/train-an-embedding-model/modal.yaml)
```yaml
provider: modal
volume: my-forge-files
image: gcr.io/kaggle-gpu-images/python@sha256:fc720c15545eb096a510e1f085b17fc118387a007599424d953a4f327b71cacf
max_queue_time: 15m
```

The container image in `modal.yaml` is 22 GB. In the
[recorded run](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-embedding-gpu-run.md), Modal needed 6 minutes 19 seconds to
prepare it for the first step, and 1 second for the next one.
The image holds `datasets` 4.8.5, below the `datasets>=5` requirement of the
`sentence-transformers` extra. The example trains with that version. For your own training, choose
an image that has the versions you need.

To check the GPU pipeline and profile offline, run `forge plan` with `--profile`. Offline
planning needs no Modal login, needs no `--allow-modal`, makes no network calls, and costs
nothing:

```bash
forge plan train-gpu.yaml --profile modal.yaml
```

Stderr shows where each step runs and which inputs Forge would upload to the Volume:

```text
forge: train runs on Modal, with its files in Volume my-forge-files (1 t4 GPU)
forge: Forge uploads input dataset of train to the Volume, unless it is there
forge: Forge uploads input forge_check_dataset of train to the Volume, unless it is there
forge: Forge uploads input model of train to the Volume, unless it is there
forge: evaluate runs on Modal, with its files in Volume my-forge-files (1 t4 GPU)
forge: Note for step evaluate. A Modal preemption may end this step with replay-refused.
forge: Forge uploads input benchmark of evaluate to the Volume, unless it is there
```

To run on Modal, install the `modal` extra, sign in to Modal, and create the version 2 Volume
named in `modal.yaml` by following [Run a step on a Modal GPU](https://docs.mivern.ai/forge/guides/run-on-modal). Running
steps on Modal bills your account, including outgoing traffic for checkpoints and outputs. Read
[What limits cost and what does not](https://docs.mivern.ai/forge/guides/run-on-modal#what-limits-cost-and-what-does-not)
before passing `--allow-modal`:

```bash
forge run train-gpu.yaml --profile modal.yaml --run-id gpu-first --allow-modal
```

The recorded run took 9 minutes 16 seconds and reached the same `mean_reciprocal_rank` as the CPU run,
0.9375. It cost $0.04 before allowances.

## Release and publish

Create a Markdown card file such as `card.md` with YAML front matter that declares the license
for your model:

```markdown
---
license: apache-2.0
---
# Tool library embeddings

Fine-tuned from `sentence-transformers/all-MiniLM-L6-v2` on tool-library question and answer pairs.
```

Build a checked local release bundle from run `first`:

```bash
forge release first --model train --evaluation evaluate --card card.md
```

On the Apple silicon Mac run above, Forge printed (with the workspace path shortened):

```text
Release b64185a1d5e5  model  from run first, step train
Files       8 payload files, 91,578,217 bytes
Card        .../.forge/releases/b64185a1d5e53a0d844b1e6dc4764a96891d76509cd669af0e4a28cef0d84813/README.md
Licence     apache-2.0
Left out    README.md (Replaced by the release card)
Source      model sentence-transformers/all-MiniLM-L6-v2 at 1110a243fdf4706b3f48f1d95db1a4f5529b4d41  licence apache-2.0
Score       mean_reciprocal_rank [all] 0.9375 (16 of 16)
Findings that block a publish:
  87eb206d0e4d  licence-unknown  Step 'pairs' (output 'result') has no known Hub licence
```

Forge reads the pinned Hub card for `sentence-transformers/all-MiniLM-L6-v2` and checks its
license. It finds no known Hub license for `pairs` because `pairs.csv` came from a local file.
That finding blocks `forge publish` until you record an override with a reason.

After you sign in to the Hub with a write token, record the override for your target repository
using the finding ID from `forge release`:

```bash
forge publish <release> --to <owner>/<name> --override <finding> \
  --reason "Local CSV authored for this model"
```

Add `--public` if the repository already exists and is public. The override applies only to that
finding for that repository and visibility.

After Forge saves the override, follow
[Post-train a model and publish it](https://docs.mivern.ai/forge/guides/post-train-and-publish#preview-the-publish) to preview
the upload and publish it with `--confirm`. See [`forge publish`](https://docs.mivern.ai/forge/reference/cli/publish)
for every option.

When you finish with a workspace, list the working copies and checkpoints that you can remove:

```bash
forge prune
```

On the Mac run above, `forge prune` listed 1.3 GB in 8 folders for `first`. It kept the trained
model, the evaluation, and the release bundle. Run the `--confirm` command on the last line to
delete that list.

## Limits

- Sixteen held-out questions show that the workflow works. They say nothing about model quality.
- `train-gpu.yaml` ran once at Modal, on one T4 GPU. Nothing interrupted that run, so nobody has
  seen this adapter resume on a GPU.
- The image in `modal.yaml` is 22 GB. It holds `datasets` 4.8.5, below the `>=5` version in the
  `sentence-transformers` extra.
- A local model folder works only on this machine. Forge does not upload it to Modal.
  `forge release` also cannot add a Hub `base_model` for it.
- `SentenceTransformersAdapter` supports only native `Transformer`, `Pooling`, and `Normalize`
  modules in `modules.json`. It rejects PEFT adapters and loader overrides. See
  [Adapter limits](https://docs.mivern.ai/forge/reference/limits#adapter-limits).
- `SentenceTransformersAdapter.train` saves checkpoints only when `save_steps` is set and the
  step declares `compute`. Forge keeps saved checkpoints and working copies until you run
  [`forge prune`](https://docs.mivern.ai/forge/reference/cli/prune).
- `forge release` checks source licenses only for pinned Hub repositories fetched through
  `HubAdapter`. Local CSV inputs create a `licence-unknown` finding that needs `--override` and
  `--reason` before publishing.

## Related pages

- [Post-train a model and publish it](https://docs.mivern.ai/forge/guides/post-train-and-publish)
- [Fetch files from Hugging Face Hub](https://docs.mivern.ai/forge/guides/fetch-from-the-hub)
- [Bind a dataset to a consumer](https://docs.mivern.ai/forge/guides/bind-a-dataset)
- [Save and resume checkpoints](https://docs.mivern.ai/forge/guides/checkpoints)
- [Resume a failed or interrupted local run](https://docs.mivern.ai/forge/guides/resume-and-retry)
- [Inspect a run and its artifacts](https://docs.mivern.ai/forge/guides/inspect-a-run)
- [Compare two runs](https://docs.mivern.ai/forge/guides/compare-runs)
- [Run a step on a Modal GPU](https://docs.mivern.ai/forge/guides/run-on-modal)
- [Python API reference](https://docs.mivern.ai/forge/reference/python/adapters#training-adapters-and-exports)
- [CLI reference](https://docs.mivern.ai/forge/reference/cli)
- [Limits](https://docs.mivern.ai/forge/reference/limits)
