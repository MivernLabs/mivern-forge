---
title: Train an embedding model
description: Fine-tune Sentence Transformers on CPU or Modal with checkpoints, evaluation and a checked release bundle.
---

Fine-tune a public Sentence Transformers model on your own question-and-answer CSV, save checkpoints, score retrieval on held-out questions, and build a checked release bundle. The whole workflow runs locally on your laptop CPU with no Hub token and no Modal account. An optional section at the end shows moving training to a Modal GPU.

## Install extras and copy the example

Install Forge with the `hub` and `sentence-transformers` extras (this also installs Pandas and PyArrow; see [Install Forge](https://docs.mivern.ai/forge/getting-started/install)):

```bash
uv pip install "mivern-forge[hub,sentence-transformers] @ git+https://github.com/MivernLabs/mivern-forge"
```

From your [copy of the repository](https://docs.mivern.ai/forge/getting-started/install#get-the-examples), copy `examples/how-to/train-an-embedding-model` to a working folder and run every command below from there:

```bash
cp -R examples/how-to/train-an-embedding-model my-embeddings
cd my-embeddings
```

One CPU run uses about 1.4 GB in `.forge`. The trained model takes 87 MB, each checkpoint takes 260 MB, and working copies take 607 MB until you run `forge prune`.

## Inspect the pipeline and evaluator

`train.yaml` fetches 8 pinned files from `sentence-transformers/all-MiniLM-L6-v2` so Forge skips extra ONNX and OpenVINO weights. It reads 48 training pairs and 16 held-out questions, validates the columns, trains for 40 steps with checkpoints every 20 steps, and scores `mean_reciprocal_rank`.

Passing the base model from an earlier step verifies the weights and records the Hub base model in `forge release`. It also lets Forge upload the model automatically if you later train remotely.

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

In new step files, import `ModelExport` directly from `mivern_forge`.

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

## Plan, train, and resume on CPU

Plan offline first, then run on CPU:

```bash
forge plan train.yaml
forge run train.yaml --run-id first
```

`forge plan` confirms both compute steps run locally:

```text
forge: train runs on this machine in its own process (CPU only)
forge: evaluate runs on this machine in its own process (CPU only)
```

`forge run` fetches the model, validates the CSV rows, trains 40 steps with a checkpoint every 20 steps, and evaluates. In a recorded Apple silicon Mac CPU run with no Hub token, `first` took 42 seconds. It scored `0.9375` MRR on 16 held-out questions, up from `0.698958` for the base model. Sixteen questions verify the workflow only and say nothing about model quality.

To score the base model yourself, copy `train.yaml` to `baseline.yaml` and remove the steps `pairs` and `train`. Set the input `model` of `evaluate` to `step://base/result`. Then compare the two runs:

```bash
forge run baseline.yaml --run-id baseline
forge compare baseline first --step evaluate
```

To test checkpoint resume, start a second run with `--run-id resumed` and press Ctrl-C when Forge prints `Saved checkpoint` with `checkpoint-20` (exit code 130). Then resume:

```bash
forge run train.yaml --run-id resumed --resume
```

Because `train` allows replay, Forge verifies `checkpoint-20` and prints `Training starts after step 20`. In the same recorded CPU run, `resumed` tied `first` at `0.9375` with identical weights. See [Save and resume checkpoints](https://docs.mivern.ai/forge/guides/checkpoints) for `forge retry` and picking a specific checkpoint.

## Use your own CSV and objective

Replace `pairs.csv` and `benchmark.csv` with your own files, keeping evaluation questions out of training rows. Map your column names under `fields` and pick an objective:

| Objective | Required roles | Minimum rows | When to use |
| --- | --- | --- | --- |
| `mnrl` | `query`, `positive` | 2 | Positive pairs using in-batch negatives. |
| `mnrl_hard_negatives` | `query`, `positive`, `negative` | 2 | Positive pairs plus one close distractor. |
| `triplet` | `query`, `positive`, `negative` | 1 | Direct triplet comparison per row. |

Every mapped column needs one nonempty string per row. `PandasAdapter` caps CSV files at 1 MiB by default (up to 64 MiB). Use `ParquetAdapter` for larger datasets (see [Bind and validate a dataset](https://docs.mivern.ai/forge/guides/bind-a-dataset)).

## Build a release bundle and override local findings

Write a `card.md` with YAML front matter declaring a license (such as `license: apache-2.0`), then build a local release bundle:

```bash
forge release first --model train --evaluation evaluate --card card.md
```

Because `pairs.csv` came from a local file rather than the Hub, `forge release` reports a blocking finding (output from the recorded CPU run):

```text
Findings that block a publish:
  87eb206d0e4d  licence-unknown  Step 'pairs' (output 'result') has no known Hub licence
```

Record an override for your target Hub repository using the finding ID from your run:

```bash
forge publish <release> --to <owner>/<name> --override <finding> \
  --reason "Local CSV authored for this model"
```

Next, follow [Post-train a model and publish it](https://docs.mivern.ai/forge/guides/post-train-and-publish) to preview and confirm the Hub upload. Afterwards, `forge prune` lists the checkpoints and working copies that you no longer need (1.3 GB in 8 folders on the recorded CPU run). It deletes them when you add the `--confirm` code that it prints.

## Train on a Modal GPU

To move training off your laptop onto a Modal T4 GPU, `train-gpu.yaml` sets `device: cuda` and adds GPU compute requests. It pairs with `modal.yaml`:

[`examples/how-to/train-an-embedding-model/train-gpu.yaml` (excerpt)](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/train-an-embedding-model/train-gpu.yaml)
```yaml
  trainer: {type: sentence_transformers, config: {device: cuda}}
```

[`examples/how-to/train-an-embedding-model/train-gpu.yaml` (excerpt)](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/train-an-embedding-model/train-gpu.yaml)
```yaml
    compute: {gpus: 1, device_type: t4, cpu: 4, memory: 16384, max_duration: 30m}
```

[`examples/how-to/train-an-embedding-model/modal.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/train-an-embedding-model/modal.yaml)
```yaml
provider: modal
volume: my-forge-files
image: gcr.io/kaggle-gpu-images/python@sha256:fc720c15545eb096a510e1f085b17fc118387a007599424d953a4f327b71cacf
max_queue_time: 15m
```

Check placement offline first without spending money:

```bash
forge plan train-gpu.yaml --profile modal.yaml
```

```text
forge: train runs on Modal, with its files in Volume my-forge-files (1 t4 GPU)
forge: Forge uploads input dataset of train to the Volume, unless it is there
forge: Forge uploads input forge_check_dataset of train to the Volume, unless it is there
forge: Forge uploads input model of train to the Volume, unless it is there
forge: evaluate runs on Modal, with its files in Volume my-forge-files (1 t4 GPU)
forge: Note for step evaluate. A Modal preemption may end this step with replay-refused.
forge: Forge uploads input benchmark of evaluate to the Volume, unless it is there
```

Read the setup, cost, and stop rules in [Run a step on Modal](https://docs.mivern.ai/forge/guides/run-on-modal) before running with `--allow-modal`. In one recorded Modal T4 run, the 22 GB image took 6m 19s to import on the first step. The full run finished in 9m 16s at `0.9375` MRR and cost $0.04 before Modal allowances. That run had no interruption, so GPU checkpoint resume was not tested.

## Limits

- `SentenceTransformersAdapter` supports native `Transformer`, `Pooling`, and `Normalize` modules only, not PEFT adapters.
- A local model folder (`config: {model: ...}`) works locally only. Forge does not upload it to Modal, and `forge release` cannot record a Hub base model for it.
- Checkpoints save only with `train` when both `save_steps` and `compute` are set. `fine_tune` always starts fresh.
- The example image in `modal.yaml` is 22 GB and bundles `datasets` 4.8.5, below the extra's `>=5` requirement. Choose an image with the versions your job needs.
- See [Limits](https://docs.mivern.ai/forge/reference/limits) for all adapter and release bounds.
