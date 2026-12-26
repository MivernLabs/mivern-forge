---
title: Mivern Forge
description: Orchestrate Python and YAML ML pipelines with verified artifacts, safe reuse and optional Modal GPU execution.
---

Mivern Forge is a Python library and CLI for building and running machine-learning pipelines from Python functions or YAML files.

Training workflows often break when code edits, dataset changes, or interrupted runs leave stale files behind. Forge tracks the code, environment, parameters, and inputs behind each step. It stores step outputs as verified artifacts and reuses cached outputs only when every input and file check matches. See [Artifacts](https://docs.mivern.ai/forge/concepts/artifacts) and [Identity](https://docs.mivern.ai/forge/concepts/identity) for how Forge verifies outputs and detects changes.

## What Forge does today

You can use Forge to build workflows with these features:

- Write pipelines in Python with `Pipeline` and `Step`, or in YAML with the `mivern.forge/v1` schema.
- Inspect a compiled plan before running it with `Pipeline.plan()` or `forge plan`.
- Store step outputs as verified artifacts and check them before downstream steps read them.
- Reuse verified results across runs in a workspace when a step opts into shared caching.
- Reattach to completed runs and resume failed or cancelled local runs when steps allow replay.
- Bind tabular datasets to semantic roles with `DatasetBinding`, ordered `Preparation` transforms, `Resolve` field selectors, and row validation.
- Read CSV and Parquet data with `PandasAdapter` and sharded Parquet tables with `ParquetAdapter`.
- [Fetch pinned model and dataset files](https://docs.mivern.ai/forge/guides/fetch-from-the-hub) with `HubAdapter`.
- Fine-tune embedding models from a local directory or an earlier step with `SentenceTransformersAdapter` and `TrainingRequest`, then export verified model directories with `ModelExport`.
- Use `concurrency` to run independent local steps in parallel. Use `--profile FILE --allow-modal` to run selected CPU or GPU steps on Modal.

## Current limits

Forge has these limits today:

- Local execution supports macOS and Linux only. Forge does not support native Windows.
- Python has no public `Pipeline.cancel()` method.
- Steps with a `compute` request can [save checkpoints](https://docs.mivern.ai/forge/guides/checkpoints) and resume from them. `SentenceTransformersAdapter.train` does so when its recipe has `save_steps`.
- `SentenceTransformersAdapter` does not download models or upload to Hugging Face Hub. It takes its model from an earlier step, such as a `HubAdapter` fetch, or from a local directory.
- With a Modal profile, Forge sends each step with `compute` to Modal and keeps run state in the local workspace. See [Run a step on a Modal GPU](https://docs.mivern.ai/forge/guides/run-on-modal).
- YAML sets local concurrency in the `executor` block. Python sets it on `Pipeline`, `Pipeline.run` or `Pipeline.retry`.

See [Limits](https://docs.mivern.ai/forge/reference/limits) for size bounds and platform constraints.

## Where to go next

1. Follow [Installation](https://docs.mivern.ai/forge/getting-started/install) to create a Python 3.11+ environment with `uv` and install Forge.
2. Run your first Python pipeline in [Quickstart with Python](https://docs.mivern.ai/forge/getting-started/quickstart-python).
3. Run the same pipeline from YAML and the CLI in [Quickstart with YAML](https://docs.mivern.ai/forge/getting-started/quickstart-yaml).
4. Prepare a local model and run a training and evaluation pipeline in [Train and evaluate a model](https://docs.mivern.ai/forge/getting-started/first-ml-pipeline).
5. Read [Pipelines, steps, and runs](https://docs.mivern.ai/forge/concepts/pipelines-steps-runs) to learn how Forge plans, verifies, and reuses work.

## How-to guides

Each guide solves one task and runs from the files in `examples/how-to/`.
To train with your own code, publish the model files from a step and score them in
another step, as the [tutorial](https://docs.mivern.ai/forge/getting-started/first-ml-pipeline) does.

- [Fetch files from Hugging Face Hub](https://docs.mivern.ai/forge/guides/fetch-from-the-hub)
- [Pass files and models between steps](https://docs.mivern.ai/forge/guides/files-and-models)
- [Run independent steps in parallel](https://docs.mivern.ai/forge/guides/run-parallel-steps)
- [Run a step on a GPU or with a time limit](https://docs.mivern.ai/forge/guides/local-compute)
- [Save and resume checkpoints](https://docs.mivern.ai/forge/guides/checkpoints)
- [Run a step on a Modal GPU](https://docs.mivern.ai/forge/guides/run-on-modal)
- [Bind a dataset to a consumer](https://docs.mivern.ai/forge/guides/bind-a-dataset)
- [Clean and deduplicate text with datatrove](https://docs.mivern.ai/forge/guides/clean-text-with-datatrove)
- [Resume a failed or interrupted local run](https://docs.mivern.ai/forge/guides/resume-and-retry)
- [Inspect a run and its artifacts](https://docs.mivern.ai/forge/guides/inspect-a-run)
- [Compare two runs](https://docs.mivern.ai/forge/guides/compare-runs)
- [Train an embedding model](https://docs.mivern.ai/forge/guides/train-embeddings)
- [Post-train a model and publish it](https://docs.mivern.ai/forge/guides/post-train-and-publish)
- [Wrap a library in an adapter](https://docs.mivern.ai/forge/guides/write-an-adapter)
