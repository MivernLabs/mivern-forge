# Introduction

Mivern Forge is a Python library and CLI for building and running machine-learning pipelines from Python functions or YAML files.

Training workflows often break when code edits, dataset changes, or interrupted runs leave stale files behind. Forge tracks the code, environment, parameters, and inputs behind each step. It stores step outputs as verified artifacts and reuses cached outputs only when every input and file check matches. See [Artifacts](../concepts/artifacts.md) and [Identity](../concepts/identity.md) for how Forge verifies outputs and detects changes.

## What Forge does today

You can use Forge to build workflows with these features:

- Write pipelines in Python with `Pipeline` and `Step`, or in YAML with the `mivern.forge/v1` schema.
- Inspect a compiled plan before running it with `Pipeline.plan()` or `forge plan`.
- Store step outputs as verified artifacts and check them before downstream steps read them.
- Reuse verified results across runs in a workspace when a step opts into shared caching.
- Reattach to completed runs and resume failed or cancelled local runs when steps allow replay.
- Bind tabular datasets to semantic roles with `DatasetBinding`, ordered `Preparation` transforms, `Resolve` field selectors, and row validation.
- Read CSV and Parquet data with `PandasAdapter` and sharded Parquet tables with `ParquetAdapter`.
- [Fetch pinned model and dataset files](../how-to/fetch-from-the-hub.md) with `HubAdapter`.
- Fine-tune embedding models from a local directory or an earlier step with `SentenceTransformersAdapter` and `TrainingRequest`, then export verified model directories with `ModelExport`.
- Run pipelines locally in serial or bounded parallel mode (`LocalExecutor`), run selected CPU or GPU steps on Modal (`--profile FILE --allow-modal`), or pass a custom `ExecutionAdapter` in Python.

## Current limits

Forge has these limits today:

- Local execution supports macOS and Linux only. Forge does not support native Windows.
- The CLI has no `--version` command, and Python has no public `Pipeline.cancel()` method.
- Steps with a `compute` request can [save checkpoints](../how-to/save-checkpoints.md) and resume from them. `SentenceTransformersAdapter.train` does so when its recipe has `save_steps`.
- `SentenceTransformersAdapter` does not download models or upload to Hugging Face Hub. It takes its model from an earlier step, such as a `HubAdapter` fetch, or from a local directory.
- With a Modal profile, Forge sends each step with `compute` to Modal and keeps run state in the local workspace. See [Run a step on a Modal GPU](../how-to/run-a-step-on-modal.md).
- YAML uses the `local` executor. Python also accepts custom execution adapters.

See [Limits](../reference/limits.md) for size bounds and platform constraints.

## Where to go next

1. Follow [Installation](installation.md) to create a Python 3.11+ environment with `uv` and install Forge.
2. Run your first Python pipeline in [Quickstart with Python](quickstart-python.md).
3. Run the same pipeline from YAML and the CLI in [Quickstart with YAML](quickstart-yaml.md).
4. Prepare a local model and run a training and evaluation pipeline in [Train and evaluate a model](tutorial-train-and-evaluate.md).
5. Read [Pipelines, steps, and runs](../concepts/pipelines-steps-runs.md) to learn how Forge plans, verifies, and reuses work.
