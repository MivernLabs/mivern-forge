# Introduction

Mivern Forge is a Python library and CLI for building and running machine-learning pipelines from Python functions or YAML declarations.

Machine-learning workflows often break when code edits, dataset changes, or interrupted runs leave stale files behind. Forge tracks the code, environment, parameters, and inputs behind each step. It stores step outputs as verified artifacts with SHA-256 manifests and reuses cached outputs only when every input and file digest matches.

## What Forge does today

With Forge, you can build workflows using these features:

- Author pipelines in Python with `Pipeline` and `Step`, or in YAML with the `mivern.forge/v1` schema.
- Inspect a compiled plan before execution with `Pipeline.plan()` or `forge plan`.
- Store step outputs as verified artifacts with completion manifests, SHA-256 payload digests, and input lineage.
- Reuse verified results across runs in a workspace when a step opts into shared caching.
- Reattach to completed runs and resume failed or cancelled local runs when steps allow replay.
- Bind tabular datasets to semantic roles with `DatasetBinding`, ordered `Preparation` transforms, `Resolve` field selectors, and row validation.
- Read CSV and Parquet data with `PandasAdapter` and sharded Parquet tables with `ParquetAdapter`.
- Fine-tune local embedding models with `SentenceTransformersAdapter` and `TrainingRequest`, then export verified inference directories with `ModelExport`.
- Run pipelines locally with serial or bounded parallel execution (`LocalExecutor`), run on Modal with a built-in CPU profile (`--allow-modal`), or pass a custom `ExecutionAdapter` in Python.

## Current limits

Forge has these limits:

- Local execution supports macOS and Linux only. Native Windows is not supported because local control uses POSIX file locks.
- The CLI has no `cancel`, `status`, `logs`, or `--version` commands, and Python has no public `Pipeline.cancel()` method.
- Default local `Pipeline.run()` does not expose checkpoint saving or automatic checkpoint recovery, and `SentenceTransformersAdapter` disables training checkpoints.
- `SentenceTransformersAdapter` trains from an existing local model directory only and does not download models or publish to Hugging Face Hub.
- Built-in Modal execution runs a single serial CPU graph on a worker, rejects GPU or per-step placement, and does not support `--resume`.
- Remote execution returns artifact references whose payloads cannot be read locally through `.path` or `.value`.
- YAML supports only the built-in `local` and `modal` executors.

See [Limits](../reference/limits.md) for the full list of size bounds and platform constraints.

## Where to go next

1. Follow [Installation](installation.md) to create a Python 3.11+ environment with `uv` and install Forge.
2. Run your first Python pipeline in [Quickstart with Python](quickstart-python.md).
3. Run the same pipeline from YAML and the CLI in [Quickstart with YAML](quickstart-yaml.md).
4. Prepare a local model and run a complete training and evaluation pipeline in [Train and evaluate a model](tutorial-train-and-evaluate.md).
5. Read [Pipelines, steps, and runs](../concepts/pipelines-steps-runs.md) to learn how Forge plans, verifies, and reuses work.
