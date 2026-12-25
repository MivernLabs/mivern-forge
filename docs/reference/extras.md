# Optional extras

Mivern Forge keeps its base installation small and loads optional adapters lazily. Install only the extras your pipelines require.

## Base installation

The base package requires Python 3.11 or later and installs:

- `Pydantic >=2.13.4`
- `PyYAML >=6.0.3`

The base package supports Python and YAML pipeline authoring, planning, local execution, JSON artifacts, verified caching, and the `forge` CLI.

## Extras summary

| Extra | Packages installed | What it enables |
| --- | --- | --- |
| `hub` | `huggingface_hub >=2.1,<3`, `httpx2 >=2,<3` | `HubAdapter` for [fetching pinned model and dataset files](../how-to/fetch-from-the-hub.md), and [`forge publish`](cli.md#forge-publish). |
| `pandas` | `Pandas >=3,<4`, `PyArrow >=24,<25` | `PandasAdapter` (`read_csv`, `read_parquet`, `concat`), DataFrame artifact codec, `ParquetAdapter` (`read_shards`, `SourceShard`), and sharded Parquet table codec (`TableExport`, `DatasetInput`). |
| `sentence-transformers` | Everything in `pandas`, plus `Sentence Transformers >=5.6,<6`, `Datasets >=5,<6`, `Accelerate >=1.14,<2` | `SentenceTransformersAdapter` (`train`, `fine_tune`), `TrainingRequest` execution with `SentenceTransformersTrainConfig`, and local model export verification. |
| `modal` | `Modal SDK 1.7.0` | Per-step Modal execution with an existing version 2 Volume. |

## Install command

From the Forge package root with a `uv` virtual environment at `.venv`, install one or more extras with:

```bash
uv pip install --exclude-newer '7 days' --python .venv/bin/python '.[pandas]'
```

To install multiple extras together, separate them with commas:

```bash
uv pip install --exclude-newer '7 days' --python .venv/bin/python '.[modal,sentence-transformers]'
```

## Model weights are not installed by extras

Installing `.[sentence-transformers]` installs only Python packages. Neither the installer nor `SentenceTransformersAdapter` downloads model weights. Fetch a pinned model in an earlier step with [`HubAdapter`](../how-to/fetch-from-the-hub.md), which needs the `hub` extra, or prepare a local model directory as shown in [Train and evaluate a model](../getting-started/tutorial-train-and-evaluate.md).
