---
title: Install Forge
description: Install Mivern Forge 0.1.0 from GitHub with uv, add optional extras and verify the forge CLI.
---

Install Mivern Forge from GitHub with `uv`. The base package requires Python 3.11 or later and depends directly on Pydantic and PyYAML. See [the extras summary](https://docs.mivern.ai/forge/getting-started/install#extras-summary) for exact version constraints.

## Supported platforms

Forge supports macOS and Linux for local runs. Forge does not support native Windows. See [Limits](https://docs.mivern.ai/forge/reference/limits) for local platform requirements.

## Prerequisites

Install `uv` by following the [uv installation guide](https://docs.astral.sh/uv/getting-started/installation/).

## Install the base package

Create and activate a virtual environment:

```bash
uv venv --python 3.11 .venv
source .venv/bin/activate
```

Install Forge:

```bash
uv pip install "mivern-forge @ git+https://github.com/MivernLabs/mivern-forge"
```

Clone the repository if you want to run the examples from a checkout:

```bash
git clone https://github.com/MivernLabs/mivern-forge.git
cd mivern-forge
```

The `uv`-managed environment does not include `pip`, so run package installs with `uv pip`.

## Install optional extras

Install optional dependencies only for the adapters you use. From your virtual environment, run:

```bash
uv pip install --exclude-newer '7 days' --python .venv/bin/python "mivern-forge[EXTRA] @ git+https://github.com/MivernLabs/mivern-forge"
```

Replace `EXTRA` with one or more comma-separated extra names:

| Extra | What it enables |
| --- | --- |
| `hub` | `HubAdapter` for pinned model and dataset files |
| `pandas` | `PandasAdapter`, `ParquetAdapter`, DataFrame and sharded table artifacts |
| `sentence-transformers` | Everything in `pandas`, plus `SentenceTransformersAdapter` for local training |
| `modal` | Per-step Modal execution with an existing version 2 Volume |

The `sentence-transformers` extra installs only Python packages and does not download model weights. You prepare local model files separately in [Train and evaluate a model](https://docs.mivern.ai/forge/getting-started/first-ml-pipeline).

See [the extras summary](https://docs.mivern.ai/forge/getting-started/install#extras-summary) for exact package names and version ranges.

## Verify the installation

Check that the `forge` command works in your active environment:

```bash
forge --help
```

`--help` prints the command groups to stdout and exits with status `0`. Run
`forge run --help` for a command's arguments, options and examples.
Use `forge --version` to see the installed version. You can also run
`python -m mivern_forge --help`. See the [CLI reference](https://docs.mivern.ai/forge/reference/cli).

## Next steps

Build and run your first pipeline in [Quickstart with Python](https://docs.mivern.ai/forge/getting-started/quickstart-python), or run the YAML version in [Quickstart with YAML](https://docs.mivern.ai/forge/getting-started/quickstart-yaml). Both quickstarts need only the base installation.

Mivern Forge keeps its base installation small and loads optional adapters lazily. Install only the extras your pipelines require.

## Base installation

The base package requires Python 3.11 or later and installs:

- `Pydantic >=2.13.4`
- `PyYAML >=6.0.3`

The base package supports Python and YAML pipeline authoring, planning, local execution, JSON artifacts, verified caching, and the `forge` CLI.

## Extras summary

| Extra | Packages installed | What it enables |
| --- | --- | --- |
| `hub` | `huggingface_hub >=2.1,<3`, `httpx2 >=2,<3` | `HubAdapter` for [fetching pinned model and dataset files](https://docs.mivern.ai/forge/guides/fetch-from-the-hub), and [`forge publish`](https://docs.mivern.ai/forge/reference/cli/publish). |
| `pandas` | `Pandas >=3,<4`, `PyArrow >=24,<25` | `PandasAdapter` (`read_csv`, `read_parquet`, `concat`), DataFrame artifact codec, `ParquetAdapter` (`read_shards`, `SourceShard`), and sharded Parquet table codec (`TableExport`, `DatasetInput`). |
| `sentence-transformers` | Everything in `pandas`, plus `Sentence Transformers >=5.6,<6`, `Datasets >=5,<6`, `Accelerate >=1.14,<2` | `SentenceTransformersAdapter` (`train`, `fine_tune`), `TrainingRequest` execution with `SentenceTransformersTrainConfig`, and local model export verification. |
| `modal` | `Modal SDK 1.7.0` | Per-step Modal execution with an existing version 2 Volume. |

## Install command

From a `uv` virtual environment, install one or more extras with:

```bash
uv pip install --exclude-newer '7 days' "mivern-forge[pandas] @ git+https://github.com/MivernLabs/mivern-forge"
```

To install multiple extras together, separate them with commas:

```bash
uv pip install --exclude-newer '7 days' "mivern-forge[modal,sentence-transformers] @ git+https://github.com/MivernLabs/mivern-forge"
```

## Model weights are not installed by extras

Installing the `sentence-transformers` extra installs only Python packages. Neither the installer nor `SentenceTransformersAdapter` downloads model weights. Fetch a pinned model in an earlier step with [`HubAdapter`](https://docs.mivern.ai/forge/guides/fetch-from-the-hub), which needs the `hub` extra, or prepare a local model directory as shown in [Train and evaluate a model](https://docs.mivern.ai/forge/getting-started/first-ml-pipeline).
