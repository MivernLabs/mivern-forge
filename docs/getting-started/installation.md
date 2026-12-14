# Installation

Install Mivern Forge from a local checkout with `uv`. The base package requires Python 3.11 or later and depends directly on only Pydantic (`>=2.13.4`) and PyYAML (`>=6.0.3`).

## Supported platforms

Forge documents macOS and Linux as local hosts. Local state control imports Python's `fcntl` module and acquires nonblocking exclusive `flock` locks alongside SQLite, so native Windows is not supported.

## Prerequisites

Before you install Forge, set up `uv` and clone the repository:

1. Install `uv` by following the [uv installation guide](https://docs.astral.sh/uv/getting-started/installation/).
2. Clone the Forge repository and change into it. The repository is private, so cloning it requires access:

```bash
git clone https://github.com/MivernLabs/mivern-forge.git
cd mivern-forge
```

Every later command in these guides starts from this folder, the Forge package root.

## Install the base package

From the Forge package root, create a virtual environment with Python 3.11 or later:

```bash
uv venv --python 3.11 .venv
uv pip install --exclude-newer '7 days' --python .venv/bin/python .
source .venv/bin/activate
```

The `--exclude-newer '7 days'` flag skips package releases newer than seven days. It requires a `uv` version that accepts durations. `uv` 0.11.25 and 0.13.13 both accept these commands.

The `uv`-managed environment does not include `pip`, so run package installs with `uv pip`.

## Install optional extras

Install optional dependencies only for the adapters you use. From the Forge package root, run:

```bash
uv pip install --exclude-newer '7 days' --python .venv/bin/python '.[EXTRA]'
```

Replace `EXTRA` with one or more comma-separated extra names:

| Extra | What it installs | What it enables |
| --- | --- | --- |
| `pandas` | Pandas (`>=3,<4`), PyArrow (`>=24,<25`) | `PandasAdapter`, `ParquetAdapter`, DataFrame and sharded table artifact codecs |
| `sentence-transformers` | `pandas` extra, Sentence Transformers (`>=5.6,<6`), Datasets (`>=5,<6`), Accelerate (`>=1.14,<2`) | `SentenceTransformersAdapter` for local training |
| `modal` | Modal SDK (`1.5.5`) | Hosted Modal execution with a reviewed image and existing Volume v1 |

The `sentence-transformers` extra does not download model weights. You prepare local model files in a separate step, as shown in [Train and evaluate a model](tutorial-train-and-evaluate.md).

See [Extras](../reference/extras.md) for full details.

## Verify the installation

Check that the `forge` command is available in your active environment:

```bash
forge --help
```

Forge prints its usage summary to stdout and exits with status `0`:

```text
usage: forge [-h] {run,plan} ...

Plan and run Forge pipelines

positional arguments:
  {run,plan}

options:
  -h, --help  show this help message and exit
```

You can invoke the same CLI entry point as a Python module:

```bash
python -m mivern_forge --help
```

The CLI has no `--version` flag.

## Next steps

Build and run your first pipeline in [Quickstart with Python](quickstart-python.md), or run the YAML version in [Quickstart with YAML](quickstart-yaml.md). Both quickstarts need only the base installation.
