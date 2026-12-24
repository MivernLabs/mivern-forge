# Installation

Install Mivern Forge from a local checkout with `uv`. The base package requires Python 3.11 or later and depends directly on Pydantic and PyYAML. See [Optional extras](../reference/extras.md) for exact version constraints.

## Supported platforms

Forge supports macOS and Linux for local runs. Forge does not support native Windows. See [Limits](../reference/limits.md) for local platform requirements.

## Prerequisites

Set up `uv` and clone the repository first:

1. Install `uv` by following the [uv installation guide](https://docs.astral.sh/uv/getting-started/installation/).
2. Clone the Forge repository and change into it. The repository is private, so cloning requires access:

```bash
git clone https://github.com/MivernLabs/mivern-forge.git
cd mivern-forge
```

Every later command in these guides starts from this folder, the Forge package root.

## Install the base package

From the Forge package root, create a virtual environment and install Forge:

```bash
uv venv --python 3.11 .venv
uv pip install --exclude-newer '7 days' --python .venv/bin/python .
source .venv/bin/activate
```

What each flag changes:

- `--python 3.11` selects Python 3.11 for the `.venv` environment.
- `--exclude-newer '7 days'` skips package releases newer than seven days. It requires a `uv` version that accepts durations (`uv` 0.11.25 and 0.13.13 accept it).
- `--python .venv/bin/python` installs Forge and its dependencies into `.venv`.

The `uv`-managed environment does not include `pip`, so run package installs with `uv pip`.

## Install optional extras

Install optional dependencies only for the adapters you use. From the Forge package root, run:

```bash
uv pip install --exclude-newer '7 days' --python .venv/bin/python '.[EXTRA]'
```

Replace `EXTRA` with one or more comma-separated extra names:

| Extra | What it enables |
| --- | --- |
| `hub` | `HubAdapter` for pinned model and dataset files |
| `pandas` | `PandasAdapter`, `ParquetAdapter`, DataFrame and sharded table artifacts |
| `sentence-transformers` | Everything in `pandas`, plus `SentenceTransformersAdapter` for local training |
| `modal` | Per-step Modal execution with an existing version 2 Volume |

The `sentence-transformers` extra installs only Python packages and does not download model weights. You prepare local model files separately in [Train and evaluate a model](tutorial-train-and-evaluate.md).

See [Optional extras](../reference/extras.md) for exact package names and version ranges.

## Verify the installation

Check that the `forge` command works in your active environment:

```bash
forge --help
```

`--help` prints the CLI usage summary to stdout and exits with status `0`:

```text
usage: forge [-h] {run,plan} ...

Plan and run Forge pipelines

positional arguments:
  {run,plan}

options:
  -h, --help  show this help message and exit
```

You can also run the same CLI entry point as a Python module with `-m mivern_forge`:

```bash
python -m mivern_forge --help
```

The CLI has no `--version` flag. See [CLI reference](../reference/cli.md) for all commands and flags.

## Next steps

Build and run your first pipeline in [Quickstart with Python](quickstart-python.md), or run the YAML version in [Quickstart with YAML](quickstart-yaml.md). Both quickstarts need only the base installation.
