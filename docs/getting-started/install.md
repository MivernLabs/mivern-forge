---
title: Install Forge
description: Install Mivern Forge 0.4.0 from PyPI with uv, add optional extras and verify the forge CLI.
---

Install Mivern Forge 0.4.0 into your project's virtual environment from PyPI. The base package needs Python 3.11 or later on macOS or Linux and depends only on Pydantic and PyYAML. Python 3.11 to 3.14 are tested.

Forge does not support native Windows because local run control uses POSIX file locks. See [Limits](https://docs.mivern.ai/forge/reference/limits) for platform bounds.

## Install the base package

Install [uv](https://docs.astral.sh/uv/getting-started/installation/) if you do not have it. You can also install with `pip`, though the examples here use `uv`.

From your project folder, create a virtual environment and install Forge:

```bash
uv venv --python 3.11 .venv
source .venv/bin/activate
uv pip install mivern-forge
```

The base install pulls `pydantic >=2.13.4` and `pyyaml >=6.0.3`. It covers Python and YAML pipeline authoring, planning, local execution, JSON, file, directory and `ModelExport` artifacts, verified reuse, workspace inspection, and the `forge` CLI.

A `uv` virtual environment does not include `pip`, so run later package installs with `uv pip`.

## Verify the installation

Check the installed version and command list in your active environment:

```bash
forge --version
forge --help
```

`forge --version` prints `forge 0.4.0` and exits with status `0`. `forge --help` prints the command groups (output shortened):

```text
Usage  forge <command> [options]

Plan, run and inspect Forge pipelines.

Run
  plan        Check a pipeline file and show what it would do
  run         Run a pipeline, and reuse the results that still match
  retry       Approve one more attempt of a step, and continue its run
  cancel      Stop a run and wait until it has ended
...
```

You can also invoke the CLI with `python -m mivern_forge --help`, or pass `--help` to any command such as `forge run --help`.

## Optional extras

Forge loads optional adapters lazily. Install only the extras your pipelines use:

| Extra | Packages installed | What it enables |
| --- | --- | --- |
| `hub` | `huggingface_hub >=2.1,<3`, `httpx2 >=2,<3` | `HubAdapter` for [fetching pinned Hub files](https://docs.mivern.ai/forge/guides/fetch-from-the-hub) and [`forge publish`](https://docs.mivern.ai/forge/reference/cli/publish). |
| `pandas` | `pandas >=3,<4`, `pyarrow >=24,<25` | `PandasAdapter`, `ParquetAdapter`, DataFrame artifacts, and sharded table artifacts (`TableExport`, `DatasetInput`). |
| `sentence-transformers` | Everything in `pandas`, plus `sentence-transformers >=5.6,<6`, `datasets >=5,<6`, `accelerate >=1.14,<2` | `SentenceTransformersAdapter` (`train`, `fine_tune`), `TrainingRequest`, and native model-directory checks. |
| `modal` | `modal ==1.7.0`, `packaging >=26.1` | Per-step Modal execution and [images built from a uv lock file](https://docs.mivern.ai/forge/guides/build-a-modal-image). Use an existing version 2 Volume. |
| `vast` | `boto3 >=1.36,<2` | Per-step Vast.ai execution with a Cloudflare R2 bucket. |

Install one extra from your active environment:

```bash
uv pip install "mivern-forge[hub]"
```

Combine several extras with commas:

```bash
uv pip install "mivern-forge[modal,sentence-transformers]"
```

The `sentence-transformers` extra installs Python packages only and never downloads model weights. Fetch a pinned model in an earlier step with [`HubAdapter`](https://docs.mivern.ai/forge/guides/fetch-from-the-hub), or pass a local model folder.

## Install from main

To test unreleased changes, install the newest commit on `main` from GitHub:

```bash
uv pip install "mivern-forge @ git+https://github.com/MivernLabs/mivern-forge"
```

Code on `main` can differ from the release on PyPI. Forge identifies a Git install by its version and its commit, and a PyPI install by its version alone. Each step therefore runs again after you switch from one to the other.

## Get the examples

The guides use files from the repository. Clone it once, and copy the example folders from there:

```bash
git clone https://github.com/MivernLabs/mivern-forge.git
cd mivern-forge
```

## Shell completion

`forge completion` prints tab-completion scripts for `bash`, `zsh` and `fish`. See [`forge completion`](https://docs.mivern.ai/forge/reference/cli/completion) for the one-line setup for each shell.

Next, run your first pipeline in [Quickstart with Python](https://docs.mivern.ai/forge/getting-started/quickstart-python) or [Quickstart with YAML](https://docs.mivern.ai/forge/getting-started/quickstart-yaml).
