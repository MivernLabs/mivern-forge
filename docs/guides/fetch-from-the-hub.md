---
title: Fetch files from Hugging Face Hub
description: Fetch commit-pinned models and datasets from the Hugging Face Hub as verified Forge artifacts.
---

Use this guide to fetch model or dataset files from the Hugging Face Hub at a fixed commit as a verified Forge artifact.

## Prerequisites

- Install the base Forge package by following [Installation](https://docs.mivern.ai/forge/getting-started/install).
- Run the commands below from the root of your Forge checkout.

## Step 1. Install the hub extra

Install the `hub` extra into your virtual environment and activate it:

```bash
uv pip install --exclude-newer '7 days' --python .venv/bin/python '.[hub]'
source .venv/bin/activate
```

## Step 2. Pin a commit and write the pipeline

Open the repository's **Files and versions** tab on the Hugging Face Hub. Copy the full 40-character commit hash from the commit history. `HubAdapter` rejects branch names, tags, and short hashes during planning.

Open [`examples/how-to/fetch-from-the-hub/fetch.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/fetch-from-the-hub/fetch.yaml):

[`examples/how-to/fetch-from-the-hub/fetch.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/fetch-from-the-hub/fetch.yaml)
```yaml
apiVersion: mivern.forge/v1
kind: Pipeline
name: fetch-from-the-hub
adapters:
  hub: {type: hub}
steps:
  model:
    operation: hub.fetch_model
    inputs:
      repo_id: hf-internal-testing/tiny-random-bert
      revision: f171d7baecaf37b5da5a3616d8833b9969753535
      include: [config.json, pytorch_model.bin]
    limits: {max_bytes: 10000000, max_files: 2}
```

How these fields work:

- `adapters.hub` registers the built-in `hub` adapter with no configuration.
- `operation` uses `hub.fetch_model` to publish a `ModelExport`, or `hub.fetch_dataset` to publish a `DirectoryExport`.
- `inputs.repo_id` names the repository as `name` or `namespace/name`.
- `inputs.revision` pins the exact 40-character hexadecimal commit hash.
- `inputs.include` and `inputs.exclude` take case-sensitive repository-relative globs. A trailing slash matches all files in a directory. Omit `include` to select every file in the commit.
- `limits` raises or lowers the file count and byte bounds for the output. See [Raise a limit](https://docs.mivern.ai/forge/reference/limits#raise-a-limit).

Make sure `include` and `exclude` keep every file that later steps read.

## Step 3. Plan and run the fetch

Plan and run the pipeline from the Forge checkout:

```bash
forge plan examples/how-to/fetch-from-the-hub/fetch.yaml --workspace hub-runs
forge run examples/how-to/fetch-from-the-hub/fetch.yaml --workspace hub-runs --run-id first
```

`forge plan` checks `repo_id`, `revision`, `include`, and `exclude` without contacting the Hub.

During `forge run`, Forge reads the list of files from the Hub and checks their number and total size before it downloads them. It downloads the files through the Hub client cache (`HF_HOME`). It then copies them into the task work directory and compares the checksum of each copy with the one in the list. Finally, Forge publishes the verified artifact into `hub-runs`.

A later run with the same plan and inputs reuses the verified artifact without contacting the Hub. `HubAdapter` defaults to `cache="reuse"` and `replay_safe=True`.

## Step 4. Read the model or dataset in a later step

Pass a fetched model to a downstream step with `step://model/result`. Annotate the Python parameter as `ModelExport` and read files under `model.path`:

```python
import json
from mivern_forge import ModelExport


def read_model_type(model: ModelExport) -> str:
    config = json.loads((model.path / "config.json").read_text(encoding="utf-8"))
    return str(config["model_type"])
```

Add that step under `steps` in YAML:

```yaml
steps:
  model:
    ...
  inspect:
    operation: {python: ./inspect_model.py:read_model_type}
    inputs: {model: step://model/result}
```

For a dataset fetched with `hub.fetch_dataset`, pass `step://<step>/result` to a Python parameter annotated as `DirectoryExport` (reading `dataset.path`) or `Path`. Treat received files as read-only. Forge fails the step if an input changes.

## Fetch private or gated files for Modal

Keep Hub credentials on the Forge machine. Leave `compute` off the fetch step so it runs locally on the Forge machine. Pass its output as a declared input to your Modal step.

Before running Forge:

- Request access on the Hub if the repository is gated.
- Sign in with the Hub client on the Forge machine, or set `HF_TOKEN` in that shell.
- Set `HF_ENDPOINT` before starting Forge if you use a custom Hub endpoint. A step on a worker uses the value from its image.

Forge stages the verified local artifact onto your configured Modal Volume for the remote step. A fetch step with a `compute` request that runs on Modal sends no token, so it can read public repositories only. Its image must have `huggingface_hub` 2.1 or a later version 2.

See [common errors](https://docs.mivern.ai/forge/troubleshooting#fetch-files-from-hugging-face-hub-errors).

## Limits

- **Default output limits.** A `ModelExport` or `DirectoryExport` allows up to 512 MiB, 4,096 files, and 8,192 filesystem entries by default. Set `limits` on the step for larger models or datasets.
- **Disk space on a local fetch.** Budget for three copies of the selected bytes. The Hub cache (`HF_HOME`) holds one copy, the task work directory holds one copy, and the Forge artifact store holds one copy. A step on this machine runs again after a package change. It then takes the files from the Hub cache instead of downloading them again, and it adds two more copies to the workspace. Run [`forge prune`](https://docs.mivern.ai/forge/reference/cli/prune) to delete the copies in the work directories. Forge does not delete the old artifacts.
- **Disk space on a remote fetch.** A remote worker holds up to three copies on its local disk (Hub cache, task work directory, and staged artifact) and uploads one copy to the Volume. Reading that remote output on your local machine creates another copy in the local workspace.
- **Cancellation.** A fetch without `compute` checks for a cancel before the download and before it copies each file. If you cancel during the download, the step stops when the Hub client returns.

## Related pages

- [Post-train a model and publish it](https://docs.mivern.ai/forge/guides/post-train-and-publish)
- [Publish files from a step](https://docs.mivern.ai/forge/guides/files-and-models)
- [Pass files between steps](https://docs.mivern.ai/forge/guides/files-and-models)
- [Run a step on a Modal GPU](https://docs.mivern.ai/forge/guides/run-on-modal)
- [Optional extras](https://docs.mivern.ai/forge/getting-started/install)
- [Limits](https://docs.mivern.ai/forge/reference/limits#raise-a-limit)
- [Python API reference](https://docs.mivern.ai/forge/reference/python/adapters#hub-adapter)
- [YAML schema reference](https://docs.mivern.ai/forge/reference/yaml-schema#adapter-specific-step-inputs)
