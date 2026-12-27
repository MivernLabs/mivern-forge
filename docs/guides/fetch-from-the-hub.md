---
title: Fetch files from Hugging Face Hub
description: Fetch commit-pinned models and datasets from the Hugging Face Hub as verified Forge artifacts.
---

Weights and datasets on the Hugging Face Hub can change on `main` without warning. Pin a commit in Forge so every run downloads the exact same files, checks their hashes, and reuses them on later runs.

## Install the hub extra

Install Forge with the `hub` extra (see [Install Forge](https://docs.mivern.ai/forge/getting-started/install)):

```bash
uv pip install "mivern-forge[hub]"
```

## Pin a commit and run the fetch

From your [copy of the repository](https://docs.mivern.ai/forge/getting-started/install#get-the-examples), copy `examples/how-to/fetch-from-the-hub` to a working folder and run the commands below from there.

Open the repository's **Files and versions** tab on the Hub and copy the full 40-character commit hash. Branch names, tags, and short hashes fail during planning.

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

Plan offline first, then fetch:

```bash
forge plan fetch.yaml --workspace hub-runs
forge run fetch.yaml --workspace hub-runs --run-id first
```

`forge plan` validates the repository name, commit hash, and glob patterns without contacting the Hub.

During `forge run`, Forge checks the remote file list against `limits` before downloading anything. It downloads through the Hub cache (`HF_HOME`), checks each file's hash, and saves the result in `hub-runs`.

A second run with the same inputs reuses those verified files without touching the network.

## Read the files in a later step

Pass a fetched model to another step with `step://model/result`. Annotate the Python parameter as `ModelExport` and read from `model.path`:

```python
import json
from mivern_forge import ModelExport


def read_model_type(model: ModelExport) -> str:
    config = json.loads((model.path / "config.json").read_text(encoding="utf-8"))
    return str(config["model_type"])
```

Wire the step in YAML:

```yaml
steps:
  model:
    ...
  inspect:
    operation: {python: ./inspect_model.py:read_model_type}
    inputs: {model: step://model/result}
```

For datasets fetched with `hub.fetch_dataset`, annotate the downstream parameter as `DirectoryExport` or `Path`. Treat received files as read-only. Forge checks inputs again after the step and fails if any file changed. See [Artifacts](https://docs.mivern.ai/forge/concepts/artifacts) for how verification works.

## Fetch options

| Setting | Purpose |
| --- | --- |
| `hub.fetch_model` | Save a model folder as `ModelExport`. |
| `hub.fetch_dataset` | Save dataset files as `DirectoryExport`. |
| `include` and `exclude` | Repository-relative globs. Omit `include` to fetch every file. |
| `limits` | Override the default 512 MiB and 4,096-file cap. |

## Private or gated repositories

Keep Hub tokens on your laptop. Leave `compute` off the fetch step so it runs locally using your Hub login or `HF_TOKEN`.

If a later step runs on Modal, Forge uploads the verified local files to your Modal Volume. A fetch step that runs on Modal itself sends no token and reads public repositories only. That stays so if a [Modal Secret](https://docs.mivern.ai/forge/guides/run-on-modal#give-a-step-an-api-key-or-token) sets `HF_TOKEN` in the container.

Your own step code on Modal can use that `HF_TOKEN`, for example with `huggingface_hub` or `transformers`. Forge then does not check or record what the step downloads, so pin the full commit in your code.

## Disk space and problems

A local fetch keeps up to three copies of the selected files. One stays in `HF_HOME`, one in the step work directory, and one in the artifact store. Run [`forge prune`](https://docs.mivern.ai/forge/reference/cli/prune) to delete finished work directories without removing saved artifacts.

For rate limits, gated-repo errors, or cache corruption, see [Troubleshoot Forge](https://docs.mivern.ai/forge/troubleshooting) and [Limits](https://docs.mivern.ai/forge/reference/limits). Next, see [Pass files and models between steps](https://docs.mivern.ai/forge/guides/files-and-models) to export files from your own Python steps.
