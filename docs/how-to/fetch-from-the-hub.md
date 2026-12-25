# Fetch files from Hugging Face Hub

Use this guide to fetch model or dataset files from the Hugging Face Hub at a fixed commit as a verified Forge artifact.

## Prerequisites

- Install the base Forge package by following [Installation](../getting-started/installation.md).
- Run the commands below from the root of your Forge checkout.

## Step 1. Install the hub extra

Install the `hub` extra into your virtual environment and activate it:

```bash
uv pip install --exclude-newer '7 days' --python .venv/bin/python '.[hub]'
source .venv/bin/activate
```

## Step 2. Pin a commit and write the pipeline

Open the repository's **Files and versions** tab on the Hugging Face Hub. Copy the full 40-character commit hash from the commit history. `HubAdapter` rejects branch names, tags, and short hashes during planning.

Open [`examples/how-to/fetch-from-the-hub/fetch.yaml`](../../examples/how-to/fetch-from-the-hub/fetch.yaml):

```yaml title="examples/how-to/fetch-from-the-hub/fetch.yaml"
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
- `limits` raises or lowers the file count and byte bounds for the output. See [Raise a limit](../reference/limits.md#raise-a-limit).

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
from mivern_forge.adapters.base import ModelExport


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

## Common errors

### Unpinned revision

Passing a branch name, tag, or short hash fails during `forge plan` with this error:

```text
Hub revision must be a full 40-character commit hash. Copy the full hash from the repository's Files and versions commit history.
```

Replace `revision` with the full 40-character hexadecimal commit hash.

### Missing hub extra

Planning or running without `mivern-forge[hub]` fails with this error:

```text
HubAdapter requires mivern-forge[hub]. Install the hub extra.
```

Install the `hub` extra in the active environment and retry.

### Selection exceeds step limits

If the matched files exceed `limits.max_files` or `limits.max_bytes`, Forge stops before downloading with this error:

```text
Hub selection has <count> files and <size> bytes. The step allows <max_files> files and <max_bytes> bytes. Select fewer files or raise limits.max_files and limits.max_bytes.
```

The last sentence names only the limit that is too low.

Raise `limits.max_bytes` or `limits.max_files` on the step, or narrow `include` and `exclude`. Limits are not part of the plan key, so you can raise a limit and continue with `--resume` or `forge retry`.

### No files matched

If `include` and `exclude` leave no files, Forge stops before downloading with this error:

```text
No Hub files matched. Check the include and exclude patterns.
```

Check that your patterns match repository-relative paths in that commit.

### Private, missing, or gated repository

A missing repository, or a private one without access, fails with this error:

```text
Hub repository was not found or is private. Check repo_id. If the repository is private, sign in on this machine with an account that has access.
```

A gated repository without approval fails with this error:

```text
Hub repository is gated. Request access to it, then sign in on this machine with an account that has access.
```

On a remote worker, both messages tell you to remove `compute` from the step, because a worker has no Hub login.

If the Hub does not accept your token, a public repository can fail too:

```text
The Hub refused the token. Sign in again, or unset HF_TOKEN.
```

### Missing revision, offline client, or network failure

An unknown commit hash fails with this error:

```text
Hub revision was not found. Check the full commit hash in the repository.
```

An offline client fails with this error:

```text
Hub client is offline. Unset HF_HUB_OFFLINE and TRANSFORMERS_OFFLINE, and try again.
```

A failed network connection fails with this error:

```text
Cannot reach the Hub. Check your network connection and HF_ENDPOINT.
```

### Rate limit

The Hub [limits the number of requests](https://huggingface.co/docs/hub/rate-limits) in each 5 minutes. A first download makes up to about two requests for each file. If you reach the limit, the Hub client prints how long it waits and then goes on. If that does not help, the step fails with this error:

```text
Hub rate limit reached. Try again later. An account that is signed in has a higher limit.
```

For a dataset with thousands of files, leave out `compute` and sign in on this machine.

### Corrupted cached file

If a copied file does not match the commit, Forge publishes no artifact and raises this error:

```text
Hub verification failed for '<path>'. Checksum mismatch. Try again. If that does not help, clear the cached repository with 'hf cache rm <repo_type>/<repo_id>'.
```

Run the printed `hf cache rm` command to remove the damaged cache entry and run the step again. On a remote worker, the message only says to try again, because its cache is gone.

### Full disk

If the disk runs out of space during the download or the copy, Forge raises this error:

```text
No disk space is left for Hub files. Free space on the disks of the workspace and of HF_HOME, or move them.
```

Set `HF_HOME` to move the Hub cache, or `--workspace` to move the other two copies.

## Limits

- **Default output limits.** A `ModelExport` or `DirectoryExport` allows up to 512 MiB, 4,096 files, and 8,192 filesystem entries by default. Set `limits` on the step for larger models or datasets.
- **Disk space on a local fetch.** Budget for three copies of the selected bytes. The Hub cache (`HF_HOME`) holds one copy, the task work directory holds one copy, and the Forge artifact store holds one copy. A step on this machine runs again after a package change. It then takes the files from the Hub cache instead of downloading them again, and it adds two more copies to the workspace. Run [`forge prune`](../reference/cli.md#forge-prune) to delete the copies in the work directories. Forge does not delete the old artifacts.
- **Disk space on a remote fetch.** A remote worker holds up to three copies on its local disk (Hub cache, task work directory, and staged artifact) and uploads one copy to the Volume. Reading that remote output on your local machine creates another copy in the local workspace.
- **Cancellation.** A fetch without `compute` checks for a cancel before the download and before it copies each file. If you cancel during the download, the step stops when the Hub client returns.

## Related pages

- [Post-train a model and publish it](post-train-and-publish.md)
- [Publish files from a step](publish-step-files.md)
- [Pass files between steps](pass-files-between-steps.md)
- [Run a step on a Modal GPU](run-a-step-on-modal.md)
- [Optional extras](../reference/extras.md)
- [Limits](../reference/limits.md#raise-a-limit)
- [Python API reference](../reference/python-api.md#hub-adapter)
- [YAML schema reference](../reference/yaml-schema.md#adapter-specific-step-inputs)
