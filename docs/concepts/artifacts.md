---
title: Artifacts
description: Learn how Forge writes, verifies and decodes immutable artifact manifests and payloads across local and remote stores.
---

If a training job crashes halfway through writing weights, a plain file path looks normal until a later step reads corrupt bytes. If another script edits that file in place, your results drift silently. Forge prevents both by storing every output as a checked folder of files.

## Inside an artifact folder

When `doubled` finishes in the quickstart pipeline, Forge writes this folder inside the workspace:

```text
yaml-runs/artifacts/attempts/b389439cfaf54822b6cbdfa42eb91b61/result/
  artifact.json
  payload/
    value.json
```

(Compute steps use a per-attempt subfolder under `artifacts/attempts/`.)

Every artifact folder has two parts:

- `payload/` holds the output files, such as `value.json` containing `10` for `doubled`.
- `artifact.json` is the completion manifest written last, recording format, file sizes, SHA-256 digests, and input lineage.

## Write first, commit last

A step writes scratch files in `work/`. When it returns, Forge copies them into a fresh folder under `artifacts/`, checks sizes and SHA-256 digests, flushes them, and writes `artifact.json` last.

Because `artifact.json` comes last, a half-written folder never counts as finished. Forge copies exported files in 1 MiB chunks instead of hard-linking or renaming them, so a stray thread or later write in `work/` cannot change saved bytes. Both copies stay on disk until [`forge prune`](https://docs.mivern.ai/forge/reference/cli/prune) deletes finished working copies.

If a run would fill the disk with both copies, pass [`--prune-work`](https://docs.mivern.ai/forge/reference/cli/run#save-disk-space-during-a-run) to `forge run` or `prune_work=True` in Python. Forge deletes each step's working copy as soon as it checks the saved result. Your largest step still needs space for two copies while Forge saves it.

For file, directory, and model exports, Forge removes write permission from stored payload files to block ordinary writes. It also rechecks input artifacts after each step finishes so any detected change fails verification.

## Verification on read and reuse

Before any local step or Python reader opens an artifact, Forge checks `artifact.json` and every payload file's size and SHA-256 digest. If you delete or edit `value.json`, Forge rejects it and Python raises `ValueError`.

Previewing with `forge plan` or reading `.path` and `.value` never alters saved state; only a running controller marks a damaged output `invalid`. An unmounted or unreadable external store counts as unavailable rather than corrupt.

On Modal, steps write outputs to the profile's version 2 Volume. On Vast.ai, steps write outputs to the profile's Cloudflare R2 bucket. Reuse checks the saved receipt and file sizes, while a consuming worker or local `.path`/`.value` read downloads the files and verifies every digest. See [Run a step on Modal](https://docs.mivern.ai/forge/guides/run-on-modal) and [Run a step on Vast.ai](https://docs.mivern.ai/forge/guides/run-on-vast).

## Return types and codecs

Forge never pickles Python objects. It picks a codec from your step's return type:

| Return type | What Forge stores | What the next step receives |
| --- | --- | --- |
| JSON value | `value.json` (max 1 MiB) | Decoded Python value |
| `Evaluation` | `evaluation.json` (max 1 MiB) | `Evaluation` |
| `pandas.DataFrame` | `data.parquet` | `DataFrame` or `DatasetInput` |
| `TableExport` | `table.json` and Parquet shards (default 4,096 files, 8 GiB) | `DatasetInput` |
| `FileExport` | One file (default 512 MiB) | Verified `Path` or `FileExport` |
| `DirectoryExport` | Folder tree (default 4,096 files, 512 MiB) | Verified `Path` or `DirectoryExport` |
| `ModelExport` | Model folder (default 4,096 files, 512 MiB) | Verified `Path` or `ModelExport` |

Write exported files under `current_task_context().workdir` and return `FileExport`, `DirectoryExport`, or `ModelExport`. Returning a plain `Path` stores only the path string as JSON, and that path breaks once Forge deletes the working copy. Raise size bounds per step with `ArtifactLimits` (see [Limits](https://docs.mivern.ai/forge/reference/limits)), and see the [Python API reference](https://docs.mivern.ai/forge/reference/python) for `ArtifactRef` fields.

Next, read [Identity](https://docs.mivern.ai/forge/concepts/identity) to see when Forge reuses an artifact and when it reruns a step.
