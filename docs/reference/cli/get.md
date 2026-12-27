---
title: forge get
description: Read a verified saved result or copy its files without loading the pipeline.
---

Read a saved result without importing the pipeline. Forge checks the manifest and payload digests before printing or copying the result.

```bash
forge get <run> <step> [--output NAME] [--part N] [--to PATH] [--workspace DIR] [--json] [--profile FILE] [--allow-modal] [--allow-vast]
```

## Arguments and options

| Argument or option | Meaning |
| --- | --- |
| `<run>` | Saved run ID. |
| `<step>` | Step that produced the saved result. |
| `--output NAME` | Output name. Required when the step has several outputs. |
| `--part N` | Zero-based position in the list of a step with `each`. |
| `--to PATH` | Copy the saved result to this new path. Its parent folder must exist. |
| `--workspace DIR` | Folder with the saved runs. |
| `--json` | Print one JSON line. With `--to`, print `path` and `artifact_id`. |
| `--profile FILE` | Profile naming the Modal Volume or R2 bucket that holds the saved result. |
| `--allow-modal` | Allow reading from Modal. Needs `--profile`. |
| `--allow-vast` | Allow reading from the R2 bucket of a Vast.ai step. Needs `--profile`. |

The default for `--workspace` is `.forge`.

See [general options](https://docs.mivern.ai/forge/reference/cli#general-options).

## Examples

After running the example in [Inspect a run and its artifacts](https://docs.mivern.ai/forge/guides/inspect-a-run), read the saved result:

```bash
forge get first summary --workspace cli-runs --json
```

```json
{"rows": 3}
```

Add `--to` to copy the saved result to a file:

```bash
forge get first summary --workspace cli-runs --to summary.json
```

```text
summary.json
```

For a JSON value, Forge prints text at a terminal, prints one JSON line in a pipe, or writes a JSON file with `--to`. For a file export, Forge writes one file at `--to`. For a folder, model, table, DataFrame, evaluation, or application-owned artifact, Forge copies the recorded payload files into a new folder at `--to`. Forge stages every `--to` copy beside the destination and renames it into place after all files finish.

For a step with `each`, omit `--part` to read its JSON values in list order. For parts with files, pass `--part` and `--to` to copy one part at a time.

Local saved results and verified local copies need no profile. To read an uncached remote saved result, pass `--profile` with `--allow-modal` or `--allow-vast`. Forge stores a verified local copy in the workspace so later reads need no profile.

See [`Workspace.result`](https://docs.mivern.ai/forge/reference/python/workspace#read-a-saved-result) for Python access.
