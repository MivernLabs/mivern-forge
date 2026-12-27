---
title: forge get
description: Read a verified value or copy the files of a saved step without loading the pipeline.
---

Read a saved result without importing the pipeline. Forge checks the manifest and payload digests before printing or copying the result.

```bash
forge get <run> <step> [--output NAME] [--part N] [--to PATH] [--workspace DIR] [--json] [--profile FILE] [--allow-modal] [--allow-vast]
```

## Arguments and options

| Argument or option | Meaning |
| --- | --- |
| `<run>` | Saved run ID. |
| `<step>` | Step that has the result. |
| `--output NAME` | Output name. Required if the step has several outputs. |
| `--part N` | Position in the list of a step with `each`, starting at 0. |
| `--to PATH` | Copy the result to this new path. Its parent folder must exist. |
| `--workspace DIR` | Folder with the saved runs. |
| `--json` | Print one JSON line. With `--to`, its fields are `path` and `artifact_id`. |
| `--profile FILE` | Profile that names the Modal Volume or R2 bucket of the result. |
| `--allow-modal` | Allow a read from Modal, with `--profile`. |
| `--allow-vast` | Allow a read from the R2 bucket of a Vast.ai step, with `--profile`. |

The default for `--workspace` is `.forge`.

See [general options](https://docs.mivern.ai/forge/reference/cli#general-options).

## Examples

After running the example in [Inspect a run and its artifacts](https://docs.mivern.ai/forge/guides/inspect-a-run), use `forge get` to read the saved value.

```bash
forge get first summary --workspace cli-runs --json
```

```json
{"rows": 3}
```

Add `--to` to copy the same value to a file.

```bash
forge get first summary --workspace cli-runs --to summary.json
```

```text
summary.json
```

A JSON value prints as text at a terminal and as one JSON line in a pipe. Use `--to` to write the JSON to a file. A file export writes one file at the given path. A folder, model, table, DataFrame, evaluation, or application-owned artifact copies its recorded payload files into a new folder. Forge stages the copy beside the destination, then renames it into place after all files are complete.

For a step with `each`, omit `--part` to read its JSON values in list order. For parts with files, use `--part` and `--to` to copy one part at a time.

Local artifacts and verified local copies need no profile. To read an uncached remote artifact, supply the matching profile and approval option. Forge saves a verified local copy in the workspace so you can read it again without the profile.

See [`Workspace.result`](https://docs.mivern.ai/forge/reference/python/workspace#read-a-saved-result) for Python access.
