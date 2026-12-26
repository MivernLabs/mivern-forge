---
title: forge prune
description: Preview and delete finished step work directories and unneeded local or Modal checkpoints.
---

Preview and delete finished step working directories (`work/<attempt>/`) and checkpoints that no unfinished step can still resume from.

```bash
forge prune [<runs> ...] [--workspace DIR] [--json] [--confirm CODE] [--profile FILE] [--allow-modal]
```

## Arguments and options

| Argument or option | Description |
| --- | --- |
| `[<runs> ...]` | Optional saved run IDs to inspect. Omit to inspect every run in the workspace. |
| `--workspace DIR` | Folder with the saved run state and local files. |
| `--json` | Print the preview (including `code` and `size_bytes`) or the deletion report (`deleted`, `failed`, `size_bytes`) as one JSON line. |
| `--confirm CODE` | Delete the exact folder list shown by the preview that printed `CODE`. |
| `--profile FILE` | YAML profile naming the Modal Volume to inspect for checkpoints. Needs `--allow-modal`. |
| `--allow-modal` | Allow reading Modal Volume checkpoints, and deleting them when `--confirm` is passed. Needs `--profile`. |

The default for `--workspace` is `.forge`.

This command also accepts the [general options](https://docs.mivern.ai/forge/reference/cli#general-options).

## Examples

Preview removable folders in a copy of `examples/how-to/save-checkpoints/` after run `train-1` succeeded:

```bash
forge prune
```

Output at a terminal:

```text
Forge can delete
  RUN ID   STEP   FILES               SIZE    PLACE
  train-1  model  working copies (2)  6.3 kB  this machine
  train-1  model  checkpoints (2)     1.1 kB  this machine

Add --json to list each folder.
Total: 7.4 kB in 4 folders.
Nothing has been deleted. To delete exactly this list, run:
→ forge prune --confirm 6e23223177aa
```

Confirm deletion with the printed code:

```bash
forge prune --confirm 6e23223177aa
```

```text
✓ Deleted 4 folders, 7.4 kB.
```

When stdout is piped without `--json`, Forge prints tab-separated rows with `ACTION`, `RUN ID`, `STEP`, `FILES`, `BYTES`, `PLACE`, `PATH`, and `REASON`.

## Exit codes and option rules

| Exit code | Meaning |
| --- | --- |
| `0` | Preview printed, or every listed folder was deleted. |
| `1` | Option mismatch, stale confirmation code, locked workspace, or one or more folders could not be confirmed deleted. |
| `2` | CLI usage error. |
| `130` | Ctrl-C interrupted deletion. Forge prints what was deleted and what may still remain. |

- `--profile FILE` and `--allow-modal` must be passed together. Without them, Forge inspects only local files and names up to 5 runs in text output (all runs in `--json`) that may have Modal checkpoints.
- Forge deletes a working directory once its attempt has ended. A working directory of a failed step may contain unsaved trainer files, so copy anything you want before confirming.
- Forge deletes saved checkpoints only when the step has a valid result in the same run. Locally, Forge verifies every byte of that result first; on Modal, it checks the manifest, file names, and file sizes. Checkpoints of failed or unfinished steps always stay.
- Results, `copies/`, `code-snapshots/`, releases, receipts, logs, SQLite state, and the Hub cache are never deleted by `forge prune`. Forge never follows symlinks and ignores files not owned by this workspace.
- Both preview and `--confirm` acquire the workspace lock. The 12-character confirmation code covers the selected runs, Volume, and each folder's file count and size; if anything changes, Forge deletes nothing and exits `1`.
- Before deleting a checkpoint, Forge deletes its `checkpoint.json` first and logs `work-prune-started` or `checkpoints-prune-started` in [`forge logs`](https://docs.mivern.ai/forge/reference/cli/logs).
- Modal may continue billing deleted Volume files for up to four days ([Modal Volumes](https://modal.com/docs/guide/volumes)).
