---
title: forge prune
description: Preview and delete finished step work directories, unneeded checkpoints and temporary files on this machine, on Modal or in R2.
---

Preview and delete finished step working directories (`work/<attempt>/`), checkpoints that no unfinished step can still resume from, and temporary files that ended Vast.ai attempts left in R2.

```bash
forge prune [<run> ...] [--workspace DIR] [--json] [--confirm CODE] [--profile FILE] [--allow-modal] [--allow-vast]
```

## Arguments and options

| Argument or option | Description |
| --- | --- |
| `[<run> ...]` | Optional saved run IDs to inspect. Omit to inspect every run in the workspace. |
| `--workspace DIR` | Folder with the saved run state and local files. |
| `--json` | Print the preview (including `code` and `size_bytes`) or the deletion report (`deleted`, `failed`, `size_bytes`) as one JSON line. |
| `--confirm CODE` | Delete the exact list of folders and files shown by the preview that printed `CODE`. |
| `--profile FILE` | YAML profile naming the Modal Volume or R2 bucket to inspect. Needs `--allow-modal` or `--allow-vast`. |
| `--allow-modal` | Allow reading Modal Volume checkpoints, and deleting them when `--confirm` is passed. Needs `--profile`. |
| `--allow-vast` | Allow reading checkpoints and temporary files of Vast.ai steps in their R2 bucket, and deleting them when `--confirm` is passed. Needs `--profile`. |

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

Add --json to list each folder and file.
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
| `0` | Preview printed, or every listed folder and file was deleted. |
| `1` | Option mismatch, stale confirmation code, locked workspace, or one or more folders or files could not be confirmed deleted. |
| `2` | CLI usage error. |
| `130` | Ctrl-C interrupted deletion. Forge prints what was deleted and what may still remain. |

- Pass `--profile FILE` with `--allow-modal` for a Modal profile or `--allow-vast` for a Vast.ai profile. The command rents no machine.
- Without a profile, Forge inspects only local files. For each Volume or bucket that may have files to delete, it names up to 5 runs and the command that looks there. `--json` lists all of them in `remote_runs` and, for each storage, in `unseen`.
- One command looks at one storage. If a workspace has files on Modal and in R2, run `forge prune` once with each profile. Files in the other storage stay, and the preview says why.
- Forge deletes a working directory once its attempt has ended. A working directory of a failed step may contain unsaved trainer files, so copy anything you want before confirming.
- Forge deletes saved checkpoints only when the step has a valid result in the same run. Locally, Forge verifies every byte of that result first; on Modal and in R2, it checks the manifest, file names, and file sizes. Checkpoints of failed or unfinished steps always stay.
- Results, `copies/`, `code-snapshots/`, releases, receipts, `log.txt` files, SQLite state, and the Hub cache are never deleted by `forge prune`. Forge never follows symlinks and ignores files not owned by this workspace.
- `forge prune` cannot run while a run uses the workspace, so pass [`--prune-work`](https://docs.mivern.ai/forge/reference/cli/run#save-disk-space-during-a-run) to `forge run` or `forge retry` to delete working copies during a run. After the run, `forge prune` still lists working copies of failed or unfinished attempts and any working copy Forge could not delete.
- Both preview and `--confirm` acquire the workspace lock. The 12-character confirmation code covers the selected runs, and the storage, file count and size of each folder and file; if anything changes, Forge deletes nothing and exits `1`.
- Forge records each deletion, including deletions from `--prune-work`, as `work-prune-started`, `checkpoints-prune-started` or `temporary-prune-started` in [`forge logs`](https://docs.mivern.ai/forge/reference/cli/logs).
- In R2, Forge deletes only objects under the `root` of the profile's bucket.
- The temporary files of a Vast.ai attempt are `job.zip` (the uploaded job), `live/` (pieces of the live log) and `error.json` (the error report of the machine). Forge lists them once the attempt has ended. `error.json` stays until the step has a result in the same run, because it can show why the attempt failed. `live/` stays as long if a start of the machine saved no `log.txt`.
- Modal may continue billing deleted Volume files for up to four days ([Modal Volumes](https://modal.com/docs/guide/volumes)).
