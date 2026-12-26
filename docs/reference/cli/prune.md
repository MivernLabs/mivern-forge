---
title: forge prune
description: Preview and delete finished step work directories and unneeded local or Modal checkpoints.
---

```bash
forge prune [<runs> ...] [--workspace DIR] [--profile FILE --allow-modal] [--confirm CODE] [--json]
```

```bash
forge prune [RUN ...] [--workspace DIR] [--json]
forge prune [RUN ...] [--workspace DIR] [--json] --confirm CODE
```

A workspace keeps files that Forge needs only while a step runs or can resume.
This command lists them and deletes that list after you confirm it.

| Files | When Forge can delete them |
| --- | --- |
| Working copy, `work/<attempt>/` | The attempt has ended, with or without success. The published outputs and saved checkpoints have their own copy in the artifact store. |
| Saved checkpoints of a step, with unfinished uploads | The step has a valid result in the same run, and the files of that result are whole. A resume only uses checkpoints of its own run and step. |

Before Forge offers the checkpoints of a step, it checks the result, because
the checkpoints are the fallback if the result is damaged later. On this
machine Forge reads every byte of the result, which takes a while for a large
model. For a result on Modal it compares the manifest, and the names and sizes
of the files. A file there with the same size and other bytes passes this check.
If the check fails or cannot run, the checkpoints stay.

A working copy of a failed step can hold files that the step never saved with
Forge, such as a trainer's own checkpoints. No Forge command can use them, but
copy them first if you want them.

Everything else stays: results, `copies/`, `code-snapshots/`, releases,
receipts, logs, the state and the Hub cache. The checkpoints of a step without
a result stay for a resume. All files of an attempt stay if it has not ended or
if Forge does not know how it ended. Forge ignores every file that this
workspace did not save, so workspaces can share an artifact store or a Volume.
It does not follow links. If `work`, or a folder of an attempt, is a link, the
files stay.

## Preview and confirm

Without `--confirm`, the command changes nothing. It prints the files that it
can delete for each run and step with their sizes, and the files that it keeps
with the reason. The last line is the command with the code.

At a terminal, a table adds up the folders of each step. It shows their number
only if Forge looked at them. Use `--json` to list each folder. In a pipe,
Forge prints one tab-separated line for each folder, after a header line:
`ACTION`, `RUN ID`, `STEP`, `FILES`, `BYTES`, `PLACE`, `PATH` and `REASON`.
`ACTION` is `delete` or `keep` in the preview, and `deleted` or `failed` after
`--confirm`. A value that Forge does not know is `-`.

`--confirm CODE` deletes exactly that list. The code stands for the selected
runs, the Volume, and each folder with its number of files and its size. If one
of them is different now, Forge deletes nothing and you preview again. Forge
asks no question.

Both commands take the workspace lock, so they stop if another Forge process
works in the workspace. A run that a stopped Forge left does not block the
others.

After Ctrl-C or an error, the command prints what it deleted, and which folders
can still be there. Preview again to go on. Forge deletes the `checkpoint.json`
of a checkpoint before its files, so no step resumes from a checkpoint that is
partly deleted.

Before each deletion Forge adds an event to `forge logs`, `work-prune-started`
or `checkpoints-prune-started`. If Forge cannot save the event, it deletes
nothing more and stops. `forge show --all` says if Forge deleted, or started to
delete, the checkpoint that a result resumed from. `forge show --json` prints
the saved receipt, which still has the path.

## Files on Modal

The preview does not contact Modal on its own. It names the runs that can have
checkpoints there, and prints the command that includes them:

```bash
forge prune --profile modal.yaml --allow-modal
```

Forge looks only at the Volume that the profile names, and only if its ID is
the saved one. For runs on several Volumes, repeat the command with a profile
for each. If the result of a step is on another Volume than its checkpoints,
the checkpoints stay.

Modal can bill deleted files for up to four more days, and a container that has
the Volume mounted sees the deletion after a reload
([Modal Volumes](https://modal.com/docs/guide/volumes)).

| Argument or flag | Effect |
| --- | --- |
| `RUN ...` | Look only at these runs. By default Forge looks at every run. |
| `--confirm CODE` | Delete what the preview with this code showed. |
| `--json` | Print the preview with its `code`, or the lists `deleted` and `failed`, as JSON. `code` is `null` if there is nothing to delete. |
| `--profile FILE` | Profile that names the Volume to look at. Needs `--allow-modal`. |
| `--allow-modal` | Allow Forge to read files on Modal, and to delete them with `--confirm`. |

| Exit code | Meaning |
| --- | --- |
| `0` | Forge printed the preview, or deleted the whole list. |
| `1` | Forge refused, or could not delete a part of the list. |
| `130` | You pressed Ctrl-C. |

The default for `--workspace` is `.forge`.

See [general options](https://docs.mivern.ai/forge/reference/cli#general-options).
