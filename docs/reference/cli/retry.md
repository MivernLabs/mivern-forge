---
title: forge retry
description: Approve one replacement attempt for a step, optionally pick a checkpoint and continue its run.
---

Approve one additional attempt for a step in a saved run, optionally pick a saved checkpoint, and continue the rest of the run.

```bash
forge retry <run> <step> [--workspace DIR] [--json] [--pipeline FILE] [--yes] [--checkpoint PATH] [--part N] [--prune-work] [--profile FILE] [--allow-modal] [--allow-vast]
```

## Arguments and options

| Argument or option | Description |
| --- | --- |
| `<run>` | Saved run ID in the workspace. |
| `<step>` | Step name in `<run>` to approve for one more attempt. |
| `--workspace DIR` | Folder with the saved run state. |
| `--json` | Print the run result as one JSON line on stdout even at a terminal. |
| `--pipeline FILE` | Path to the YAML pipeline file. Defaults to the path recorded when the run started. |
| `--yes` | Confirm another attempt without prompting when earlier output files are unusable or a provider job cannot be found. |
| `--checkpoint PATH` | Relative checkpoint folder in the step's store, such as `attempts/<attempt>/gen-<start>/checkpoints/<name>`. Defaults to the newest valid checkpoint. |
| `--part N` | Approve only one part of a step with `each`. `N` is its position in the list, from `0`. |
| `--prune-work` | Delete the working copy of each step once Forge has checked its saved result, as in [`forge run`](https://docs.mivern.ai/forge/reference/cli/run#save-disk-space-during-a-run). |
| `--profile FILE` | YAML compute profile. Defaults to the profile recorded when the run started. |
| `--allow-modal` | Authorize Modal jobs for this run, which cost money. Required when the run has a Modal profile. |
| `--allow-vast` | Authorize Forge to rent machines at Vast.ai for this run, which cost money. Required when the run has a Vast.ai profile. |

The default for `--workspace` is `.forge`.

This command also accepts the [general options](https://docs.mivern.ai/forge/reference/cli#general-options).

## Examples

Run from a copy of `examples/how-to/save-checkpoints/` after an initial run `train-1` failed mid-training and saved a checkpoint:

```bash
forge retry train-1 model
```

Output at a terminal:

```text
forge: 19:48:25 Run train-1 of pipeline save-checkpoints, 1 step
forge: 19:48:25 ! model  retrying  One more attempt approved
forge: 19:48:25 · model  started   on this machine in its own process, at most 10m
Training starts after step 50
forge: Saved checkpoint attempts/0724c949193f46df9b1a7791bd694494/gen-4f447c313bb6/checkpoints/step-100
forge: 19:48:28 ✓ model  done      in 2s
forge: 19:48:28 ✓ Run train-1 succeeded in 2s, 1 step done

Results of the last steps
  model  result  .forge/artifacts/attempts/0724c949193f46df9b1a7791bd694494/gen-4f447c313bb6/outputs/result
→ forge show train-1
```

## Exit codes and option rules

`forge retry` uses the same output format and exit codes as [`forge run`](https://docs.mivern.ai/forge/reference/cli/run) (`0` on success, `1` on error or refusal, `2` on usage error, `3` when cancelled, and `130` on Ctrl-C).

- `--pipeline FILE` is required if the run started from Python or if the original YAML file moved. If the compiled plan changed since the run started, Forge refuses to retry and exits `1`.
- If the run started with `--set`, `forge retry` applies the saved `--set` options automatically.
- `--allow-modal` (for a Modal profile) or `--allow-vast` (for a Vast.ai profile) is required whenever the run uses a profile (either passed with `--profile` or loaded from the saved run). Passing either flag when the run has no profile exits `1`.
- `--checkpoint PATH` requires `<step>` to have a compute request and a complete checkpoint at `PATH`. If a chosen checkpoint is damaged, the attempt fails before step code runs. Without `--checkpoint`, Forge selects the newest verified checkpoint saved by `<step>` in `<run>` with matching identity, or starts fresh if none passes. Forge does not copy checkpoints across different Modal Volumes or R2 buckets.
- If jobs of `<run>` still run at a provider, Forge first follows them to their end. Then the approved step or part starts. If another step or part of the run needs an approval, the run stops after the approved one, before it starts any other work.
- For a step with `each`, `forge retry` approves every part that has no result. `--part N` approves only the part at that position. The run then goes on like `forge run --resume`, so other failed parts start again too.
- `--part N` exits `1` if the step has no `each`, if `N` is outside the list, or if the run does not know the list yet. Equal values share the part at the first position, and Forge says so on stderr.
- A step with `each` takes `--checkpoint PATH` only together with `--part N`. The checkpoint must come from the same part.
- `--prune-work` applies to the approved step and to every other step that the command finishes or takes from this run. The folders of failed or unfinished attempts stay, also when the new attempt succeeds. `forge prune` deletes them.
- `--yes` skips confirmation when an earlier attempt finished without usable files or a remote job cannot be found. Without `--yes`, Forge prompts `Run the step again? [y/N]` on stderr only when stdin and stderr are terminals, `--no-input` is unset, and `CI` is empty or unset. Otherwise it exits `1` and tells you to pass `--yes`.
- Forge refuses `forge retry` with exit `1` if `<step>` or the chosen part already has a verified result in `<run>`, if an earlier process of `<run>` may still be alive, if the artifact store is unavailable, or if Forge lacks read permission on an earlier attempt's files.
- If another run already holds a verified reusable result matching `<step>` and reuse is allowed, Forge reuses that result without starting a new attempt or loading a checkpoint.
