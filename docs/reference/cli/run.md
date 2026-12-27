---
title: forge run
description: Run or resume a YAML pipeline locally, on Modal or on Vast.ai and emit verified output paths or JSON references.
---

Run a `mivern.forge/v1` YAML pipeline, reusing verified results that still match, or resume a stopped run from its saved workspace state.

```bash
forge run <pipeline> [--run-id ID] [--resume] [--workspace DIR] [--json] [--set STEP.inputs.NAME=VALUE] [--carry STEP=RUN] [--confirm CODE] [--reason TEXT] [--prune-work] [--profile FILE] [--allow-modal] [--allow-vast]
```

## Arguments and options

| Argument or option | Description |
| --- | --- |
| `<pipeline>` | Path to a `mivern.forge/v1` YAML pipeline file. |
| `--run-id ID` | Name for this run in the workspace. Defaults to `run-` plus the first 24 hex characters of `plan_key`. Forge adds `-` and 8 more characters if a source file changed after Python started. |
| `--resume` | Continue a run that failed, was cancelled, or was interrupted. Pair with `--run-id` if you chose a custom ID. |
| `--workspace DIR` | Folder where Forge stores SQLite state, work folders, and local artifacts. |
| `--json` | Print the run result as one JSON line on stdout even at a terminal. |
| `--set STEP.inputs.NAME=VALUE` | Replace a literal step input declared in YAML. Repeat to change more than one step input. |
| `--carry STEP=RUN` | Take a finished step and the steps that made its inputs from a saved run in this workspace. Repeat to name more than one step. |
| `--confirm CODE` | Accept the exact results shown in the carry preview. Requires `--carry` and a reason. |
| `--reason TEXT` | Explain why the changes do not affect the carried results. Forge saves the reason with the new run. |
| `--prune-work` | Delete the working copy of each step once Forge has checked its saved result. See [Save disk space during a run](https://docs.mivern.ai/forge/reference/cli/run#save-disk-space-during-a-run). |
| `--profile FILE` | YAML profile that places steps with a compute request on Modal or Vast.ai. Needs `--allow-modal` or `--allow-vast`. |
| `--allow-modal` | Authorize Modal jobs for this run, which cost money. Needs `--profile`. |
| `--allow-vast` | Authorize Forge to rent machines at Vast.ai for this run, which cost money. Needs `--profile`. |

The default for `--workspace` is `.forge`.

This command also accepts the [general options](https://docs.mivern.ai/forge/reference/cli#general-options).

Pass `--carry train=first` to preview carrying the result of `train` into a new run. A missing
or stale code prints the preview and exits with status 1 before starting the run. To resume a
carried run, pass its run ID and `--resume`. Forge reads the choice from the saved plan.

A carried Modal or Vast.ai step starts no job. A run with a profile still requires the matching `--allow-modal` or `--allow-vast` flag and verifies any carried files held by the provider.

## Examples

Run from a copy of `examples/getting-started/` to execute a pipeline and then reuse its verified outputs in a second run:

```bash
forge run quickstart.yaml --run-id first
```

Output at a terminal (progress goes to stderr, final paths to stdout):

```text
forge: 19:47:31 Run first of pipeline quickstart, 2 steps
forge: 19:47:31 · sum      started   in this process
Running add
forge: 19:47:31 ✓ sum      done      in 0.01s
forge: 19:47:31 · doubled  started   in this process
Running double
forge: 19:47:31 ✓ doubled  done      in 0.01s
forge: 19:47:31 ✓ Run first succeeded in 0.03s, 2 steps done

Results of the last steps
  doubled  result  .forge/artifacts/attempts/e3702f42601f481dbf27e9ef9a390cc7/result
→ forge show first
```

Start a second run in the same workspace and print machine-readable JSON on stdout:

```bash
forge run quickstart.yaml --run-id second --json
```

Stderr reports both steps reused, and stdout prints one sorted JSON line (formatted here for readability):

```json
{
  "outputs": {
    "doubled": {
      "result": {
        "artifact_id": "c921a6327c2071beecc08c92155338cc858075e301b7f9b0544fd4cc7fca93ed",
        "contract": "mivern.forge.json/v1",
        "kind": "value",
        "manifest_sha256": "c921a6327c2071beecc08c92155338cc858075e301b7f9b0544fd4cc7fca93ed",
        "path": "attempts/878dbced0792444c89ba69c2f81679fa/result"
      }
    },
    "sum": { "...": "artifact reference for sum" }
  },
  "plan_key": "483784b68baf7c2c83e543a49b3d23aeecfb04db3101e8797f10af0aa0bb9e68",
  "run_id": "second",
  "status": "succeeded"
}
```

## Save disk space during a run

A step writes in `work/<attempt>/`, and Forge copies its result to `artifacts/`. Both copies stay until you run [`forge prune`](https://docs.mivern.ai/forge/reference/cli/prune), which cannot run while a run uses the workspace. With `--prune-work`, Forge deletes the folder in `work/` as soon as it has saved and checked the result of that step or part:

```bash
forge run quickstart.yaml --workspace pruned --prune-work
forge prune --workspace pruned
```

After this run in a new workspace, `forge prune` finds no working copies:

```text
There is nothing to delete.
```

- The option is your consent, so Forge does not ask again. Without it, Forge deletes nothing.
- While Forge saves a step, the disk still needs space for two copies of that step. Plan for your largest step, and for several steps if they run at the same time.
- A step that failed, was cancelled, timed out or did not finish keeps its folder.
- Results, saved checkpoints, `log.txt` files, receipts and `code-snapshots/` stay. Reuse, `--resume` and `forge get` work as before.
- If a step takes the result of another run, the folder of that run stays.
- Forge stops saving checkpoints once the step has succeeded, because its result replaces them. A checkpoint that the step completes right before its end can exist only in `work/`, and it goes with the folder. Return what you want to keep as the result of the step.
- If Forge cannot delete a folder, it says so once and the run goes on. `forge prune` lists what is left.
- The option belongs to the command, not to the run. It does not change `plan_key`. Pass it again with `--resume`, or Forge keeps the folders of later steps. With it, `--resume` also deletes the folders of steps that this run finished earlier.
- Do not return a path into `workdir` as plain text or a plain `Path`. Forge stores only the string, so the next step fails with `FileNotFoundError` once the folder is gone. Return a `FileExport`, `DirectoryExport` or `ModelExport` instead.
- Forge keeps a folder that is its current directory, for example after a step called `os.chdir(workdir)` in the Forge process.

## Run steps at a provider

With `--profile FILE` and `--allow-modal` (for Modal) or `--allow-vast` (for Vast.ai), Forge sends every step that has a [compute request](https://docs.mivern.ai/forge/reference/yaml-schema#stepsnamecompute) to that provider and runs all other steps locally in the Forge process.

- Modal requires `mivern-forge[modal]`, a local Modal login, and an existing version 2 Modal Volume. See the [Modal compute profile fields](https://docs.mivern.ai/forge/reference/yaml-schema#modal-compute-profile) and [Run a step on Modal](https://docs.mivern.ai/forge/guides/run-on-modal).
- Vast.ai requires `mivern-forge[vast]`, a Vast.ai API key (`VAST_API_KEY` or the key file written by `vastai set api-key`), Cloudflare R2 credentials (`FORGE_R2_ACCESS_KEY_ID` and `FORGE_R2_SECRET_ACCESS_KEY`), and an R2 bucket. Before contacting Vast.ai, Forge prints each step's maximum cost on stderr. See the [Vast.ai compute profile fields](https://docs.mivern.ai/forge/reference/yaml-schema#vastai-compute-profile) and [Run a step on Vast.ai](https://docs.mivern.ai/forge/guides/run-on-vast).
- A remote step runs detached from your terminal. Pressing Ctrl-C or closing your laptop leaves the Modal container or Vast.ai machine running and billing until it ends. After Ctrl-C, stderr prints the `--resume` command to follow it again and the `forge cancel` command to stop it.
- You can change placement or storage settings in the profile before resuming with `--resume`. Any job already running keeps the settings it started with. Forge looks for checkpoints only in the Volume or R2 bucket of the new attempt, so keep the same storage if you need them.
- If Forge cannot confirm whether a provider job still exists, the step enters `unresolved` and Forge starts no replacement automatically. Rerun the command to check again, or confirm a replacement with [`forge retry`](https://docs.mivern.ai/forge/reference/cli/retry).
- Automatic retries on Modal and recovery from a real preemption are verified only against a stubbed Modal server.

## Exit codes and option rules

| Exit code | Meaning |
| --- | --- |
| `0` | Every step succeeded. |
| `1` | Loading, planning, validation, step failure, resume refusal, authorization failure, or result JSON exceeding 1 MiB. |
| `2` | CLI usage error. |
| `3` | The run stopped on cancellation. Stdout still contains the result summary or JSON with `"status": "cancelled"`. |
| `130` | Ctrl-C interrupted Forge. Stderr prints the run ID and recovery commands. |

- Pair `--profile FILE` with `--allow-modal` for a Modal profile or `--allow-vast` for a Vast.ai profile. Passing `--profile` without the matching approval flag, or passing an approval flag without `--profile`, exits `1`.
- `--resume` requires existing local state in `--workspace` and an unchanged compiled plan. A step with `replay_safe: false` and no verified saved result stops resume with exit `1` and prints a `forge retry` command.
- Resuming a run started with `--set` requires the same `--set` options, plus `--run-id ID` when Forge chose the default run ID, because another `--set` value changes the default run ID. When the plan differs and the `--set` options do not match, Forge prints the saved options or says the run started without `--set`.
- `--set STEP.inputs.NAME=VALUE` replaces the literal step input before validation, so `plan_key`, the default `--run-id`, reuse, and `forge explain` behave as if the value stood in YAML. Pass a JSON-quoted value such as `--set 'step.inputs.version="123"'` when a string parameter takes text that parses as a JSON number.
- Forge saves the `--set` options with the run so [`forge show`](https://docs.mivern.ai/forge/reference/cli/show) prints them and [`forge retry`](https://docs.mivern.ai/forge/reference/cli/retry) applies them automatically.
- When stdout is piped or redirected, Forge prints the JSON result automatically even without `--json`. The JSON result is capped at 1 MiB.
- Each `outputs.<step>.<port>.path` in JSON is relative to its artifact store (`<workspace>/artifacts/` for local steps, the Modal Volume for Modal steps, or the R2 bucket for Vast.ai steps). Run `forge show <run> --all` to see each path with its store.
