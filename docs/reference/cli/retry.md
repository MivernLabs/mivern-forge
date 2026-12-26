---
title: forge retry
description: Approve one replacement attempt for a step, optionally pick a checkpoint and continue its run.
---

```bash
forge retry <run> <step> [--workspace DIR] [--pipeline FILE] [--checkpoint PATH] [--profile FILE --allow-modal] [--yes] [--json]
```

| Argument or flag | Type | Default | Meaning |
| --- | --- | --- | --- |
| `RUN` | Positional string | Required | Saved local run ID in the workspace. |
| `STEP` | Positional string | Required | Step name in that run to approve for one more attempt. |
| `--json` | Boolean flag | Off | Print the result as JSON even at a terminal. |
| `--pipeline FILE` | Option | Saved path | Path to the `mivern.forge/v1` YAML pipeline file. Omit to use the file that the run started from. Pass this option if the file moved or the run started from Python. |
| `--yes` | Boolean flag | Off | Confirm another attempt if an earlier attempt finished and Forge cannot use its files, or if Forge cannot find its job at the provider. |
| `--no-input` | Boolean flag | Off | Suppress prompts. Pass it before or after the command name. |
| `--checkpoint PATH` | Option | Newest good one | Folder of the checkpoint to resume from, relative to the file location of the step, such as `attempts/<attempt>/gen-<start>/checkpoints/<name>`. The log of the step prints it. |
| `--profile FILE` | Option | Saved path | [Profile](https://docs.mivern.ai/forge/reference/cli/run#run-steps-at-a-provider) of the provider. Omit to use the file that the run started with. |
| `--allow-modal` | Boolean flag | Off | Authorizes steps on Modal, which cost money. Required when the run has a profile, and refused when it has none. |

`forge retry` approves one more attempt of `STEP` in local run `RUN` and continues the run. It works for steps with or without a compute request, including steps with `replay_safe: false`. You judge whether repeating the step is safe.

Forge loads the pipeline file recorded in the saved run unless you pass `--pipeline`. Results that the run already holds stay accepted after Forge verifies them. Forge runs `STEP` and the steps it needs first, then continues with the remaining steps. Another step that needs approval stops the run afterward with its own message and needs its own `forge retry`.

Forge refuses `forge retry` in these cases:

- The compiled plan changed since the run started.
- `RUN` does not exist in the workspace, or `STEP` is not in `RUN`.
- `STEP` already has a verified result in `RUN`.
- A process of an earlier attempt in `RUN` can still be alive.
- The artifact store that holds an earlier attempt or result of `STEP` is not available.
- An earlier attempt of `STEP` finished, and Forge has no permission to read one of its files.
- `--checkpoint` names a folder without a complete checkpoint, or `STEP` has no compute request.

A step with a compute request resumes from the newest checkpoint that passes its check. Forge looks at the checkpoints that earlier attempts of `STEP` in `RUN` saved with the same code, inputs and settings. If none passes, the step starts from the beginning. If you pass `--checkpoint` and that checkpoint is damaged, the attempt fails before your code runs. At a provider, the check of the files happens on the worker, so the provider charges for it.

If another run already has a result for `STEP` with the same code, inputs and settings, and the step allows reuse, Forge takes that result. It then starts no attempt and does not use the checkpoint.

A checkpoint that Forge saved while the provider stopped the worker can be missing from the log. The newest good checkpoint still includes it.

Forge does not copy checkpoints between file locations. If you change the Volume, Forge prints that the step starts without a checkpoint.

If an earlier attempt of `STEP` finished but Forge cannot use its files, Forge can prompt `Run the step again? [y/N]` on stderr. Answering `y` or `yes` rechecks the workspace and repeats the step if the files are still unusable. Answering anything else stops with `forge: Nothing was started`. The prompt requires both stdin and stderr to be terminals, no `--no-input`, and an empty or unset `CI` variable. When Forge needs confirmation and cannot prompt, it exits `1` and names `--yes`.

`forge retry` uses the same [progress lines, summary, JSON output and exit codes](https://docs.mivern.ai/forge/reference/cli/run#run-json-output-and-artifact-paths) as `forge run`. It works for runs in the local workspace, including runs with Modal steps.

The default for `--workspace` is `.forge`.

See [general options](https://docs.mivern.ai/forge/reference/cli#general-options).
