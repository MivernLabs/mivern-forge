---
title: forge run
description: Run or resume a YAML pipeline locally or on Modal and emit verified output paths or JSON references.
---

```bash
forge run <pipeline> [--workspace DIR] [--profile FILE --allow-modal] [--run-id ID] [--resume] [--json]
```

| Argument or flag | Type | Default | Meaning |
| --- | --- | --- | --- |
| `pipeline` | Positional path | Required | Path to a `mivern.forge/v1` YAML pipeline file. |
| `--allow-modal` | Boolean flag | Off | Authorizes Modal jobs for the run. Requires `--profile FILE`. |
| `--profile FILE` | Option | None | [Profile](https://docs.mivern.ai/forge/reference/cli/run#run-steps-at-a-provider) of the provider that runs the steps with a compute request. Needs `--allow-modal`. |
| `--run-id RUN_ID` | Option | Omitted | Logical run ID within the workspace. Defaults to the plan's `run_id`. |
| `--resume` | Boolean flag | Off | Explicitly resumes a run after failure, cancellation or interruption. |
| `--json` | Boolean flag | Off | Print the result as JSON even at a terminal. |

## Run steps at a provider

With `--profile FILE`, Forge sends each step with a [compute request](https://docs.mivern.ai/forge/reference/yaml-schema#stepsnamecompute) to the provider that the file names. The other steps run in the Forge process. A run with a profile needs the `modal` extra, `mivern-forge[modal]`, and a Modal login on this machine. The Volume must exist and be a version 2 Volume. Forge uploads input files from this machine. To use inputs stored on a Volume, download them to this machine first. One [run on Modal](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-gpu-run.md) used a T4 and an A10, and [another one](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-qwen-run.md) used `forge retry` to resume a training. Automatic retries, cancels and preemptions are tested against a stubbed Modal server only. `forge plan --profile FILE` needs no login. It prints on stderr where each step runs, the notes on each step and the inputs that Forge has to copy. See [Run a step on a Modal GPU](https://docs.mivern.ai/forge/guides/run-on-modal) for a walkthrough.

```yaml
provider: modal
volume: my-forge-files
image: ghcr.io/me/train@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
```

See the [Modal compute profile fields](https://docs.mivern.ai/forge/reference/yaml-schema#modal-compute-profile).

A step at a provider does not need Forge while it runs. Ctrl-C and a closed laptop leave it running, and it costs money until it ends. After Ctrl-C, `forge run` prints the command that follows the step again and the `forge cancel` command that stops it. `forge cancel` cancels the step at the provider and waits until it has ended.

You can change the region or the Volume in the profile and go on with `--resume`. A job that is still running keeps the settings it started with.

If Forge cannot tell whether a job exists, the step becomes `unresolved` and Forge starts nothing in its place. Run the same command again to look once more. `forge retry` starts a new attempt after you confirm it. The old job can still be running then, so look for it at the provider first. Until the step is settled, Forge starts no step other than the one you approve and the steps that it needs. `forge show --all` prints its IDs, its Volume and its last seen status.

## Run JSON output and artifact paths

`forge run` and `forge retry` write progress lines to stderr as steps start, finish, are reused, or are skipped. The final progress line gives the run outcome and the number of completed and reused steps. In a pipe, Forge keeps each line whole and shows times in UTC, which end in `Z`.

Forge prints a `forge logs --output --follow` command once Modal has confirmed a
job. The output of a local step appears in the terminal of the run. If a Modal start fails
before Forge saves a call, Forge prints a `modal app logs` command for the app.
Queued and running lines report what Modal observed.

After a failure, Forge reports the step error and points to the saved run. If another attempt can help, it prints a `forge retry` command. Approve another attempt with `forge retry` to replay a non-replay-safe step, even if the step saved a checkpoint.

At a terminal, stdout shows the output paths of the last steps in the dependency graph and a `forge show` command. In a pipe or when you pass `--json`, stdout holds one sorted JSON line with four top-level keys:

| Field | Meaning |
| --- | --- |
| `run_id` | Logical run ID. |
| `plan_key` | Compiled plan SHA-256 digest. |
| `status` | `"succeeded"` or `"cancelled"`. |
| `outputs` | Nested mapping `outputs.<step>.<port>` of verified artifact references, each containing `artifact_id`, `manifest_sha256`, `kind`, `contract`, and `path`. |

`forge run` serializes the result through `PipelineResult.as_dict()`, which enforces a 1 MiB canonical JSON cap on the whole result. Because serialization happens after `pipeline.run()` returns, exceeding 1 MiB can fail the CLI command even after every step has succeeded.

The CLI `path` field is relative to the store that holds the output.

- For **local steps**, `outputs.<step>.<port>.path` is relative to `<workspace>/artifacts/` and points to the parent directory of `payload/` (for example, `attempts/<attempt-id>/result`). If a step reused a result from an artifact store outside the workspace, the path is relative to that store, and `forge show --all` prints the full path. To inspect a local JSON output file on disk, read `<workspace>/artifacts/<path>/payload/value.json`. In Python, `result[step].path` is the full path of `payload/` in the store that holds the result.
- For **steps at a provider**, `outputs.<step>.<port>.path` is relative to the provider's storage. `forge show --all` prints which storage that is.

The default for `--workspace` is `.forge`.

See [general options](https://docs.mivern.ai/forge/reference/cli#general-options).
