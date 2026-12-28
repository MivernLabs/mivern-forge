---
title: forge plan
description: Validate a YAML pipeline, print its compiled plan JSON and preview local reuse without running steps.
---

Validate a `mivern.forge/v1` YAML pipeline, print its compiled plan as JSON, and optionally preview which steps can reuse saved results without running any step.

```bash
forge plan <pipeline> [--workspace DIR] [--set STEP.inputs.NAME=VALUE] [--carry STEP=RUN] [--profile FILE] [--allow-modal] [--allow-vast]
```

## Arguments and options

| Argument or option | Description |
| --- | --- |
| `<pipeline>` | Path to a `mivern.forge/v1` YAML pipeline file. |
| `--workspace DIR` | Preview reuse against saved results in `DIR`. Omit to print only the compiled plan. |
| `--set STEP.inputs.NAME=VALUE` | Replace a literal step input declared in YAML. Repeat to change more than one step input. |
| `--carry STEP=RUN` | Preview taking a finished step, or the finished parts of a step with `each`, from a saved run. Requires `--workspace`. Repeat to name more than one step. |
| `--profile FILE` | YAML compute profile that places steps with a compute request on a provider. |
| `--allow-modal` | Optional with a Modal profile. |
| `--allow-vast` | Optional with a Vast.ai profile. |

This command also accepts the [general options](https://docs.mivern.ai/forge/reference/cli#general-options).

With a [locked Modal image](https://docs.mivern.ai/forge/guides/build-a-modal-image), Forge uses uv offline and reports the number of selected wheels.

## Examples

Run from a copy of `examples/getting-started/` to compile the pipeline without touching any workspace:

```bash
forge plan quickstart.yaml
```

Output (formatted across lines for readability; Forge prints one compact JSON line):

```json
{
  "apiVersion": "mivern.pipeline/v1",
  "plan_key": "a528b555757353bed1d9a2d0c9174215f7d1b5c197f9e08166451f01dbc116c6",
  "run_id": "run-a528b555757353bed1d9a2d0",
  "steps": {
    "doubled": { "...": "compiled step definition" },
    "sum": { "...": "compiled step definition" }
  }
}
```

Pass `--workspace` after a run to preview reuse against saved results in `.forge`:

```bash
forge plan quickstart.yaml --workspace .forge
```

The JSON output gains a `reuse_preview` object (other fields omitted here):

```json
{
  "reuse_preview": {
    "doubled": {
      "problems": [],
      "reason": "verified_saved_result",
      "status": "reuses",
      "task_key": "b60b6001bc7ef061e8ede81fd6b6093b568c61240048b98d7a8cf370c1117d8d",
      "upstream": [],
      "warnings": []
    },
    "sum": {
      "problems": [],
      "reason": "verified_saved_result",
      "status": "reuses",
      "task_key": "e602ef9e8cb05c5edc30068621f3b5c3f12462221e6dcf5690f1bf872294eca7",
      "upstream": [],
      "warnings": []
    }
  }
}
```

Override a literal step input without editing the YAML file:

```bash
forge plan quickstart.yaml --set sum.inputs.left=10
```

Stderr lists each changed step input with its old and new value:

```text
forge: Set sum.inputs.left  2 to 10
```

The JSON output adds a top-level `set` object (other fields omitted here):

```json
{
  "set": {
    "sum.inputs.left": {
      "new": 10,
      "old": 2
    }
  }
}
```

## Local reuse preview

When you pass `--workspace DIR`, Forge checks existing results in `DIR` without creating the folder, running steps, or marking saved results invalid. Each entry under `reuse_preview` has `status` (`reuses`, `runs`, `depends`, or `carries`), `reason`, `task_key`, `upstream`, `problems`, and `warnings`. This field is outside the compiled plan and does not change `plan_key`.

Without `--workspace`, Forge adds a top-level `warnings` object whenever a step has warnings, mapping step names to messages outside the compiled plan.

With `--carry`, stderr shows the source run, changes, file verification status and a command to
confirm the carry. The JSON marks every carried step, including steps that made its inputs, with
`status: "carries"` and the original result key. The JSON `plan_key` and `run_id` describe the
run without the carry. Forge includes the choice in the plan key and default run ID when you
confirm it with [forge run](https://docs.mivern.ai/forge/reference/cli/run).

For a carried step with `each`, stderr notes count only the parts that will run, such as
`clean runs for 1 part. The others take a carried result`, or say that Forge does not know the list yet.
In `reuse_preview`, the entry uses `status: "carries"` when every part takes a carried result and
`status: "depends"` with `reason: "carried_parts"` otherwise, with a null `task_key` in both cases.

| Reason | Meaning |
| --- | --- |
| `verified_saved_result` | Forge found a reusable result and verified its files, contract, producer, and lineage. |
| `unchecked_remote_result` | The saved result lives at a provider, which planning does not contact. Forge checks during the run that its files exist with their recorded sizes. Missing files fail a carry and can make ordinary reuse run the step again. |
| `verified_carried_result` | Forge verified the local files of the result selected with `--carry`. |
| `carried_parts` | Some parts of the step can take a saved result selected with `--carry`, and Forge runs the others. |
| `equal_step` | Another step in the same plan has the same key and shares its result. |
| `cache_never` | The step sets `cache: never`. |
| `equal_cache_never` | Another step in the plan has `cache: never` with the same operation, parameters, and compute settings, so this step skips cross-run reuse. |
| `code_uncertain` | Forge could not trace all code for the step and skips cross-run reuse. Read `problems` for details. |
| `no_saved_result` | No reusable result exists in the workspace for the step's key. |
| `invalid_result` | Saved results for the step's key failed verification. |
| `parts_not_checked` | The step has `each`. The run looks for a saved result of each part, so `status` is `depends`. |
| `upstream_runs` | One or more upstream steps must run first, so `status` is `depends` and `task_key` is null. |

## Exit codes and option rules

`forge plan` exits `0` when the pipeline and all compute requests are valid, `1` on validation, import, or compute-check errors, `2` on CLI usage errors, and `130` on Ctrl-C.

- If you pass an approval flag, Forge exits `1` when `--profile` is missing or names another provider.
- `--profile FILE` works offline with no Modal login, Vast.ai or R2 keys, or approval flag. Forge prints on stderr where each compute step runs and which step inputs it will upload or download.
- For a remote step that can start, Forge refuses an absolute path inside the workspace and warns about each other literal step input that matches a path on this machine. Pass the same `--workspace` as the run. See [Troubleshooting](https://docs.mivern.ai/forge/troubleshooting#holds-a-path-in-the-workspace).
- Forge checks a value from an earlier step only during the run.
- With a Modal profile that lists `secrets`, stderr names the Modal Secrets of each step. With a Vast.ai profile, stderr prints each step's maximum cost and the per-GB transfer limit.
- Without `--profile`, Forge checks every local compute request against the current machine. If the machine lacks requested GPUs, CPU, memory, or disk, `forge plan` exits `1` and lists each missing requirement on stderr.
- For a step with `each`, Forge prints on stderr how many times the step runs. Equal values share a run, and Forge prints how many runs that leaves. If the list comes from an earlier step, Forge names that step, because it learns the count during the run.
- If a step with `each` takes the saved results of another step with `each`, Forge names that step and prints its part count when the first list stands in the pipeline. The reuse preview does not check saved results of single parts.
- Forge prints code-tracing problems and warnings on stderr with or without `--workspace`. If Forge warns about a literal file path, read it as a tracked file with [`FilesAdapter`](https://docs.mivern.ai/forge/guides/files-and-models#track-local-inputs) and pass its saved result to the step.
- `--set STEP.inputs.NAME=VALUE` replaces an existing literal step input before validation. Forge parses `VALUE` as JSON, keeps non-JSON text as a string, and refuses `NaN`, `Infinity`, duplicate targets, `step://` references, dataset bindings, `each`, `cache`, `compute`, and adapters.
- With `--set`, stderr prints the old and new values and JSON output adds a top-level `set` object outside `plan_key` that preserves dictionary entry order. Without `--set`, Forge omits `set`.
- `forge plan` has no `--run-id` option. Use [`forge run`](https://docs.mivern.ai/forge/reference/cli/run) to start or resume a named run.
