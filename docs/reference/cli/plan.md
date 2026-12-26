---
title: forge plan
description: Validate a YAML pipeline, print its compiled plan JSON and preview local reuse without running steps.
---

```bash
forge plan <pipeline> [--workspace DIR] [--profile FILE] [--allow-modal]
```

| Argument or flag | Type | Default | Meaning |
| --- | --- | --- | --- |
| `pipeline` | Positional path | Required | Path to a `mivern.forge/v1` YAML pipeline file. |
| `--workspace DIR` | Option | Omitted | Workspace path. Passing it explicitly adds a reuse preview. Local planning does not create this directory. |
| `--allow-modal` | Boolean flag | Off | Requires `--profile FILE`. Planning starts no Modal jobs regardless of this flag. |
| `--profile FILE` | Option | None | [Profile](https://docs.mivern.ai/forge/reference/cli/run#run-steps-at-a-provider) of the provider that runs the steps with a compute request. Planning asks no provider, so it needs no `--allow-modal`. |

`forge plan` has no `--run-id` option.

## Plan JSON output

`forge plan` writes one sorted JSON line to stdout containing:

| Field | Meaning |
| --- | --- |
| `plan_key` | SHA-256 digest of the compiled semantic plan. |
| `run_id` | Default logical run ID. Forge uses `run-` plus the first 24 hex characters of `plan_key`. It appends a random suffix if [the Python process can hold older code](https://docs.mivern.ai/forge/concepts/identity#edits-in-a-running-python-session) than the files. |
| `apiVersion` | `"mivern.pipeline/v1"`, the internal compiled format rather than authoring `"mivern.forge/v1"`. |
| `steps` | Map from each step name to its `operation`, `params`, `inputs`, `needs`, and `cache`. A callable step also has `replay_safe`. A step with a compute request has it too, and also `compute` with `device_type`, `precision`, and `world_size`. |
| `reuse_preview` | Map from each step name to a reuse prediction. Present only when you pass `--workspace`. |

`forge plan` also writes one line to stderr for each problem or warning about the code of a step with `cache: reuse`, with and without `--workspace`.

When a local step has a compute request, `forge plan` compares the request with the machine without starting any step. If the machine meets every request, `forge plan` prints one line on stderr per step with a compute request, such as `forge: model runs on this machine in its own process (1 h100 GPU)`. If the machine cannot meet a request, `forge plan` and `forge run` exit with code `1` and print one line on stderr per missing requirement.

## Local reuse preview

The preview describes a new run with a fresh run ID. For each step it reports
`status` as `reuses`, `runs` or `depends`, a `reason`, the `task_key` when Forge can
compute it, and an `upstream` list of the producers whose outputs Forge does not
know yet. `problems` and `warnings` say what Forge [could not follow](https://docs.mivern.ai/forge/concepts/identity#files-that-forge-cannot-find)
in the step's code. This field is outside the compiled plan, so it does not affect the plan key.

| Reason | Meaning |
| --- | --- |
| `verified_saved_result` | Forge found a reusable result and verified its files, contract, producer and lineage. |
| `unchecked_remote_result` | The saved result is at a provider, which a plan does not ask. The run checks that its files still exist, and the step runs if they do not. |
| `equal_step` | An earlier step of the plan has the same key, and this step takes its result. If steps run in parallel, Forge can start this one first, and the earlier step then takes its result. |
| `cache_never` | The step has `cache: never`. |
| `equal_cache_never` | The plan has a step with `cache: never` and the same registered operation, parameters and `compute` settings that count for the key. This step then does not look for results of other runs. |
| `code_uncertain` | Forge cannot tell which code the step runs, so it does not look for results of other runs. `problems` says why and what to do. |
| `no_saved_result` | The workspace has no reusable result for the step's key. |
| `invalid_result` | No saved result for the step's key passed verification. |
| `upstream_runs` | The steps in `upstream`, or steps before them, have to run first, so the status is `depends` and the key is unset. Forge reuses this step if their outputs come out the same and a saved result exists. |

An ordering dependency alone does not prevent verification during planning. When
the workspace has no saved state, only an `equal_step` shows `reuses`. Planning verifies
saved files without launching local work or invalidating any result. A run checks
again before reuse. A run that reattaches to an existing run ID can also reuse that run's own outputs.

See [general options](https://docs.mivern.ai/forge/reference/cli#general-options).
