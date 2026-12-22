# CLI reference

Run Forge from the command line with `forge` or `python -m mivern_forge`. Both call `mivern_forge.cli:main`.

## Commands

| Command | Purpose |
| --- | --- |
| `forge --help` / `forge -h` | Print top-level usage and exit `0`. |
| `forge plan` | Compile a `mivern.forge/v1` YAML pipeline and print the plan JSON. |
| `forge run` | Execute (or reattach to / resume) a `mivern.forge/v1` YAML pipeline and print the result JSON. |
| `forge runs` | List saved local runs, most recently registered first. |
| `forge show` | Show a saved run's pipeline, plan key, Git state, code archive, steps, output references and attempts. |
| `forge status` | Show a saved run's status and the status of each step. |
| `forge logs` | List saved events for a run in sequence order. |
| `forge explain` | Show a saved step's result key, what changed, and why the step ran or reused a result when Forge recorded the decision. |
| `forge cancel` | Cancel a local run and wait until it has ended. |

## Inspect saved runs

```bash
forge runs [--before RUN] [--pipeline NAME] [--status STATUS] [--limit LIMIT]
forge show RUN
forge status RUN
forge logs RUN [--step STEP] [--after SEQUENCE] [--limit LIMIT]
forge explain RUN STEP [--against RUN]
```

All inspection commands accept `--workspace WORKSPACE` and `--json`. The workspace
defaults to `.forge`.
The default output is a text table or list. With `--json`, Forge prints one
JSON line with sorted keys. `runs` and `logs` return arrays. `show` returns the
full run record, including its saved plan and [what it was made from](../concepts/pipelines-steps-runs.md#what-forge-records-about-a-run). `status` returns the run ID, run
status and a map from step names to statuses.

By default, `explain` compares the step with the newest earlier run of the same
pipeline that contains the step. Use `--against RUN` to pick another run that has
the step. The comparison covers the operation, code and environment digests, semantic
parameters, inputs, cache policy, and the keys and artifact IDs from upstream inputs.
The text output names only what changed. Use `--json` to see every part.
When a digest changes, Forge uses the saved provenance to list the source files,
packages, Python version or system that changed. If provenance is missing, Forge
reports that gap. A comment does not count as a change of a file.

If Forge could not tell which code the step runs, the output says why and what to do.
If an older Forge made one of the two runs, the output says that the two runs have
step keys of different versions.

`explain --json` returns the run ID and step status, the current and previous task
keys, `parts`, `previous_parts`, `changed_parts`, and any available differences
in `source_files`, `packages`, `python`, or `system`. `problems` and `warnings` say
what Forge could not follow in the step's code. `identity_version` and
`previous_identity_version` name the version of the step keys of each run. The `decision` and `reason` fields
describe what the saved execution records establish. A step that ran and was then kept
by `--resume` has the decision `ran`. A step that took the result of an equal step in
the same run has the decision `reused`, and the reason names that step. Forge uses `null` for
missing details or when there is no comparison run. An empty list of file or
package changes means the recorded values match.

| Option | Behavior |
| --- | --- |
| `runs --before RUN` | Start after the specified run ID in reverse registration order. Pass the last run ID on the previous page. |
| `runs --pipeline NAME`, `runs --status STATUS` | Return only runs with the given pipeline name or displayed status. |
| `runs --limit LIMIT` | Return up to this many runs. Defaults to 50. |
| `logs --step STEP` | Include only events for the named step. |
| `logs --after SEQUENCE` | Include events with sequence numbers greater than this number. Defaults to 0. |
| `logs --limit LIMIT` | Return up to this many matching events. Defaults to 100. |

The inspection commands use existing local SQLite state. A missing workspace,
run ID, or step for `explain` prints `forge: <message>` to stderr and exits with code 1. If a crash left a
SQLite journal, the first read needs write access to the workspace to recover it. See
[Inspect a run](../how-to/inspect-a-run.md) for how Forge displays an interrupted run.

## `forge cancel`

```bash
forge cancel RUN [--workspace WORKSPACE]
```

Forge records the request, waits until the run has ended, and prints the run ID and its final status. The status is `cancelled`, or `succeeded` if every step already had a result. A finished run keeps its status, and Forge prints what `forge status` shows for it. If the run is interrupted and another run is active, the cancel can wait until a running step of the other run ends. Ctrl-C ends the wait with exit code `130` and keeps the request. The next Forge process that uses the workspace then acts on it.

If an older Forge is running in a workspace that is not [converted](../concepts/pipelines-steps-runs.md#upgrade-a-workspace) yet, the command fails and records nothing. Stop the older Forge or wait until it ends, then try again.

A step with a compute request and any processes it started end at once without help from step code. Steps without a compute request stop when they reach a cancellation check. See [Cancellation](../concepts/reuse-and-recovery.md#cancellation-and-current-limits).

## `forge plan`

```bash
forge plan [-h] [--workspace WORKSPACE] [--allow-modal] pipeline
```

| Argument or flag | Type | Default | Meaning |
| --- | --- | --- | --- |
| `pipeline` | Positional path | Required | Path to a `mivern.forge/v1` YAML pipeline file. |
| `--workspace WORKSPACE` | Option | `.forge` | Workspace path. Passing it explicitly for a local pipeline adds a reuse preview. Local planning does not create this directory. |
| `--allow-modal` | Boolean flag | Off | Authorizes hosted planning for the exact built-in Modal profile and deadline in the YAML file. Fails with `forge: --allow-modal requires a built-in Modal profile` for local executors or custom Modal factories. |
| `-h`, `--help` | Boolean flag | Off | Print command help to stdout and exit `0`. |

`forge plan` has no `--run-id` option.

### Plan JSON output

`forge plan` writes one sorted JSON line to stdout containing:

| Field | Meaning |
| --- | --- |
| `plan_key` | SHA-256 digest of the compiled semantic plan. |
| `run_id` | Default logical run ID. Locally, Forge uses `run-` plus the first 24 hex characters of `plan_key`, plus a random suffix if [the Python process can hold older code](../concepts/identity.md#edits-in-a-running-python-session) than the files. For a built-in Modal profile, Forge uses `run-` plus the first 24 hex characters of the digest of the pipeline declaration (without `deadline`) and the worker `profile.paths.base_dir`. |
| `apiVersion` | `"mivern.pipeline/v1"`, the internal compiled format rather than authoring `"mivern.forge/v1"`. |
| `steps` | Map from each step name to its `operation`, `params`, `inputs`, `needs`, and `cache`. A callable step also has `replay_safe`. A step with a compute request has it too, and also `compute` with `device_type`, `precision`, and `world_size`. |
| `reuse_preview` | Map from each step name to a reuse prediction. Present only when you pass `--workspace` for a local pipeline. |

For a local pipeline, `forge plan` also writes one line to stderr for each problem or warning about the code of a step with `cache: reuse`, with and without `--workspace`.

When a local step has a compute request, `forge plan` compares the request with the machine without starting any step. If the machine meets every request, `forge plan` prints one line on stderr per step with a compute request, such as `forge: model runs on this machine in its own process (1 h100 GPU)`. If the machine cannot meet a request, `forge plan` and `forge run` exit with code `1` and print one line on stderr per missing requirement.

### Local reuse preview

The preview describes a new run with a fresh run ID. For each step it reports
`status` as `reuses`, `runs` or `depends`, a `reason`, the `task_key` when Forge can
compute it, and an `upstream` list of the producers whose outputs Forge does not
know yet. `problems` and `warnings` say what Forge [could not follow](../concepts/identity.md#files-that-forge-cannot-find)
in the step's code. This field is outside the compiled plan, so it does not affect the plan key.

| Reason | Meaning |
| --- | --- |
| `verified_saved_result` | Forge found a reusable result and verified its files, contract, producer and lineage. |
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
Hosted Modal planning keeps its existing output.

## `forge run`

```bash
forge run [-h] [--workspace WORKSPACE] [--allow-modal] [--run-id RUN_ID] [--resume] pipeline
```

| Argument or flag | Type | Default | Meaning |
| --- | --- | --- | --- |
| `pipeline` | Positional path | Required | Path to a `mivern.forge/v1` YAML pipeline file. |
| `--workspace WORKSPACE` | Option | `.forge` | Workspace directory for local state, locks, work directories, and artifacts (or local Modal controller state). |
| `--allow-modal` | Boolean flag | Off | Authorizes hosted execution for the exact built-in Modal profile, declaration, run ID, and future deadline. Fails with `forge: --allow-modal requires a built-in Modal profile` for local executors or custom Modal factories. |
| `--run-id RUN_ID` | Option | Omitted | Logical run ID within the workspace. Locally, omitting it uses the plan's default run ID (`run-<first 24 hex chars of plan_key>`, plus a random suffix if [the Python process can hold older code](../concepts/identity.md#edits-in-a-running-python-session) than the files). On built-in Modal, omitting it derives the ID from the declaration (without `deadline`) and the worker `profile.paths.base_dir`, while passing `--run-id custom` selects its own hosted job. |
| `--resume` | Boolean flag | Off | Explicitly resumes a local run after failure, cancellation, or interruption. Rejected on Modal. |
| `-h`, `--help` | Boolean flag | Off | Print command help to stdout and exit `0`. |

### Run JSON output and artifact paths

`forge run` writes one sorted JSON line to stdout with four top-level keys:

| Field | Meaning |
| --- | --- |
| `run_id` | Logical run ID. |
| `plan_key` | Compiled plan SHA-256 digest. |
| `status` | `"succeeded"` or `"cancelled"`. |
| `outputs` | Nested mapping `outputs.<step>.<port>` of verified artifact references, each containing `artifact_id`, `manifest_sha256`, `kind`, `contract`, and `path`. |

`forge run` serializes the result through `PipelineResult.as_dict()`, which enforces a 1 MiB canonical JSON cap on the whole result. Because serialization happens after `pipeline.run()` returns, exceeding 1 MiB can fail the CLI command even after every step has succeeded.

The CLI `path` field differs from Python's `.path` property and depends on the executor:

- For **local runs**, `outputs.<step>.<port>.path` is relative to `<workspace>/artifacts/` and points to the parent directory of `payload/` (for example, `attempts/<attempt-id>/result`). If a step reused a result from an artifact store outside the workspace, the path is relative to that store, and `forge show` prints the full path. To inspect a local JSON output file on disk, read `<workspace>/artifacts/<path>/payload/value.json`. In Python, `result[step].path` is the full path of `payload/` in the store that holds the result.
- For **built-in Modal runs**, `outputs.<step>.<port>.path` is relative to `profile.paths.artifacts` on the worker, not `<workspace>/artifacts/` on the local host.

## Output streams

- **stdout** receives help text, inspection output, or the sorted JSON line that `forge plan` or `forge run` prints. While Forge loads, plans, and runs a pipeline, it redirects Python-level `sys.stdout` (such as `print(...)`) to stderr. Subprocesses and native libraries can still write directly to stdout.
- **stderr** receives redirected Python-level output, CLI error messages (`forge: ...`), argparse usage errors, the problems and warnings that `forge plan` finds in step code, and one line when Forge [converts a workspace](../concepts/pipelines-steps-runs.md#upgrade-a-workspace).
- Task logs written via `current_task_context().log()` go to local SQLite (`control.sqlite`) on local runs, and hosted workers publish bounded log records (up to `profile.resources.max_log_entries`).

## Exit codes

| Exit code | Meaning |
| --- | --- |
| `0` | The command succeeded. A successful run reports `"status": "succeeded"`. |
| `1` | Caught errors (`OSError`, `ValueError`, `RuntimeError`) or unhandled ordinary exceptions during loading, planning, validation, execution, resume, Modal authorization, or result serialization. |
| `2` | CLI usage error (such as a missing subcommand or missing `pipeline` path). |
| `3` | A local run stopped on cancellation, also if a step failed after the request. `forge logs` shows the error of that step. Stdout still contains one JSON line with `"status": "cancelled"`. |
| `130` | Ctrl-C interrupted `forge run` or `forge cancel`. For an interrupted local run, stderr reports the run ID and the command to resume it. |

If a script previously relied on exit `0` for cancellation, handle exit `3` before treating a nonzero code as an error. The script can still read the run result from stdout.

When `forge` catches `OSError`, `ValueError`, or `RuntimeError` (including terminal hosted Modal failures), it prints `forge: <error>` to stderr, prints nothing to stdout, and exits `1`. Unhandled ordinary exceptions (such as `TypeError` from missing callable arguments) print a Python traceback to stderr, print nothing to stdout, and exit `1`.

## Common local error messages

| Message on stderr | Cause |
| --- | --- |
| `forge: Run needs an explicit pipeline resume` | Re-running a `failed`, `cancelled`, or `cancelling` run ID without `--resume`. |
| `forge: Step <step>: No verified output/checkpoint; operation does not permit replay` | Resuming a failed or incomplete step that has no verified output and `replay_safe: false`. The step can also hold a result whose files failed their check or whose artifact store is not available. |
| `forge: An older Forge is running in this workspace, ...` | Running `forge cancel` while an older Forge runs in a workspace that is not converted yet. |
| `forge: Run ID already belongs to a different semantic plan; use a new run ID` | Reusing an existing `--run-id` after changing the compiled plan. |
| `forge: Forge <version> made run <id> with older step keys, ...` | Using a run ID of an [older Forge](../concepts/pipelines-steps-runs.md#upgrade-a-workspace) whose plan has Python function or adapter steps. Without a recorded version, the message starts with `An older Forge`. |
| `forge: The code of step <step> changed after planning. ...` | A source file of the step changed while the run was in progress. Start the run again. |
| `forge: Loaded Python code has changed source; reload it: <file>` | A function in memory no longer matches its file, because the file changed during the run or during a Python session. See [Edits in a running Python session](../concepts/identity.md#edits-in-a-running-python-session). |
| `forge: Install required package '<name>' before planning this step.` | A package in `packages`, or one that a data format needs, is not installed. |
| `forge: Cannot resume a run without existing local state` | Passing `--resume` for a workspace that has no `control.sqlite` state file at all. |
| `forge: Unsupported pipeline state version` | Opening a workspace that a newer Forge wrote or converted. |
| `forge: A result that the run used failed a later check` | A saved file changed while the run was in progress. Resume the run to make that result again. |
| `forge: Unknown pipeline run: <id>` | Passing `--resume` for a workspace that has `control.sqlite`, but no run with that ID. |
| `forge: --allow-modal requires a built-in Modal profile` | Passing `--allow-modal` with a local executor or custom Modal factory. |
| `forge: This machine cannot meet the compute request of each step:` | One or more steps request GPUs, CPU, memory, or local disk that this machine cannot provide. Each following line names the step and missing requirement. |
