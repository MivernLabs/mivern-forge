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

## Inspect saved runs

```bash
forge runs [--before RUN] [--pipeline NAME] [--status STATUS] [--limit LIMIT]
forge show RUN
forge status RUN
forge logs RUN [--step STEP] [--after SEQUENCE] [--limit LIMIT]
```

All four commands accept `--workspace WORKSPACE` and `--json`. The workspace
defaults to `.forge`.
The default output is a text table or list. With `--json`, Forge prints one
JSON line with sorted keys. `runs` and `logs` return arrays. `show` returns the
full run record, including its saved plan and [what it was made from](../concepts/pipelines-steps-runs.md#what-forge-records-about-a-run). `status` returns the run ID, run
status and a map from step names to statuses.

| Option | Behavior |
| --- | --- |
| `runs --before RUN` | Start after the specified run ID in reverse registration order. Pass the last run ID on the previous page. |
| `runs --pipeline NAME`, `runs --status STATUS` | Return only runs with the given pipeline name or displayed status. |
| `runs --limit LIMIT` | Return up to this many runs. Defaults to 50. |
| `logs --step STEP` | Include only events for the named step. |
| `logs --after SEQUENCE` | Include events with sequence numbers greater than this number. Defaults to 0. |
| `logs --limit LIMIT` | Return up to this many matching events. Defaults to 100. |

The inspection commands use existing local SQLite state. A missing workspace or
run ID prints `forge: <message>` to stderr and exits with code 1. If a crash left a
SQLite journal, the first read needs write access to the workspace to recover it. See
[Inspect a run](../how-to/inspect-a-run.md) for how Forge displays an interrupted run.

## `forge plan`

```bash
forge plan [-h] [--workspace WORKSPACE] [--allow-modal] pipeline
```

| Argument or flag | Type | Default | Meaning |
| --- | --- | --- | --- |
| `pipeline` | Positional path | Required | Path to a `mivern.forge/v1` YAML pipeline file. |
| `--workspace WORKSPACE` | Option | `.forge` | Local workspace path (or Modal controller workspace). Local `forge plan` does not create this directory. |
| `--allow-modal` | Boolean flag | Off | Authorizes hosted planning for the exact built-in Modal profile and deadline in the YAML file. Fails with `forge: --allow-modal requires a built-in Modal profile` for local executors or custom Modal factories. |
| `-h`, `--help` | Boolean flag | Off | Print command help to stdout and exit `0`. |

`forge plan` has no `--run-id` option.

### Plan JSON output

`forge plan` writes one sorted JSON line to stdout containing:

| Field | Meaning |
| --- | --- |
| `plan_key` | SHA-256 digest of the compiled semantic plan. |
| `run_id` | Default logical run ID. Locally, Forge uses `run-` plus the first 24 hex characters of `plan_key`. For a built-in Modal profile, Forge uses `run-` plus the first 24 hex characters of the digest of the pipeline declaration (without `deadline`) and the worker `profile.paths.base_dir`. |
| `apiVersion` | `"mivern.pipeline/v1"`, the internal compiled format rather than authoring `"mivern.forge/v1"`. |
| `steps` | Map from each step name to its `operation`, `params`, `inputs`, `needs`, and `cache`. |

## `forge run`

```bash
forge run [-h] [--workspace WORKSPACE] [--allow-modal] [--run-id RUN_ID] [--resume] pipeline
```

| Argument or flag | Type | Default | Meaning |
| --- | --- | --- | --- |
| `pipeline` | Positional path | Required | Path to a `mivern.forge/v1` YAML pipeline file. |
| `--workspace WORKSPACE` | Option | `.forge` | Workspace directory for local state, locks, work directories, and artifacts (or local Modal controller state). |
| `--allow-modal` | Boolean flag | Off | Authorizes hosted execution for the exact built-in Modal profile, declaration, run ID, and future deadline. Fails with `forge: --allow-modal requires a built-in Modal profile` for local executors or custom Modal factories. |
| `--run-id RUN_ID` | Option | Omitted | Logical run ID within the workspace. Locally, omitting it uses the plan's default run ID (`run-<first 24 hex chars of plan_key>`). On built-in Modal, omitting it derives the ID from the declaration (without `deadline`) and the worker `profile.paths.base_dir`, while passing `--run-id custom` selects its own hosted job. |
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

- For **local runs**, `outputs.<step>.<port>.path` is relative to `<workspace>/artifacts/` and points to the parent directory of `payload/` (for example, `attempts/<attempt-id>/result`). To inspect a local JSON output file on disk, read `<workspace>/artifacts/<path>/payload/value.json`. In Python, `result[step].path` resolves directly to `<workspace>/artifacts/<path>/payload`.
- For **built-in Modal runs**, `outputs.<step>.<port>.path` is relative to `profile.paths.artifacts` on the worker, not `<workspace>/artifacts/` on the local host.

## Output streams

- **stdout** receives `--help` text or the one sorted JSON line that `forge plan` or `forge run` prints. While Forge loads, plans, and runs a pipeline, it redirects Python-level `sys.stdout` (such as `print(...)`) to stderr. Subprocesses and native libraries can still write directly to stdout.
- **stderr** receives redirected Python-level output, CLI error messages (`forge: ...`), and argparse usage errors.
- Task logs written via `current_task_context().log()` go to local SQLite (`control.sqlite`) on local runs, and hosted workers publish bounded log records (up to `profile.resources.max_log_entries`).

## Exit codes

| Exit code | Meaning |
| --- | --- |
| `0` | Help, `forge plan`, or `forge run` succeeded. A successful run reports `"status": "succeeded"`. |
| `1` | Caught errors (`OSError`, `ValueError`, `RuntimeError`) or unhandled ordinary exceptions during loading, planning, validation, execution, resume, Modal authorization, or result serialization. |
| `2` | CLI usage error (such as a missing subcommand or missing `pipeline` path). |
| `3` | A local run stopped on cancellation. Stdout still contains one JSON line with `"status": "cancelled"`. |
| `130` | Ctrl-C interrupted `forge run`. For an interrupted local run, stderr reports the run ID and the command to resume it. |

If a script previously relied on exit `0` for cancellation, handle exit `3` before treating a nonzero code as an error. The script can still read the run result from stdout.

When `forge` catches `OSError`, `ValueError`, or `RuntimeError` (including terminal hosted Modal failures), it prints `forge: <error>` to stderr, prints nothing to stdout, and exits `1`. Unhandled ordinary exceptions (such as `TypeError` from missing callable arguments) print a Python traceback to stderr, print nothing to stdout, and exit `1`.

## Common local error messages

| Message on stderr | Cause |
| --- | --- |
| `forge: Run needs an explicit pipeline resume` | Re-running a `failed`, `cancelled`, or `cancelling` run ID without `--resume`. |
| `forge: No verified output/checkpoint; operation does not permit replay` | Resuming a failed or incomplete step that has no verified output and `replay_safe: false`. |
| `forge: Run ID already belongs to a different semantic plan; use a new run ID` | Reusing an existing `--run-id` after changing the compiled plan. |
| `forge: Cannot resume a run without existing local state` | Passing `--resume` for a workspace that has no `control.sqlite` state file at all. |
| `forge: Unknown pipeline run: <id>` | Passing `--resume` for a workspace that has `control.sqlite`, but no run with that ID. |
| `forge: --allow-modal requires a built-in Modal profile` | Passing `--allow-modal` with a local executor or custom Modal factory. |
