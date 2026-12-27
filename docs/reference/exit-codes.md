---
title: Exit codes and output
description: Reference for CLI exit codes, stdout and stderr streams, JSON output and color controls.
---

Forge uses five exit codes across its CLI and separates machine-readable results on stdout from progress and error messages on stderr.

## Exit codes

| Exit code | Meaning |
| --- | --- |
| `0` | The command succeeded. A succeeded `forge run` or `forge retry` reports `"status": "succeeded"`. |
| `1` | An error occurred during loading, planning, validation, execution, resume, authorization, verification, or result serialization (including exceeding the 1 MiB run-result JSON cap). |
| `2` | CLI usage error, such as a missing command, unknown flag, invalid choice, or incompatible option combination. |
| `3` | A `forge run` or `forge retry` run stopped on cancellation, even if a step failed after cancellation was requested. Stdout still contains the result summary or JSON with `"status": "cancelled"`. |
| `130` | Ctrl-C interrupted Forge. For an active run, stderr prints the run ID, the `--resume` command, and any Modal or Vast.ai steps that keep running along with their `forge cancel` command. |

If a script checks exit codes from `forge run` or `forge retry`, handle `3` separately from `1` when you want to distinguish cancellation from failure.

Both `forge` and `python -m mivern_forge` exit `130` if Ctrl-C arrives while loading command code. If Ctrl-C interrupts a parallel run while an in-process step is still running, Forge names that step while waiting; press Ctrl-C a second time to exit immediately.

## Output streams

- **stdout** receives help text, version output, inspection tables and JSON, `forge plan` JSON, and the final summary or JSON from `forge run` and `forge retry`. While loading, planning, and running a pipeline, Forge redirects Python `sys.stdout` (including `print()`) to stderr so stdout stays clean for pipes. Subprocesses and native C extensions can still write directly to stdout.
- **stderr** receives live run progress, redirected Python output, CLI errors (`forge: ...`), usage errors, and `forge plan` code warnings and compute placement notes.
- **Step logs** written via `current_task_context().log()` go into `control.sqlite` for in-process steps. Compute steps write stdout and stderr to `log.txt` inside their attempt directory. On Modal they also stream to the Modal app log; on Vast.ai they upload live output pieces to R2 every 10 seconds and save `log.txt` to R2.

If a reader such as `head` closes the output pipe early, `plan`, `run`, `retry`, `cancel` and `publish` finish and return the command's exit code. Any program your step starts still sees the closed pipe until Forge writes to it, so it can still fail.

## Error reports and spelling suggestions

When a step fails, stderr prints the step name, error message (including the exception class unless it is `RuntimeError`), relevant user source lines for in-process steps, the count of completed steps, and the next inspection or `forge retry` command. For a separate-process compute step, the worker traceback is in its `log.txt` (read with `forge logs <run> --step <step> --output`).

Set `FORGE_DEBUG=1` to append full Forge tracebacks and chained causes to stderr. Unexpected internal errors also print the Forge version, Python version, OS, and issue tracker URL. Tracebacks can include local paths and runtime values from your code.

When Forge recognizes a close match for a misspelled command, option, run ID, step name, status, or YAML pipeline key, it prints `Did you mean ...?` on stderr while still failing with the original exit code. Forge never suggests flags that approve a cost, a deletion or a public file (`--allow-modal`, `--allow-vast`, `--confirm`, `--override`, `--prune-work`, `--public`, or `--yes`).

## Terminal output

When stdout is a terminal, `runs`, `show`, `status`, `compare`, `releases`, and `prune` format tables with local timestamps, drop optional columns when width is narrow, and stack fields onto separate lines below 60 columns. If the stream encoding is not UTF-8, Forge uses plain ASCII symbols instead of Unicode checkmarks and arrows.

When stdout is piped or redirected, `forge run` and `forge retry` emit one sorted JSON line automatically. [`forge get`](https://docs.mivern.ai/forge/reference/cli/get) emits one JSON line for a JSON saved result, or prints the destination path with `--to` (and a JSON line with `path` and `artifact_id` when you also pass `--json`). Other inspection commands print tab-separated or plain text with UTC timestamps. Pass `--json` to force JSON at a terminal; JSON always preserves saved UTC timestamps.

Every command accepts `--color` and `--no-color` before or after the command name. Forge decides color independently for stdout and stderr using the first rule that applies:

1. The last `--color` or `--no-color` flag on the command line wins.
2. A nonempty `NO_COLOR` environment variable turns color off.
3. A nonempty `FORCE_COLOR` environment variable turns color on, unless its value is `0` or `false` (which turns color off).
4. A terminal enables color unless `TERM` is `dumb`. A pipe or file disables color.

Passing `--color` colors the `forge:` prefix on stderr even in a pipe, while leaving piped table formats unchanged. See [Environment variables](https://docs.mivern.ai/forge/reference/environment) for all variables that affect Forge.
