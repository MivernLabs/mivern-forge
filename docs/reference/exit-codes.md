---
title: Exit codes and output
description: Reference for CLI exit codes, stdout and stderr streams, JSON output and color controls.
---

## Terminal output

Forge formats `runs`, `show`, `status`, `compare`, `releases` and `prune` for a
terminal. Times in these views use the local time zone. Tables drop optional
columns when space is tight. Below 60 columns, each field gets its own line.
Forge uses plain symbols if the output encoding is outside UTF-8.

Pipes and files receive the same plain text, with tabs and UTC timestamps where
the command uses them. Pass `--json` to get JSON at a terminal. JSON keeps the
saved timestamps.

Every command accepts `--color` and `--no-color` before or after its name.
Forge decides separately for stdout and stderr. The first applicable rule wins:

1. The last color flag on the command line sets the choice.
2. A nonempty `NO_COLOR` turns color off.
3. A nonempty `FORCE_COLOR` turns color on. The values `0` and `false` turn it off.
4. A terminal uses color unless `TERM` is `dumb`. A pipe or file uses plain text.

`--color` can color the `forge:` prefix of errors in a pipe. The inspection
commands still use their pipe format.

## Output streams

- **stdout** receives help text, inspection output, the `forge plan` JSON line, or the summary or JSON from `forge run` and `forge retry`. While Forge loads, plans, and runs a pipeline, it redirects Python-level `sys.stdout` (such as `print(...)`) to stderr. Subprocesses and native libraries can still write directly to stdout.
- **stderr** receives run progress, redirected Python-level output, CLI error messages (`forge: ...`), usage errors, the problems and warnings that `forge plan` finds in step code, and one line when Forge [converts a workspace](https://docs.mivern.ai/forge/concepts/pipelines-steps-runs#upgrade-a-workspace).
- Task logs written via `current_task_context().log()` go to local SQLite (`control.sqlite`) for in-process steps. A compute worker writes `log.txt` in its attempt directory. On Modal, the output of a step also appears in the log of its app while the step runs.

## Exit codes

| Exit code | Meaning |
| --- | --- |
| `0` | The command succeeded. A successful run reports `"status": "succeeded"`. |
| `1` | An error during loading, planning, validation, execution, resume, authorization, or result serialization. |
| `2` | CLI usage error (such as a missing subcommand or missing `pipeline` path). |
| `3` | A local run stopped on cancellation, also if a step failed after the request. `forge logs` shows the error of that step. In a pipe or with `--json`, stdout contains one JSON line with `"status": "cancelled"`. |
| `130` | Ctrl-C interrupted Forge. For an interrupted local run, stderr reports the run ID and the command to resume it. It also names the steps that go on at a provider and the command that cancels them. |

If a script previously relied on exit `0` for cancellation, handle exit `3` before treating a nonzero code as an error. The script can still read the run result from stdout.

On a step failure, Forge prints the step name and its error on stderr. The
message includes the exception type unless it is `RuntimeError`. For a step
that ran in the Forge process, the report includes source lines from your
code. It gives the number of steps with results and the command to inspect
the run. If an input name is wrong, Forge prints that the step cannot run. If
an input value is wrong, Forge prints that the step cannot use input `<name>`.
These errors occur before Forge creates a run. `forge plan` finds the same errors.
For a step in a separate process, find the worker traceback in its `log.txt`.

Set `FORGE_DEBUG=1` to include Forge's traceback and any chained causes.
Unexpected errors in Forge include the Forge and Python versions and the issue
tracker address. Errors in your Python files include the relevant source lines.
Tracebacks can contain paths and values from your code.

If Ctrl-C interrupts a parallel run while a step still runs in the Forge
process, Forge names that step while it waits. Press Ctrl-C again to stop
waiting.

Both `forge` and `python -m mivern_forge` exit with code 130 when Ctrl-C
interrupts the loading of command code. The installed `forge` command also
handles Ctrl-C while Python loads Forge's entry point.

When Forge recognizes a likely spelling for an unknown command, option, run ID,
step name, status or pipeline key, it prints a suggestion on stderr. The original
command still fails with its usual exit code. Forge does not suggest a shortened
name that fits several choices or has fewer than three letters. It never suggests
`--allow-modal`, `--confirm`, `--override`, `--public` or `--yes`.
