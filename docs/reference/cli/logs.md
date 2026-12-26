---
title: forge logs
description: Read saved run events or follow live output from a local compute step or Modal job.
---

```bash
forge logs <run> [--workspace DIR] [--step STEP] [--after SEQUENCE] [--limit LIMIT] [--follow] [--output] [--profile FILE --allow-modal] [--json]
```

```bash
forge logs RUN [--step STEP] [--after SEQUENCE] [--limit LIMIT] [--follow]
forge logs RUN --step STEP --output [--follow] [--profile FILE --allow-modal]
```

The default output is a text table or list. With `--json`, Forge prints one
JSON line with sorted keys. `logs` returns an array.

| Option | Behavior |
| --- | --- |
| `logs --step STEP` | Select one step. If the run has no step by that name, Forge lists its step names on stderr and exits `1`. |
| `logs --after SEQUENCE` | Include events with sequence numbers greater than this number. Defaults to 0. |
| `logs --limit LIMIT` | Return up to this many saved matching events. Defaults to 100. |
| `logs --follow` | Show every matching event and wait for new ones until the run ends. With `--output`, wait until the selected attempt ends. |
| `logs --output` | Show what the newest attempt printed. Requires `--step`. |
| `logs --profile FILE --allow-modal` | Read output on Modal. The profile must match the saved Volume and environment. |

`--json` cannot be used with `--output` or `--follow`. `--after` and `--limit`
apply only to events, and `--follow` takes no `--limit`. Incompatible options exit
with code 2.

For local compute steps, `--output` reads the attempt's `log.txt`. A pipe
receives the saved bytes. For a live Modal view, it receives the UTF-8 text
that Modal supplies. At a terminal, Forge strips control sequences and
keeps line breaks, tabs and carriage returns. An in-process step prints to the
run's terminal, so no output file is available. If a step reused a result or
followed a saved job, Forge names the run that supplied the output. If the
producer is unknown or the file is missing, Forge explains the problem and exits
with code 1.

For a running Modal step, Forge asks Modal for the log of the saved function
call every 2 seconds. If Modal does not answer, Forge says so once and keeps
trying. Lines that Modal delivers late can appear out of order. For an ended
step, Forge reads `log.txt` on the Volume. If the attempt ends while you watch
the call, Forge prints the path of the complete log. A killed worker can leave no
`log.txt`. Forge then names the `modal app logs` command for that call. Reading
starts no job.

Following exits with code 0 when the run or attempt ends, regardless of its
result. With `--output`, the view ends with the attempt that you watch. If Forge
starts another attempt, run the command again. Forge also stops following when it detects that the controller is gone.
Ctrl-C stops the view with code 130. The job keeps running.



The inspection commands use existing local SQLite state. A missing workspace,
run ID, or step for `explain` or `logs --step` prints `forge: <message>` to stderr and exits with code 1. If a crash left a
SQLite journal, the first read needs write access to the workspace to recover it. See
[Inspect a run](https://docs.mivern.ai/forge/guides/inspect-a-run) for how Forge displays an interrupted run.

The default for `--workspace` is `.forge`.

See [general options](https://docs.mivern.ai/forge/reference/cli#general-options).
