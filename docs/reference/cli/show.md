---
title: forge show
description: Inspect one saved run, its step attempts, artifact paths, plan key and recorded provenance.
---

```bash
forge show <run> [--workspace DIR] [--all] [--json]
```

The default output is a text table or list. With `--json`, Forge prints one
JSON line with sorted keys. `show` returns the full run record, including its saved plan and [what it was made from](https://docs.mivern.ai/forge/concepts/pipelines-steps-runs#what-forge-records-about-a-run).

At a terminal, `show` and `status` list steps in plan order. `show` gives
more space to steps that failed, are running or needed another attempt.
Use `show --all` for every attempt, the plan key, artifact paths and saved
code details.

The inspection commands use existing local SQLite state. A missing workspace,
run ID, or step for `explain` or `logs --step` prints `forge: <message>` to stderr and exits with code 1. If a crash left a
SQLite journal, the first read needs write access to the workspace to recover it. See
[Inspect a run](https://docs.mivern.ai/forge/guides/inspect-a-run) for how Forge displays an interrupted run.

The default for `--workspace` is `.forge`.

See [general options](https://docs.mivern.ai/forge/reference/cli#general-options).
