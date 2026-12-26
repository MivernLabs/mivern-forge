---
title: forge explain
description: Explain why a step ran or reused a cached result by comparing its task key against an earlier run.
---

```bash
forge explain <run> <step> [--workspace DIR] [--against RUN] [--json]
```

The default output is a text table or list. With `--json`, Forge prints one
JSON line with sorted keys.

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



The inspection commands use existing local SQLite state. A missing workspace,
run ID, or step for `explain` or `logs --step` prints `forge: <message>` to stderr and exits with code 1. If a crash left a
SQLite journal, the first read needs write access to the workspace to recover it. See
[Inspect a run](https://docs.mivern.ai/forge/guides/inspect-a-run) for how Forge displays an interrupted run.

The default for `--workspace` is `.forge`.

See [general options](https://docs.mivern.ai/forge/reference/cli#general-options).
