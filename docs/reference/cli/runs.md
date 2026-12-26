---
title: forge runs
description: List saved runs in a workspace with pagination and pipeline or status filters.
---

List saved runs in a workspace in reverse registration order, with optional pagination and filters by pipeline name or run status.

```bash
forge runs [--workspace DIR] [--json] [--limit LIMIT] [--before RUN] [--pipeline NAME] [--status STATUS]
```

## Arguments and options

| Argument or option | Description |
| --- | --- |
| `--workspace DIR` | Folder with the saved run state. |
| `--json` | Print the matching runs as a single sorted JSON array. |
| `--limit LIMIT` | Maximum number of runs to return, at least 1. |
| `--before RUN` | Start listing after `RUN` in reverse registration order. Pass the last run ID from the previous page. |
| `--pipeline NAME` | Show only runs of the named pipeline. |
| `--status STATUS` | Show only runs with the given displayed status. |

The default for `--workspace` is `.forge`.
The default for `--limit` is `50`.

Choices for `--status` are `cancelled`, `cancelling`, `failed`, `interrupted`, `invalid`, `pending`, `running`, and `succeeded`.

This command also accepts the [general options](https://docs.mivern.ai/forge/reference/cli#general-options).

## Examples

List succeeded runs in the default workspace from a copy of `examples/getting-started/`:

```bash
forge runs --status succeeded
```

Output at a terminal:

```text
RUN ID  PIPELINE    STATUS       UPDATED
second  quickstart  ✓ succeeded  today 19:47
first   quickstart  ✓ succeeded  today 19:47
```

When stdout is piped, Forge prints tab-separated rows with `RUN ID`, `PIPELINE`, `STATUS`, and `UPDATED` in UTC. Pass `--json` to print a JSON array instead.

## Exit codes and option rules

| Exit code | Meaning |
| --- | --- |
| `0` | Listing succeeded (including an empty list). |
| `1` | Missing workspace, unreadable SQLite state, or `--before` references an unknown run ID. |
| `2` | CLI usage error, including an invalid `--status` value or non-integer `--limit`. |
| `130` | Ctrl-C interrupted Forge. |

- Filters (`--pipeline`, `--status`, `--before`, and `--limit`) can be combined freely.
- If a prior crash left a SQLite journal in `--workspace`, the first read needs write access to recover it.
- To inspect one run from the list, pass its ID to [`forge show`](https://docs.mivern.ai/forge/reference/cli/show).
