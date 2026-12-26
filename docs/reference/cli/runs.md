---
title: forge runs
description: List saved runs in a workspace with pagination and pipeline or status filters.
---

```bash
forge runs [--workspace DIR] [--before RUN] [--pipeline NAME] [--status STATUS] [--limit LIMIT] [--json]
```

The default output is a text table or list. With `--json`, Forge prints one
JSON line with sorted keys. `runs` returns an array.

| Option | Behavior |
| --- | --- |
| `runs --before RUN` | Start after the specified run ID in reverse registration order. Pass the last run ID on the previous page. |
| `runs --pipeline NAME`, `runs --status STATUS` | Return only runs with the given pipeline name or displayed status. An unknown status exits `2`. |
| `runs --limit LIMIT` | Return up to this many runs. |

The default for `--workspace` is `.forge`.
The default for `--limit` is `50`.

Choices for `--status` are `cancelled`, `cancelling`, `failed`, `interrupted`, `invalid`, `pending`, `running` and `succeeded`.

See [general options](https://docs.mivern.ai/forge/reference/cli#general-options).
