---
title: forge status
description: Print the current status of a saved run and each of its steps, including interrupted and invalid states.
---

```bash
forge status <run> [--workspace DIR] [--json]
```

The default output is a text table or list. With `--json`, Forge prints one
JSON line with sorted keys. `status` returns the run ID, run status and a map from step names to statuses.

At a terminal, `status` lists steps in plan order.

The default for `--workspace` is `.forge`.

See [general options](https://docs.mivern.ai/forge/reference/cli#general-options).
