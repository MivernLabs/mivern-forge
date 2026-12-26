---
title: forge compare
description: Verify and compare Evaluation scores across two saved runs in a workspace.
---

```bash
forge compare <run_a> <run_b> [--workspace DIR] [--step STEP] [--profile FILE --allow-modal] [--json]
```

The default output is a text table or list. With `--json`, Forge prints one
JSON line with sorted keys.

`compare` matches evaluation steps by name and scores by metric name and scope.
Use `--step STEP` to select one evaluation step in both runs. Forge verifies
the saved artifacts without loading the pipelines or changing the workspace.
It prints both values of each score. If it can rank them, it prints which run is
better and by how much. Otherwise it lists every reason. A terminal shows long
scores with six digits. `--json` and pipes keep the full value. A change in the evaluation
step's code appears as a note. Forge trusts the protocol settings and counts
that the step reports.

An evaluation that ran on Modal needs `--profile FILE --allow-modal`, unless this
machine already has a verified copy. The profile must name the saved Volume and
environment of both evaluations, so two evaluations on different Volumes cannot be
compared without local copies. Forge verifies a temporary copy.
`compare --json` prints a [comparison record](https://docs.mivern.ai/forge/reference/python/workspace#evaluation-results).
The command exits `0` after a comparison, including when the scores cannot be
ranked. A missing run, missing evaluation or invalid artifact exits `1`.
See [Compare two runs](https://docs.mivern.ai/forge/guides/compare-runs) for an example.

The default for `--workspace` is `.forge`.

See [general options](https://docs.mivern.ai/forge/reference/cli#general-options).
