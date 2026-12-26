---
title: forge cancel
description: Request cancellation of a local or Modal run and wait until active work stops.
---

```bash
forge cancel <run> [--workspace DIR]
```

Forge records the request, waits until the run has ended, and prints the run ID and its final status. The status is `cancelled`, or `succeeded` if every step already had a result. A finished run keeps its status, and Forge prints that status. If the run is interrupted and another run is active, the cancel can wait until a running step of the other run ends. Ctrl-C ends the wait with exit code `130` and keeps the request. The next Forge process that uses the workspace then acts on it.

If a job at a provider still shows as active 10 minutes after the provider took the request to stop it, the command fails with exit code `1` and names the job. Look for the job at the provider, or run the command again to send the request once more.

If an older Forge is running in a workspace that is not [converted](https://docs.mivern.ai/forge/concepts/pipelines-steps-runs#upgrade-a-workspace) yet, the command fails and records nothing. Stop the older Forge or wait until it ends, then try again.

A step with a compute request and any processes it started end at once without help from step code. Steps without a compute request stop when they reach a cancellation check. See [Cancellation](https://docs.mivern.ai/forge/concepts/reuse-and-recovery#cancellation-and-current-limits).

The default for `--workspace` is `.forge`.

See [general options](https://docs.mivern.ai/forge/reference/cli#general-options).
