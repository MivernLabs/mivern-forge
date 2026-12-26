---
title: forge releases
description: Verify and list saved release bundles in a workspace along with their Hub publish receipts.
---

```bash
forge releases [--workspace DIR] [--json]
```

`forge releases` verifies the saved record and card of each bundle before
listing it. It names each damaged bundle on stderr and exits with code 1.
Below each release it prints its publishes, with the status, the repository and
the revision on `main`.

Pass `--json` for the release records and digests. Each record has the key
`publishes` with the saved publishes and their
[receipts](https://docs.mivern.ai/forge/reference/python/workspace#publish-a-release). Forge redacts recognized secrets
from command output.

The default for `--workspace` is `.forge`.

See [general options](https://docs.mivern.ai/forge/reference/cli#general-options).
