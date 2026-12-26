---
title: forge releases
description: Verify and list saved release bundles in a workspace along with their Hub publish receipts.
---

Verify every saved release bundle in a workspace and list each bundle alongside any recorded Hugging Face Hub publishes.

```bash
forge releases [--workspace DIR] [--json]
```

## Arguments and options

| Argument or option | Description |
| --- | --- |
| `--workspace DIR` | Folder with the saved releases and publish receipts. |
| `--json` | Print an array of verified release records as one sorted JSON line, each with a `publishes` list. |

The default for `--workspace` is `.forge`.

This command also accepts the [general options](https://docs.mivern.ai/forge/reference/cli#general-options).

## Examples

List saved release bundles from a copy of `examples/how-to/publish-step-files/` after running `forge release`:

```bash
forge releases --workspace model-runs
```

Output when piped (tab-separated; at a terminal Forge prints a formatted table that stacks columns if width is narrow):

```text
RELEASE ID	TYPE	RUN ID	STEP	FINDINGS
1f9776cf671e	model	run-1b49fb93b5de33e0b351fca0	model	0
```

Each release with recorded publishes shows indented `publish <id>  <status>  <repo>` lines underneath in text output, or entries in `publishes` under `--json`.

## Exit codes and option rules

| Exit code | Meaning |
| --- | --- |
| `0` | Every saved release bundle verified and listed. |
| `1` | One or more saved release bundles or cards were damaged (named on stderr), or the workspace could not be read. |
| `2` | CLI usage error. |
| `130` | Ctrl-C interrupted Forge. |

- Forge verifies the saved record and generated `README.md` of every bundle before printing it, and redacts recognized secret patterns from command output.
- Pass `--json` to inspect full release digests and [publish receipts](https://docs.mivern.ai/forge/reference/python/workspace#publish-a-release).
- Build new bundles with [`forge release`](https://docs.mivern.ai/forge/reference/cli/release) and upload them with [`forge publish`](https://docs.mivern.ai/forge/reference/cli/publish).
