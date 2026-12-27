---
title: CLI commands
description: Look up every forge command, general flags, terminal formatting and output stream behavior.
---

Run Forge from the command line with `forge` or `python -m mivern_forge`. Running `forge` with no command prints the top-level help to stderr and exits `2`.

## Commands

| Command | Purpose |
| --- | --- |
| `forge --help`, `forge -h` | Print top-level usage and exit `0`. |
| `forge --version`, `forge -V` | Print the installed Forge version and exit `0`. |
| [`forge plan`](https://docs.mivern.ai/forge/reference/cli/plan) | Validate a YAML pipeline, print its compiled plan JSON, and preview local reuse. |
| [`forge run`](https://docs.mivern.ai/forge/reference/cli/run) | Run or resume a YAML pipeline and reuse matching verified results. |
| [`forge retry`](https://docs.mivern.ai/forge/reference/cli/retry) | Approve one replacement attempt for a step and continue its run. |
| [`forge cancel`](https://docs.mivern.ai/forge/reference/cli/cancel) | Request cancellation of a run and wait until active work stops. |
| [`forge runs`](https://docs.mivern.ai/forge/reference/cli/runs) | List saved runs in a workspace, newest first. |
| [`forge show`](https://docs.mivern.ai/forge/reference/cli/show) | Inspect one saved run, its steps, attempts, and outputs. |
| [`forge get`](https://docs.mivern.ai/forge/reference/cli/get) | Read or copy a verified result from a saved run. |
| [`forge status`](https://docs.mivern.ai/forge/reference/cli/status) | Print the current status of a saved run and each of its steps. |
| [`forge logs`](https://docs.mivern.ai/forge/reference/cli/logs) | Read saved run events or follow captured output from a compute step. |
| [`forge explain`](https://docs.mivern.ai/forge/reference/cli/explain) | Explain why a step ran or reused a saved result. |
| [`forge compare`](https://docs.mivern.ai/forge/reference/cli/compare) | Compare two saved runs or rank evaluation scores across runs or parts. |
| [`forge release`](https://docs.mivern.ai/forge/reference/cli/release) | Build a checked local release bundle for a model or dataset. |
| [`forge releases`](https://docs.mivern.ai/forge/reference/cli/releases) | Verify and list saved release bundles and their Hub publish receipts. |
| [`forge publish`](https://docs.mivern.ai/forge/reference/cli/publish) | Preview a release against a Hugging Face Hub repository and upload it after confirmation. |
| [`forge prune`](https://docs.mivern.ai/forge/reference/cli/prune) | Preview and delete finished step work folders, unneeded checkpoints and temporary files. |
| [`forge completion`](https://docs.mivern.ai/forge/reference/cli/completion) | Print a tab-completion script for Bash, Zsh, or Fish. |

Run `forge <command> --help` to see a command's options and examples. Always spell long options in full.

## General options

Pass `--help`, `--no-input`, `--color`, or `--no-color` before or after any command name. Pass `--version` only at the top level.

| Option | Effect |
| --- | --- |
| `-h`, `--help` | Show help for Forge or for the chosen command and exit `0`. |
| `-V`, `--version` | Show the installed Forge version and exit `0`. |
| `--no-input` | Never ask interactive questions. |
| `--color` | Force ANSI color, including on error messages in a pipe. |
| `--no-color` | Turn off ANSI color. |

See [Exit codes and output](https://docs.mivern.ai/forge/reference/exit-codes) for stream separation, terminal layout, and color precedence, or [Environment variables](https://docs.mivern.ai/forge/reference/environment) for variables Forge reads.
