---
title: CLI commands
description: Look up every forge command, general flags, terminal formatting and output stream behavior.
---

Run Forge from the command line with `forge` or `python -m mivern_forge`.

## Commands

| Command | Purpose |
| --- | --- |
| `forge --help` / `forge -h` | Print top-level usage and exit `0`. |
| `forge --version` / `forge -V` | Print the installed Forge version and exit `0`. |
| [`forge plan`](https://docs.mivern.ai/forge/reference/cli/plan) | Compile a `mivern.forge/v1` YAML pipeline and print the plan JSON. |
| [`forge run`](https://docs.mivern.ai/forge/reference/cli/run) | Run or resume a `mivern.forge/v1` YAML pipeline and show its results. |
| [`forge runs`](https://docs.mivern.ai/forge/reference/cli/runs) | List saved local runs, most recently registered first. |
| [`forge show`](https://docs.mivern.ai/forge/reference/cli/show) | Show a run's pipeline, step states and attempts. Add `--all` for full details. |
| [`forge status`](https://docs.mivern.ai/forge/reference/cli/status) | Show a saved run's status and the status of each step. |
| [`forge logs`](https://docs.mivern.ai/forge/reference/cli/logs) | Show saved events or the output of one step. |
| [`forge explain`](https://docs.mivern.ai/forge/reference/cli/explain) | Show a saved step's result key, what changed, and why the step ran or reused a result when Forge recorded the decision. |
| [`forge compare`](https://docs.mivern.ai/forge/reference/cli/compare) | Compare scores from evaluation artifacts in two saved runs. |
| [`forge release`](https://docs.mivern.ai/forge/reference/cli/release) | Build a checked local release bundle for a model or dataset. |
| [`forge publish`](https://docs.mivern.ai/forge/reference/cli/publish) | Preview a release for a Hugging Face Hub repository, and send it after you confirm. |
| [`forge releases`](https://docs.mivern.ai/forge/reference/cli/releases) | List saved release bundles and where they were published. |
| [`forge prune`](https://docs.mivern.ai/forge/reference/cli/prune) | List the working copies and checkpoints that nothing needs, and delete them after you confirm. |
| [`forge cancel`](https://docs.mivern.ai/forge/reference/cli/cancel) | Cancel a local run and wait until it has ended. |
| [`forge retry`](https://docs.mivern.ai/forge/reference/cli/retry) | Approve one more attempt of a step and resume its local run. |
| [`forge completion SHELL`](https://docs.mivern.ai/forge/reference/cli/completion) | Print the completion script for Bash, Zsh or Fish. |

Run `forge <command> --help` for the options of a command. Running `forge` on its own prints the full help to stderr and exits `2`. Use the full spelling of long options.

## General options

- `--help` or `-h` prints help for Forge or the selected command.
- `--version` or `-V` prints the installed Forge version from the top-level command.
- `--no-input` suppresses prompts.
- `--color` and `--no-color` control terminal colors.

Pass the help, prompt and color options before or after a command name.

See [Exit codes and output](https://docs.mivern.ai/forge/reference/exit-codes) for terminal formatting and output streams.
