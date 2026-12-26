---
title: forge completion
description: Print and install tab-completion scripts for bash, zsh and fish.
---

```bash
forge completion <shell>
```

## Enable shell completion

Add the line for your shell to its startup file:

| Shell | File | Line |
| --- | --- | --- |
| Bash | `~/.bashrc` | `eval "$(forge completion bash)"` |
| Zsh | `~/.zshrc` | `autoload -Uz compinit && compinit && source <(forge completion zsh)` |
| Fish | `~/.config/fish/config.fish` | `forge completion fish \| source` |

If you installed Forge in a virtual environment, activate it before loading the
script. Completion works while the environment is active.

## Shell completion

Tab completes commands, options, statuses, saved run IDs, steps and release IDs.
For saved runs, Forge reads the newest 100 records from `.forge` or the directory
you already typed after `--workspace`. It skips saved names that Forge could not
have created, because a shell could run a command inside such a name. The shell
completes file paths. Bash 3, the version that macOS includes, also offers file
names where Forge has no match.

Completion reads local state without creating or upgrading a workspace. It loads
no pipeline code and contacts no provider. It offers no value for `--confirm`.

Choices for `shell` are `bash`, `zsh` and `fish`.

See [general options](https://docs.mivern.ai/forge/reference/cli#general-options).
