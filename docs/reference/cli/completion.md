---
title: forge completion
description: Print and install tab-completion scripts for bash, zsh and fish.
---

Print a shell tab-completion script for Bash, Zsh, or Fish so pressing Tab completes Forge commands, options, statuses, saved run IDs, steps, and release IDs.

```bash
forge completion <shell>
```

## Arguments and options

| Argument or option | Description |
| --- | --- |
| `<shell>` | Target shell to generate the completion script for. |

Choices for `shell` are `bash`, `zsh`, and `fish`.

This command also accepts the [general options](https://docs.mivern.ai/forge/reference/cli#general-options).

## Examples

Print the Bash completion script (truncated after the first lines):

```bash
forge completion bash
```

```bash
_forge_complete() {
    local kind value description
    COMPREPLY=()
    while IFS= read -r -d '' kind &&
          IFS= read -r -d '' value &&
          IFS= read -r -d '' description; do
        # ...
```

Install completion by adding the line for your shell to its startup file:

| Shell | Startup file | Command |
| --- | --- | --- |
| Bash | `~/.bashrc` | `eval "$(forge completion bash)"` |
| Zsh | `~/.zshrc` | `autoload -Uz compinit && compinit && source <(forge completion zsh)` |
| Fish | `~/.config/fish/config.fish` | `forge completion fish \| source` |

If you installed Forge inside a virtual environment, activate that environment before loading the script. Completion stays active while the environment is active.

## Exit codes and option rules

| Exit code | Meaning |
| --- | --- |
| `0` | Completion script printed to stdout. |
| `2` | Missing or unknown `<shell>` argument. |
| `130` | Ctrl-C interrupted Forge. |

- Completion queries local SQLite read-only for the newest 100 runs from `.forge` (or the path already typed after `--workspace`). It never creates or upgrades a workspace, loads pipeline code, or contacts any remote provider.
- The shell itself completes file and directory paths. Bash 3 (the default on macOS) also falls back to file names when Forge has no match.
- Completion skips saved names that do not match Forge's safe run-ID pattern and never completes approval values such as `--confirm`.
- See [Install Forge](https://docs.mivern.ai/forge/getting-started/install) for virtual environment setup.
