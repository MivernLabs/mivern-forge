---
title: Environment variables
description: Reference for every environment variable Forge reads or sets in local processes and remote workers.
---

Forge reads a small set of CLI and SDK variables locally and injects layout, device, and checkpoint variables into compute step processes.

## CLI and local control

| Variable | Owner | Effect |
| --- | --- | --- |
| `FORGE_DEBUG` | Read by Forge | Set to `1` to print full Python tracebacks and chained causes on stderr for CLI errors. Output may contain local paths and runtime values. |
| `CI` | Read by Forge | Any nonempty value suppresses interactive prompts on `forge retry` (same as `--no-input`). |
| `NO_COLOR` | Read by Forge | Any nonempty value disables ANSI color unless `--color` is passed. See [Terminal output](https://docs.mivern.ai/forge/reference/exit-codes#terminal-output). |
| `FORCE_COLOR` | Read by Forge | Any nonempty value other than `0` or `false` enables ANSI color unless `--no-color` or `NO_COLOR` is set. |
| `TERM` | Read by Forge | Setting `TERM=dumb` disables automatic terminal color. |
| `_FORGE_COMPLETE_SHELL` | Internal to completion | Set by generated shell completion scripts (`bash`, `zsh`, `fish`) when calling `forge __complete`. |

## Compute step processes

Forge sets these variables inside every local compute step process and every Modal worker step process.

| Variable | Owner | Effect |
| --- | --- | --- |
| `CUDA_VISIBLE_DEVICES` | Read locally, set in worker | Locally, restricts which NVIDIA GPUs Forge can discover and reserve (accepts indices or UUIDs). Inside a compute step, Forge replaces it with the reserved GPU UUIDs, or an empty string for a CPU-only step. |
| `FORGE_CHECKPOINT_DIR` | Set by Forge | Path to the writable local folder where the step writes new checkpoints before calling `complete_checkpoint()`. |
| `FORGE_RESUME_DIR` | Set by Forge | Path to the read-only folder containing the verified checkpoint to resume from. Unset when starting without a checkpoint. |
| `FORGE_PRECISION` | Set by Forge | Requested `precision` string from `Compute`, when set. Unset otherwise. |
| `FORGE_NUM_NODES`, `FORGE_NODE_RANK` | Set by Forge | Number of nodes of the step, and the rank of this node from `0`. They are `1` and `0` for a step on one node. |
| `FORGE_MAIN_ADDR`, `FORGE_NODE_ADDRS` | Set by Forge | Address of node 0, and the addresses of all nodes in the order of their ranks, joined by commas. Both are `127.0.0.1` for a step on one node, and private IPv6 addresses for several Modal nodes. |
| `FORGE_MAIN_PORT` | Set by Forge | TCP port on node 0 for distributed launchers, when assigned. It is the same on every node. |
| `FORGE_PROCS_PER_NODE`, `FORGE_WORLD_SIZE` | Set by Forge | Process count on the node (`max(1, gpus)`) and total world size for the step. |
| `FORGE_EXECUTION_KEY` | Set by Forge | Attempt execution key used by Forge to identify and stop processes belonging to the attempt. |
| `PYTHONPATH` | Extended by Forge on Modal | Holds the step's code folders and the bundled Forge package, so that processes that the step starts can import them. Forge does not change it for a local compute step. That step gets the `sys.path` of the process that runs Forge, but Python processes that it starts do not. |

## Hugging Face Hub and Modal SDKs

| Variable | Owner | Effect |
| --- | --- | --- |
| `HF_TOKEN`, `HUGGING_FACE_HUB_TOKEN` | Hub SDK, checked by Forge | Local authentication token for Hub fetches and `forge publish`. Forge refuses to submit a Modal job whose step inputs or bundled files contain the value of either variable, and `HubAdapter` runs with `token=False` on remote workers. |
| `HF_HOME` | Hub SDK | Local Hugging Face Hub cache directory used by `HubAdapter`. |
| `HF_ENDPOINT` | Hub SDK | Custom Hugging Face Hub base URL. |
| `HF_HUB_OFFLINE`, `TRANSFORMERS_OFFLINE` | Hub and Transformers SDKs | Set either to `1` for offline mode. A new fetch then fails, because it needs the file list from the Hub. Forge can still reuse a fetch that is saved in the workspace. |
| `HF_HUB_DISABLE_PROGRESS_BARS` | Hub SDK, checked by Forge | If set to `0` during `forge publish` when a file name matches a secret pattern, Forge refuses to continue so the Hub client cannot print that name. |
| `MODAL_CONFIG_PATH` | Modal SDK | Selects the Modal configuration file on the local machine. Inside Modal containers, Forge strips all `MODAL_*` variables from the step environment before running step code. |

When Forge records Git provenance for a run, it strips `GIT_*` variables from its `git` subprocess so external Git hook variables do not change repository detection.
