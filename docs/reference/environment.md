---
title: Environment variables
description: Reference for every environment variable Forge reads or sets in local processes and remote workers.
---

| Variable | Effect |
| --- | --- |
| `CUDA_VISIBLE_DEVICES` | Restricts which GPUs local compute can use. |
| `FORGE_DEBUG` | Set to `1` to show a traceback for an unexpected CLI error. |
| `FORGE_PRECISION` | Passes the requested precision to the step. |
| `FORGE_MAIN_ADDR`, `FORGE_MAIN_PORT`, `FORGE_WORLD_SIZE`, `FORGE_PROCS_PER_NODE`, `FORGE_NUM_NODES`, `FORGE_NODE_ADDRS`, `FORGE_NODE_RANK` | Describe the step's process and node layout for its launcher. |
| `FORGE_CHECKPOINT_DIR` | Points to the local folder for new checkpoints. |
| `FORGE_RESUME_DIR` | Points to the read-only folder for the chosen checkpoint, when one exists. |
| `HF_HOME` | Sets the Hugging Face Hub cache location. |
| `HF_TOKEN` | Supplies the Hugging Face Hub token. |
| `HF_ENDPOINT` | Sets a custom Hub endpoint. |
| `HF_HUB_OFFLINE`, `TRANSFORMERS_OFFLINE` | Enable offline mode for Hub access. |
| `NO_COLOR`, `FORCE_COLOR`, `TERM` | Control terminal colors under the [CLI color rules](https://docs.mivern.ai/forge/reference/exit-codes#terminal-output). |
