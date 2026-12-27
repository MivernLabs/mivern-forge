---
title: Pipelines, steps and runs
description: Understand how Forge plans step graphs, organizes local workspaces, runs adapters and tracks run states.
---

If a training script crashes near the end, you do not want to rerun data prep from scratch. You also want to see what will run before spending GPU time. Forge solves both by splitting a workflow into checked steps and tracking each run in a local workspace.

## Pipelines and steps

A pipeline is a directed graph of steps with no cycles. Each `Step` runs a Python function, a bound adapter method, or a registered operation.

Steps connect in two ways:

- Data edges pass an output into a downstream input (`step.output` in Python, `step://<step>/<port>` in YAML). Every Python function exposes one output port named `result`.
- Ordering edges use `needs` so one step finishes before another starts, without passing data.

When you compile a pipeline, Forge checks step names, ports, and edges before running any code.

## Planning before running

The [quickstart pipeline](https://github.com/MivernLabs/mivern-forge/blob/main/examples/getting-started/quickstart.yaml) defines two steps: `sum` (`2 + 3`) and `doubled` (`value * 2`). From `examples/getting-started`, preview its plan without running any code:

```bash
forge plan quickstart.yaml --workspace yaml-runs | python -m json.tool
```

Planning expands dataset bindings, checks adapters, hashes code and packages, and computes a deterministic `plan_key`. It leaves a missing workspace untouched on disk.

## Runs and workspaces

A run executes one compiled plan under a `run_id`. From `examples/getting-started`, run the quickstart as `first`:

```bash
forge run quickstart.yaml --workspace yaml-runs --run-id first
```

```text
forge: 19:47:06 Run first of pipeline quickstart, 2 steps
forge: 19:47:06 · sum      started   in this process
Running add
forge: 19:47:06 ✓ sum      done      in 0.01s
forge: 19:47:06 · doubled  started   in this process
Running double
forge: 19:47:06 ✓ doubled  done      in 0.01s
forge: 19:47:06 ✓ Run first succeeded in 0.03s, 2 steps done

Results of the last steps
  doubled  result  yaml-runs/artifacts/attempts/b389439cfaf54822b6cbdfa42eb91b61/result
```

Forge keeps input paths separate from run storage. `base_dir` anchors adapter inputs and YAML file paths (defaulting to the current directory in Python, or the YAML file's folder). `workspace` holds state and outputs (default `.forge`), so moving it never breaks input paths.

Inside `yaml-runs/`, these are the paths you may open or clean up:

| Path | What it holds |
| --- | --- |
| `artifacts/` | Verified outputs from finished steps. |
| `work/` | Working copies per attempt. Delete finished ones with [`forge prune`](https://docs.mivern.ai/forge/reference/cli/prune), or delete each one during a run with [`--prune-work`](https://docs.mivern.ai/forge/reference/cli/run#save-disk-space-during-a-run). |
| `code-snapshots/` | Tracked Git archives from past runs. Safe to delete anytime. |
| `control.sqlite` | Local run history read by `forge show`, `forge status`, and `Workspace`. |

## What Forge records about a run

When a new run starts, Forge records the Python version, installed packages, source digests, and Git commit alongside the plan. It also saves a tar archive of tracked Git files under `code-snapshots/`, skipping untracked files like `.env`, symlinks, and files over 10 MiB. Read the record with `forge show RUN --all`; it is for inspection only and never changes reuse.

## Run states

`forge status` reports six stored states plus two states it derives when inspecting a workspace:

| State | Meaning |
| --- | --- |
| `pending` | Queued and not yet started. |
| `running` | Executing under a live local controller. |
| `cancelling` | Cancellation requested; waiting for active work to stop. |
| `succeeded` | Every step has verified outputs. |
| `cancelled` | Stopped on cancellation; earlier outputs stay accepted. |
| `failed` | A step raised an error, or replay or validation failed. |
| `interrupted` | Unfinished run with no live controller driving it. |
| `invalid` | Finished run or step whose saved files changed or went missing. |

## Adapters and where steps run

Optional integrations load lazily as adapters. Install the `pandas` extra for `PandasAdapter` and `ParquetAdapter`, `hub` for `HubAdapter`, and `sentence-transformers` for `SentenceTransformersAdapter`.

By default, Forge runs one step at a time inside your local Python process. Set `concurrency` (or `executor.concurrency` in YAML) from `2` to `64` to run independent steps in parallel. Local control requires macOS or Linux.

Adding a `Compute` request runs that step in its own local process for NVIDIA GPUs and `max_duration`. Passing `--profile FILE` with `--allow-modal` or `--allow-vast` sends compute steps to Modal or Vast.ai while keeping other steps and state local. See [Run a step on Modal](https://docs.mivern.ai/forge/guides/run-on-modal) and [Run a step on Vast.ai](https://docs.mivern.ai/forge/guides/run-on-vast).

Next, read [Artifacts](https://docs.mivern.ai/forge/concepts/artifacts) to see how Forge stores and checks step outputs.
