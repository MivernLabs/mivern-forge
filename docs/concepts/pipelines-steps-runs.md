---
title: Pipelines, steps and runs
description: Understand how Forge compiles step graphs, organizes workspaces, selects adapters and tracks run states.
---

Forge separates pipeline definition, planning, and execution so you can inspect a workflow before running it and reuse verified work across runs.

## Pipelines and steps

A pipeline is a named, directed acyclic graph of steps. Each `Step` wraps one operation, which can be a source-backed Python function, a bound adapter method, or a registered operation.

Steps connect in two ways:

- Data dependencies pass a producer step's output into a consumer step's input (`step.output` or `step.outputs["port"]` in Python, `step://<step>/<port>` in YAML). Every Python callable exposes one default output port named `result`.
- Ordering dependencies use `needs` to require an upstream step to finish before the downstream step starts, without passing an artifact between them.

When you compile a pipeline, Forge validates the graph and rejects duplicate or invalid step names, references to steps outside the pipeline, cycles, unknown output ports, and conflicting operation identities.

Locally, a step without a compute request runs inside the Forge process. A step with a compute request runs on the same machine in its own Python process, which adds about a second on a laptop and lets Forge assign NVIDIA GPUs and enforce a time limit. See [Run a step on a GPU or with a time limit](https://docs.mivern.ai/forge/guides/local-compute) to configure compute requests.

## Planning before execution

Calling `Pipeline.plan()` or running `forge plan` compiles the graph without executing any step bodies. During local planning, Forge performs four tasks:

1. Resolves dataset bindings, preparations, and resolvers into ordinary graph steps so the graph shape is fixed before execution begins.
2. Runs adapter binding and validation, which may read local source files, model directories, and referenced artifacts to fingerprint them.
3. Computes each step's code digest, environment digest, and bound semantic parameters.
4. Sorts the graph in dependency order and produces a compiled snapshot with a deterministic `plan_key` and default `run_id`.

Local planning does not initialize the workspace directory on disk.

## Declaring base versus workspace

Forge keeps input resolution separate from execution storage:

- `base_dir` is the declaring base directory that anchors adapter resource binding (such as CSV files in `PandasAdapter` or a local model directory in `SentenceTransformersAdapter`) and YAML file references. Relative paths that ordinary Python code opens follow the process working directory, not `base_dir`. In Python, `base_dir` defaults to the current working directory when you construct `Pipeline`. In YAML, Forge uses the parent directory of the YAML file.
- `workspace` is the directory where Forge stores run state, locks, temporary work directories, and published artifacts. It defaults to `.forge` relative to the current process working directory.

Moving or changing `workspace` does not change how Forge resolves declared input paths.

## Runs, tasks, and attempts

A run is one logical execution of a compiled plan inside a workspace, identified by a `run_id`. One workspace can hold multiple named runs of the same plan, and runs with `cache="reuse"` can share verified artifacts across run IDs.

Inside a local workspace, Forge creates these top-level locations:

- `control.sqlite` stores runs, tasks, attempts, accepted results, and events.
- `control.v1.sqlite` is a copy of the state from before an upgrade. It exists only in a workspace that an older Forge made. See [Upgrade a workspace](https://docs.mivern.ai/forge/concepts/pipelines-steps-runs#upgrade-a-workspace).
- `controller.lock` holds a nonblocking exclusive POSIX file lock so only one local controller manages the workspace at a time.
- `active-run` names the run that a controller drives. The controller keeps it locked, so `forge status` can tell a live run from an interrupted one.
- `code-snapshots/<tree>-<sha256>.tar` stores the tracked files of the Git repository that a run started from. See [What Forge records about a run](https://docs.mivern.ai/forge/concepts/pipelines-steps-runs#what-forge-records-about-a-run).
- `work/<attempt-id>/` gives each fresh step attempt a private working directory. Forge does not read it after the attempt has ended, and [`forge prune`](https://docs.mivern.ai/forge/reference/cli/prune) can delete it.
- `artifacts/attempts/<attempt-id>/<port>/` stores each verified output's `artifact.json` manifest and `payload/` directory.

Each step inside a run maps to a task record keyed by its semantic task key. If Forge executes the step, it creates a new attempt with a unique attempt ID and a private work directory.

When an attempt finishes, Forge verifies its files and accepts them as the step's result in one database transaction. A run accepts one valid result per task key. Two registered-operation steps with the same task key in one run execute once and share that result, also with `cache="never"`.

If a runner uses an artifact store outside the workspace, the result records the full path of that store. A later run finds the files there, whichever store it writes to.

## What Forge records about a run

When a new local run starts, Forge saves a record of what it was made from. `forge show RUN` prints a summary, and `forge show RUN --json` prints all of it under `details`.

- The Python version, the platform and the version of each installed package. For a package that can change without a new version, the record adds its Git commit or a digest.
- The path and SHA-256 of each source file that a callable step uses, of its `code_dependencies`, and of the pipeline file.
- The path and SHA-256 of the closest lockfile, such as `uv.lock`, between the pipeline's folder and the top of the repository. It is for display only.
- The Git commit and branch, and whether tracked files had uncommitted changes.
- An archive of the repository's tracked files, with their uncommitted changes. Runs that start from the same files share one archive.

The archive leaves out symlinks, submodules and files over 10 MiB, and the record names them. Forge never copies untracked files, such as an ignored `.env`. If one of these source files or the pipeline file is untracked, the record names it and its SHA-256. The record does not list the data files that a step reads. The archive holds files as Git stores them, so a Git LFS file is its pointer.

The record is for you to read. It does not change plan keys, step reuse or results. If Forge cannot record a part, for example because the folder is not in a Git repository, the run starts anyway and the record says what is missing. Attaching to an existing run keeps its first record.

Forge does not delete archives. You can delete `code-snapshots/` when you no longer need the code of old runs.

## Upgrade a workspace

The first `forge run`, `forge cancel` or `Pipeline.run()` of a newer Forge converts a workspace that an older Forge made. It copies the old state to `control.v1.sqlite`, converts the state in one transaction, and prints one line on stderr that names the copy. If the conversion stops halfway, the old state stays in place and the next command tries again. Saved artifact files and saved keys do not change.

Python function steps and adapter steps get new keys in this version of Forge. They run once more after the upgrade, because the saved results have the old keys. Registered operations keep their keys and reuse their results.

The line on stderr also lists the unfinished runs with Python function or adapter steps. These cannot go on in the newer Forge. If you use such a run ID again, Forge refuses it and names these choices. Start a run with a new run ID, or finish the old one with the older Forge on the copy.

An older Forge refuses a converted workspace. To go back, replace `control.sqlite` with the copy. The copy has no run from after the upgrade. `forge runs`, `forge show`, `forge status`, `forge logs`, `forge explain` and `forge plan --workspace` read both formats and never convert a workspace.

## Run states

A local run moves through explicit states in `control.sqlite`:

| State | Meaning |
| --- | --- |
| `pending` | The run or task is queued and has not started. |
| `running` | Execution is in progress. |
| `cancelling` | A cancellation request is recorded and Forge is waiting for a cooperative check. |
| `succeeded` | Every step produced verified outputs. |
| `cancelled` | Forge observed a cancellation request before every step had a result. Earlier results stay accepted. |
| `failed` | A step raised an unhandled exception, or Forge stopped the run on a replay refusal or validation error. |

`forge status` can also show two states that Forge works out when it reads a run:

| State | Meaning |
| --- | --- |
| `interrupted` | The run is not finished, and no controller drives it. |
| `invalid` | The run or step finished, but a later check found its saved files changed or missing. |

`forge cancel RUN` requests a cancellation. Step code that calls `current_task_context().check_cancelled()` stops at those checks. See [Cancellation](https://docs.mivern.ai/forge/concepts/reuse-and-recovery#cancellation-and-current-limits).

Forge groups adapters by the work they do and the runtime dependencies they need.

## Adapter kinds

- **Dataset adapters** (`PandasAdapter`, `ParquetAdapter`) own source fingerprinting, reading, data representation, and dataset transforms. They load lazily and require the `pandas` extra.
- **Hub adapter** (`HubAdapter`) fetches pinned model and dataset files as verified artifacts. It uses the `hub` extra. See [Fetch files from Hugging Face Hub](https://docs.mivern.ai/forge/guides/fetch-from-the-hub).
- **Training adapters** (`SentenceTransformersAdapter`) own training recipe validation, model checks, training execution, checkpoints, and `ModelExport` creation. The model comes from an earlier step or from a local directory. `SentenceTransformersAdapter` loads lazily and requires the `sentence-transformers` extra. See [Train an embedding model](https://docs.mivern.ai/forge/guides/train-embeddings).

## Local execution

- Forge runs one ready step at a time by default.
- Set `concurrency` on `Pipeline`, `Pipeline.run` or `Pipeline.retry` in Python. Set `executor.concurrency` in YAML.
- An exact integer from `2` through `64` runs ready steps concurrently in a bounded thread pool. Dependent steps always wait for verified upstream artifacts before starting.
- One local controller holds `controller.lock` per workspace to protect `control.sqlite` and artifact publication.
- Local execution requires POSIX file locks (`fcntl` / `flock`), so macOS and Linux are supported and native Windows is not.

## Run steps on Modal

Forge keeps the workspace on the machine that runs the pipeline. With a Modal
compute profile, Forge sends steps with a `compute` request to Modal and runs the
other steps locally. The CLI requires `--profile FILE --allow-modal` to start
Modal work. See [Run a step on a Modal GPU](https://docs.mivern.ai/forge/guides/run-on-modal).

## Related pages

- [Artifacts](https://docs.mivern.ai/forge/concepts/artifacts)
- [Identity](https://docs.mivern.ai/forge/concepts/identity)
- [Reuse and recovery](https://docs.mivern.ai/forge/concepts/reuse-and-recovery)
