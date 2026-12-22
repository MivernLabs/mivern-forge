# Pipelines, steps, and runs

Forge separates pipeline definition, planning, and execution so you can inspect a workflow before running it and reuse verified work across runs.

## Pipelines and steps

A pipeline is a named, directed acyclic graph of steps. Each `Step` wraps one operation, which can be a source-backed Python function, a bound adapter method, or a registered operation.

Steps connect in two ways:

- Data dependencies pass a producer step's output into a consumer step's input (`step.output` or `step.outputs["port"]` in Python, `step://<step>/<port>` in YAML). Every Python callable exposes one default output port named `result`.
- Ordering dependencies use `needs` to require an upstream step to finish before the downstream step starts, without passing an artifact between them.

When you compile a pipeline, Forge validates the graph and rejects duplicate or invalid step names, references to steps outside the pipeline, cycles, unknown output ports, and conflicting operation identities.

## Planning before execution

Calling `Pipeline.plan()` or running `forge plan` compiles the graph without executing any step bodies. During local planning, Forge performs four tasks:

1. Resolves dataset bindings, preparations, and resolvers into ordinary graph steps so the graph shape is fixed before execution begins.
2. Runs adapter binding and validation, which may read local source files, model directories, and referenced artifacts to fingerprint them.
3. Computes each step's code digest, environment digest, and bound semantic parameters.
4. Sorts the graph in dependency order and produces a compiled snapshot with a deterministic `plan_key` and default `run_id`.

Local planning does not initialize the workspace directory on disk.

## Declaring base versus workspace

Forge keeps input resolution separate from execution storage:

- `base_dir` is the declaring base directory that anchors adapter resource binding (such as CSV files in `PandasAdapter` or local model directories in `SentenceTransformersAdapter`) and YAML file references. Relative paths that ordinary Python code opens follow the process working directory, not `base_dir`. In Python, `base_dir` defaults to the current working directory when you construct `Pipeline`. In YAML, Forge uses the parent directory of the YAML file.
- `workspace` is the directory where a local executor stores run state, locks, temporary work directories, and published artifacts. It defaults to `.forge` relative to the current process working directory.

Moving or changing `workspace` does not change how Forge resolves declared input paths.

## Runs, tasks, and attempts

A run is one logical execution of a compiled plan inside a workspace, identified by a `run_id`. One workspace can hold multiple named runs of the same plan, and runs with `cache="reuse"` can share verified artifacts across run IDs.

Inside a local workspace, Forge creates these top-level locations:

- `control.sqlite` stores runs, tasks, attempts, shared cache entries, and events.
- `controller.lock` holds a nonblocking exclusive POSIX file lock so only one local controller manages the workspace at a time.
- `active-run` names the run that a controller drives. The controller keeps it locked, so `forge status` can tell a live run from an interrupted one.
- `code-snapshots/<tree>-<sha256>.tar` stores the tracked files of the Git repository that a run started from. See [What Forge records about a run](#what-forge-records-about-a-run).
- `work/<attempt-id>/` gives each fresh step attempt a private working directory.
- `artifacts/attempts/<attempt-id>/<port>/` stores each verified output's `artifact.json` manifest and `payload/` directory.

Each step inside a run maps to a task record keyed by its semantic task key. If Forge executes the step, it creates a new attempt with a unique attempt ID and a private work directory.

## What Forge records about a run

When a new local run starts, Forge saves a record of what it was made from. `forge show RUN` prints a summary, and `forge show RUN --json` prints all of it under `details`.

- The Python version, the platform and the version of each installed package.
- The path and SHA-256 of each step's source file and `code_dependencies`, and of the pipeline file.
- The Git commit and branch, and whether tracked files had uncommitted changes.
- An archive of the repository's tracked files, with their uncommitted changes. Runs that start from the same files share one archive.

The archive leaves out symlinks, submodules and files over 10 MiB, and the record names them. Forge never copies untracked files, such as an ignored `.env`. If a step's source file, one of its `code_dependencies` or the pipeline file is untracked, the record names it and its SHA-256. The record does not list the data files that a step reads. The archive holds files as Git stores them, so a Git LFS file is its pointer.

The record is for you to read. It does not change plan keys, step reuse or results. If Forge cannot record a part, for example because the folder is not in a Git repository, the run starts anyway and the record says what is missing. Attaching to an existing run keeps its first record. Hosted runs have no record.

Forge does not delete archives. You can delete `code-snapshots/` when you no longer need the code of old runs.

## Run states

A local run moves through explicit states in `control.sqlite`:

| State | Meaning |
| --- | --- |
| `pending` | The run or task is queued and has not started. |
| `running` | Execution is in progress. |
| `cancelling` | A cancellation request is recorded and Forge is waiting for a cooperative check. |
| `succeeded` | Every step produced verified outputs. |
| `cancelled` | Forge observed a cancellation request before completion. Earlier verified step outputs can remain recorded. |
| `failed` | A step raised an unhandled exception, or Forge stopped the run on a replay refusal or validation error. |

Forge has no public API to request local cancellation. Step code that calls `current_task_context().check_cancelled()` stops at those checks when a cancellation is recorded.

## Related pages

- [Artifacts](artifacts.md)
- [Identity](identity.md)
- [Reuse and recovery](reuse-and-recovery.md)
