# Glossary

Terms used across Mivern Forge guides, APIs, and YAML schemas.

| Term | Meaning |
| --- | --- |
| Adapter alias | Identifier defined under YAML `adapters` and used before the dot in `adapterAlias.publicMethod`. |
| Artifact | Verified step output consisting of payload files and a completion manifest (`artifact.json`). |
| `artifact_id` | Immutable lowercase 64-character SHA-256 digest of an artifact's completion manifest. Equal to `manifest_sha256`. |
| Artifact reference (`ArtifactRef`) | Five-field record (`artifact_id`, `manifest_sha256`, `kind`, `contract`, `path`) locating and identifying a published artifact. |
| Attempt | One execution of a step under a fresh attempt ID with a private working directory (`work/<attempt-id>/`). |
| Bound semantics | Behavior-relevant normalized values bound from user parameters during planning and included in step identity. |
| Cancelled | Local run state when Forge observes a cancellation request before completion. Resumable with `--resume` or `resume=True`. |
| Cancelling | Run state recording a cancellation request while Forge waits for a cooperative check. |
| Checkpoint | Application-defined, attempt-owned recovery payload distinct from a completed inference artifact. A step with a compute request writes it to a folder in `FORGE_CHECKPOINT_DIR`. |
| Checkpoint manifest (`checkpoint.json`) | File that a trainer writes last into a checkpoint folder. It lists the size and SHA-256 digest of each file, and a checkpoint without it does not count. |
| Code digest (`code_sha256`) | For a callable step, SHA-256 digest over the parts of your source files that the step uses, and over its `code_dependencies`. |
| Compute request (`Compute`) | Per-step declaration of NVIDIA GPUs, minimum host CPU, memory, or disk space, precision, or a time limit. Forge runs the step in its own local Python process. |
| Contract | Versioned artifact format name matching `[a-z][a-z0-9_.-]*/v[1-9][0-9]*` (such as `mivern.forge.json/v1`). |
| Dataset binding (`DatasetBinding`) | Consumer-side declaration linking a dataset artifact to optional preparations, semantic role mappings, and validation requirements. |
| Dataset description (`DatasetDescription`) | Metadata summary of a dataset's column types (physical columns before mapping, or projected role names on a validated `DatasetBinding`), row count, shard count, and `split_names` (which built-in `describe()` leaves empty). |
| Deadline | Timezone-aware absolute cutoff required by a built-in Modal profile for hosted phase execution. |
| Declaring base (`base_dir`) | Directory that anchors adapter resource binding and YAML file references. Relative paths opened directly by ordinary Python code follow the process working directory. |
| Dependency | Upstream artifact reference (`inputs`) or ordering prerequisite (`needs`) that must finish before a step is ready. |
| Environment digest (`environment_sha256`) | For a callable step, SHA-256 digest over the Python implementation, version and `-O` level, the operating system, the machine type, and every installed package with its version and origin. |
| Executor | Component implementing `ExecutionAdapter` that places, runs, and verifies a compiled pipeline. |
| Failed | Local run state when a step raises an unhandled exception, or Forge stops the run on a replay refusal or validation error. Resumable with `--resume` or `resume=True`. |
| File or directory export (`FileExport`, `DirectoryExport`) | One closed file or directory that a step publishes and a downstream step receives as a path. |
| Group | Mapped or default `group` column of nonblank strings or integers checked by `disjoint_groups` so no group appears in more than one split. |
| Invalid | Displayed state of a finished run or step whose saved files changed or went missing. |
| Invocation | One hosted phase request (plan, execute, or verify) tracked with an owned job binding and receipt. |
| Kind | Nonempty artifact category label paired with a versioned contract on a port or manifest. |
| Launch authority | Explicit caller permission (such as `--allow-modal`) bound to an exact declaration, Modal profile, logical run ID, and future deadline. |
| Licence | Licence terms and evidence that an artifact manifest can record. |
| Lineage | Ordered immutable identities of the input artifacts that produced a published output. |
| Manifest (`artifact.json`) | Completion record written after payload validation, listing contract, kind, producer, payload SHA-256 digests, byte counts, and lineage. |
| `manifest_sha256` | Expected SHA-256 digest of an artifact manifest. Equal to `artifact_id`. |
| Modal profile | Built-in YAML configuration specifying a pinned container image digest, Volume v1, mounted paths, CPU resources, and optional checkpoint bounds. |
| Model export (`ModelExport`) | Closed, verified inference artifact directory produced by a training step. |
| Operation | Executable unit invoked by a step (a Python callable, bound adapter method, or registered operation). |
| Owned result | Verified outputs already recorded for the current run's saved task or attempt. |
| Ownership | Recorded binding between a local controller workspace and a hosted Modal job. Unknown ownership blocks automatic retry. |
| Parameters | User-supplied settings validated and bound during planning. |
| Payload | Output files stored inside an artifact's `payload/` directory and inventoried in its manifest. |
| Pending | State of a queued run or task that has not started executing. |
| Physical column | Actual column name stored in a DataFrame or Parquet shard. |
| Pipeline | Named, dependency-ordered directed acyclic graph of steps. |
| Pipeline document | Explicit JSON-compatible form of the `mivern.forge/v1` YAML authoring schema. |
| Plan | Dependency-sorted compiled steps together with their canonical semantic snapshot. |
| Plan key (`plan_key`) | SHA-256 digest of the canonical compiled plan snapshot. |
| Port | Named input or output on an operation with a `kind` and versioned `contract`. Callables expose one output port named `result`. |
| Preparation (`Preparation`) | Ordered dataset transform chained inside a `DatasetBinding` before describing and validating. |
| Producer | Operation and task identity recorded on an artifact manifest as responsible for creating it. |
| Provenance | Recorded origin or dataset validation evidence carried by an artifact manifest. |
| Reattach | Reconnecting to an existing run or owned hosted execution. Locally, Forge reuses owned outputs that verify, and can use the shared cache or replay a step when verification fails and policy allows. |
| Receipt | Accepted terminal evidence for a hosted Modal phase. |
| Recipe | Training hyperparameters and objective settings passed inside a `TrainingRequest`. |
| Replay | Running a fresh attempt for a step whose earlier owned attempt did not produce verified outputs. Automatic retries and `--resume` permit replay only when `replay_safe` is true; `forge retry` and `Pipeline.retry` approve one more attempt of a named step even when `replay_safe` is false. |
| Resolver (`Resolve`) | Callable inside `DatasetBinding.fields` that inspects `DatasetDescription` and returns a role-to-column mapping. |
| Resume | Explicit continuation (`resume=True` or `--resume`) of a `failed`, `cancelled`, or `cancelling` local run. |
| Role | Consumer-facing semantic field name (such as `query` or `positive`) mapped to a physical column. |
| Run | One logical execution or reattachment of a compiled plan identified by a `run_id` within a workspace. |
| Run ID (`run_id`) | Name selecting a run within a workspace. Defaults locally to `run-` plus the first 24 hex characters of `plan_key`, plus a random suffix if [the Python process can hold older code](../concepts/identity.md#edits-in-a-running-python-session) than the files. |
| Running | State of a run or task currently executing. |
| Shard | One Parquet file fragment inside a sharded table dataset (`SourceShard`). |
| Shared cache | Saved results of `cache="reuse"` steps that other runs in the workspace can take by `task_key`. |
| Snapshot | Canonical JSON representation of a compiled plan hashed to produce `plan_key`. |
| Split | Named data partition stored in a mapped or default `split` column of nonblank strings and checked by `required_splits` and `disjoint_groups`. |
| Step | Named graph node combining an operation, inputs, ordering dependencies, and caching and replay policies. |
| Step reference | Pointer to an upstream step output (`step://<step>/<port>` in YAML or `StepOutput` in Python). |
| Succeeded | Completed local run state when every step finishes with verified outputs. |
| Task | Stored execution record of one step inside a run. |
| Task key (`task_key`) | Semantic identity of a task computed from its bound operation, semantic parameters, and actual immutable input artifact identities. |
| Training request (`TrainingRequest`) | Pair of a dataset binding or reference and a training `recipe` passed to `TrainingAdapter.train`. |
| Workdir | Attempt-private directory (`<workspace>/work/<attempt-id>/`, available via `current_task_context().workdir`) where a step executes and stages outputs before the store copies, validates, and commits them under `artifacts/`. |
| Workspace | Directory (default `.forge`) holding local SQLite run state, lock file, work directories, and artifacts, or local Modal controller state. |
