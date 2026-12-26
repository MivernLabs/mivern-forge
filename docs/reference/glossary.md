---
title: Glossary
description: Concise definitions of terms used across Forge guides, Python APIs and YAML schemas.
---

Short definitions for Forge terms used across the guides, concepts, and reference pages.

| Term | Meaning |
| --- | --- |
| Adapter | Reusable wrapper around an external library or data source with validated settings and identity hashing. |
| Artifact | Immutable, verified step output holding a `payload/` folder and a completion manifest (`artifact.json`). |
| Artifact reference (`ArtifactRef`) | Five-field record (`artifact_id`, `manifest_sha256`, `kind`, `contract`, `path`) identifying a published artifact. |
| Attempt | One execution of a step under a unique attempt ID with its own scratch directory. |
| Checkpoint | Recovery folder written under `FORGE_CHECKPOINT_DIR` and sealed with `complete_checkpoint` and `checkpoint.json`. |
| Compute profile | Separate YAML file that routes compute steps to Modal (with a version 2 Volume) or Vast.ai (with a Cloudflare R2 bucket and price limits). |
| Compute request (`Compute`) | Per-step hardware or time request that runs in a local process, or on Modal or Vast.ai with a profile. |
| Contract | Versioned artifact format identifier, such as `mivern.forge.json/v1`. |
| Dataset binding (`DatasetBinding`) | Consumer declaration connecting a table to optional preparations, column role maps, and row checks. |
| Declaring base (`base_dir`) | Folder that anchors adapter inputs and relative YAML paths, separate from `workspace`. |
| Evaluation | Typed benchmark artifact (`mivern.forge.evaluation/v1`) holding benchmark identity, metrics, and scores for `forge compare`. |
| File or directory export (`FileExport`, `DirectoryExport`) | Closed file or folder published from `workdir` and received downstream as a verified `Path` or wrapper. |
| Finding | License, secret, or metadata check reported by `forge release` or `forge publish`. |
| Interrupted | Status shown by `forge status` when a run is unfinished and no live controller owns it. |
| Invalid | Status shown by `forge status` when a finished run or step has missing or altered output files. |
| Lineage | Ordered references to the upstream artifacts that produced a published output. |
| Manifest (`artifact.json`) | Completion file written last into an artifact folder with its contract, payload digests, sizes, and lineage. |
| Model export (`ModelExport`) | Closed, verified folder of model files published by a training or export step. |
| Plan | Dependency-sorted compiled graph produced by `forge plan` or `Pipeline.plan()` before running any code. |
| Plan key (`plan_key`) | SHA-256 digest of a compiled plan that ties a `run_id` to one semantic workflow. |
| Port | Named input or output on an operation; Python functions expose one output port named `result`. |
| Preparation (`Preparation`) | Ordered dataset transform chained inside a `DatasetBinding` before validation. |
| Reattach | Running again with an existing `run_id` to verify saved outputs or reconnect to a Modal or Vast.ai job. |
| Receipt | Record written by a compute worker confirming a finished attempt and its verified outputs. |
| Release bundle | Checked local package built by `forge release` with selected files, a generated card, lineage, and findings. |
| Replay | Running a fresh attempt after a failure, interruption, or missing file, governed by `replay_safe` or `forge retry`. |
| Resolver (`Resolve`) | Function inside `DatasetBinding.fields` that inspects dataset metadata and returns a role-to-column map. |
| Run ID (`run_id`) | Name of one run inside a workspace, by default `run-` plus the first characters of `plan_key`. |
| Shared cache | Verified outputs from `cache="reuse"` steps that other runs in the same workspace can reuse. |
| Task key (`task_key`) | Semantic digest of a step's operation, parameters, compute target, and verified input artifact IDs. |
| Workdir | Attempt-private scratch folder exposed as `current_task_context().workdir`, local under `work/` or worker-local on a remote machine. |
| Workspace | Local folder (default `.forge`) storing run history, scratch folders, local artifacts, and remote attempt records. |
