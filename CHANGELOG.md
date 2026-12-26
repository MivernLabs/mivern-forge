# Changelog

This file lists the changes to Mivern Forge that users can see. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

Forge 0.1.0 has no tagged release yet. This is what the first one will contain.

### Added

- Python (`Pipeline`, `Step`) and YAML (`mivern.forge/v1`) pipeline authoring with typed artifacts, verified reuse and local parallel execution (`concurrency`).
- File, directory and model output exports (`FileExport`, `DirectoryExport`, `ModelExport`) with verified downstream paths and configurable `ArtifactLimits`.
- Dataset bindings (`DatasetBinding`, `Preparation`, `Resolve`, `DatasetMetadata`), `PandasAdapter` for CSV and Parquet, and `ParquetAdapter` for sharded Parquet tables.
- Pinned Hugging Face Hub fetches for models and datasets with `HubAdapter` (`hub` extra).
- Embedding training with `SentenceTransformersAdapter` and `TrainingRequest`, including upstream model inputs and checkpoint resume (`sentence-transformers` extra).
- Local compute requests (`Compute`) with NVIDIA GPU discovery, device reservation, host resource minimums and `max_duration` limits.
- Per-step Modal execution (`modal` extra) with offline profile planning (`--profile`), detached jobs, version 2 Volume storage, live logs and `--allow-modal` confirmation.
- Per-step execution on rented Vast.ai machines (`vast` extra) with files in a Cloudflare R2 bucket, price limits, three independent ways to end a machine, live logs and `--allow-vast` confirmation.
- Checkpoint completion (`complete_checkpoint`), saving and selection for local and Modal compute steps.
- Bounded automatic infrastructure retries for replay-safe compute steps and explicit step retries (`forge retry`, `Pipeline.retry`). After the approved step, a retry stops before other work if another step needs an approval too.
- Run cancellation (`forge cancel`) and cooperative cancellation checks (`current_task_context().check_cancelled()`).
- Workspace inspection API (`Workspace`) and CLI commands (`forge runs`, `show`, `status`, `logs`, `explain`) with saved software, source and Git provenance.
- Local reuse preview on `forge plan --workspace` and live event or step-output following on `forge logs --follow`.
- Typed `Evaluation` artifacts and verified score comparison across runs (`forge compare`, `Workspace.compare`).
- Checked local release bundles (`forge release`, `forge releases`) with generated model cards, license checks and secret scanning.
- Staged Hugging Face Hub publishing (`forge publish`) with preview confirmation codes, destination-scoped finding overrides and revision receipts.
- Preview and cleanup of finished step working copies and unneeded checkpoints on this machine, on Modal or in R2, and of the temporary files of Vast.ai attempts (`forge prune`, `Workspace.prune`).
- Grouped CLI help, command help, spelling suggestions and shell tab completion for Bash, Zsh and Fish (`forge completion`).
- Guide and runnable example for cleaning and deduplicating text with `datatrove`.
- Inputs that take the results of several steps as one list, in Python and YAML, with a check of each result.
- Steps that run once for each value of a list (`each`), in Python and YAML. Each part has its own result, so a failed run repeats only the parts without one. `forge status`, `forge show` and the progress lines count the parts.
- Carrying finished step results into a new run after code or package changes (`--carry`, `--confirm`, `--reason`, `Pipeline.preview_carry`), with reporting in `forge show`, `forge explain`, `forge compare`, and `forge release`.
- Part selection with `--part` in `forge logs`, `forge retry` and `forge explain`, and with `part` in `Pipeline.retry`, `explain_step`, `compare_step` and `RunRecord.part`.
