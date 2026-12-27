# Changelog

This file lists the changes to Mivern Forge that users can see. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

Forge's version is part of what decides reuse. After the upgrade from 0.1.1, each cached step runs once more. To keep a result instead, see [Carry a result into a new run](https://docs.mivern.ai/forge/guides/carry-a-result).

### Added

- A Modal profile can name Modal Secrets in `secrets`, such as `secrets: [wandb, huggingface]`. Modal puts their variables into the container of every step that runs with the profile, so a step can log to a tracker or read a gated model. Forge never reads a value. `forge plan` and `forge show` name the Secrets. Forge checks each Secret once, before it uploads the inputs of a new attempt. It then refuses a Secret that does not exist, has no variables or sets a variable that the worker needs, such as `PATH`. It does not stop a later edit of the Secret. The names do not affect reuse. See [Give a step an API key or token](https://docs.mivern.ai/forge/guides/run-on-modal#give-a-step-an-api-key-or-token).

### Fixed

- A run no longer succeeds after it saved only the path of an exported file, folder or model. Forge refuses return annotations such as `ModelExport | None`, `list[ModelExport]` and `TableExport | None` in the plan. If a function without such an annotation returns an export, or a dictionary or dataclass that holds one, the step fails and names the place.
- The order of dictionary entries now counts for the inputs, defaults and captured values of a Python function, for the items of `each`, and for the results that a later step reads. A step gets the entries in the order in which you wrote them or an earlier step returned them, also in a local, Modal or Vast.ai worker. A result that you read keeps its order too. Before, Forge could reuse the result of another order. `forge explain` says when only the order changed. The columns of a dataset binding now have the order of its `fields`. Before, they were sorted by name.
- Forge now sorts the values of a `set` or `frozenset`, so `--resume`, `forge retry` and reuse work for a step that takes or returns one. A set also works as a default argument of a step with `compute`.
- A parameter with the annotation `Path` now gets the folder of a `ModelExport`. Forge refuses a plan in which a parameter can never take what the earlier step returns, for example `str` for a model.
- An error about a result that JSON cannot hold, such as `NaN`, a tuple, a dictionary with integer keys or a NumPy number, now names its place and says what to return instead. An exported file with a backslash in its name gets a clear message too.
- Forge refuses an async function as a step in the plan. Before, the step failed when it ran. A plain function can call `asyncio.run`.
- A type that is imported only under `if TYPE_CHECKING:` no longer stops a plan if Forge does not need it. If Forge needs it, the error names the step, the parameter and the type.
- Planning warns when a reusable step receives a literal file path without a digest or a tracked binding.
- A YAML step can import a Python file from its own folder inside a function. Before, the run failed with `ModuleNotFoundError`.
- `forge plan` stops and names both files if two YAML steps in one process need different helpers with the same module name, such as `first/helper.py` and `second/helper.py`. Before, the second step used the first step's helper without a message. Rename one of them, or follow the other advice in the message.
- YAML pipeline errors identify empty documents and show where to quote a date or timestamp.
- Keep the command's exit status when the output reader closes early during a plan, run, retry, cancellation or publish. In-process steps can keep printing to the console after the reader leaves.
- Raise the unknown-step error from `Workspace.logs` when a step name is missing from the run.
- Name the symlinked Parquet source folder and show how to resolve it.
- Reject an approval flag that names a different provider from the profile passed to `forge plan`.

## [0.1.1] - 2026-12-27

Forge's version is part of what decides reuse. After the upgrade from 0.1.0, each cached step runs once more. To keep a result instead, see [Carry a result into a new run](https://docs.mivern.ai/forge/guides/carry-a-result).

### Added

- Guide and runnable example for processing and aggregating data with Ray Data in a local Forge step (`examples/how-to/process-data-with-ray/`).

### Fixed

- Importing a library that carries copies of other packages, such as Ray or Setuptools, no longer makes the next run in the same Python process repeat its steps. Forge still counts a copy that replaces an installed package with another version or from another source.

## [0.1.0] - 2026-12-26

Mivern Forge runs machine-learning pipelines in Python or YAML on your machine or a cloud GPU, and reuses verified results for steps whose code, inputs, parameters and packages still match. This is the first release.

### Added

- Python (`Pipeline`, `Step`, `Adapter`) and YAML (`mivern.forge/v1`, `forge plan`, `forge run`) pipeline authoring with typed artifacts, verified reuse and local parallel execution (`concurrency`).
- File, directory and model output exports (`FileExport`, `DirectoryExport`, `ModelExport`) with verified downstream paths and configurable `ArtifactLimits`.
- Dataset bindings (`DatasetBinding`, `Preparation`, `Resolve`, `DatasetMetadata`), `PandasAdapter` for CSV and Parquet, and `ParquetAdapter` for sharded Parquet tables (`pandas` extra).
- Pinned Hugging Face Hub fetches for models and datasets with `HubAdapter` (`hub` extra).
- Embedding training with `SentenceTransformersAdapter` and `TrainingRequest`, including upstream model inputs and checkpoint resume (`sentence-transformers` extra).
- Local compute steps (`Compute`) in their own process with NVIDIA GPU discovery, device reservation, host resource minimums, `max_duration` limits and cleanup of remaining step processes, including processes that left their process group (`FORGE_EXECUTION_KEY`).
- Per-step Modal execution (`modal` extra) with offline profile planning (`--profile`, `load_profile`), detached jobs, version 2 Volume storage, live logs and `--allow-modal` confirmation.
- Multi-node training steps on 2 to 32 Modal machines (`Compute(nodes=...)`) with node address and rank variables (`FORGE_NUM_NODES`, `FORGE_NODE_RANK`, `FORGE_MAIN_ADDR`, `FORGE_MAIN_PORT`, `FORGE_NODE_ADDRS`), combined live logs (`forge logs --output --follow`) and a runnable two-node `torchrun` example (`examples/how-to/train-on-several-machines/`).
- Per-step execution on rented Vast.ai machines (`vast` extra, `--profile`, `load_profile`) with files in a Cloudflare R2 bucket, price limits, three independent ways to end a machine, live logs and `--allow-vast` confirmation.
- Checkpoint completion (`complete_checkpoint`), background saving, resume (`FORGE_RESUME_DIR`) and selection (`--checkpoint`) for local, Modal and Vast.ai compute steps, including joining the checkpoint files of several nodes into one checkpoint.
- Bounded automatic infrastructure retries for `replay_safe` compute steps and explicit step retries (`forge retry`, `Pipeline.retry`). After the approved step, a retry stops before starting other work if another step or part also needs approval.
- Run cancellation (`forge cancel`) and cooperative cancellation checks (`current_task_context().check_cancelled()`).
- Workspace inspection API (`Workspace`) and CLI commands (`forge runs`, `show`, `status`, `logs`, `explain`) with saved software, source and Git provenance.
- Local reuse preview on `forge plan --workspace` and live event or step-output following on `forge logs --follow`.
- Typed `Evaluation` artifacts (`Metric`, `Score`) and verified score comparison across local, Modal and R2 runs (`forge compare`, `Workspace.compare`).
- Checked local release bundles (`forge release`, `forge releases`, `Workspace.release`, `ReleaseBundle`) for local, Modal and R2 outputs, with generated model cards, license checks and secret scanning.
- Staged Hugging Face Hub publishing (`forge publish`, `Workspace.publish`, `hub` extra) with preview confirmation codes, destination-scoped finding overrides and revision receipts.
- Preview and cleanup of finished step working copies and unneeded checkpoints on this machine, on Modal or in R2, and of the temporary files of Vast.ai attempts (`forge prune`, `Workspace.prune`).
- Grouped CLI help, command help, spelling suggestions and shell tab completion for Bash, Zsh and Fish (`forge completion`).
- Guide and runnable example for cleaning and deduplicating text with `datatrove` (`examples/how-to/clean-text-with-datatrove/`).
- List inputs that combine outputs from several steps (`Step`, `step://` lists in YAML) and verify every entry.
- Steps that run once for each value of a list (`Step(..., each=...)` in Python and `each` in YAML), with an example in `examples/how-to/run-a-step-for-each-file/`. Each part keeps its own saved result, so a failed run repeats only the parts without one. `forge status`, `forge show` and the progress lines count the parts.
- Carrying finished step results into a new run after code or package changes (`forge plan --carry`, `forge run --carry`, `--confirm`, `--reason`, `Pipeline.preview_carry`, `Pipeline.run`), with reporting in `forge show`, `forge explain`, `forge compare` and `forge release`.
- Part selection with `--part` in `forge logs`, `forge retry` and `forge explain`, and with `part` in `Pipeline.retry`, `explain_step`, `compare_step` and `RunRecord.part`.

[Unreleased]: https://github.com/MivernLabs/mivern-forge/compare/v0.1.1...main
[0.1.1]: https://github.com/MivernLabs/mivern-forge/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/MivernLabs/mivern-forge/releases/tag/v0.1.0
