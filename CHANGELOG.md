# Changelog

This file lists the changes to Mivern Forge that users can see. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Added

- Rank verified evaluation scores with `forge compare` across three or more saved runs or the parts of one run. Use `Workspace.rank` for the same ranking in Python.
- Replace literal step inputs of a YAML pipeline from the command line with repeatable `--set STEP.inputs.NAME=VALUE` on `forge plan` and `forge run`, for example `forge run train.yaml --set train.inputs.lr=0.01`. Forge saves those options with the run so `forge show` prints them, `forge retry` applies them automatically, and `forge run --resume` reports them when they differ.
- Read verified saved results with `forge get` or `Workspace.result` without loading the pipeline. Use `forge get --to` to copy the payload to a new path.
- `FilesAdapter` reads local files and folders as verified artifacts. Forge hashes names and bytes during planning, so editing the input runs the steps that depend on it again.
- A Modal profile can name Modal Secrets in `secrets`, such as `secrets: [wandb, huggingface]`. Modal puts their variables into the container of every step that runs with the profile, so a step can log to a tracker or read a gated model. Forge never reads a value. `forge plan` and `forge show` name the Secrets. Forge checks each Secret once, before it uploads the inputs of a new attempt. It then refuses a Secret that does not exist, has no variables or sets a variable that the worker needs, such as `PATH`. It does not stop a later edit of the Secret. The names do not affect reuse. See [Give a step an API key or token](https://docs.mivern.ai/forge/guides/run-on-modal#give-a-step-an-api-key-or-token).
- Guide and example for building a locked Linux amd64 GPU image, checking its CUDA dependencies locally, and pinning its digest in a Modal or Vast.ai profile.

## [0.1.2] - 2026-12-27

Forge's version is part of what decides reuse. After the upgrade from 0.1.1, each cached step runs once more. To keep a result instead, see [Carry a result into a new run](https://docs.mivern.ai/forge/guides/carry-a-result).

### Fixed

- A run could succeed after it saved only the path of a file, folder or model, without the files. Forge now refuses return annotations such as `ModelExport | None` and `list[ModelExport]` in the plan. If a function returns an export that its annotation does not show, the step fails and names the place. Return each export from a step of its own.
- A change in the order of dictionary entries could reuse the result of the old order, and a step could get the entries sorted by name. Order now counts for inputs, defaults, captured values, items of `each` and results, and a step gets the entries in the order in which they were written, also on Modal and Vast.ai. The columns of a dataset binding follow its `fields`. `forge explain` says when only the order changed.
- `forge plan` now warns when a step that reuses results gets the path of an existing file. Forge does not see edits to that file, so it could reuse an old result without a message.
- Reuse, `--resume` and `forge retry` failed at random for steps that take or return a `set` or `frozenset`. Forge now sorts their values. A step with `compute` also accepts a set as a default argument.
- A step from a YAML file can import a Python file from its own folder inside a function. Before, the run failed with `ModuleNotFoundError`.
- Two YAML steps with different helpers of the same name, such as `first/helper.py` and `second/helper.py`, could both run the first one. `forge plan` now stops and names both files. Rename one, or follow the other advice in the message.
- A parameter annotated `Path` now gets the folder of a `ModelExport`. The plan stops if a parameter can never take what the earlier step returns, for example `str` for a model.
- A type imported only under `if TYPE_CHECKING:` no longer stops a plan that does not need it. If Forge needs it, the error names the step, the parameter and the type.
- The plan refuses an async function as a step. Before, the step failed when it ran. Call `asyncio.run` in a plain function instead.
- Errors now name the place and the remedy for results that JSON cannot hold, such as `NaN`, a tuple or a NumPy number, for file names with a backslash, for empty YAML files, for dates without quotes and for Parquet files behind a symlinked folder.
- `forge plan`, `run`, `retry`, `cancel` and `publish` keep their exit code when the reader of their output closes early, as `head` does.
- `forge plan` rejects an approval flag that names another provider than the profile.
- `Workspace.logs` raises an error for a step name that is not in the run.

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

[Unreleased]: https://github.com/MivernLabs/mivern-forge/compare/v0.1.2...main
[0.1.2]: https://github.com/MivernLabs/mivern-forge/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/MivernLabs/mivern-forge/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/MivernLabs/mivern-forge/releases/tag/v0.1.0
