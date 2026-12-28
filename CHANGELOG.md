# Changelog

This file lists the changes to Mivern Forge that users can see. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

## [0.4.0] - 2026-12-28

Forge's version is part of what decides reuse. After the upgrade from 0.3.0, each cached step runs once more, and `--resume` and `forge retry` refuse a run that an older version started. Finish those runs before you upgrade. To keep finished results instead, see [Carry a result into a new run](https://docs.mivern.ai/forge/guides/carry-a-result).

### Added

- Carry the finished parts of a step with `each` into a new run with `--carry`, for example after an upgrade of Forge or from a run that did not finish. Each part with a valid saved result keeps it, and new, failed or unfinished parts run. See [Keep the finished parts of a step with each](https://docs.mivern.ai/forge/guides/carry-a-result#keep-the-finished-parts-of-a-step-with-each).
- Build a Modal image from a uv project by setting `image` in a Modal profile or step, or passing `LockedImage` in Python. Forge plans with pinned Linux wheels offline and builds the image on Modal only when an approved run needs it. See [Build a Modal image from a uv lock file](https://docs.mivern.ai/forge/guides/build-a-modal-image).
- Set `max_failed_parts` (`1` through `10,000`, default `10`) on a step with `each` in Python or YAML to choose how many different failed parts stop the step. Changing `max_failed_parts` keeps plan and result keys unchanged, so you can raise it and continue the same run with `--resume` or `forge retry`. See [Choose how many parts may fail](https://docs.mivern.ai/forge/guides/run-a-step-for-each-file#choose-how-many-parts-may-fail).
- See the saved paths of tracked files and folders in `forge compare` and `forge explain`. Forge still identifies each tracked file by its content digest. See [Compare and rank runs](https://docs.mivern.ai/forge/guides/compare-runs#rank-a-sweep).
- Set `ArtifactLimits` on a `TableExport` step to publish sharded Parquet tables above the default 8 GiB or 4,096 files, or raise `max_source_bytes` and `max_shards` on `ParquetAdapter` for larger pinned sources. See [Raise a limit](https://docs.mivern.ai/forge/reference/limits#raise-a-limit).

### Fixed

- When a run fails before a step starts, `forge show` now names the `forge logs` command that prints the reason.

### Fixed

- When a run fails before a step starts, `forge show` now names the `forge logs` command that prints the reason.

## [0.3.0] - 2026-12-27

Forge's version is part of what decides reuse. After the upgrade from 0.2.0, each cached step runs once more, and `--resume` and `forge retry` refuse a run that an older version started. Finish those runs before you upgrade. To keep a result instead, see [Carry a result into a new run](https://docs.mivern.ai/forge/guides/carry-a-result).

### Added

- Run a step with `each` over the saved results of another step with `each`, for example to tokenize each cleaned file. Each part reads the saved result of the matching part, so a changed file reruns only its own parts. See [Run a second step for each result](https://docs.mivern.ai/forge/guides/run-a-step-for-each-file#run-a-second-step-for-each-result).
- Pass `--prune-work` to `forge run` or `forge retry`, or `prune_work=True` to `Pipeline.run` or `Pipeline.retry`, to delete each step's working copy once Forge checks its saved result. A run of many large parts then needs space for one saved result per part, plus a second copy of the parts that Forge is saving. See [Save disk space during a run](https://docs.mivern.ai/forge/reference/cli/run#save-disk-space-during-a-run).
- Use `forge plan` or `forge run` to find local paths in the inputs of Modal and Vast.ai steps before any step starts. Forge refuses an absolute path inside the workspace and warns about another file or folder on your machine. See [Troubleshooting](https://docs.mivern.ai/forge/troubleshooting#is-a-path-on-this-machine).
- Follow new guides and examples to [fine-tune with LoRA and TRL](https://docs.mivern.ai/forge/guides/fine-tune-with-lora), [sweep learning rates](https://docs.mivern.ai/forge/guides/compare-runs#sweep-learning-rates), [log metrics to Trackio or Weights & Biases](https://docs.mivern.ai/forge/guides/track-metrics), and [run Forge from a Jupyter notebook](https://docs.mivern.ai/forge/guides/run-from-a-notebook).

### Fixed

- In rare cases, Ctrl-C could make `forge run` hang while a step with `compute` ran on this machine.
- After a damaged input got a new value, `forge get --part` could still print the old value of a part if Ctrl-C stopped the resume. That part now has no result until it has run again.

## [0.2.0] - 2026-12-27

Forge's version is part of what decides reuse. After the upgrade from 0.1.2, each cached step runs once more, and `--resume` and `forge retry` refuse a run that an older version started. Finish those runs before you upgrade. To keep a result instead, see [Carry a result into a new run](https://docs.mivern.ai/forge/guides/carry-a-result).

### Added

- Read a verified saved result without loading the pipeline using `forge get` or `Workspace.result`, or copy its payload to a new path with `forge get --to`. See [Open a saved output](https://docs.mivern.ai/forge/guides/inspect-a-run#open-a-saved-output).
- Replace literal step inputs of a YAML pipeline from the command line with repeatable `--set STEP.inputs.NAME=VALUE` on `forge plan` and `forge run`, as shown in [Quickstart with YAML](https://docs.mivern.ai/forge/getting-started/quickstart-yaml#try-several-values-with---set). Forge saves those options with the run so `forge show` prints them, `forge retry` applies them automatically, and `forge run --resume` reports mismatches.
- Track a local file or folder as a verified artifact with `FilesAdapter` (`files.read` and `files.read_folder`), as shown in [Track local inputs](https://docs.mivern.ai/forge/guides/files-and-models#track-local-inputs). Forge hashes names and bytes during planning, so editing a tracked file runs dependent steps again.
- Rank verified evaluation scores across three or more saved runs or across the parts of one run with `forge compare` or `Workspace.rank`. See [Compare and rank runs](https://docs.mivern.ai/forge/guides/compare-runs#rank-a-sweep).
- Pass API keys or tokens into Modal step containers by listing Modal Secrets in `secrets` of a Modal profile, as described in [Give a step an API key or token](https://docs.mivern.ai/forge/guides/run-on-modal#give-a-step-an-api-key-or-token). Forge never reads a value, checks each Modal Secret once before uploading inputs for a new attempt, and leaves reuse unchanged.
- Build a locked Linux `amd64` GPU image, check its CUDA dependencies without a GPU, and pin its digest in a Modal or Vast.ai profile by following [Build a GPU image from a lock file](https://docs.mivern.ai/forge/guides/build-a-gpu-image).

### Fixed

- A wrong type for an input of an adapter step, such as a number for a path, now names the step and the input.
- Forge refuses `each` on an adapter step with advice that works. Use one step for each value, or do the work in a Python function.
- When a file, the code or a package changes during a run, the error now says to undo the change or start a new run. Before, it said to start the run again, which Forge refuses for the same run ID.
- `forge retry` says that another Forge version can be the reason why a run cannot go on.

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

[Unreleased]: https://github.com/MivernLabs/mivern-forge/compare/v0.4.0...main
[0.4.0]: https://github.com/MivernLabs/mivern-forge/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/MivernLabs/mivern-forge/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/MivernLabs/mivern-forge/compare/v0.1.2...v0.2.0
[0.1.2]: https://github.com/MivernLabs/mivern-forge/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/MivernLabs/mivern-forge/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/MivernLabs/mivern-forge/releases/tag/v0.1.0
