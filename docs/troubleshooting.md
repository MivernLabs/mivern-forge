---
title: Troubleshoot Forge
description: Look up common Forge error messages and fix planning, replay, dataset, Hub, compute and Modal failures.
---

Look up the error message Forge printed on stderr or raised in Python, listed alphabetically by message text. Run any failing command with `FORGE_DEBUG=1` to see the full traceback on stderr.

## `A result that the run used failed a later check`

```text
forge: A result that the run used failed a later check
```

A saved artifact file changed on disk while the run was still in progress. Stop modifying files inside `<workspace>/artifacts/` and resume the run so Forge rebuilds the affected step. If Forge says that the step needs approval, check that repeating it is safe and run the `forge retry` command that it prints:

```bash
forge run pipeline.yaml --run-id <run> --resume
```

## `Another local controller owns this workspace`

```text
forge: Another local controller owns this workspace
```

Another `forge run`, `forge retry`, or `forge prune` process holds `controller.lock` in this workspace. List active runs and wait for the owner to finish, cancel it, or pass a separate `--workspace DIR` (never delete `controller.lock`):

```bash
forge runs --status running
forge cancel <run>
```

## `Artifact payload digest/size mismatch`

```text
forge: Unverified artifact at <artifact>: Artifact payload digest/size mismatch: <path>
```

A published artifact file was edited or corrupted after Forge recorded its manifest digest. Restore the original bytes or start a new run ID, and copy files out of `<workspace>/artifacts/` before editing them:

```bash
forge run pipeline.yaml --run-id <new-run-id>
```

## `Forge cannot tell whether an earlier process of step <step> still runs`

```text
forge: Forge cannot tell whether an earlier process of step <step> still runs, so run <id> cannot go on.
```

Forge could not confirm that a local compute worker process group from an earlier attempt has exited, so it refuses to start another attempt that could collide on files or GPUs. Inspect the run, stop any leftover worker processes on the host, and resume:

```bash
forge show <run> --all
forge run pipeline.yaml --run-id <run> --resume
```

## `holds a path in the workspace`

```text
forge: <place> holds a path in the workspace <workspace>, which a remote worker cannot reach. Pass the file as an input
```

A step targeting Modal references a path inside the local workspace, which does not exist on the remote worker. Return the file from an upstream step via `FileExport` or `DirectoryExport`, wire it through `inputs`, and run again. `forge plan` does not find this problem, because Forge looks for such paths when it prepares the job:

```bash
forge run pipeline.yaml --run-id <new-run-id> --profile modal.yaml --allow-modal
```

## `holds the value of HF_TOKEN`

```text
forge: <place> holds the value of HF_TOKEN. Forge does not send a token to a remote worker. Remove it from the step
```

Step inputs or bundled source files contain the value of `HF_TOKEN` or `HUGGING_FACE_HUB_TOKEN`, which Forge refuses to upload to Modal. Fetch private or gated Hub repositories in a local step without `compute`, remove the token from step inputs, and run again. `forge plan` does not find this problem, because Forge looks for tokens when it prepares the job:

```bash
forge run pipeline.yaml --run-id <new-run-id> --profile modal.yaml --allow-modal
```

## `Hub verification failed`

```text
forge: Hub verification failed for '<path>'. Checksum mismatch. Try again. If that does not help, clear the cached repository with 'hf cache rm <repo_type>/<repo_id>'.
```

A downloaded or cached Hugging Face Hub file did not match the pinned commit digest, so Forge published no artifact. Clear the damaged entry from the local Hub cache and rerun:

```bash
hf cache rm <repo_type>/<repo_id>
forge run pipeline.yaml --run-id <run> --resume
```

## `Loaded Python code has changed source; reload it`

```text
forge: Loaded Python code has changed source; reload it: <path>
```

A Python module was edited on disk after being imported in the same Python process (for example in a notebook or REPL), so the in-memory function no longer matches the file Forge hashes. Restart the Python interpreter or reload the module, then run your script again:

```bash
python pipeline.py
```

## `Modal refused the job`

```text
Modal refused the job. We were unable to determine the version of Python installed in the Image
```

The worker never started. In the run where we saw this, the image had no `python` on `PATH`, and its `ENTRYPOINT` replaced the command. Either one can be the cause. Switch `image` in `modal.yaml` to a digest-pinned image with `python` on `PATH`, check the plan, and start a new run ID:

```bash
forge plan pipeline.yaml --profile modal.yaml
forge run pipeline.yaml --run-id <new-run-id> --profile modal.yaml --allow-modal
```

## `Model export must be a private directory under the task workdir`

```text
ValueError: Model export must be a private directory under the task workdir
```

Your step passed `current_task_context().workdir` itself or a path outside it to `ModelExport`, `DirectoryExport`, or `TableExport` (the prefix matches the export type). Write files into a new child directory inside `workdir`, such as `current_task_context().workdir / "export"`, and rerun:

```bash
forge run pipeline.yaml
```

## `ModuleNotFoundError: No module named '_mivern_forge_user_...'`

```text
ModuleNotFoundError: No module named '_mivern_forge_user_...'
```

A child process started with `multiprocessing` (`spawn` or `forkserver`, such as datatrove's `LocalPipelineExecutor` with `workers > 1`) tried to unpickle a lambda or function defined in a Forge-loaded step file and hung the pool. Replace the lambda with a built-in stage, move custom callables into an installed package, or set `workers=1`, then rerun:

```bash
forge run pipeline.yaml
```

## Planning or step startup is slow

When `forge plan` takes many seconds or each step starts slowly, check for packages installed from a local checkout with `pip install -e`. This includes `mivern-forge` itself and any other local package outside the pipeline repository. Forge hashes every file in such a checkout that Git does not ignore to compute the environment digest. Outside a Git repository, it hashes every file except cache and virtual environment folders.

Tens of thousands of untracked files, such as build output or local datasets, make planning and each step slow. Add those paths to `.gitignore`, move them outside the package checkout, or install the package as a regular wheel. Count the files Forge reads in a Git checkout with:

```bash
git -C <package-dir> ls-files --cached --others --exclude-standard | wc -l
```

## `Run ID already belongs to a different semantic plan`

```text
forge: Run ID already belongs to a different semantic plan; use a new run ID
```

The compiled plan (code, inputs, parameters, dependencies, or compute settings) changed since this run ID was registered (`forge retry` prints `The pipeline changed since run <id> started`). Inspect what changed with `forge plan`, revert the edit to continue the existing run, or pick a new run ID:

```bash
forge plan pipeline.yaml --workspace .forge
forge run pipeline.yaml --run-id <new-run-id>
```

## `Run needs an explicit pipeline resume`

```text
forge: Run needs an explicit pipeline resume
```

The target run ID previously stopped in `failed`, `cancelled`, or `cancelling` state, so Forge requires `--resume` before continuing it. Inspect the failure and resume with the same run ID:

```bash
forge show <run>
forge run pipeline.yaml --run-id <run> --resume
```

## `Step <step> ended, but Forge cannot use its files`

```text
forge: Step <step> ended, but Forge cannot use its files, so run <id> cannot go on.
```

An earlier attempt finished, but its receipt or output files failed verification, so Forge will not silently overwrite or ignore it. Inspect the attempt, restore missing files if possible, or approve a replacement attempt (add `--yes` in non-interactive shells):

```bash
forge show <run> --all
forge retry <run> <step> --yes
```

## `Step <step>: No verified output. This step does not permit replay without explicit approval`

```text
forge: Step <step>: No verified output. This step does not permit replay without explicit approval
```

Resuming reached an incomplete step with `replay_safe: false`, which Forge refuses to repeat automatically. Confirm that repeating the step is safe and approve one more attempt:

```bash
forge retry <run> <step>
```

## `The code of step <step> changed after planning`

```text
forge: Step <step> failed. ValueError: The code of step <step> changed after planning. Start the run again
```

A tracked source file (or an installed package for a compute step) changed between planning and execution, so Forge stopped instead of mixing two revisions in one run. Finish editing your code and start a new run:

```bash
forge run pipeline.yaml --run-id <new-run-id>
```

## `This machine cannot meet the compute request of each step`

```text
forge: This machine cannot meet the compute request of each step:
  <step>  gpus: No GPUs are visible
```

The local machine cannot satisfy the NVIDIA GPU, CPU, memory, or free disk requirements of one or more `compute` blocks (Apple and AMD GPUs are not supported; Modal prints `Modal cannot meet the compute request of each step` for profile or limit mismatches). Check visible NVIDIA GPUs, adjust the `compute` fields, or plan against a Modal profile:

```bash
nvidia-smi
forge plan pipeline.yaml --profile modal.yaml
```

## `Unsupported pipeline state version`

```text
forge: Unsupported pipeline state version
```

This Forge does not know the format of the workspace. The usual reason is that a newer Forge wrote it. Upgrade Forge, or point `--workspace` at a fresh directory:

```bash
forge --version
forge run pipeline.yaml --workspace <new-dir>
```

## `Use path/ref for an application-owned artifact contract`

```text
ValueError: Use path/ref for an application-owned artifact contract
```

You accessed `.value` on an artifact whose contract has no built-in Python decoder. Read the verified directory from `.path` or inspect metadata via `.ref` in Python, or list artifact paths from the CLI:

```bash
forge show <run> --all
```
