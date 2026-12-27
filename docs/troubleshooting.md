---
title: Troubleshoot Forge
description: Look up common Forge error messages and fix planning, replay, dataset, Hub, compute, Modal and Vast.ai failures.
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

## `Files in R2 need a key`

```text
forge: Files in R2 need a key, and FORGE_R2_ACCESS_KEY_ID and FORGE_R2_SECRET_ACCESS_KEY are not set. Create an R2 API token with Object Read & Write for the bucket, and set both variables to its access key ID and secret access key
```

One or both Cloudflare R2 environment variables are unset or empty. Export both variables from an R2 API token with `Object Read & Write` permission for the profile's bucket, then rerun:

```bash
export FORGE_R2_ACCESS_KEY_ID="<your-r2-access-key-id>"
export FORGE_R2_SECRET_ACCESS_KEY="<your-r2-secret-access-key>"
forge run pipeline.yaml --profile vast.yaml --allow-vast
```

## `Files in R2 need the boto3 package`

```text
forge: Files in R2 need the boto3 package. Install mivern-forge[vast]
```

You ran a Vast.ai profile without `boto3` installed in the active environment. Install the `vast` extra and rerun:

```bash
uv pip install "mivern-forge[vast]"
```

## `Forge cannot tell whether an earlier process of step <step> still runs`

```text
forge: Forge cannot tell whether an earlier process of step <step> still runs, so run <id> cannot go on.
```

Forge could not confirm that all processes of an earlier attempt of the step have ended. The message names their process IDs if Forge knows them. Forge refuses to start another attempt that could collide on files or GPUs. Inspect the run, stop any leftover worker processes on the host, and resume:

```bash
forge show <run> --all
forge run pipeline.yaml --run-id <run> --resume
```

## `Forge needs Python 3.11 or later`

```text
Forge needs Python 3.11 or later, and python3 of the image is <version>
```

The container supervisor on Vast.ai found a `python3` older than 3.11 on `PATH`, saved `error.json` to R2, and destroyed the machine. Switch `image` in `vast.yaml` to a digest-pinned Linux `amd64` image with Python 3.11 or later, `pydantic`, `pyyaml`, and `boto3`, then start a new run ID:

```bash
forge plan pipeline.yaml --profile vast.yaml
forge run pipeline.yaml --run-id <new-run-id> --profile vast.yaml --allow-vast
```

## `holds a path in the workspace`

```text
forge: <place> holds a path in the workspace <workspace>, which a remote worker cannot reach. Pass the file as an input
```

A Modal or Vast.ai step holds an absolute path inside the local workspace, which stays on your machine. Read a local file or folder in a [FilesAdapter step](https://docs.mivern.ai/forge/guides/files-and-models#track-local-inputs) without `compute`, and pass its saved result to the remote step through `inputs`. If the error names a source file, move that file into the project folder.

For paths in the pipeline or its source files, `forge plan` and a new `forge run` refuse the run before any step starts. Plan with the same `--profile` and `--workspace` as the run. When an earlier step returns a workspace path, or when you run `--resume` or `forge retry`, Forge catches it when preparing the remote job. For a relative path, Forge only prints [a warning](https://docs.mivern.ai/forge/troubleshooting#is-a-path-on-this-machine), because it cannot tell the path from an ordinary word.

## `holds the value of HF_TOKEN`

```text
forge: <place> holds the value of HF_TOKEN. Forge does not send a token to a remote worker. Remove it from the step. A step on Modal can get a token from a Modal Secret, which you name in secrets of the profile
```

A step input or a bundled source file contains the value of `HF_TOKEN`, `HUGGING_FACE_HUB_TOKEN`, `FORGE_R2_SECRET_ACCESS_KEY`, or a saved Vast.ai API key, which Forge refuses to send to a remote worker. The last sentence of the message appears only for the two Hub tokens.

If step code on Modal needs a token, use a [Modal Secret](https://docs.mivern.ai/forge/guides/run-on-modal#give-a-step-an-api-key-or-token). Otherwise fetch private or gated Hub repositories in a local step without `compute`, remove the secret from step inputs or files, and run again. `forge plan` does not find this problem, because Forge looks for tokens when it prepares the job:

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

## `is a path on this machine`

```text
forge: Warning for step model. Input labels has 'labels.csv', which is a path on this machine. The remote worker cannot reach that path. If the step reads it, read it in a FilesAdapter step without compute instead and pass that step's result.
```

A literal step input of a Modal or Vast.ai step matches a file or folder on your machine. Forge resolves relative paths from the project folder. This warning does not stop the plan or run. Ignore it if the value is not a path, such as the split name `train` beside a local `train` folder.

If the step reads that path, read it in a [FilesAdapter step](https://docs.mivern.ai/forge/guides/files-and-models#track-local-inputs) without `compute` and pass its saved result to the remote step. Forge sends files in `code_dependencies`, so they trigger no warning. It also skips system folders such as `/usr` and `/etc`, `/tmp` itself, and paths under `/forge-volume` on Modal.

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

## `Modal Secret '<name>' does not exist`

```text
forge: Modal Secret '<name>' does not exist in the default environment. Create it with 'modal secret create <name> VARIABLE=-', which opens an editor for the value, or remove the name from secrets in the profile
```

The profile lists a Modal Secret in `secrets` that does not exist in its Modal environment. Forge uploaded nothing for the step and started no attempt, so the step needs no approval. Create the Modal Secret with the variable your step reads, then resume the run in its workspace:

```bash
modal secret create <name> <VARIABLE>=-
forge run pipeline.yaml --workspace <dir> --run-id <run> --resume --profile modal.yaml --allow-modal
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

## `No Vast.ai offer fits`

```text
forge: No Vast.ai offer fits: 1 t4 GPU, at most $0.15/h with 32 GiB disk, at most $0.02 per GB, verified datacenter, free for 1h. Raise a price limit or set datacenter: false. Nothing was rented
```

No verified Vast.ai offer met all price, GPU, disk, duration, region, CUDA, and datacenter filters at once. Forge rented nothing. Raise `max_price_per_hour` or `max_price_per_gb`, set `datacenter: false` to allow verified machines outside datacenters, remove `placement.region`, or lower `min_cuda`. Then approve one more attempt of the step:

```bash
forge retry <run> <step> --profile vast.yaml --allow-vast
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

The compiled plan (code, inputs, parameters, dependencies, compute settings or the Forge version) changed since this run ID was registered (`forge retry` prints `The pipeline changed since run <id> started`). After a Forge upgrade, start a new run. You can keep a finished step with [`--carry`](https://docs.mivern.ai/forge/guides/carry-a-result). Otherwise, inspect what changed with `forge plan`, revert the edit to continue the existing run, or pick a new run ID:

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
forge: Step <step> failed. ValueError: The code of step <step> changed after planning. Undo the change, or start a new run
```

A tracked source file (or an installed package for a compute step) changed between planning and execution, so Forge stopped instead of mixing two revisions in one run. Undo the edit and use `forge retry`, or finish editing and start a new run:

```bash
forge run pipeline.yaml --run-id <new-run-id>
```

## `This machine cannot meet the compute request of each step`

```text
forge: This machine cannot meet the compute request of each step:
  <step>  gpus: No GPUs are visible
```

The local machine cannot satisfy the NVIDIA GPU, CPU, memory, or free disk requirements of one or more `compute` blocks (Apple and AMD GPUs are not supported; Modal prints `Modal cannot meet the compute request of each step` and Vast.ai prints `Vast.ai cannot meet the compute request of each step` for profile or limit mismatches). Check visible NVIDIA GPUs, adjust the `compute` fields, or plan against a Modal or Vast.ai profile:

```bash
nvidia-smi
forge plan pipeline.yaml --profile modal.yaml
forge plan pipeline.yaml --profile vast.yaml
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

You accessed `.value` on an artifact whose contract has no built-in Python decoder. In Python, read the verified directory from `.path` or inspect its metadata via `.ref`. Use [`forge get`](https://docs.mivern.ai/forge/reference/cli/get) to copy the verified saved result into a new folder:

```bash
forge get <run> <step> --to output
```

## `Vast.ai needs an API key`

```text
forge: Vast.ai needs an API key. Set VAST_API_KEY, or save the key with 'vastai set api-key', which writes ~/.config/vastai/vast_api_key
```

Forge found no Vast.ai API key in `VAST_API_KEY`, `$XDG_CONFIG_HOME/vastai/vast_api_key`, or `~/.vast_api_key`. Export a key with `misc`, `instance_read`, and `instance_write` permissions, or save it with `vastai set api-key`, then rerun:

```bash
export VAST_API_KEY="<your-vast-api-key>"
forge run pipeline.yaml --profile vast.yaml --allow-vast
```

## `Vast.ai refused to ...`

```text
forge: Vast.ai refused to search for offers, because it does not know the API key
forge: Vast.ai refused to rent an offer (HTTP 403). The API key may lack a permission
```

Vast.ai rejected the API key (`HTTP 401`) or blocked the action (`HTTP 403`). Check `VAST_API_KEY` (or the key file written by `vastai set api-key`) and confirm the key has `misc`, `instance_read`, and `instance_write` permissions. If Vast.ai answered `HTTP 429` with `Vast.ai allows no more searches today. The limit ends at midnight UTC`, wait until midnight UTC before searching again.

## `With the profile <file>, steps run on Vast.ai and cost money`

```text
forge: With the profile vast.yaml, steps run on Vast.ai and cost money. Add --allow-vast to allow that
```

You passed a Vast.ai profile to `forge run` or `forge retry` without `--allow-vast`. Review the printed cost ceiling lines first, then add `--allow-vast` to authorize renting machines:

```bash
forge run pipeline.yaml --profile vast.yaml --allow-vast
```
