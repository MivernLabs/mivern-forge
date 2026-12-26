---
title: Troubleshoot Forge
description: Look up common Forge error messages and fix planning, replay, dataset, Hub, compute and Modal failures.
---

## Common local error messages

| Message on stderr | Cause |
| --- | --- |
| `forge: Run needs an explicit pipeline resume` | Re-running a `failed`, `cancelled`, or `cancelling` run ID without `--resume`. |
| `forge: Step <step>: No verified output. This step does not permit replay without explicit approval` followed by `forge: If it is safe to run the step again, approve one more attempt with: forge retry <run> <step> [--workspace <workspace>]` | Resuming a failed or incomplete step that has no verified output and `replay_safe: false`. The step can also hold a result whose files failed their check or whose artifact store is not available. `--workspace` appears only when the workspace is not `.forge`. |
| `forge: Run <id> did not start from a pipeline file. Pass the file with --pipeline, or call Pipeline.retry in the Python program that defines the pipeline` | Running `forge retry` without `--pipeline` on a run that started from Python. |
| `forge: The pipeline file <path> of run <id> does not exist. Pass its new path with --pipeline` | Running `forge retry` when the saved YAML pipeline file moved or no longer exists. |
| `forge: The pipeline changed since run <id> started, so this run cannot go on with it. Undo the change, or start a new run` | Running `forge retry` after changing the compiled plan of the pipeline. |
| `forge: Run <id> has no step <step>` | Passing a step name that is not in the saved run to `forge retry`. |
| `forge: Step <step> already has a result in run <id>, so there is nothing to retry` | Running `forge retry` on a step that already has a verified result. |
| `forge: Forge cannot tell whether an earlier process of step <step> still runs, so run <id> cannot go on. <error>. Stop the process, then try again` | Running `forge run`, `forge retry`, or `forge cancel` while a process of an earlier attempt can still be alive. |
| `forge: Step <step>: Forge cannot read the artifact store <folder>, which can hold a result of the step. Make it available, then try again` | Running `forge retry` while the artifact store for an earlier attempt or result of the step is not available. |
| `forge: Step <step> ended, but Forge cannot use its files, so run <id> cannot go on. <error>. Restore the files, approve another attempt, or use a new run ID` followed by the `forge retry` command | Resuming a local run whose earlier attempt finished without usable output files. |
| `forge: Step <step> ended, but Forge cannot use its files. <error>. A new attempt repeats its work, and Forge then ignores the earlier attempt <attempt-id>. Add --yes to confirm it` | Running `forge retry` without `--yes` when an earlier attempt finished without usable files and Forge cannot prompt. |
| `forge: Step <step> ended, and Forge cannot read <path>. Make it readable, then try again` | Running `forge retry` when a file of the earlier attempt exists and Forge has no permission to read it. |
| `forge: Nothing was started` | Answering anything other than `y` or `yes` at the `forge retry` confirmation prompt. |
| `forge: An older Forge is running in this workspace, ...` | Running `forge cancel` while an older Forge runs in a workspace that is not converted yet. |
| `forge: Run ID already belongs to a different semantic plan; use a new run ID` | Reusing an existing `--run-id` after changing the compiled plan. |
| `forge: Forge <version> made run <id> with older step keys, ...` | Using a run ID of an [older Forge](https://docs.mivern.ai/forge/concepts/pipelines-steps-runs#upgrade-a-workspace) whose plan has Python function or adapter steps. Without a recorded version, the message starts with `An older Forge`. |
| `forge: Step <step> failed. ValueError: The code of step <step> changed after planning. ...` | A source file of the step changed while the run was in progress. Start the run again. |
| `forge: Loaded Python code has changed source; reload it: <file>` | A function in memory no longer matches its file. If the error occurs during a step, its report also names the step and exception type. See [Edits in a running Python session](https://docs.mivern.ai/forge/concepts/identity#edits-in-a-running-python-session). |
| `forge: Install required package '<name>' before planning this step.` | A package in `packages`, or one that a data format needs, is not installed. |
| `forge: Cannot resume a run without existing local state` | Passing `--resume` for a workspace that has no `control.sqlite` state file at all. |
| `forge: Unsupported pipeline state version` | Opening a workspace that a newer Forge wrote or converted. |
| `forge: A result that the run used failed a later check` | A saved file changed while the run was in progress. Resume the run to make that result again. |
| `forge: Unknown pipeline run: <id>` | Passing `--resume` for a workspace that has `control.sqlite`, but no run with that ID. |
| `forge: --allow-modal requires --profile FILE` | Passing `--allow-modal` without a profile. |
| `forge: With the profile <file>, steps run on Modal and cost money. Add --allow-modal to allow that` | Running `forge run` or `forge retry` with a profile and without `--allow-modal`. |
| `forge: Steps on Modal need the modal package. Install mivern-forge[modal]` | Running a pipeline with a profile without the `modal` extra. |
| `forge: This machine cannot meet the compute request of each step:` | One or more steps request GPUs, CPU, memory, or local disk that this machine cannot provide. Each following line names the step and missing requirement. |

## Fetch files from Hugging Face Hub errors

### Unpinned revision

Passing a branch name, tag, or short hash fails during `forge plan` with this error:

```text
Hub revision must be a full 40-character commit hash. Copy the full hash from the repository's Files and versions commit history.
```

Replace `revision` with the full 40-character hexadecimal commit hash.

### Missing hub extra

Planning or running without `mivern-forge[hub]` fails with this error:

```text
HubAdapter requires mivern-forge[hub]. Install the hub extra.
```

Install the `hub` extra in the active environment and retry.

### Selection exceeds step limits

If the matched files exceed `limits.max_files` or `limits.max_bytes`, Forge stops before downloading with this error:

```text
Hub selection has <count> files and <size> bytes. The step allows <max_files> files and <max_bytes> bytes. Select fewer files or raise limits.max_files and limits.max_bytes.
```

The last sentence names only the limit that is too low.

Raise `limits.max_bytes` or `limits.max_files` on the step, or narrow `include` and `exclude`. Limits are not part of the plan key, so you can raise a limit and continue with `--resume` or `forge retry`.

### No files matched

If `include` and `exclude` leave no files, Forge stops before downloading with this error:

```text
No Hub files matched. Check the include and exclude patterns.
```

Check that your patterns match repository-relative paths in that commit.

### Private, missing, or gated repository

A missing repository, or a private one without access, fails with this error:

```text
Hub repository was not found or is private. Check repo_id. If the repository is private, sign in on this machine with an account that has access.
```

A gated repository without approval fails with this error:

```text
Hub repository is gated. Request access to it, then sign in on this machine with an account that has access.
```

On a remote worker, both messages tell you to remove `compute` from the step, because a worker has no Hub login.

If the Hub does not accept your token, a public repository can fail too:

```text
The Hub refused the token. Sign in again, or unset HF_TOKEN.
```

### Missing revision, offline client, or network failure

An unknown commit hash fails with this error:

```text
Hub revision was not found. Check the full commit hash in the repository.
```

An offline client fails with this error:

```text
Hub client is offline. Unset HF_HUB_OFFLINE and TRANSFORMERS_OFFLINE, and try again.
```

A failed network connection fails with this error:

```text
Cannot reach the Hub. Check your network connection and HF_ENDPOINT.
```

### Rate limit

The Hub [limits the number of requests](https://huggingface.co/docs/hub/rate-limits) in each 5 minutes. A first download makes up to about two requests for each file. If you reach the limit, the Hub client prints how long it waits and then goes on. If that does not help, the step fails with this error:

```text
Hub rate limit reached. Try again later. An account that is signed in has a higher limit.
```

For a dataset with thousands of files, leave out `compute` and sign in on this machine.

### Corrupted cached file

If a copied file does not match the commit, Forge publishes no artifact and raises this error:

```text
Hub verification failed for '<path>'. Checksum mismatch. Try again. If that does not help, clear the cached repository with 'hf cache rm <repo_type>/<repo_id>'.
```

Run the printed `hf cache rm` command to remove the damaged cache entry and run the step again. On a remote worker, the message only says to try again, because its cache is gone.

### Full disk

If the disk runs out of space during the download or the copy, Forge raises this error:

```text
No disk space is left for Hub files. Free space on the disks of the workspace and of HF_HOME, or move them.
```

Set `HF_HOME` to move the Hub cache, or `--workspace` to move the other two copies.

## Publish files from a step errors

If you edit `publish.py` to test an error below, work in a fresh copy of `examples/how-to/publish-step-files` or undo the edit before the next check.

### Empty model export directory

Running with an empty export directory fails before publication:

```bash
python publish.py --empty
```

The command exits with status `1`, prints `ValueError: Model export is empty`, and commits no artifact under `model-runs/artifacts/`. Write and close at least one ordinary file in the export directory before returning `ModelExport`.

### Calling the step outside a Forge task

Calling `export_model()` directly outside a Forge pipeline fails when it requests the active task context:

```bash
python -c 'from publish import export_model; export_model()'
```

The command exits with status `1` and prints `ValueError: This adapter operation must run inside a Forge task`. Execute steps that call `current_task_context()` through `Pipeline.run()` or `forge run`.

### Returning a directory outside the task workdir

Returning `context.workdir` itself or a path outside `context.workdir` raises `Model export must be a private directory under the task workdir`. Create a dedicated child directory inside `context.workdir` for the model files.

## Run independent steps in parallel errors

Try each edit below in a fresh copy of `examples/how-to/run-parallel-steps`, or undo the edit before trying the next one. Each invalid edit causes `forge plan branches.yaml` to exit with status `1` and print no JSON on stdout.

### Concurrency below 1

Setting `concurrency: 0` fails Pydantic validation on `executor.concurrency` with `Input should be greater than or equal to 1`. Set `concurrency` to an exact integer from `1` through `64`.

### Concurrency above 64

Setting `concurrency: 65` prints `forge: Local concurrency must be an integer between 1 and 64` on stderr. Lower `concurrency` to `64` or less.

### Unknown step output port

Changing `step://words/result` to `step://words/unknown` prints `forge: Unknown step output: step://words/unknown` on stderr. Reference an output port declared by that step, such as `result` for a Python callable.

### Dependency cycle

Changing `needs: [ready]` on `words` to `needs: [summary]` prints `forge: Pipeline has a dependency cycle` on stderr. Remove the cycle so step dependencies form a directed acyclic graph.

### Missing required argument in YAML

Removing `letters: step://letters/result` from `summary.inputs` causes `forge plan` to exit with status `1`. Stderr includes:

```text
forge: Step summary cannot run. TypeError: missing a required argument: 'letters'
```

Supply every required parameter declared by the step function.

## Run a step on a GPU or with a time limit errors

### Machine cannot meet the compute request

Running `forge plan fit-gpu.yaml` on a machine without NVIDIA GPUs exits with code `1` and prints one line per missing requirement:

```text
forge: This machine cannot meet the compute request of each step:
  model  gpus: No GPUs are visible
```

Run the pipeline on a machine that satisfies the request, or adjust the `compute` fields.

### Nested or private step function

The step process loads the step function from its `.py` file by name. Define it at the top level of a `.py` file with a public name (no leading underscore). A function defined inside another function fails with:

```text
Step function main.<locals>.f has a compute request, so a new Python process loads it from its file by name. Define it at the top level of a .py file, under a public name that nothing else replaces.
```

### Custom adapter without a declaration

The step process builds a custom adapter again from its `declaration()`. An adapter without that method fails with:

```text
MyAdapter has to define declaration(), because another process builds this adapter. Return {"python": "module:Class", "config": {...}}
```

Return the public class or factory and the arguments that create it. See [`Adapter`](https://docs.mivern.ai/forge/reference/python/adapters#adapter).

### Script runs the pipeline at import time

A script that calls `pipeline.run()` outside `if __name__ == "__main__":` runs again when the step process imports the file and fails with:

```text
The file of step s runs a pipeline while a new process loads it. Put that call under if __name__ == "__main__":
```

Put the `pipeline.run()` call inside an `if __name__ == "__main__":` block.

### Changed global state or edited code

The step process does not see global state that your script changed before `pipeline.run()`. Pass values through `inputs`. If a source file of the step or an installed package changes after planning, the step fails instead of running old or mixed code.

### Registered operation without a registry

A registered operation with `compute` works only in YAML with a top-level `registry`.

## Save and resume checkpoints errors

### Reusing a checkpoint folder name

If your code writes a second checkpoint under a folder name that an earlier save already used, Forge does not save it and writes this line to the step log:

```text
An earlier save has the same name. Use a new folder for each save
```

The step keeps running. Include the step number or epoch in each folder name so every save uses a new name.

### Completing a folder twice

Calling `complete_checkpoint` on a folder that already has a completed checkpoint raises `FileExistsError`. Create a new folder for each save and call `complete_checkpoint` once per folder.

## Run a step on a Modal GPU errors

### Missing `modal` extra

Running a pipeline with `--profile` in an environment without `mivern-forge[modal]` exits with code `1` and prints `forge: Steps on Modal need the modal package. Install mivern-forge[modal]` on stderr. Install `.[modal]` in your active virtual environment.

### Unsupported Modal request or invalid profile

Omitting `device_type` or `max_duration`, setting `preemptible: false` for a GPU step, using an unpinned image, or exceeding Modal's GPU, CPU, memory, disk, or time limits fails `forge plan` with exit code `1` and prints one line per failing field. Fix the reported fields and run `forge plan` again.

### Missing Volume or version 1 Volume

Forge opens the named Volume in the profile's environment as version 2 before submitting. If the Volume does not exist in that environment or is a version 1 Volume, `forge run` fails before starting any job. Create a version 2 Volume with `modal volume create --version=2` and update `volume` and `environment` in `modal.yaml`.

### Modal cannot find Python in the image

The step fails with `infrastructure-failure` and the message `Modal refused the job. We were unable to determine the version of Python installed in the Image`. The step code never starts. Check that the image has `python` on `PATH`, not only `python3`, and that its `ENTRYPOINT` runs the arguments it receives. A different image changes the plan, so start the run again with a new run ID.

### Workspace path or Hugging Face token in step inputs or files

Forge refuses to build a remote job that contains a path inside the local workspace or the value of `HF_TOKEN` or `HUGGING_FACE_HUB_TOKEN`. Pass input data through step outputs instead of workspace paths, and keep Hub tokens on this machine.

## Bind a dataset to a consumer errors

Try each edit below in a fresh copy of `examples/how-to/bind-a-dataset`, or undo the edit to `text.csv` before trying the next one. Each edit modifies `text.csv` before running `forge run bind.yaml --workspace yaml-runs`. In every case, Forge exits with status `1`, prints no JSON on stdout, and leaves the `counts` step in status `pending`.

### Missing required split

Changing `beta  ,test,b` to `beta  ,train,b` removes the `test` split. Stderr includes:

```text
forge: Step counts.dataset.validate failed. ValueError: Dataset is missing required splits: test
```

Ensure every split named in `required_splits` has at least one row, or adjust `required_splits`.

### Group split leakage

Changing `beta  ,test,b` to `beta  ,test,a` puts group `a` in both `train` and `test`. Stderr includes:

```text
forge: Step counts.dataset.validate failed. ValueError: Dataset group occurs in multiple splits
```

Assign each group identifier to a single split before validating with `disjoint_groups=True`.

### Invalid role value

Replacing `  alpha,train,a` with `   ,train,a` leaves the `text` role empty after `clean_text` runs. Stderr includes:

```text
forge: Step counts.dataset.validate failed. ValueError: Invalid dataset role 'text' at row 1
```

Remove or repair blank text rows during preparation before validation runs.

## Clean and deduplicate text with datatrove errors

### Missing datatrove package when planning

If `datatrove` (or another package listed under `packages`) is not installed in the active
environment, `forge plan clean.yaml` exits with status `1` and prints:

```text
forge: Install required package 'datatrove' before planning this step.
```

Install the four packages listed in [What you need](https://docs.mivern.ai/forge/guides/clean-text-with-datatrove#what-you-need) into the same virtual
environment as Forge.

### Pool hangs with a lambda or helper function in `steps.py`

If you pass `LambdaFilter(lambda doc: ...)` or a function defined in `steps.py` to
`LocalPipelineExecutor` with `workers > 1` and `start_method="forkserver"` or `"spawn"`, the worker
process raises `ModuleNotFoundError: No module named '_mivern_forge_user_...'` while unpickling the
task and the pool hangs. Replace the lambda with a built-in datatrove stage or standard-library
callable, move custom stages into an installed package, or set `workers=1`.

## Resume a failed or interrupted local run errors

Try each error below in a fresh copy of `examples/how-to/resume-a-run`, or undo the edit before trying the next one.

### Resuming without existing local state

Passing `--resume` against a fresh workspace that has no `control.sqlite` exits with status `1` and prints on stderr:

```text
forge: Cannot resume a run without existing local state
```

Omit `--resume` to start a new run, or point `--workspace` to the existing workspace directory.

### Resuming after changing the plan

Editing `retry.yaml` (for example changing `cache: never` to `cache: reuse`) and running `--resume` with the old `run_id` exits with status `1` and prints on stderr:

```text
forge: Run ID already belongs to a different semantic plan; use a new run ID
```

Revert the edit to resume the existing run, or choose a new `--run-id`.

## Inspect a run and its artifacts errors

### Using single-port aliases on a multi-output step

Accessing `.value`, `.path`, or `.ref` on a `StepResult` that has more than one output port raises `Select a named result for a multi-output operation`. Index `StepResult.outputs[port]` with the specific port name instead.

### Calling `.value` on an application-owned contract

Calling `.value` on a local artifact that uses an application-owned contract raises `Use path/ref for an application-owned artifact contract`. Read the verified files from `.path` or inspect metadata through `.ref`.

## Compare two runs errors

Forge exits with status `1` when it cannot run a valid evaluation or read a verified evaluation artifact.

### Benchmark does not name an artifact input

Setting `benchmark` to an unknown name or a plain JSON parameter raises:

```text
Evaluation benchmark '<name>' must name a step artifact input
```

Pass the benchmark as an upstream step output or `ArtifactRef`, and set `benchmark` to that parameter name. Forge commits no evaluation file when this fails.

### Wrapped `Evaluation` return annotation

Returning `Evaluation | None`, `list[Evaluation]`, or another wrapper around `Evaluation` fails at plan time with:

```text
Evaluation must be the whole return annotation
```

Change the return annotation to `-> Evaluation`.

### Invalid score coverage or duplicate metrics

Constructing `Score` or `Evaluation` with invalid counts or definitions raises one of these errors before any artifact commits:

- `Evaluated count exceeds expected count` when `evaluated > expected`.
- `A score with a value requires at least one evaluated item` when `value` is not `None` and `evaluated == 0`.
- `A partial or unmeasured score requires a reason` when `evaluated < expected` or `value is None` without a nonempty `reason`.
- `Duplicate score for metric '<name>', scope '<scope>'` when two scores repeat the same metric name and scope.
- `Conflicting definitions for metric '<name>'` when two scores reuse a metric name with a different `version` or `higher_is_better`.

### Missing run or missing evaluation step

Passing a run ID that does not exist in the workspace fails with:

```text
forge: Unknown pipeline run: missing
```

Passing a run that has no evaluation artifact, or naming a step that did not produce one, fails with:

```text
forge: Run 'baseline' has no evaluation for step 'unknown'
```

Check the run IDs and step names with `forge runs` and `forge show RUN`.

### Missing Modal options or mismatched profile

Comparing a remote evaluation without a verified local copy fails when you omit the profile and authorization:

```text
forge: The evaluation of step 'evaluate' in run 'baseline' is on Modal. Reading it needs a profile and allow_modal. On the command line, add --profile FILE --allow-modal
```

Passing only one of `--profile` or `--allow-modal` fails with:

```text
forge: Reading an evaluation on Modal needs both a profile and allow_modal. On the command line, add --profile FILE --allow-modal
```

Passing a profile that names a different Modal Volume or environment fails with:

```text
forge: The evaluation of step 'evaluate' in run 'baseline' is on the Volume 'data' in the default environment, and the profile names the Volume 'other' in the default environment. One profile must match the evaluations of both runs
```

Pass the same Modal profile that ran the remote evaluation together with `--allow-modal`.

### Damaged or modified evaluation file

If `evaluation.json` changed on disk after publication, `forge compare` refuses to read the run and fails with an error containing `Artifact payload digest/size mismatch: evaluation.json`. Run the evaluation again with a new run ID.

## Wrap a library in an adapter errors

Try each edit below in a fresh copy of `examples/how-to/wrap-a-library`, or undo the edit before trying the next one.

### Invalid adapter configuration when loading YAML

Changing `digits: 2` to `digits: 9` in `wrap.yaml` causes Forge to reject the adapter while loading the YAML. Running `forge plan wrap.yaml` exits with status `1`. Stderr includes:

```text
forge: digits must be an integer from 0 through 8
```

Pass an integer from `0` through `8` in `adapters.averages.config`.

### Empty input list during execution

Changing `values: [1, 1, 5]` to `values: []` in `wrap.yaml` and running `forge run wrap.yaml --workspace empty-runs` exits with status `1`. Stderr includes:

```text
forge: Step mean failed. ValueError: mean requires at least one value
```

Provide at least one numeric value in `inputs.values`.
