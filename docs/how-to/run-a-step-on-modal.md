# Run a step on a Modal GPU

Use this guide when a pipeline has a step with a compute request and you want to run that step on a Modal GPU while the other steps stay on this machine. The compute profile uses a version 2 Volume for the files of the steps it runs.

Forge uploads inputs from the machine that runs Forge. It cannot use data already
on a Modal Volume as a pipeline input. Download those files to this machine and
use their local paths in the pipeline.

A small pipeline with one CPU step, one T4 step and one A10 step has [run on Modal this way](../validation/forge-modal-gpu-run.md). So has [training that was killed and resumed](../validation/forge-modal-qwen-run.md) on a T4. That run used `forge retry` once. Automatic retries, cancels and preemptions are tested against a stubbed Modal server only.

## Prerequisites

- Install the base Forge package by following [Installation](../getting-started/installation.md).
- Install the `modal` extra from the Forge package root:

```bash
uv pip install --exclude-newer '7 days' --python .venv/bin/python '.[modal]'
```

- Set up a Modal account and log in on this machine by following [Modal's getting-started guide](https://modal.com/docs/guide/getting-started). Running steps on Modal bills that account.
- Prepare a container image that meets the requirements in the next section.
- Run the commands below from `examples/how-to/run-a-step-on-modal` with your virtual environment active.

## Prepare the container image

Every Modal step runs inside a container image that you provide in the profile or in the step's `compute` block. The image must meet these requirements:

- Build it for Linux amd64.
- Pin it by digest with `@sha256:` followed by 64 lowercase hex digits.
- Install Python 3.11 or later, Pydantic, PyYAML, and every package that your step imports.
- Make sure `python` and `pip` are on `PATH`, as [Modal requires](https://modal.com/docs/guide/existing-images). An image that has only `python3` does not meet this rule.
- If the image sets an `ENTRYPOINT`, that command must `exec` the arguments it receives, for example with `exec "$@"`. An image whose entry point is a server, such as `vllm serve`, does not meet this rule.

The public image `huggingface/trl:1.19.0` worked in the [test run](../validation/forge-modal-gpu-run.md). It has Python 3.13 and PyTorch 2.14, and its digest is `sha256:4dec08e6d80261199276434749ef4256016f34db9a2d594b1b1853d7fc246c90`.

Forge sends its own package and your step's source files with each job, so the image needs neither Forge nor your project files. On a GPU machine, Modal supplies `nvidia-smi`, which the worker calls to check the GPU model and count before step code starts.

For a private registry image, create a Modal Secret with your registry credentials in the Volume's environment. Name that Secret in `registry_secret` in your profile.

## Step 1. Create a version 2 Volume

Forge stores uploaded inputs, step outputs, attempt logs, receipts, and outcomes in a Modal Volume. The Volume must already exist and must use version 2.

Create the Volume with the Modal CLI:

```bash
modal volume create --version=2 my-forge-files
```

Pass `-e ENVIRONMENT` if you want the Volume in a Modal environment other than your default one.

Do not delete and recreate a Volume under the same name while runs refer to it. Forge records the Volume ID and treats a recreated Volume as different storage.

## Step 2. Write the pipeline and profile

Open [`examples/how-to/run-a-step-on-modal/train.py`](../../examples/how-to/run-a-step-on-modal/train.py):

```python title="examples/how-to/run-a-step-on-modal/train.py"
import os


def load() -> list[float]:
    return [1.0, 2.0, 3.0, 6.0]


def fit(values: list[float]) -> dict[str, float | str]:
    gpus = os.environ["CUDA_VISIBLE_DEVICES"] or "none"
    precision = os.environ.get("FORGE_PRECISION") or "default"
    print(f"Fitting {len(values)} values on {gpus} ({precision})")
    return {"mean": sum(values) / len(values), "gpus": gpus, "precision": precision}


def report(model: dict[str, float | str]) -> str:
    return f"mean={model['mean']} gpus={model['gpus']} precision={model['precision']}"
```

Open [`examples/how-to/run-a-step-on-modal/train.yaml`](../../examples/how-to/run-a-step-on-modal/train.yaml):

```yaml title="examples/how-to/run-a-step-on-modal/train.yaml"
apiVersion: mivern.forge/v1
kind: Pipeline
name: modal-step-train
steps:
  data:
    operation: {python: ./train.py:load}
  model:
    operation: {python: ./train.py:fit}
    inputs: {values: step://data/result}
    compute: {gpus: 1, device_type: h100, precision: bf16, max_duration: 30m}
  summary:
    operation: {python: ./train.py:report}
    inputs: {model: step://model/result}
```

How Forge places each step when you pass a profile:

- `data` and `summary` have no `compute` block, so they run in the Forge process on this machine.
- `model` declares `compute`, so it runs on Modal.
- A Modal GPU step requires an exact `device_type` and a `max_duration`. Forge accepts `t4`, `l4`, `a10`, `l40s`, `a100-40gb`, `a100-80gb`, `h100`, `h200`, `b200`, `b300`, and `rtx-pro-6000`.
- Forge checks that the GPU model supports `precision` and passes that value to the step in `FORGE_PRECISION`.

Open [`examples/how-to/run-a-step-on-modal/modal.yaml`](../../examples/how-to/run-a-step-on-modal/modal.yaml):

```yaml title="examples/how-to/run-a-step-on-modal/modal.yaml"
provider: modal
volume: my-forge-files
image: example.invalid/train@sha256:0000000000000000000000000000000000000000000000000000000000000000
max_queue_time: 1h
```

What each profile field does:

- `provider` must be `modal`.
- `volume` names the existing version 2 Volume.
- `image` sets a default digest-pinned image for remote steps. A step can set its own `image` in `compute` to override it.
- `max_queue_time` sets how long a step can wait before its first start. It defaults to `1h`.
- You can also set `environment` for a Modal environment name, `registry_secret` for a private image Secret, `placement` with a `region` such as `us-east`, and `preemptible`. Modal can preempt every GPU step, so `preemptible` must stay `true` for GPU steps.

The example uses a placeholder `example.invalid` image digest so it never pulls a real image by accident. Replace `image` with your real digest-pinned image before you run on Modal.

## Step 3. Plan offline before spending money

`forge plan` with `--profile` checks the pipeline and the profile locally. It needs no Modal login, needs no `--allow-modal`, makes no network calls, and costs nothing.

Run:

```bash
forge plan train.yaml --profile modal.yaml
```

Forge prints the compiled plan JSON on stdout and writes these lines on stderr:

```text
forge: model runs on Modal, with its files in Volume my-forge-files (1 h100 GPU)
forge: Note for step model. A Modal preemption may end this step with replay-refused.
forge: Forge uploads input values of model to the Volume, unless it is there
forge: Forge downloads input model of summary from the Volume
```

What this output confirms:

- Forge checked `model` against Modal's static GPU, precision, and time limits.
- Because `model` keeps the default `replay_safe: false` and Modal GPU jobs are preemptible, Forge warns that a preemption may end the step with `replay-refused`. Set `replay_safe: true` only when repeating the step from scratch is safe.
- Forge lists every input transfer between this machine and the Volume.

Check the launch guard by running without `--allow-modal`:

```bash
forge run train.yaml --profile modal.yaml
```

This command contacts no provider and leaves the workspace untouched. It exits with code `1`, prints nothing on stdout, and writes this line on stderr:

```text
forge: With the profile modal.yaml, steps run on Modal and cost money. Add --allow-modal to allow that
```

## Step 4. Run the pipeline on Modal

Replace the placeholder `image` in `modal.yaml` with your real digest-pinned image and make sure `my-forge-files` exists. Then start the run with `--allow-modal`:

```bash
forge run train.yaml --profile modal.yaml --workspace modal-runs --run-id first --allow-modal
```

Passing `--run-id` gives you a short ID to use with `forge show`, `--resume`, `forge cancel`, and `forge retry`. If you omit `--run-id`, Forge chooses an ID and prints it at the start of the run.

What Forge does during the run:

1. Forge runs `data` locally on this machine and verifies its output.
2. Forge uploads a copy of `values` to `copies/<artifact_id>/` in the Volume unless a matching copy is already there.
3. Forge writes the attempt row to local SQLite state before submitting. It creates a detached Modal app named `forge-<execution-key>` with the Volume mounted read-only, and saves the Modal app ID and function call ID as soon as Modal returns them. Modal imports a new image first. Forge reports `started` before the import, `sent` when it saves the function call ID, and `queued` or `running` when Modal reports those states. In the test run, an 8 GB image took 2.5 minutes. Later steps with the same image started without that wait.
4. Forge polls the Volume and Modal for completion, starting every 0.5 seconds and backing off up to 15 seconds.
5. On the worker, Forge checks the GPU model and count with `nvidia-smi` and verifies the sent code and input digests. It then runs `fit` and uploads the outputs, `log.txt`, and `receipt.json` to the attempt directory in the Volume.
6. Forge accepts `model` from the receipt and file list without downloading it yet, then asks Modal to stop the app.
7. Forge downloads `model` into `modal-runs/artifacts/copies/<artifact_id>/` and verifies its digests. It runs `summary` locally and shows its output path at a terminal. Pass `--json` to get the same output references that Forge writes to a pipe.

## Watch a step while it runs

Forge copies step output to the Modal log while the worker runs. Copy the
command beneath the `sent` line of `forge run` to follow that function call:

```bash
forge logs first --step model --output --follow --workspace modal-runs --profile modal.yaml --allow-modal
```

Live viewing on Modal is unverified. When the attempt ends, Forge prints the
path of the complete `log.txt` on the Volume. Run the command without
`--follow` to read that file. If Forge saved the app ID and failed before it
saved a call ID, it prints a `modal app logs` command for the app.

Forge adds its own lines, which start with `forge:`. The first one names the run, the step and the attempt:

```text
forge: Mivern Forge 0.1.0, run first, step model, attempt 57892799d2f74a1c941f6213011a87d2
Fitting 4 values on GPU-6f1c2d3e (bf16)
forge: Step model has a saved result
```

An image can print lines of its own before the first line of Forge.

Everybody with access to your Modal workspace can read this log. It holds stdout, stderr and the traceback of an exception. An exception can contain a signed URL or a token that your code never printed.

The copy is a best effort, so the last lines can be missing when Modal stops the worker. `forge show` says how the step ended. Forge also uploads `log.txt` to the Volume when the step has ended, unless Modal kills the worker first. That file has the output of the step and the notes of Forge about checkpoints, without the first and last `forge:` lines.

## Follow, interrupt, and resume a run

A step on Modal does not need Forge while it runs. Pressing Ctrl-C stops the local Forge process with exit code `130`, but it leaves the Modal job running. Closing your laptop or losing your connection has the same effect. The job keeps costing money until it finishes, reaches its time limit, or you cancel it.

After Ctrl-C, Forge prints on stderr the run ID, the `forge run` command that follows the job again, the names of the remote steps that continue running, and the `forge cancel` command that stops them.

To reconnect and follow the run to completion, run the printed resume command with the same workspace, run ID, profile, `--resume`, and `--allow-modal`:

```bash
forge run train.yaml --workspace modal-runs --run-id first --resume --profile modal.yaml --allow-modal
```

Forge follows every open Modal job of the run to its end before starting any new step. If `model` finished while Forge was disconnected and left a valid receipt in the Volume, Forge accepts that result and runs `summary`.

You can edit `placement.region` or `volume` in `modal.yaml` before resuming because neither field enters the result key. A job that is already running keeps the settings it started with, and any later attempt uses the updated profile.

If a step with `replay_safe: true` ends with `infrastructure-failure`, Forge starts up to 2 automatic retries for that step in one run. After that, each `forge run` that you start for this run can start one more attempt. Failures of step code, timeouts, cancellations, and `replay-refused` outcomes get no automatic retry.

## Stop a run with `forge cancel`

To stop the Modal job and cancel the run, run:

```bash
forge cancel first --workspace modal-runs
```

Forge records the cancel request in the workspace, cancels the Modal function call with container termination, stops the attempt's Modal app, and waits until the app reports stopped with zero active containers. When every job has ended, `forge cancel` prints the run ID and its final status (`cancelled`, or `succeeded` if every step already had a verified result).

Pressing Ctrl-C during `forge cancel` exits with code `130` and keeps the cancel request in the workspace for the next Forge command.

If Modal still shows the job as active 10 minutes after taking the cancel request, `forge cancel` exits with code `1` and prints the job IDs. Check the job in Modal, or run `forge cancel` again to send the stop request once more.

## Recover a failed or unsettled step with `forge retry`

A step with `replay_safe: false` that fails, times out, gets cancelled, or hits `replay-refused` after a Modal preemption needs explicit approval before Forge runs it again. A step can also become `unresolved` or `unknown`, for example if the connection drops during submit and Forge does not find a single job within 60 seconds, or if Forge cannot read the Volume files after the job ends.

Inspect the run first:

```bash
forge show first --workspace modal-runs --all
```

`forge show --all` prints each attempt's status, error message, log path in the Volume, Modal app ID, function call ID, and last seen provider status. If the step is `unresolved`, you can run the `forge run ... --resume` command again to check for the job once more before deciding to retry.

When you decide that repeating the step is safe, approve one more attempt:

```bash
forge retry first model --workspace modal-runs --allow-modal
```

How `forge retry` behaves on a Modal run:

- Forge loads the saved pipeline file and saved profile path from run `first` and checks that the compiled plan has not changed. It keeps every verified result that the run already holds, runs `model` and its dependencies, and then continues with `summary`. Pass `--profile FILE` to use a different profile path.
- If the earlier Modal job is still running, `forge retry` refuses to start a second one and tells you to follow it with `forge run --resume` or cancel the run first.
- If the earlier attempt is `unresolved` or finished without usable files, `forge retry` warns that repeating the work can cost money twice. Check Modal first so you do not pay for an old job that is still running. Forge can prompt `Run the step again? [y/N]` when stdin and stderr are terminals, `CI` is empty or unset, and you omit `--no-input`. Pass `--yes` to confirm without a prompt.
- While another step in the run is `unresolved` or `unknown`, `forge retry` runs only the step you approved and the steps it needs, then stops until the remaining unsettled step is settled.

## Read the output on this machine

The output of `model` lives in the Modal Volume, not in `modal-runs/artifacts/` on this machine. You can read it locally in three ways:

- Add a downstream step without `compute`, like `summary` in `train.yaml`. Forge downloads the remote output into `modal-runs/artifacts/copies/<artifact_id>/`, verifies its digests, passes the local files to `summary`, and writes `summary`'s output under `modal-runs/artifacts/`.
- Run the pipeline from Python with `load_profile("modal.yaml")` from `mivern_forge.compute.profile`. Reading `result["model"].value` or `result["model"].path` downloads the output from the Volume into `<workspace>/artifacts/copies/<artifact_id>/`, verifies its manifest and payload digests, and returns the decoded value or local `payload/` directory.
- Run `forge show first --workspace modal-runs --all` to see the output path inside the Volume and the Volume name, environment, and ID. You can download any output file or attempt `log.txt` directly from the Volume with `modal volume get my-forge-files <remote-path> <local-path>`.

## What limits cost and what does not

Forge enforces per-attempt time limits, not a billing budget. Know what each setting bounds before running on paid GPUs.

What limits cost:

- `max_duration` in `compute` sets how long an attempt may run after its first start, including container restarts and output uploads. It must exceed the 30-second finish margin, and `max_duration` plus 30 seconds must fit within Modal's 24-hour function timeout. At the stop time, the worker kills the step's process group and writes a `timed-out` outcome.
- `max_queue_time` in the profile sets how long an attempt may wait before its first start, and defaults to `1h`. `max_queue_time` plus `max_duration` plus 30 seconds must stay below 7 days, because Modal Dict start markers can expire after 7 days. If the first start happens after `start_by`, the worker runs no step code and exits with `infrastructure-failure`.
- Modal's function `timeout` acts as a second limit if the worker wrapper hangs. Forge sets it at submit to the smaller of `max_duration` plus 30 seconds and the time remaining until `deadline` (`submit + max_queue_time + max_duration`).
- While Forge is running, it cancels the job at `deadline` and cancels peer jobs in the run if another step fails.
- Automatic retries stop after 2 retries per step in one run, and apply only to `infrastructure-failure` on steps with `replay_safe: true`. Each `forge run` that you start for the run afterwards can start one more attempt of such a step.

What does not limit cost:

- Modal bills the import of a new image, even when it then refuses the job. In the test run, one refused import of a 10 GB image cost $0.0015.
- Each file that a worker sends to the Volume counts as outgoing network traffic. That covers checkpoints and step outputs. Modal includes a [monthly allowance](https://modal.com/docs/guide/network-egress-billing) in each plan and bills $0.04 for each GiB above it. In a [test run](../validation/forge-modal-qwen-run.md), five checkpoints of 5.9 GB and two models came to $1.18 before the allowance, and the GPU to $0.06. Save large checkpoints less often. You can leave out the optimizer state if your trainer can go on from the weights alone.
- Neither `max_duration` nor `max_queue_time` is a dollar cap or account spending limit.
- Ctrl-C or a closed laptop leaves the Modal job running and billing until it ends, reaches its stop time, or you run `forge cancel`.
- Modal resets its function `timeout` on each container restart and can run a few seconds past the timeout. If the worker wrapper hangs after a restart while Forge is not running, that start can bill for up to `max_duration` plus 30 seconds from that restart, plus Modal's overshoot.
- Modal documents no queue-time limit of its own. While Forge is offline, a queued job stays queued until Modal starts it (when the wrapper exits without running step code) or until you cancel it.
- Requesting `local_disk` raises Modal's billed memory at a 20 to 1 ratio. Setting `placement.region` adds Modal's region price multiplier (1.15 for broad regions and 1.75 for narrow ones).
- Confirming `forge retry` on an `unresolved` attempt can bill a second job if the original job is still running on Modal.

## Common errors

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

## Related pages

- [Run a step on a GPU or with a time limit](request-compute.md)
- [CLI reference](../reference/cli.md#run-steps-at-a-provider)
- [Python API reference](../reference/python-api.md#compute-profiles)
- [Compute contract](../design/compute-contract.md)
- [Limits](../reference/limits.md)
