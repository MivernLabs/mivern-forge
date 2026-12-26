---
title: Run a step on Modal
description: Configure a Modal compute profile and Volume v2 to run GPU steps remotely while keeping run state local.
---

You do not need Modal to use Forge. By default, every step runs on your laptop or local workstation. When a step needs a cloud GPU, pass a Modal profile to send only `compute` steps to Modal while keeping state and other steps local.

Live Modal runs have verified CPU, T4, and A10 steps plus one `forge retry` resume from a checkpoint. Automatic retries, cancellation, and preemption recovery of single steps are verified against a stubbed Modal server only.

## Set up Modal, an image, and a Volume

Install the `modal` extra, sign in with `modal setup`, and create a version 2 Volume:

```bash
uv pip install "mivern-forge[modal] @ git+https://github.com/MivernLabs/mivern-forge"
modal setup
modal volume create --version=2 my-forge-files
```

Never delete and recreate a Volume under the same name while runs refer to it. Forge tracks the Volume ID and treats a recreated Volume as different storage.

Every remote step runs inside a Linux amd64 container image that you supply. Forge ships itself and your step files with each job, so the image only needs:

- A digest pin (`@sha256:` plus 64 lowercase hex digits).
- Python 3.11 or later, Pydantic, PyYAML, and your step's third-party packages.
- `python` and `pip` on `PATH` (Modal requires both).
- An `ENTRYPOINT` that ends with `exec "$@"`, if one is set.

For a private registry, name a Modal Secret in `registry_secret`. Forge uploads inputs from your machine and cannot read files already placed on a Volume as pipeline inputs.

## Write the pipeline and profile

From your [copy of the repository](https://docs.mivern.ai/forge/getting-started/install#get-the-examples), copy `examples/how-to/run-a-step-on-modal` to a working folder and run every command below from there.

[`examples/how-to/run-a-step-on-modal/train.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/run-a-step-on-modal/train.py)
```python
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

[`examples/how-to/run-a-step-on-modal/train.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/run-a-step-on-modal/train.yaml)
```yaml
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

[`examples/how-to/run-a-step-on-modal/modal.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/run-a-step-on-modal/modal.yaml)
```yaml
provider: modal
volume: my-forge-files
image: example.invalid/train@sha256:0000000000000000000000000000000000000000000000000000000000000000
max_queue_time: 1h
```

`data` and `summary` omit `compute` and stay local. `model` requests a GPU with an exact `device_type` and `max_duration`, so it runs on Modal. See [YAML schema](https://docs.mivern.ai/forge/reference/yaml-schema) for all profile fields and allowed GPU models.

## Plan offline before spending money

Plan with `--profile` first. It validates the pipeline and profile locally, makes no network calls, and costs nothing:

```bash
forge plan train.yaml --profile modal.yaml
```

```text
forge: model runs on Modal, with its files in Volume my-forge-files (1 h100 GPU)
forge: Note for step model. A Modal preemption may end this step with replay-refused.
forge: Forge uploads input values of model to the Volume, unless it is there
forge: Forge downloads input model of summary from the Volume
```

Running without `--allow-modal` stops before contacting Modal and exits with code 1:

```bash
forge run train.yaml --profile modal.yaml
```

```text
forge: With the profile modal.yaml, steps run on Modal and cost money. Add --allow-modal to allow that
```

## Run and watch logs

Replace the placeholder `example.invalid` image in `modal.yaml` with a real digest-pinned image (such as `huggingface/trl@sha256:4dec08e6d80261199276434749ef4256016f34db9a2d594b1b1853d7fc246c90`). Then run with `--allow-modal`:

```bash
forge run train.yaml --profile modal.yaml --workspace modal-runs --run-id first --allow-modal
```

Forge runs `data` locally and uploads its output to your Volume. It launches a detached Modal job for `model`, polls until outputs verify, stops the app, downloads the output, and runs `summary` locally.

To follow live output from another terminal, run the command Forge prints under `sent`:

```bash
forge logs first --step model --output --follow --workspace modal-runs --profile modal.yaml --allow-modal
```

Omit `--follow` afterwards to read `log.txt` from the Volume. Anyone in your Modal workspace can read these logs, including exception tracebacks.

## Follow, interrupt and resume a run

Pressing Ctrl-C or closing your laptop stops local Forge (exit code 130), not the Modal container. The job keeps running and billing until it ends, hits its limit, or you cancel it. Reconnect with the printed command:

```bash
forge run train.yaml --workspace modal-runs --run-id first --resume --profile modal.yaml --allow-modal
```

You can edit `placement.region` or `volume` before resuming because neither changes step identity. Already-running jobs keep their original settings. Keep the same Volume if the step has checkpoints, because Forge looks for them only on the Volume of the new attempt.

## Stop a job with `forge cancel`

Stop the remote container and end billing:

```bash
forge cancel first --workspace modal-runs
```

Forge cancels the Modal call, stops the app, and waits until zero containers remain active. If containers stay active after 10 minutes, `forge cancel` exits with code 1 and prints the job IDs so you can check Modal or cancel again.

## Recover a failed or unsettled step with `forge retry`

If a step with `replay_safe: false` fails, times out, gets cancelled, or is preempted, inspect attempts and Modal job IDs first:

```bash
forge show first --workspace modal-runs --all
```

If an attempt shows `unresolved`, run `forge run ... --resume` once more to check for the job. Once you confirm no old job is still running and repeating is safe, approve one more attempt:

```bash
forge retry first model --workspace modal-runs --allow-modal
```

`forge retry` refuses to launch a duplicate while a prior job is active. For `unresolved` attempts, Forge warns that repeating can bill twice and prompts (pass `--yes` in scripts).

## Read the output on this machine

Remote outputs stay on the Modal Volume until fetched locally. You can read them in three ways:

- Add a local downstream step (like `summary`) so Forge downloads and verifies the files automatically.
- Run from Python with `load_profile("modal.yaml")` and read `result["model"].value` or `.path`.
- Run `forge show first --workspace modal-runs --all` to find the Volume path, then fetch files with `modal volume get`.

## Costs, limits, and what stays on the Volume

### When money is spent

`forge plan` starts nothing on Modal, and `forge run` needs `--allow-modal`. In Python, passing a profile to `Pipeline.run` is that permission. Modal then bills:

- GPU and CPU runtime while containers run.
- New image imports, even if Modal later refuses the job.
- Volume storage and outgoing network traffic for checkpoints and outputs written to the Volume. See [Modal's prices](https://modal.com/pricing).
- Extra memory billed when requesting `local_disk`, plus `placement.region` price multipliers.

### How to set time limits

Set `max_duration` on the step and `max_queue_time` in the profile (default 1 hour). `max_duration` must exceed 30 seconds and fit within Modal's 24-hour cap (with a 30-second finish margin). Total queue time plus duration plus 30 seconds must stay under 7 days.

Automatic retries stop at 2 per step in a run and apply only to `infrastructure-failure` on `replay_safe: true` steps.

Neither `max_duration` nor `max_queue_time` is a dollar cap. Remember that Ctrl-C leaves jobs billing until you run `forge cancel`. Modal also resets its timeout on container restarts, so a hung worker while Forge is offline can bill another `max_duration` plus 30 seconds. Save large checkpoints less often to limit egress charges.

### What stays on the Volume

Uploaded inputs, step outputs, `log.txt`, and saved checkpoints remain on your Volume after a run ends. Forge never deletes Volume files on its own. A checkpoint that the step writes just before it ends may not be saved, because Forge stops saving once it has the result.

Run `forge prune --profile modal.yaml --allow-modal` to list the checkpoints of finished steps. Nothing is deleted until you repeat the command with the `--confirm` code that it prints. Remove finished artifacts in Modal when you no longer need them.

See [Limits](https://docs.mivern.ai/forge/reference/limits) for Modal hardware caps and [Troubleshoot Forge](https://docs.mivern.ai/forge/troubleshooting) for profile, Volume, and image errors.
