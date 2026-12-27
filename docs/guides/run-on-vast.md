---
title: Run a step on Vast.ai
description: Configure a Vast.ai compute profile and Cloudflare R2 bucket to run GPU steps on rented machines while keeping run state local.
---

By default, Forge runs every step on your own machine. When a step needs a cloud GPU, pass a Vast.ai profile to send only steps with a `compute` block to rented Vast.ai machines. Steps without `compute` and all run state stay on your machine.

Forge rents one verified Vast.ai machine for each remote attempt and destroys it when the step ends. Step inputs, outputs, checkpoints, and logs live in a Cloudflare R2 bucket that you own. The rented machine gets only temporary, signed access to the files of its own attempt, never your Vast.ai API key or R2 secret key.

## Accounts, keys, and an image

Install the `vast` extra so Forge can talk to Cloudflare R2 through `boto3`:

```bash
uv pip install "mivern-forge[vast]"
```

### Set up Vast.ai

1. Add prepaid credit to your Vast.ai account and turn automatic billing off. Vast.ai stops the GPU when the credit is used up. The credit is no hard spending cap, because the disk of a stopped machine still costs money until the machine is destroyed. Vast.ai can charge a saved card for a negative balance ([billing FAQ](https://docs.vast.ai/guides/reference/faq/billing)).
2. Create a Vast.ai API key with the permissions `misc`, `instance_read`, and `instance_write`.
3. Provide the key in the `VAST_API_KEY` environment variable, or save it with `vastai set api-key`.

Forge reads `VAST_API_KEY` first. If it is unset or empty, Forge checks `$XDG_CONFIG_HOME/vastai/vast_api_key` (default `~/.config/vastai/vast_api_key`) and then `~/.vast_api_key`.

### Set up Cloudflare R2

1. Create an R2 bucket for your Forge files and copy your 32-character Cloudflare account ID.
2. Create an R2 API token with `Object Read & Write` permission scoped to that one bucket.
3. Export both variables on the machine that runs Forge:

```bash
export FORGE_R2_ACCESS_KEY_ID="<your-r2-access-key-id>"
export FORGE_R2_SECRET_ACCESS_KEY="<your-r2-secret-access-key>"
```

Forge ignores AWS credential files and `AWS_*` environment variables when it talks to R2.

Never delete and recreate an R2 bucket under the same name while runs refer to it. Forge identifies an R2 location by account, jurisdiction, bucket, and root folder, so recreating the bucket drops earlier files without changing the location name.

Your Vast.ai API key and `FORGE_R2_SECRET_ACCESS_KEY` stay on your local machine. Forge signs temporary R2 credentials for each attempt that cover only the attempt folder and its declared inputs and checkpoints. Those credentials expire 10 minutes after the step deadline, and never last longer than 7 days. Forge also refuses to submit a job if an input value in the pipeline or a bundled code file contains the value of `HF_TOKEN`, `HUGGING_FACE_HUB_TOKEN`, `FORGE_R2_SECRET_ACCESS_KEY`, or your Vast.ai API key. It does not search the files that earlier steps made, so keep keys out of them.

The owner of a rented machine can technically read the files on it ([Vast.ai on security](https://docs.vast.ai/guides/instances/manage-instances#security)). That covers your code, your data, your checkpoints, and the temporary R2 credentials of the attempt. Do not send data that this person must not see.

### Prepare a container image

Every Vast.ai step runs inside a Linux `amd64` container image that you supply. [Build a GPU image from a lock file](https://docs.mivern.ai/forge/guides/build-a-gpu-image) shows how to make and check one. Forge ships itself and your step files in each job bundle, so the image needs:

- A digest pin (`@sha256:` plus 64 lowercase hex digits).
- `python3` on `PATH` running Python 3.11 or later. The container supervisor rejects older Python versions and destroys the machine.
- `pydantic`, `pyyaml`, `boto3`, and your step's third-party packages installed in that Python environment.
- A writable temporary directory for the supervisor's job bundle and worker files. It uses `TMPDIR` or defaults to `/tmp`.
- An unset `ENTRYPOINT` or one that passes control to Forge's supervisor with `exec "$@"`.
- A registry with anonymous pull access. Forge sends Vast.ai the image reference, and Vast.ai requires separate credentials to pull a private image.

## Write the pipeline and profile

From your [copy of the repository](https://docs.mivern.ai/forge/getting-started/install#get-the-examples), copy `examples/how-to/run-on-vast` to a working folder and run every command below from there.

[`examples/how-to/run-on-vast/train.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/run-on-vast/train.py)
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

[`examples/how-to/run-on-vast/train.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/run-on-vast/train.yaml)
```yaml
apiVersion: mivern.forge/v1
kind: Pipeline
name: vast-step-train
steps:
  data:
    operation: {python: ./train.py:load}
  model:
    operation: {python: ./train.py:fit}
    inputs: {values: step://data/result}
    compute: {gpus: 1, device_type: rtx-3090, precision: fp16, max_duration: 30m}
  summary:
    operation: {python: ./train.py:report}
    inputs: {model: step://model/result}
```

[`examples/how-to/run-on-vast/vast.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/run-on-vast/vast.yaml)
```yaml
provider: vast
max_price_per_hour: 0.35
max_price_per_gb: 0.02
storage:
  kind: r2
  account: "00000000000000000000000000000000"
  bucket: my-forge-files
  root: training
image: example.invalid/train@sha256:0000000000000000000000000000000000000000000000000000000000000000
max_queue_time: 20m
```

`data` and `summary` omit `compute` and stay local. `model` requests 1 `rtx-3090` GPU with `max_duration: 30m`, so it runs on Vast.ai.

`max_price_per_hour` caps what you pay per hour in USD for GPUs and disk together. `max_price_per_gb` caps transfer cost in USD per GB in each direction. By default, `datacenter` is `true`, so Forge rents only verified datacenter machines. Set `datacenter: false` to also allow verified machines outside datacenters. Forge never rents unverified machines.

See [YAML schema](https://docs.mivern.ai/forge/reference/yaml-schema#vastai-compute-profile) for all profile fields, optional `placement.region` and `min_cuda` filters, and allowed GPU models.

## Plan offline and check the cost

Plan with `--profile` first. Planning checks the pipeline and profile locally, needs no keys, makes no network calls, and rents nothing:

```bash
forge plan train.yaml --profile vast.yaml
```

```text
forge: model runs on Vast.ai, with its files in R2 bucket my-forge-files/training (1 rtx-3090 GPU)
forge: Forge uploads input values of model to the bucket, unless it is there
forge: Forge downloads input model of summary from the bucket
forge: model can cost at most $0.35 on one machine with a 32 GiB disk. That is $0.35/h for 30m of work, 20m of queue time and 10m to end the machine
forge: Transfer can cost up to $0.02 more for each GB
```

Plan with the same `--workspace` you will use for the run. Forge refuses an absolute path inside the workspace for a Vast.ai step and warns when a literal step input matches a file or folder on your machine. To send local data, [read it with FilesAdapter](https://docs.mivern.ai/forge/guides/files-and-models#track-local-inputs) in a step without `compute` and pass its saved result to the remote step.

Forge computes the ceiling for one machine by multiplying `max_price_per_hour` by `max_queue_time` plus `max_duration` plus 10 minutes, rounded up to a cent. Transfer is extra, up to `max_price_per_gb` per GB. If a step sets `replay_safe: true`, Forge also prints the ceiling across up to 2 machines in one run. If a step uses `each`, each value can rent its own machine.

Running without `--allow-vast` prints the cost lines, contacts nobody, creates no workspace, and exits with code 1:

```bash
forge run train.yaml --profile vast.yaml
```

```text
forge: model can cost at most $0.35 on one machine with a 32 GiB disk. That is $0.35/h for 30m of work, 20m of queue time and 10m to end the machine
forge: Transfer can cost up to $0.02 more for each GB
forge: With the profile vast.yaml, steps run on Vast.ai and cost money. Add --allow-vast to allow that
```

## Run and follow

Replace the placeholder `account`, `bucket`, and `example.invalid` image in `vast.yaml` with your own Cloudflare account ID, R2 bucket name, and digest-pinned image. Set your Vast.ai and R2 keys, then run with `--allow-vast`:

```bash
forge run train.yaml --profile vast.yaml --workspace vast-runs --run-id first --allow-vast
```

Before searching for a new machine, Forge checks your Vast.ai account for old machines from this workspace whose attempts ended or passed their deadline by 10 minutes and destroys them. It warns about overdue machines from other Forge workspaces without touching them.

Next, Forge runs `data` locally and uploads its output to R2. For `model`, Forge searches Vast.ai for verified, on-demand, Linux `amd64` offers with reliability at least `0.98` and prices within your limits. Each offer must also have at least 32 GiB of disk (or `local_disk`) and enough remaining rental duration. Forge sorts matching offers cheapest first and tries up to 5 offers.

Once an offer rents, Forge prints the offer ID, GPU model, hourly rate, and rental end date. It schedules a deletion at Vast.ai and polls until the receipt and outputs verify in R2. Forge then destroys the machine, downloads the output for `summary`, and runs `summary` locally.

To follow live output from another terminal, run the command Forge prints after the step starts:

```bash
forge logs first --step model --output --follow --workspace vast-runs --profile vast.yaml --allow-vast
```

While the step runs, the worker uploads live output pieces to R2 every 10 seconds, and `forge logs` polls them every 5 seconds. Omit `--follow` after the step ends to read `log.txt` from R2. If a worker fails before saving `log.txt`, `forge logs` prints the last lines saved by the supervisor in `error.json`.

Saved results stay in your R2 bucket until you download them. You can read or use them in five ways:

- Add a local downstream step (like `summary`) so Forge downloads and verifies the files automatically.
- Run from Python with `load_profile("vast.yaml")` and read `result["model"].value` or `.path`.
- Copy the verified saved result into a new folder with [`forge get`](https://docs.mivern.ai/forge/reference/cli/get).

  ```bash
  forge get first model --workspace vast-runs --profile vast.yaml --allow-vast --to model
  ```

- Run `forge show first --workspace vast-runs --all` to inspect R2 paths, `vast-label`, and `vast-instance` IDs.
- Use `forge compare`, `forge release`, and `forge prune` with `--profile vast.yaml --allow-vast` to compare scores, build release bundles, or clean up finished checkpoints and temporary files in R2.

## Stop, resume, and retry

Pressing Ctrl-C or closing your laptop stops local Forge with exit code 130. It does not stop the Vast.ai machine. The machine keeps running and billing until it ends, hits its deadline, or you cancel it.

To follow the machine again, run the resume command that Forge prints on stderr:

```bash
forge run train.yaml --workspace vast-runs --run-id first --resume --profile vast.yaml --allow-vast
```

To destroy the machine and stop billing, run `forge cancel`:

```bash
forge cancel first --workspace vast-runs
```

`forge cancel` uses the saved run state and your Vast.ai and R2 keys to destroy the instance. It waits up to 10 minutes until Vast.ai reports the instance gone. If the instance still reports active after 10 minutes, `forge cancel` exits with code 1 and prints the instance ID so you can check Vast.ai or run `vastai destroy instance <id>`.

For a `replay_safe: true` step, Forge makes at most 1 automatic retry in a run after an infrastructure failure. That means at most 2 machines in one run without your approval. Code errors, out-of-memory kills, timeouts, and cancellations never retry automatically.

When a step fails, times out, gets cancelled, or enters `unresolved`, inspect its attempts and instance IDs first:

```bash
forge show first --workspace vast-runs --all
```

If an attempt shows `unresolved`, run `forge run ... --resume` once more to check for the machine. Once you confirm no earlier machine is still running and repeating is safe, approve one more attempt:

```bash
forge retry first model --workspace vast-runs --profile vast.yaml --allow-vast
```

Checkpoints save to your R2 bucket and resume automatically on retry. Keep the same R2 bucket and root folder when resuming or retrying if you need earlier checkpoints.

## What ends a machine and what can go wrong with cost

Four mechanisms stop a rented machine:

1. The container supervisor. It starts as the first process in the container. At `max_duration` plus 2 minutes of grace, it sends `SIGTERM` to the worker and waits up to 30 seconds before `SIGKILL`. It then calls Vast.ai to destroy the instance. Normally the machine destroys itself about 3 minutes after its deadline. If Vast.ai refuses deletion with HTTP 401 or 403, the supervisor stops the instance instead so only disk bills.
2. The Forge process following the run. It destroys the machine when the step finishes (waiting up to 60 seconds for confirmation), when `max_queue_time` plus 60 seconds passes without a start, or when the deadline passes. It also destroys the machine if the actual hourly rate exceeds `max_price_per_hour`, if the container exits, or if you run `forge cancel`. The next `forge run` or `forge retry` also destroys ended or overdue machines from the same workspace.
3. A deletion scheduled at Vast.ai. Right after renting a machine, Forge schedules an hourly `DELETE` job at Vast.ai starting 10 minutes after the deadline and running for 24 hours. Vast.ai runs it at each full hour. If creating that schedule fails 3 times, Forge destroys the machine instead of letting it run without that backup.
4. Your prepaid Vast.ai credit. When it is used up, Vast.ai stops the machine but does not destroy it at once. The GPU then costs nothing more, and the disk still does.

Watch for these cost cases:

- If the container supervisor cannot destroy the machine and Forge is off, the Vast.ai hourly schedule ends it. That can happen up to 1 hour later than planned, adding up to 1 hour of extra runtime beyond the printed estimate.
- After an error or an interrupted run, look at the instance list of Vast.ai to see that no machine is left.
- Pressing Ctrl-C leaves the machine billing until it finishes, hits its deadline, or you run `forge cancel`.
- A `replay_safe: true` step can rent 1 replacement machine after a machine failure. A step with `each` can rent a separate machine for each value.
- Vast.ai bills network transfer per GB on top of the hourly estimate, up to `max_price_per_gb` in each direction. Large inputs, outputs, and frequent checkpoints add transfer costs. Cloudflare bills R2 storage and requests separately.
- If a machine loses or changes its Forge label, Forge refuses to touch it and prints `vastai destroy instance <id>` so you can destroy it yourself.
- Uploaded inputs, outputs, `log.txt`, and saved checkpoints stay in your R2 bucket after a run ends. Run `forge prune --workspace vast-runs --profile vast.yaml --allow-vast` to list the checkpoints of finished steps and the temporary files of ended attempts, then repeat with the printed `--confirm` code to delete them.

## Limits

A [live check](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-vast-live-run.md) ran a small pipeline on real RTX 3090 machines with a real R2 bucket. It covered a killed Forge process, `forge cancel`, a retry from a checkpoint and `forge prune`. Longer training, `each` on several machines and the automatic retry have run only against local stand-in servers.

- One node per step (`nodes: 1`). Multi-node steps are unsupported on Vast.ai.
- At least 1 GPU per step (`gpus >= 1`). CPU-only machines are unsupported on Vast.ai.
- No interruptible machines (`preemptible` must be `false` or omitted).
- Allowed GPU models are `t4`, `l4`, `a10`, `l40s`, `a100-40gb`, `a100-80gb`, `h100`, `h200`, `b200`, `rtx-pro-6000`, `rtx-3090`, and `rtx-4090`. Forge skips A100 machines with 64 GB, because they match neither A100 model. Few verified datacenters offer the older models, such as `t4`.
- Default rented disk is `32` GiB when `local_disk` is omitted.
- `max_duration` is required and must exceed `5m`. Forge keeps 5 minutes to upload results.
- `max_queue_time` (default `20m`), `max_duration`, and `10m` together cannot exceed `7d`, because temporary R2 credentials expire then.
- At most 1 automatic infrastructure retry per `replay_safe: true` step in a run.
- A step fails before launch if it reads so many separate R2 input and checkpoint folders that its temporary read token exceeds 64 KiB.

See [Limits](https://docs.mivern.ai/forge/reference/limits#vastai-compute) for all numeric bounds and [Troubleshoot Forge](https://docs.mivern.ai/forge/troubleshooting) for Vast.ai and R2 error messages.
