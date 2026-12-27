---
title: Log metrics to Trackio or Weights & Biases
description: Send metrics from a Forge step to a local Trackio project or use a Modal Secret with W&B.
---

Call your metrics tracker directly inside a Forge step. The example logs loss as a weight approaches its target and returns the final weight as a saved result.

## Log to Trackio locally

Copy `examples/how-to/track-metrics` from your [copy of the repository](https://docs.mivern.ai/forge/getting-started/install#get-the-examples). Run the commands from the copied folder in an environment with Forge installed.

```bash
uv pip install -r requirements.txt
export TRACKIO_DIR="$PWD/metrics"
forge run track.yaml --run-id first
forge get first fit
trackio get metric --project forge-demo --run fit --metric loss --step 3
```

[`steps.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/track-metrics/steps.py)
```python
def fit(target: float) -> float:
    import trackio

    trackio.init(project="forge-demo", name="fit", auto_log_cpu=False, auto_log_gpu=False)
    weight = 0.0
    try:
        for step in range(1, 4):
            weight += 0.5 * (target - weight)
            trackio.log({"loss": (target - weight) ** 2}, step=step)
    finally:
        trackio.finish()
    return weight
```

[`track.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/track-metrics/track.yaml)
```yaml
apiVersion: mivern.forge/v1
kind: Pipeline
name: track-metrics
steps:
  fit:
    operation: {python: ./steps.py:fit}
    inputs: {target: 4.0}
    packages: [trackio]
    cache: reuse
```

The saved result is `3.5`, and Trackio reports a loss of `0.25` at step 3. Open the project with `trackio show --project forge-demo`.

Run `forge run track.yaml --run-id repeat` with the same step inputs and code. Forge reuses the saved result and skips the step body, including tracker initialization and every metric log, so the repeat run adds no tracker run or metrics.

## Switch to Weights & Biases on Modal

Replace these lines in `steps.py`:

```diff
-    import trackio
+    import wandb

-    trackio.init(project="forge-demo", name="fit", auto_log_cpu=False, auto_log_gpu=False)
+    wandb.init(project="forge-demo", name="fit")

-            trackio.log({"loss": (target - weight) ** 2}, step=step)
+            wandb.log({"loss": (target - weight) ** 2}, step=step)

-        trackio.finish()
+        wandb.finish()
```

Install `wandb` in the Modal image. You need it on your machine only if you plan or run the step without the profile. Change `packages: [trackio]` to `packages: [wandb]` in `track.yaml`, and add `compute: {max_duration: 5m}` under `fit` to run it on Modal with a Modal profile.

Create a Modal Secret named `wandb` with the variable `WANDB_API_KEY`, and add `secrets: [wandb]` to your profile. The `wandb` SDK reads the key from the container environment. Follow [Run a step on Modal](https://docs.mivern.ai/forge/guides/run-on-modal#give-a-step-an-api-key-or-token) for profile and Modal Secret setup. The Trackio run was verified locally. The W&B variant has not been run on Modal.
