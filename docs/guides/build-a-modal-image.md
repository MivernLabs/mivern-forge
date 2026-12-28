---
title: Build a Modal image from a uv lock file
description: Plan the wheels from your uv project and let Modal build the image when a step needs it.
---

Use a locked image when your Modal steps can run on Python and public Linux wheels. Forge selects one wheel per package for Linux x86-64 and sends the wheel URLs and hashes to Modal when it needs the image. Keep a digest-pinned registry image for projects that need system packages or packages from a private index.

## Select a uv project

Install `mivern-forge[modal]` and put `uv` on your path. Add `pydantic>=2.13.4`, `pyyaml>=6.0.3` and your step's dependencies to the project, then run `uv lock`.

Set `image` in your compute profile. Write the Python version in quotes. The project directory is relative to the profile file.

[`modal.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/locked-modal-image/modal.yaml)
```yaml
provider: modal
volume: forge-files
image: {project: ., python: "3.12"}
```

| Field | Meaning |
| --- | --- |
| `project` | Directory containing `pyproject.toml`. A uv workspace member uses its workspace's lock. |
| `python` | One of `"3.11"`, `"3.12"`, `"3.13"` or `"3.14"`. |
| `extras` | Optional dependency extras to include. |
| `groups` | Dependency groups to include. Forge selects no groups by default. |

Set `compute.image` on a step to replace the profile image. Resolve a YAML step's project path from its pipeline file. In Python, pass `LockedImage(project=".", python="3.12")` to `Compute(image=...)`. The relative path uses the pipeline's base directory.

The selected packages need wheels for the pinned Linux base. Use a registry image if a dependency comes from Git, a direct URL, a local file, a non-editable directory or a source archive. For editable projects in the pipeline's Git repository, Forge installs the project's dependencies and sends the source files the step imports. For an editable dependency outside that repository, move it into the repository or set `package = false` under `[tool.uv]` if it only supplies dependencies. Remove any embedded login from a selected wheel URL and refresh the lock before planning. Forge ships its own code with the step. If your lock includes `mivern-forge`, the image installs its dependencies.

## Plan and run

The example runs a Python function that doubles its input.

[`measure.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/locked-modal-image/measure.py)
```python
def measure(value: int) -> int:
    return value * 2
```

[`pipeline.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/locked-modal-image/pipeline.yaml)
```yaml
apiVersion: mivern.forge/v1
kind: Pipeline
name: locked-modal-image
steps:
  measure:
    operation: {python: ./measure.py:measure}
    inputs: {value: 3}
    cache: reuse
    replay_safe: true
    compute: {cpu: 1, max_duration: 5m}
```

From the repository root, run the offline example plan:

```bash
forge plan examples/how-to/locked-modal-image/pipeline.yaml --profile examples/how-to/locked-modal-image/modal.yaml
```

Forge prints these notes alongside the plan JSON:

```text
forge: measure runs on Modal, with its files in Volume forge-files (CPU only)
forge: Note for step measure. Uses 6 locked packages on Python 3.12. Modal builds the image before the step if it has no cached image.
```

If uv cannot confirm that your lock is current offline, run `uv lock` and plan again. Planning needs no Modal account or network access.

After you create the Volume and approve hosted work, run the pipeline with the same profile and `--allow-modal`. Forge waits for the image before it uploads the step's inputs and starts its attempt. This wait can take up to an hour, outside the step's queue and execution limits. Modal bills image builds under the app `forge-image-build`. Steps that reuse or carry a result skip the build. Steps and parts that need the same image share a build request within the run.

During a run, Forge reports an image wait once per step, including steps with several parts. `forge status` shows steps that are waiting for a Modal image. Build output goes to `images/<digest>.log` inside the workspace. `forge show` lists the Modal image ID with the app and call IDs. `forge explain` reports which wheels changed between locked-image runs. Comments, unselected groups and dependencies for other platforms do not affect the image key.
