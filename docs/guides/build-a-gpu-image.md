---
title: Build a GPU image from a lock file
description: Build a Linux amd64 image with uv, check its CUDA packages without a GPU, and pin it in a Forge compute profile.
---

A Modal or Vast.ai GPU step uses the packages in its container. Build the image from your `pyproject.toml` and `uv.lock`, check it on your laptop, then give Forge the registry digest. On Modal, Forge can also [build an image directly from the lock file](https://docs.mivern.ai/forge/guides/build-a-modal-image) when the project uses public Linux wheels.

## Prepare the lock file

Start in [`examples/how-to/build-a-gpu-image`](https://github.com/MivernLabs/mivern-forge/tree/main/examples/how-to/build-a-gpu-image) in a copy of the repository. The example locks Python 3.11 dependencies for Linux `amd64`. It selects PyTorch from the CUDA 11.8 wheel index and includes NumPy, `pip`, `pydantic`, `pyyaml` and `boto3`. Add the packages your step imports before updating the lock.

[`pyproject.toml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/build-a-gpu-image/pyproject.toml)
```toml
[project]
name = "forge-gpu-image"
version = "0.1.0"
requires-python = ">=3.11,<3.12"
dependencies = [
    "boto3>=1.36,<2",
    "numpy>=2,<3",
    "pip",
    "pydantic>=2.13.4",
    "pyyaml>=6.0.3",
    "torch==2.7.1+cu118",
]

[tool.uv]
exclude-newer = "7 days"
environments = ["sys_platform == 'linux' and platform_machine == 'x86_64'"]

[tool.uv.sources]
torch = { index = "pytorch-cu118" }

[[tool.uv.index]]
name = "pytorch-cu118"
url = "https://download.pytorch.org/whl/cu118"
explicit = true
```

With uv and Python 3.11 installed, check that `pyproject.toml` and `uv.lock` agree before building:

```bash
uv lock --check --python 3.11
```

## Build the image

The Dockerfile pins the Python base by digest and uv by version. `uv sync --frozen --no-install-project` installs dependencies from the lock. Forge ships its own code and your step files with each job. The virtual environment comes first on `PATH`, so Modal finds `python` and `pip`, and Vast.ai starts the supervisor with `python3` from the same environment. The image leaves `ENTRYPOINT` unset so the provider can start its own command.

[`Dockerfile`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/build-a-gpu-image/Dockerfile)
```dockerfile
FROM python:3.11.15-slim-bookworm@sha256:77923445c077d8eb971b14b2b114a1d9cd4a87edb4c75654820ca4832ee8cb15
COPY --from=ghcr.io/astral-sh/uv:0.11.25 /uv /usr/local/bin/uv

ENV UV_PROJECT_ENVIRONMENT=/opt/forge-venv \
    UV_PYTHON_DOWNLOADS=never \
    UV_NO_CACHE=1
ENV PATH="/opt/forge-venv/bin:${PATH}"

WORKDIR /opt/forge-image
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-install-project
```

The `.dockerignore` limits the build context to the Dockerfile and the two dependency files. Keep `--platform linux/amd64` on an Arm laptop so Docker selects the same platform as the remote worker. The command builds and loads the image into your local Docker image store.

```bash
docker buildx build --platform linux/amd64 --provenance=false --load -t forge-gpu:cu118 .
```

The example build installed these versions.

```text
 + boto3==1.45.5
 + numpy==2.4.6
 + pip==26.3.1
 + pydantic==2.14.4
 + pyyaml==6.0.5
 + torch==2.7.1+cu118
```

## Check the image without a GPU

Run the check from the example folder. It prints the Python and pip versions, imports the worker dependencies and verifies that PyTorch was built with CUDA.

```bash
docker run --rm --platform linux/amd64 --network none -i forge-gpu:cu118 sh -s < check.sh
```

[`check.sh`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/build-a-gpu-image/check.sh)
```sh
set -eu

python --version
pip --version
python3 - <<'PY'
import sys

import boto3
import pydantic
import torch
import yaml

assert sys.version_info >= (3, 11), "Forge needs Python 3.11 or later"
assert torch.version.cuda, "Install a PyTorch wheel built with CUDA"
print(f"Worker dependencies import successfully. PyTorch {torch.__version__}, CUDA {torch.version.cuda}")
PY
```

```text
Python 3.11.15
pip 26.3.1 from /opt/forge-venv/lib/python3.11/site-packages/pip (python 3.11)
Worker dependencies import successfully. PyTorch 2.7.1+cu118, CUDA 11.8
```

The example image is 3 GB to push or pull and takes 9 GB on disk. The build, this check, a local Forge step inside the image, and the push below ran on a Linux `amd64` machine without a GPU. The image has not run on a GPU, on Modal or on Vast.ai.

## Push and pin the digest

Choose a registry the provider can reach. Sign in if the registry requires it, and replace `registry.example.com/your-team/forge-gpu` with your repository name before tagging and pushing the image.

```bash
image=registry.example.com/your-team/forge-gpu
docker tag forge-gpu:cu118 "$image:cu118"
docker push "$image:cu118"
```

Copy the `sha256:...` manifest digest after `digest:` on the last line of the push output (see [Docker image push](https://docs.docker.com/reference/cli/docker/image/push/)):

```text
cu118: digest: sha256:003dcf0b9c315232a4504d399977214e81edca8634ffb547be4e01cb8ab58a8e size: 1884
```

- For a private registry on Modal, set `registry_secret` in the profile to the name of a Modal Secret in the selected environment. For username and password authentication, set `REGISTRY_USERNAME` and `REGISTRY_PASSWORD` in that Modal Secret (see [Modal registry authentication](https://modal.com/docs/reference/modal.Image#from_registry)).
- For Vast.ai, use a registry with anonymous pull access. Forge sends the image reference, and Vast.ai requires the separate `image_login` field to pull a private image (see [Vast.ai private images](https://docs.vast.ai/api-reference/creating-instances-with-api#using-private-docker-images)).

In your Modal or Vast.ai profile, set `image` to the repository name followed by `@` and the digest. Replace the example repository and digest with the ones from your push.

```yaml
image: registry.example.com/your-team/forge-gpu@sha256:003dcf0b9c315232a4504d399977214e81edca8634ffb547be4e01cb8ab58a8e
```

Set the image in `modal.yaml` in the Modal example folder and plan from that folder.

```bash
forge plan train.yaml --profile modal.yaml
```

```text
forge: model runs on Modal, with its files in Volume my-forge-files (1 h100 GPU)
```

Use `forge plan train.yaml --profile vast.yaml` in the Vast.ai example folder. Forge checks the pipeline and profile locally during planning, and the provider pulls the image when it starts a remote worker.

```text
forge: model runs on Vast.ai, with its files in R2 bucket my-forge-files/training (1 rtx-3090 GPU)
```

See [Run a step on Modal](https://docs.mivern.ai/forge/guides/run-on-modal) and [Run a step on Vast.ai](https://docs.mivern.ai/forge/guides/run-on-vast) for the rest of each profile and how to start a run.

## Update a package

Change the package constraint in `pyproject.toml` if needed, then run `uv lock --upgrade-package <package>`. Rebuild, check and push the image, and put the new digest in the profile. Each new digest changes the result key of every step that uses the image, so those steps run again. If you already saved a run with the old plan, use a new run ID.
