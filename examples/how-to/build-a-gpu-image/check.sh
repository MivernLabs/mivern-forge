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
