# Python and YAML entry points

These paired examples use only the installed Forge package. Commands below run
from the package root (the directory containing `pyproject.toml`). Neither example
needs Embed or a manually assembled operation registry.

## Base installation

In an isolated environment:

```bash
pip install .
python examples/standalone/core.py
forge run examples/standalone/core.yaml --workspace core-yaml-runs --run-id first
```

The Python and YAML files express the same graph: add `2 + 3`, then double the
result to `10`. The Python command prints the result and committed reference; the
CLI returns its saved output references. The YAML imports the functions in
[core.py](https://github.com/MivernLabs/mivern-forge/blob/main/examples/standalone/core.py) through explicit trusted references.

## Dataset, training and inference

[learning.py](https://github.com/MivernLabs/mivern-forge/blob/main/examples/standalone/learning.py) and [learning.yaml](https://github.com/MivernLabs/mivern-forge/blob/main/examples/standalone/learning.yaml) express the same
Pandas → Sentence Transformers → inference graph. This exercise uses sixteen
authored paraphrase pairs and two CPU optimizer steps, not a model-quality
benchmark. Install `pip install '.[sentence-transformers]'` and the appropriate
CPU Torch distribution in an isolated environment first.

Provide the authored CSV and explicitly acquire the pinned initialization:

```bash
cp examples/learning/minilm-smoke/data/train.csv examples/standalone/train.csv
python examples/learning/minilm-smoke/prepare_model.py \
  --destination examples/standalone/model --download
```

The preparation helper downloads only the eleven files in the
[initialization lock](https://github.com/MivernLabs/mivern-forge/blob/main/examples/learning/minilm-smoke/model.lock.json), totaling
91,578,415 bytes. Omit `--download` to verify an existing destination instead.
Training itself does not download a model. See the
[smoke preparation instructions](https://github.com/MivernLabs/mivern-forge/blob/main/examples/learning/minilm-smoke/README.md#local-run)
for pin, licence, failure and resource limits.

Run either interface:

```bash
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 HF_DATASETS_OFFLINE=1 \
TOKENIZERS_PARALLELISM=false OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 \
python examples/standalone/learning.py

HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 HF_DATASETS_OFFLINE=1 \
TOKENIZERS_PARALLELISM=false OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 \
forge run examples/standalone/learning.yaml \
  --workspace learning-yaml-runs --run-id first
```

These are separate workspaces and therefore separate training runs. Repeating
an unchanged command reattaches to its completed run. Use a new run ID after
changing code, parameters or input files. The model export is saved as an artifact;
it is not returned as a live Python model instance. Training is non-replay-safe,
and pipeline reattachment does not restore optimizer state.

For the configuration-driven examples that already include their CSV files, see
[MiniLM smoke](https://github.com/MivernLabs/mivern-forge/blob/main/examples/learning/minilm-smoke/README.md) and
[dataset merge plus evaluation](https://github.com/MivernLabs/mivern-forge/blob/main/examples/learning/minilm-composed/README.md).
