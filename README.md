# Mivern Forge

Forge runs machine-learning pipelines. You write each step as a Python function, with PyTorch, Transformers, datatrove or any other library. Forge runs the steps in order, on your machine or on a cloud GPU, and saves what each one returns. Mark a step with `cache="reuse"`, and later runs take its saved result until its code, inputs, parameters or packages change.

Forge does not train models or process data itself. Your code and your libraries do that.

## Install

Forge needs Python 3.11 or later on macOS or Linux. The base package depends only on Pydantic and PyYAML. The commands use [uv](https://docs.astral.sh/uv/).

```bash
uv venv --python 3.11 .venv
source .venv/bin/activate
uv pip install mivern-forge
forge --version
```

The extras `hub`, `pandas`, `sentence-transformers`, `modal` and `vast` add the integrations. The [installation guide](https://docs.mivern.ai/forge/getting-started/install) says what each one brings.

## A first pipeline

Save this as `core.py` and run `python core.py`:

```python
from pathlib import Path

from mivern_forge import Pipeline, Step


def add(left: int, right: int) -> int:
    return left + right


def double(value: int) -> int:
    return value * 2


if __name__ == "__main__":
    summed = Step("sum", add, inputs={"left": 2, "right": 3}, cache="reuse", replay_safe=True)
    doubled = Step(
        "doubled", double, inputs={"value": summed.output}, cache="reuse", replay_safe=True
    )
    result = Pipeline("standalone-core", [summed, doubled], base_dir=Path(__file__).parent).run(
        "./core-runs", run_id="first"
    )
    print(result["doubled"].value)
    print(result["doubled"].path)
```

The first run prints `10` and the folder of the saved result. Run it again and Forge checks the saved files and prints the same, without calling `add` or `double`.

In a real project, keep the steps in their own file. Forge counts all of the script that you start, so an edit to `double` here also runs `add` again. The [Python quickstart](https://docs.mivern.ai/forge/getting-started/quickstart-python) shows the layout.

## The same pipeline in YAML

Save `core.yaml` beside `core.py`:

```yaml
apiVersion: mivern.forge/v1
kind: Pipeline
name: standalone-core
steps:
  sum:
    operation: {python: ./core.py:add}
    inputs: {left: 2, right: 3}
    cache: reuse
    replay_safe: true
  doubled:
    operation: {python: ./core.py:double}
    inputs: {value: step://sum/result}
    cache: reuse
    replay_safe: true
```

```bash
forge plan core.yaml --workspace ./yaml-runs
forge run core.yaml --workspace ./yaml-runs --run-id first
```

`forge plan` shows what would run, and runs nothing. Forge imports the Python files that a pipeline names, so run only files that you trust.

## What you can do with it

- [Resume a run](https://docs.mivern.ai/forge/guides/resume-and-retry) after a crash or an interruption, without repeating the steps that finished.
- Train on a [local NVIDIA GPU](https://docs.mivern.ai/forge/guides/local-compute), [on Modal](https://docs.mivern.ai/forge/guides/run-on-modal) or [on Vast.ai](https://docs.mivern.ai/forge/guides/run-on-vast), with the same pipeline file.
- [Build a Modal image](https://docs.mivern.ai/forge/guides/build-a-modal-image) from a `uv.lock` file when an approved run needs it.
- [Save checkpoints](https://docs.mivern.ai/forge/guides/checkpoints) and go on from the last one after a crash or a timeout.
- [Fetch models and datasets](https://docs.mivern.ai/forge/guides/fetch-from-the-hub) from the Hugging Face Hub at a fixed commit.
- [Track local files](https://docs.mivern.ai/forge/guides/files-and-models#track-local-inputs) as verified artifacts so edits run dependent steps again.
- [Check a dataset](https://docs.mivern.ai/forge/guides/bind-a-dataset) before the training starts.
- [Compare and rank runs](https://docs.mivern.ai/forge/guides/compare-runs) on the same benchmark.
- [Fine-tune with LoRA and TRL](https://docs.mivern.ai/forge/guides/fine-tune-with-lora) on a laptop and score the saved adapter.
- [Sweep learning rates](https://docs.mivern.ai/forge/guides/compare-runs#sweep-learning-rates) and rank held-out scores with `forge compare`.
- [Log to Trackio or Weights & Biases](https://docs.mivern.ai/forge/guides/track-metrics) from inside a step.
- [Run from a Jupyter notebook](https://docs.mivern.ai/forge/guides/run-from-a-notebook) and read saved results in a cell.
- [Publish a model](https://docs.mivern.ai/forge/guides/post-train-and-publish) with its sources, licenses and scores on the card.

## Documentation

The documentation is at [docs.mivern.ai/forge](https://docs.mivern.ai/forge). The [roadmap](https://docs.mivern.ai/forge/roadmap) says what comes next.

See [CONTRIBUTING.md](https://github.com/MivernLabs/mivern-forge/blob/main/CONTRIBUTING.md) to work on Forge, [CHANGELOG.md](https://github.com/MivernLabs/mivern-forge/blob/main/CHANGELOG.md) for changes and [SECURITY.md](https://github.com/MivernLabs/mivern-forge/blob/main/SECURITY.md) to report a vulnerability. Forge is licensed under the [Apache License 2.0](https://github.com/MivernLabs/mivern-forge/blob/main/LICENSE).
