---
title: Mivern Forge
description: Run machine-learning pipelines on your own machine, on Modal or on Vast.ai, and reuse the results of the steps that you mark.
---

Forge runs machine-learning pipelines. You write each step as a Python function, with PyTorch, Transformers, datatrove or any other library. Forge runs the steps in order, on your machine or on a cloud GPU, and saves what each one returns.

You change one line in the evaluation script. The dataset and the trained model are still right, so there is no reason to build them again. Forge sees which code, inputs, parameters and packages each step used. For steps that you mark with `cache="reuse"`, it runs only what changed and takes the rest from earlier runs.

Forge does not train models or process data itself. Your code and your libraries do that.

## A two-step pipeline

Save this script as `pipeline.py` and run `python pipeline.py`:

```python
from pathlib import Path

from mivern_forge import Pipeline, Step


def add(left: int, right: int) -> int:
    return left + right


def double(value: int) -> int:
    return value * 2


summed = Step("sum", add, inputs={"left": 2, "right": 3}, cache="reuse")
doubled = Step("doubled", double, inputs={"value": summed.output}, cache="reuse")
pipeline = Pipeline("demo", [summed, doubled], base_dir=Path(__file__).parent)

result = pipeline.run("runs")
print(result["doubled"].value)  # 10
```

`summed.output` connects the two steps. Both results are now in the `runs` folder. Run the script again and Forge checks the saved files and prints the same number, without calling `add` or `double`.

The [Python quickstart](https://docs.mivern.ai/forge/getting-started/quickstart-python) goes on from here. It moves the steps to their own file, so that an edit to one step runs only that step again.

## What you can do with Forge

- [Resume a run](https://docs.mivern.ai/forge/guides/resume-and-retry) after a crash or an interruption, without repeating the steps that finished.
- [Train on a local GPU](https://docs.mivern.ai/forge/guides/local-compute), [on Modal](https://docs.mivern.ai/forge/guides/run-on-modal) or [on Vast.ai](https://docs.mivern.ai/forge/guides/run-on-vast), with the same pipeline file.
- [Build a Modal image](https://docs.mivern.ai/forge/guides/build-a-modal-image) from a `uv.lock` file when an approved run needs it.
- [Save checkpoints](https://docs.mivern.ai/forge/guides/checkpoints) and go on from the last one after a crash or a timeout.
- [Track local files](https://docs.mivern.ai/forge/guides/files-and-models#track-local-inputs) as verified artifacts so edits run dependent steps again.
- [Check a dataset](https://docs.mivern.ai/forge/guides/bind-a-dataset) before the training starts, not three hours into it.
- [Compare and rank runs](https://docs.mivern.ai/forge/guides/compare-runs) using verified benchmark scores.
- [Fine-tune with LoRA and TRL](https://docs.mivern.ai/forge/guides/fine-tune-with-lora) on a laptop and score the saved adapter.
- [Sweep learning rates](https://docs.mivern.ai/forge/guides/compare-runs#sweep-learning-rates) and rank held-out scores with `forge compare`.
- [Log to Trackio or Weights & Biases](https://docs.mivern.ai/forge/guides/track-metrics) from inside a step.
- [Run from a Jupyter notebook](https://docs.mivern.ai/forge/guides/run-from-a-notebook) and read saved results in a cell.
- [Publish a model](https://docs.mivern.ai/forge/guides/post-train-and-publish) to the Hugging Face Hub with its sources, licenses and scores on the card.

## Where to go next

Start with the [installation](https://docs.mivern.ai/forge/getting-started/install) and the quickstart. The [first ML pipeline](https://docs.mivern.ai/forge/getting-started/first-ml-pipeline) then trains and evaluates a small embedding model on your CPU.

To learn how Forge decides what to run, read [Pipelines, steps and runs](https://docs.mivern.ai/forge/concepts/pipelines-steps-runs) and [Identity](https://docs.mivern.ai/forge/concepts/identity). For details, there is a reference for the [command line](https://docs.mivern.ai/forge/reference/cli), the [Python API](https://docs.mivern.ai/forge/reference/python) and the [YAML format](https://docs.mivern.ai/forge/reference/yaml-schema).

Forge is at version 0.4.0. It runs on macOS and Linux and installs from PyPI. The [roadmap](https://docs.mivern.ai/forge/roadmap) says what comes next.
