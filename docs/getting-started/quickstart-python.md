---
title: Quickstart with Python
description: Build and run a two-step Python pipeline and watch Forge reuse verified outputs across run IDs.
---

In this guide, you build and run a two-step Python pipeline that computes `(2 + 3) * 2`. You then run the same pipeline under a second run ID and watch Forge reuse the verified outputs without running the functions again.

This quickstart requires only the base Forge installation from [Installation](https://docs.mivern.ai/forge/getting-started/install).

## Step 1. Inspect the step functions

Forge tracks the source files of the Python functions you pass to a step. Put your step functions in a `.py` file, such as [`examples/getting-started/quickstart_steps.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/getting-started/quickstart_steps.py):

[`examples/getting-started/quickstart_steps.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/getting-started/quickstart_steps.py)
```python
def add(left: int, right: int) -> int:
    print("Running add")
    return left + right


def double(value: int) -> int:
    print("Running double")
    return value * 2
```

Each function uses explicit keyword-compatible parameters and returns a JSON-compatible value (`int`). The `print` calls show when a function body runs.

## Step 2. Build the pipeline script

Open [`examples/getting-started/quickstart.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/getting-started/quickstart.py). It connects `add` and `double` into a `Pipeline` and runs it twice:

[`examples/getting-started/quickstart.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/getting-started/quickstart.py)
```python
from pathlib import Path

from quickstart_steps import add, double

from mivern_forge import Pipeline, Step


def main() -> None:
    summed = Step("sum", add, inputs={"left": 2, "right": 3}, cache="reuse", replay_safe=True)
    doubled = Step(
        "doubled", double, inputs={"value": summed.output}, cache="reuse", replay_safe=True
    )
    pipeline = Pipeline("quickstart", [summed, doubled], base_dir=Path(__file__).parent)

    first = pipeline.run("python-runs", run_id="first")
    print("First run", first[doubled].value)

    second = pipeline.run("python-runs", run_id="second")
    print("Second run", second[doubled].value)


if __name__ == "__main__":
    main()
```

What each argument changes:

- `inputs={"left": 2, "right": 3}` binds literal arguments to `add`.
- `inputs={"value": summed.output}` passes the output of `sum` to `double`, so `sum` always runs before `doubled`.
- `cache="reuse"` lets Forge share verified outputs across run IDs in the same workspace. Without it, plain Python steps default to `cache="never"`.
- `replay_safe=True` allows Forge to rerun the step if an earlier attempt failed without verified outputs. Without it, plain Python steps default to `replay_safe=False`.
- `base_dir=Path(__file__).parent` anchors relative adapter paths to the script's folder instead of the current working directory.
- `"python-runs"` stores run state and outputs in `python-runs` instead of the default `.forge` workspace.
- `run_id="first"` and `run_id="second"` name two separate runs inside `python-runs` instead of using Forge's default generated run ID.
- `first[doubled].value` verifies the stored output on disk and decodes the JSON value (`10`).

## Step 3. Run the script

From the Forge package root with your virtual environment active, change into `examples/getting-started` and run `quickstart.py`. This script takes no command-line flags because `quickstart.py` passes its workspace and run IDs in Python:

```bash
cd examples/getting-started
python quickstart.py
```

On a fresh workspace, stdout prints:

```text
Running add
Running double
First run 10
Second run 10
```

Both `Running add` and `Running double` print once. During `first`, Forge runs both functions and saves their verified outputs inside `python-runs`. During `second`, Forge matches the code and inputs, verifies the saved outputs on disk, and returns `10` without calling `add` or `double` again.

If you run `python quickstart.py` again without deleting `python-runs`, Forge reattaches to both completed runs, verifies their saved outputs, and prints only:

```text
First run 10
Second run 10
```

Delete `python-runs` to start fresh.

## Learn more about workspace files and caching

Forge stores run state and verified outputs inside `python-runs`. Read these pages for the workspace layout and reuse rules:

- [Pipelines, steps, and runs](https://docs.mivern.ai/forge/concepts/pipelines-steps-runs) for the workspace directory layout.
- [Artifacts](https://docs.mivern.ai/forge/concepts/artifacts) for how Forge stores and verifies step outputs.
- [Identity](https://docs.mivern.ai/forge/concepts/identity) and [Reuse and recovery](https://docs.mivern.ai/forge/concepts/reuse-and-recovery) for how Forge decides what to reuse.

## Next steps

Run the same pipeline from YAML and the CLI in [Quickstart with YAML](https://docs.mivern.ai/forge/getting-started/quickstart-yaml), or move to a machine-learning workflow in [Train and evaluate a model](https://docs.mivern.ai/forge/getting-started/first-ml-pipeline).
