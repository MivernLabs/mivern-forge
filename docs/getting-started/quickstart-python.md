---
title: Quickstart with Python
description: Build a two-step pipeline in Python, change one step and watch Forge run only that step again.
---

You build a pipeline with two steps that computes `(2 + 3) * 2`. Then you run it three times. The second run does no work, and the third repeats only the step that you edited.

You need the base package from [Install Forge](https://docs.mivern.ai/forge/getting-started/install) and an empty folder.

## Write the steps

A step is a Python function with type annotations. Save these two as `quickstart_steps.py`:

[`examples/getting-started/quickstart_steps.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/getting-started/quickstart_steps.py)
```python
def add(left: int, right: int) -> int:
    print("Running add")
    return left + right


def double(value: int) -> int:
    print("Running double")
    return value * 2
```

The `print` calls show when a function really runs.

## Connect them

Save the pipeline as `quickstart.py` in the same folder:

[`examples/getting-started/quickstart.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/getting-started/quickstart.py)
```python
import sys
from pathlib import Path

from quickstart_steps import add, double

from mivern_forge import Pipeline, Step


def main() -> None:
    summed = Step("sum", add, inputs={"left": 2, "right": 3}, cache="reuse", replay_safe=True)
    doubled = Step(
        "doubled", double, inputs={"value": summed.output}, cache="reuse", replay_safe=True
    )
    pipeline = Pipeline("quickstart", [summed, doubled], base_dir=Path(__file__).parent)

    result = pipeline.run("python-runs", run_id=sys.argv[1])
    print("Result", result[doubled].value)


if __name__ == "__main__":
    main()
```

- `inputs={"value": summed.output}` gives the result of `sum` to `doubled`. Forge therefore runs `sum` first.
- `cache="reuse"` lets a later run take the saved result. Without it, a step runs again in each new run.
- `replay_safe=True` says that the function may run twice without harm. Forge can then repeat it by itself after a failure.
- `"python-runs"` is the workspace, the folder in which Forge saves results and the state of each run.

## Run it

The script takes the name of the run from the command line:

```bash
python quickstart.py first
```

```text
Running add
Running double
Result 10
```

Both functions ran. Now start a second run:

```bash
python quickstart.py second
```

```text
Result 10
```

Neither function ran. Forge found the saved results of `first`, checked the files and used them.

## Change one step

Open `quickstart_steps.py` and change `value * 2` to `value * 3`. Then start a third run:

```bash
python quickstart.py third
```

```text
Running double
Result 15
```

Only `double` ran. The code of `add` and its inputs are the same as before, so its result still holds. In a real pipeline, `add` could be the training that took all night.

Each run needs a new name after a change. If you use `first` again now, Forge stops, because a run ID always belongs to one version of the pipeline.

Keep your steps in their own file, as here. If they are in the script that you start, an edit to one of them makes Forge run all of them again. [Identity](https://docs.mivern.ai/forge/concepts/identity) explains what counts as a change.

## Next steps

Change `value * 3` back to `value * 2` and go on with the [YAML quickstart](https://docs.mivern.ai/forge/getting-started/quickstart-yaml). It uses the same steps from the command line. Or go to the [first ML pipeline](https://docs.mivern.ai/forge/getting-started/first-ml-pipeline), which trains a small embedding model.
