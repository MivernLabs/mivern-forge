# Quickstart with Python

In this guide, you build and run a two-step Python pipeline that computes `(2 + 3) * 2`. You then run the same pipeline under a second run ID and watch Forge reuse the verified outputs without running the functions again.

This quickstart requires only the base Forge installation from [Installation](installation.md).

## Step 1. Inspect the step functions

Forge hashes the source files of the Python functions you pass to a step. Put your step functions in a normal `.py` file, such as [`examples/getting-started/quickstart_steps.py`](../../examples/getting-started/quickstart_steps.py):

```python title="examples/getting-started/quickstart_steps.py"
def add(left: int, right: int) -> int:
    print("Running add")
    return left + right


def double(value: int) -> int:
    print("Running double")
    return value * 2
```

Each function uses explicit keyword-compatible parameters and returns a JSON-compatible value (`int`). The `print` calls show when a function body actually runs.

## Step 2. Build the pipeline script

Now look at [`examples/getting-started/quickstart.py`](../../examples/getting-started/quickstart.py), which connects `add` and `double` into a `Pipeline` and runs it twice:

```python title="examples/getting-started/quickstart.py"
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

Here is what each line does:

1. `Step("sum", add, ...)` binds literal inputs `left=2` and `right=3` to `add`. Setting `cache="reuse"` lets Forge share verified outputs across run IDs in the same workspace. Setting `replay_safe=True` permits Forge to rerun the step if an earlier attempt failed without verified outputs.
2. `Step("doubled", double, inputs={"value": summed.output}, ...)` passes `summed.output` as the `value` argument to `double`. That reference creates a data dependency so `sum` always runs before `doubled`.
3. `Pipeline("quickstart", [summed, doubled], base_dir=Path(__file__).parent)` assembles the graph and sets the declaring base directory to the script's folder.
4. `pipeline.run("python-runs", run_id="first")` runs the pipeline and writes state and artifacts into the local `python-runs` workspace.
5. `first[doubled].value` verifies the artifact manifest and payload digest on disk, then decodes the JSON value (`10`).
6. `pipeline.run("python-runs", run_id="second")` executes the same plan under a new run ID in the same workspace.

## Step 3. Run the script

From the Forge package root, with your virtual environment active, change to `examples/getting-started` and run `quickstart.py`:

```bash
cd examples/getting-started
python quickstart.py
```

On a fresh workspace, you see:

```text
Running add
Running double
First run 10
Second run 10
```

Both `Running add` and `Running double` appear only once. During the `"first"` run, Forge executes both functions, writes their outputs as verified artifacts under `python-runs/artifacts/`, and records them in `python-runs/control.sqlite`. During the `"second"` run, Forge computes the same task keys, verifies the stored artifacts on disk, and returns `10` without calling `add` or `double` again.

If you run `python quickstart.py` a second time without deleting `python-runs`, Forge reattaches to both `"first"` and `"second"` runs, verifies their stored outputs, and prints only:

```text
First run 10
Second run 10
```

Delete `python-runs` to start fresh.

## What is inside the workspace

After the run, `python-runs` contains:

- `control.sqlite` for run records, task states, attempts, shared cache entries, and events.
- `controller.lock` to prevent two local controllers from modifying the workspace at the same time.
- `work/<attempt-id>/` for task working directories.
- `artifacts/attempts/<attempt-id>/result/artifact.json` and `payload/` for each step's verified output.

## Next steps

Run the exact same pipeline from YAML with the CLI in [Quickstart with YAML](quickstart-yaml.md), or move straight to a machine-learning workflow in [Train and evaluate a model](tutorial-train-and-evaluate.md).
