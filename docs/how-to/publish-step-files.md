# Publish files from a step

Use this guide when a Python step produces a directory of model files instead of a JSON value. It shows how to acquire the active `TaskContext`, write files into a private child directory, and return a `ModelExport` so Forge inventories and verifies the files.

For a data file or a directory that is not a model, see [Pass files between steps](pass-files-between-steps.md).

## Prerequisites

- Install the base Forge package by following [Installation](../getting-started/installation.md).
- Put your step function in an inspectable `.py` source file with named, keyword-compatible parameters.
- Run the commands below from `examples/how-to/publish-step-files` with your virtual environment active.

## Step 1. Write the export step and pipeline

Open [`examples/how-to/publish-step-files/publish.py`](../../examples/how-to/publish-step-files/publish.py):

```python title="examples/how-to/publish-step-files/publish.py"
import argparse
from pathlib import Path

from mivern_forge import Pipeline, Step
from mivern_forge.adapters.base import ModelExport, current_task_context


def export_model(*, empty: bool = False) -> ModelExport:
    context = current_task_context()
    context.check_cancelled()
    export = context.workdir / "model"
    export.mkdir()

    if not empty:
        (export / "weights.txt").write_text("weight=3\n", encoding="utf-8")
    context.log("Prepared the model export")
    context.check_cancelled()
    return ModelExport(export)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--empty", action="store_true")
    args = parser.parse_args()
    step = Step("model", export_model, inputs={"empty": args.empty})
    result = Pipeline("publish-model", [step], base_dir=Path(__file__).parent).run("model-runs")
    print(result[step].ref.kind)
    print((result[step].path / "weights.txt").read_text(encoding="utf-8").strip())


if __name__ == "__main__":
    main()
```

Follow these rules in your step function:

1. Import `Pipeline` and `Step` from `mivern_forge`.
2. Import `ModelExport` and `current_task_context` from `mivern_forge.adapters.base`.
3. Annotate the step function's return type as `ModelExport`.
4. Call `current_task_context()` inside the step to access `workdir`, `log`, and `check_cancelled`.
5. Create a child directory inside `context.workdir`.
6. Write and close your model files inside that child directory.
7. Call `context.check_cancelled()` at safe boundaries.
8. Call `context.log(message)` for status updates.
9. Return `ModelExport(export)` so Forge inventories and verifies the files during publication.

Forge commits only the directory passed to `ModelExport`. Forge leaves files written elsewhere in scratch out of the model payload. The exported directory must be a private child directory under `context.workdir` with at least 1 ordinary file, no symlinks, and by default at most 4,096 files, 8,192 filesystem entries, and 512 MiB total. [Raise the limits](../reference/limits.md#raise-a-limit) on the step for a larger model. Forge checks the file inventory, not the model format. Check the format in your step before you return the `ModelExport`.

## Step 2. Run the pipeline

Run `publish.py` from `examples/how-to/publish-step-files`:

```bash
python publish.py
```

The script prints the artifact kind and the contents of `weights.txt`:

```text
model
weight=3
```

After the run succeeds, Forge leaves verified records in `model-runs`:

- `result[step].path` points to the verified payload directory, where `weights.txt` is the sole file.
- `model-runs/artifacts/attempts/<attempt-id>/result/artifact.json` records contract `mivern.forge.model/v1` and lists `weights.txt` in `payloads`.
- `model-runs/control.sqlite` stores the `log` event `Prepared the model export` for step `model`.

## Common errors

If you edit `publish.py` to test an error below, work in a fresh copy of `examples/how-to/publish-step-files` or undo the edit before the next check.

### Empty model export directory

Running with an empty export directory fails before publication:

```bash
python publish.py --empty
```

The command exits with status `1`, prints `ValueError: Model export is empty`, and commits no artifact under `model-runs/artifacts/`. Write and close at least one ordinary file in the export directory before returning `ModelExport`.

### Calling the step outside a Forge task

Calling `export_model()` directly outside a Forge pipeline fails when it requests the active task context:

```bash
python -c 'from publish import export_model; export_model()'
```

The command exits with status `1` and prints `ValueError: This adapter operation must run inside a Forge task`. Execute steps that call `current_task_context()` through `Pipeline.run()` or `forge run`.

### Returning a directory outside the task workdir

Returning `context.workdir` itself or a path outside `context.workdir` raises `Model export must be a private directory under the task workdir`. Create a dedicated child directory inside `context.workdir` for the model files.

## Limits

See [Limits](../reference/limits.md) for all model export, artifact, and codec bounds.

## Related pages

- [Post-train a model and publish it](post-train-and-publish.md)
- [Pass files between steps](pass-files-between-steps.md)
- [Artifacts](../concepts/artifacts.md)
- [Python API reference](../reference/python-api.md)
- [Limits](../reference/limits.md)
