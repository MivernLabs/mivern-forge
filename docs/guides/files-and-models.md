---
title: Pass files and models between steps
description: Export files, directories and trained models from Python steps and raise publication limits when needed.
---

Use this guide when a step writes a data file or a directory, such as JSONL rows, tokenized data, images or predictions, and a later step reads it. For model files, see [Publish files from a step](https://docs.mivern.ai/forge/guides/files-and-models).

## Prerequisites

- Install the base Forge package by following [Installation](https://docs.mivern.ai/forge/getting-started/install).
- Run the commands below from `examples/how-to/pass-files-between-steps` with your virtual environment active.

## Step 1. Write the steps

Open [`examples/how-to/pass-files-between-steps/pass_files.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/pass-files-between-steps/pass_files.py):

[`examples/how-to/pass-files-between-steps/pass_files.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/pass-files-between-steps/pass_files.py)
```python
import argparse
import json
from pathlib import Path

from mivern_forge import (
    ArtifactLimits,
    DirectoryExport,
    FileExport,
    Pipeline,
    Step,
    current_task_context,
)


def write_predictions(count: int) -> FileExport:
    path = current_task_context().workdir / "predictions.jsonl"
    with path.open("w", encoding="utf-8") as output:
        for index in range(count):
            output.write(json.dumps({"id": index, "label": index % 2}) + "\n")
    return FileExport(path)


def group_by_label(predictions: Path) -> DirectoryExport:
    root = current_task_context().workdir / "groups"
    root.mkdir()
    with predictions.open(encoding="utf-8") as lines:
        for line in lines:
            label = json.loads(line)["label"]
            with (root / f"label-{label}.jsonl").open("a", encoding="utf-8") as output:
                output.write(line)
    return DirectoryExport(root)


def count_rows(groups: Path) -> dict[str, int]:
    return {
        path.name: len(path.read_text(encoding="utf-8").splitlines())
        for path in sorted(groups.iterdir())
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--max-bytes", type=int, default=2 * 1024**3)
    parser.add_argument("--resume", action="store_true")
    args = parser.parse_args()
    predictions = Step(
        "predictions",
        write_predictions,
        inputs={"count": 5},
        replay_safe=True,
        limits=ArtifactLimits(max_bytes=args.max_bytes),
    )
    groups = Step("groups", group_by_label, inputs={"predictions": predictions.output})
    counts = Step("counts", count_rows, inputs={"groups": groups.output})
    pipeline = Pipeline("pass-files", [predictions, groups, counts], base_dir=Path(__file__).parent)
    result = pipeline.run("file-runs", resume=args.resume)
    print(result[predictions].ref.kind, result[groups].ref.kind)
    print(result[counts].value)


if __name__ == "__main__":
    main()
```

Follow these rules in your step functions:

1. Write output under `current_task_context().workdir`, and close every file before you return.
2. Annotate the return type as `FileExport` or `DirectoryExport`, and return that class around the path.
3. Annotate the reading parameter as `Path`. Forge verifies the artifact and passes the path of the file or directory.
4. Do not write to a path that you receive. The stored files are read-only, and Forge fails the step if its inputs changed. To edit a file, copy it to the work directory with `shutil.copyfile`, which leaves the read-only mode behind. `shutil.copytree` does the same with `copy_function=shutil.copyfile`.

A plain `Path` return annotation does not store the file. Forge stores the path text as a JSON value.

## Step 2. Run the pipeline

```bash
python pass_files.py
```

The script prints the two artifact kinds and the row counts:

```text
file directory
{'label-0.jsonl': 3, 'label-1.jsonl': 2}
```

The file keeps its name. `result[predictions].path` is the verified directory that holds `predictions.jsonl`, and `result[predictions].value.path` is the file itself.

## Step 3. Raise a limit and resume

A file, directory or model output may hold 512 MiB and 4,096 files by default. The example raises the byte limit of `predictions` to 2 GiB with `ArtifactLimits`. To see a refusal, set a limit that is too small:

```bash
rm -rf file-runs
python pass_files.py --max-bytes 10
```

The command exits with status `1`, commits no artifact, and prints:

```text
ValueError: File export exceeds 10 bytes; raise max_bytes in limits
```

Limits are not part of the plan key, so you can raise the limit and continue the same run. The step runs again, which it permits with `replay_safe=True`:

```bash
python pass_files.py --resume
```

## Run the same steps from YAML

Open [`examples/how-to/pass-files-between-steps/pass_files.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/pass-files-between-steps/pass_files.yaml):

[`examples/how-to/pass-files-between-steps/pass_files.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/pass-files-between-steps/pass_files.yaml)
```yaml
apiVersion: mivern.forge/v1
kind: Pipeline
name: pass-files
steps:
  predictions:
    operation: {python: ./pass_files.py:write_predictions}
    inputs: {count: 5}
    limits: {max_bytes: 2147483648, max_files: 1}
  groups:
    operation: {python: ./pass_files.py:group_by_label}
    inputs: {predictions: step://predictions/result}
  counts:
    operation: {python: ./pass_files.py:count_rows}
    inputs: {groups: step://groups/result}
```

```bash
forge run pass_files.yaml --workspace yaml-runs
```

## Related pages

- [Artifacts](https://docs.mivern.ai/forge/concepts/artifacts)
- [Limits](https://docs.mivern.ai/forge/reference/limits)
- [YAML schema reference](https://docs.mivern.ai/forge/reference/yaml-schema)

## Publish model files from a step

Use this guide when a Python step produces a directory of model files instead of a JSON value. It shows how to acquire the active `TaskContext`, write files into a private child directory, and return a `ModelExport` so Forge inventories and verifies the files.

For a data file or a directory that is not a model, see [Pass files between steps](https://docs.mivern.ai/forge/guides/files-and-models).

### Prerequisites

- Install the base Forge package by following [Installation](https://docs.mivern.ai/forge/getting-started/install).
- Put your step function in an inspectable `.py` source file with named, keyword-compatible parameters.
- Run the commands below from `examples/how-to/publish-step-files` with your virtual environment active.

### Step 1. Write the export step and pipeline

Open [`examples/how-to/publish-step-files/publish.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/publish-step-files/publish.py):

[`examples/how-to/publish-step-files/publish.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/publish-step-files/publish.py)
```python
import argparse
from pathlib import Path

from mivern_forge import ModelExport, Pipeline, Step, current_task_context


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

1. Import `Pipeline`, `Step`, `ModelExport` and `current_task_context` from `mivern_forge`.
2. Annotate the step function's return type as `ModelExport`.
3. Call `current_task_context()` inside the step to access `workdir`, `log`, and `check_cancelled`.
4. Create a child directory inside `context.workdir`.
5. Write and close your model files inside that child directory.
7. Call `context.check_cancelled()` at safe boundaries.
8. Call `context.log(message)` for status updates.
9. Return `ModelExport(export)` so Forge inventories and verifies the files during publication.

Forge commits only the directory passed to `ModelExport`. Forge leaves files written elsewhere in scratch out of the model payload. The exported directory must be a private child directory under `context.workdir` with at least 1 ordinary file, no symlinks, and by default at most 4,096 files, 8,192 filesystem entries, and 512 MiB total. [Raise the limits](https://docs.mivern.ai/forge/reference/limits#raise-a-limit) on the step for a larger model. Forge checks the file inventory, not the model format. Check the format in your step before you return the `ModelExport`.

### Step 2. Run the pipeline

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

See [common errors](https://docs.mivern.ai/forge/troubleshooting#publish-files-from-a-step-errors).

### Limits

See [Limits](https://docs.mivern.ai/forge/reference/limits) for all model export, artifact, and codec bounds.

### Related pages

- [Post-train a model and publish it](https://docs.mivern.ai/forge/guides/post-train-and-publish)
- [Pass files between steps](https://docs.mivern.ai/forge/guides/files-and-models)
- [Artifacts](https://docs.mivern.ai/forge/concepts/artifacts)
- [Python API reference](https://docs.mivern.ai/forge/reference/python)
- [Limits](https://docs.mivern.ai/forge/reference/limits)
