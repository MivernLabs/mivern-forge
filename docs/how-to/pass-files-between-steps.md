# Pass files between steps

Use this guide when a step writes a data file or a directory, such as JSONL rows, tokenized data, images or predictions, and a later step reads it. For model files, see [Publish files from a step](publish-step-files.md).

## Prerequisites

- Install the base Forge package by following [Installation](../getting-started/installation.md).
- Run the commands below from `examples/how-to/pass-files-between-steps` with your virtual environment active.

## Step 1. Write the steps

Open [`examples/how-to/pass-files-between-steps/pass_files.py`](../../examples/how-to/pass-files-between-steps/pass_files.py):

```python title="examples/how-to/pass-files-between-steps/pass_files.py"
import argparse
import json
from pathlib import Path

from mivern_forge import ArtifactLimits, DirectoryExport, FileExport, Pipeline, Step
from mivern_forge.adapters.base import current_task_context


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

Open [`examples/how-to/pass-files-between-steps/pass_files.yaml`](../../examples/how-to/pass-files-between-steps/pass_files.yaml):

```yaml title="examples/how-to/pass-files-between-steps/pass_files.yaml"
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

- [Artifacts](../concepts/artifacts.md)
- [Limits](../reference/limits.md)
- [YAML schema reference](../reference/yaml-schema.md)
