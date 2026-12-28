---
title: Pass files and models between steps
description: Export files, directories and trained models from Python steps and raise publication limits when needed.
---

A step that writes predictions, shards, or model weights cannot return them as a small JSON value. If you return a plain `Path`, Forge stores only the path string and does not track the file. Return `FileExport`, `DirectoryExport`, or `ModelExport` instead so Forge saves the bytes and verifies them before the next step reads them.

## Pass a file and a directory

From your [copy of the repository](https://docs.mivern.ai/forge/getting-started/install#get-the-examples), copy `examples/how-to/pass-files-between-steps` to a working folder and run the commands in this section from there.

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

Run the script:

```bash
python pass_files.py
```

```text
file directory
{'label-0.jsonl': 3, 'label-1.jsonl': 2}
```

The exported file keeps its filename. Read the file itself through `result[predictions].value.path`.

You can run the same three steps from YAML:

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

Output (timestamps and run ID vary):

```text
forge: 19:46:34 Run run-a1bd4d7d9c4b56f88d4f4dc1-81225168 of pipeline pass-files, 3 steps
forge: 19:46:34 · predictions  started   in this process
forge: 19:46:34 ✓ predictions  done      in 0.03s
forge: 19:46:34 · groups       started   in this process
forge: 19:46:35 ✓ groups       done      in 0.10s
forge: 19:46:35 · counts       started   in this process
forge: 19:46:35 ✓ counts       done      in 0.08s
forge: 19:46:35 ✓ Run run-a1bd4d7d9c4b56f88d4f4dc1-81225168 succeeded in 0.25s, 3 steps done

Results of the last steps
  counts  result  yaml-runs/artifacts/attempts/ab9b44e1f4184d8494f414d56b3a31c0/result
→ forge show run-a1bd4d7d9c4b56f88d4f4dc1-81225168 --workspace yaml-runs
```

## Export a model directory

From your [copy of the repository](https://docs.mivern.ai/forge/getting-started/install#get-the-examples), copy `examples/how-to/publish-step-files` to a working folder and run the commands below from there.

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

Run the script:

```bash
python publish.py
```

```text
model
weight=3
```

Forge saves only the folder you pass to `ModelExport`. Scratch files elsewhere in `context.workdir` stay out of the artifact.

Calling `context.log(...)` records a log message for `forge logs`. In a step without `compute`, calling `context.check_cancelled()` stops the step cleanly after a cancel request.

If you run `python publish.py --empty`, the script stops with `ValueError: Model export is empty`. The failed attempt saves no new artifact, and any earlier saved artifact in `model-runs` stays intact.

## Track local inputs

Use `files.read` to turn an existing local file into a tracked file. In the `pass-files-between-steps` example folder, `read_files.yaml` reads `predictions.jsonl` and passes a verified `Path` to `group_by_label`.

[`examples/how-to/pass-files-between-steps/read_files.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/pass-files-between-steps/read_files.yaml)
```yaml
apiVersion: mivern.forge/v1
kind: Pipeline
name: read-files
adapters: {files: {type: files}}
steps:
  predictions:
    operation: files.read
    inputs: {path: predictions.jsonl}
  groups:
    operation: {python: ./pass_files.py:group_by_label}
    inputs: {predictions: step://predictions/result}
    cache: reuse
  counts:
    operation: {python: ./pass_files.py:count_rows}
    inputs: {groups: step://groups/result}
    cache: reuse
```

```bash
forge run read_files.yaml --workspace tracked-runs --run-id tracked
forge run read_files.yaml --workspace tracked-runs --run-id unchanged
printf '%s\n' '{"id": 3, "label": 1}' >> predictions.jsonl
forge run read_files.yaml --workspace tracked-runs --run-id edited
```

Summary lines from the three runs:

```text
forge: 09:29:20Z ✓ Run tracked succeeded in 0.06s, 3 steps done
forge: 09:29:21Z ✓ Run unchanged succeeded in 0.01s, 3 steps reused
forge: 09:29:21Z ✓ Run edited succeeded in 0.05s, 3 steps done
```

Use `files.read_folder` to track a whole folder. Forge hashes the relative names and bytes of the tracked files during planning. The read step checks the digest as it copies each tracked file and stores the saved result in the workspace. A later step can read that saved result in this process, in a local compute process, or on Modal or Vast.ai. Leave `compute` off the read step so Forge copies files from your machine.

Forge records the path as you wrote it, including an absolute path, a path above the pipeline folder, or one set with `--set`. See it in [`forge compare`](https://docs.mivern.ai/forge/reference/cli/compare) and [`forge explain`](https://docs.mivern.ai/forge/reference/cli/explain). The saved path is local run metadata. The file name and bytes, or the names and bytes inside a folder, still decide reuse.

If the input folder contains the workspace, pass a subfolder or move the workspace outside the input folder with `--workspace` (`workspace` in Python).

The same export limits apply during planning and copying. To raise them, set `limits` on the read step in YAML or pass `ArtifactLimits` to `Step` in Python. For large datasets, see [pinned Parquet shards](https://docs.mivern.ai/forge/guides/bind-a-dataset) and [fetching from the Hub](https://docs.mivern.ai/forge/guides/fetch-from-the-hub).

## Rules for file exports

| Export type | Return value | Downstream type | Default cap |
| --- | --- | --- | --- |
| Single file | `FileExport(path)` | `Path` or `FileExport` | 512 MiB, 1 file |
| Directory | `DirectoryExport(dir)` | `Path` or `DirectoryExport` | 512 MiB, 4,096 files |
| Model folder | `ModelExport(dir)` | `Path` or `ModelExport` | 512 MiB, 4,096 files |

Follow these rules in every step that writes or reads files:

- Write output inside `current_task_context().workdir` and close every file before returning.
- Annotate the return type with the export class alone. Forge refuses forms such as `ModelExport | None` and `list[FileExport]`. Returning a plain `Path` stores text, not the file.
- Exported directories need at least one ordinary file and no symlinks. Forge checks bytes, not model formats.
- Forge keeps each file's contents and relative path, not empty subfolders or the executable bit. Run an exported script through its interpreter, such as `bash run.sh`.
- Never edit a path you receive. Stored files are read-only, and Forge fails the step if an input changes. Copy files with `shutil.copyfile` into `workdir` before editing.

## Raise a size limit and resume

From your `pass-files-between-steps` folder, force a limit failure:

```bash
rm -rf file-runs
python pass_files.py --max-bytes 10
```

```text
ValueError: File export exceeds 10 bytes; raise max_bytes in limits
```

Limits do not change the plan key. Raise the limit and resume the same run when `replay_safe=True`:

```bash
python pass_files.py --resume
```

```text
file directory
{'label-0.jsonl': 3, 'label-1.jsonl': 2}
```

See [Artifacts](https://docs.mivern.ai/forge/concepts/artifacts) for verification details, [Limits](https://docs.mivern.ai/forge/reference/limits) for all bounds, and [Troubleshoot Forge](https://docs.mivern.ai/forge/troubleshooting) for export errors.
