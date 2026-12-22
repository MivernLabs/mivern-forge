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
