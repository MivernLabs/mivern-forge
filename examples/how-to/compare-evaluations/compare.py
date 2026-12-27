from __future__ import annotations

import argparse
from pathlib import Path

from mivern_forge import Evaluation, FileExport, Metric, Pipeline, Score, Step, current_task_context

ACCURACY = Metric("accuracy", version="1", higher_is_better=True)
ERRORS = Metric("errors", version="1", higher_is_better=False)


def benchmark() -> FileExport:
    path = current_task_context().workdir / "benchmark.csv"
    path.write_text("2,0\n4,0\n5,1\n6,1\n", encoding="utf-8")
    return FileExport(path)


def evaluate(benchmark_file: Path, threshold: int) -> Evaluation:
    rows = [line.split(",") for line in benchmark_file.read_text(encoding="utf-8").splitlines()]
    total = len(rows)
    errors = sum(int(int(feature) >= threshold) != int(label) for feature, label in rows)
    return Evaluation(
        benchmark="benchmark_file",
        settings={"averaging": "per_row"},
        scores=[
            Score(ACCURACY, (total - errors) / total, evaluated=total, expected=total),
            Score(ERRORS, errors, evaluated=total, expected=total),
        ],
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("run_id")
    parser.add_argument("threshold", type=int, nargs="+")
    parser.add_argument("--workspace", type=Path, default=Path(".forge"))
    args = parser.parse_args()

    data = Step("benchmark", benchmark)
    if len(args.threshold) == 1:
        scores = Step(
            "evaluate", evaluate, {"benchmark_file": data.output, "threshold": args.threshold[0]}
        )
    else:
        scores = Step(
            "evaluate",
            evaluate,
            {"benchmark_file": data.output},
            each={"threshold": args.threshold},
            replay_safe=True,
        )
    pipeline = Pipeline(
        "compare-evaluations", [data, scores], base_dir=Path(__file__).resolve().parent
    )
    pipeline.run(args.workspace, run_id=args.run_id)


if __name__ == "__main__":
    main()
