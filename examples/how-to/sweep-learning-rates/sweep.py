from math import fsum
from pathlib import Path

from mivern_forge import Evaluation, FileExport, Metric, Pipeline, Score, Step, current_task_context

MSE = Metric("mean_squared_error", version="1", higher_is_better=False)


def write_benchmark() -> FileExport:
    path = current_task_context().workdir / "held-out.csv"
    path.write_text("0.25,0.5\n0.75,1.5\n1.25,2.5\n", encoding="utf-8")
    return FileExport(path)


def fit_and_score(benchmark: Path, learning_rate: float) -> Evaluation:
    training = [(0.5, 1.1), (1.0, 1.9), (1.5, 3.1)]
    weight = 0.0
    for _ in range(8):
        gradient = fsum(2 * x * (weight * x - y) for x, y in training) / len(training)
        weight -= learning_rate * gradient

    rows = [line.split(",") for line in benchmark.read_text(encoding="utf-8").splitlines()]
    errors = [(weight * float(x) - float(y)) ** 2 for x, y in rows]
    count = len(errors)
    return Evaluation(
        benchmark="benchmark",
        settings={"averaging": "per_row"},
        scores=[Score(MSE, fsum(errors) / count, evaluated=count, expected=count)],
    )


if __name__ == "__main__":
    benchmark = Step("benchmark", write_benchmark)
    trials = Step(
        "trials",
        fit_and_score,
        {"benchmark": benchmark.output},
        each={"learning_rate": [0.05, 0.2, 0.8]},
        replay_safe=True,
    )
    pipeline = Pipeline("sweep-learning-rates", [benchmark, trials], base_dir=Path(__file__).parent)
    pipeline.run(".forge", run_id="rates")
