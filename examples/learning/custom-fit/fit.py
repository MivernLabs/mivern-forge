from pathlib import Path

from learning_ops import learning_operations

from mivern_forge import Pipeline, Step
from mivern_forge.pipeline.learning import EvaluationReport


def targets(values: list[int]) -> list[int]:
    return values


def main() -> None:
    root = Path(__file__).parent
    trainer, evaluator, registry = learning_operations(root)
    train_rows = Step("train_rows", targets, inputs={"values": [2, 4, 6]})
    benchmark = Step("benchmark", targets, inputs={"values": [2, 4]})
    fitted = Step(
        "fit",
        trainer,
        inputs={"dataset": train_rows.output},
        params={"model": "model.yaml", "recipe": "recipe.yaml"},
    )
    scored = Step(
        "score",
        evaluator,
        inputs={"model": fitted.output, "benchmark": benchmark.output},
        params={"protocol": "protocol.yaml"},
    )
    pipeline = Pipeline(
        "fit-a-constant",
        [train_rows, benchmark, fitted, scored],
        base_dir=root,
        registry=registry,
    )
    result = pipeline.run("fit-runs")
    report = EvaluationReport.model_validate_json(
        (result[scored].path / "report.json").read_bytes()
    )
    print(report.model_dump_json())


if __name__ == "__main__":
    main()
