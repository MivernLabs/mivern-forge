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
