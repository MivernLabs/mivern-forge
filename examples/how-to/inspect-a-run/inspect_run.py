import json
from pathlib import Path

from mivern_forge import Pipeline, PipelineResult, Step


def summarize() -> dict[str, int]:
    return {"rows": 3}


def show_result(result: PipelineResult) -> None:
    summary = result["summary"]
    print(f"{result.run_id} {result.status}")
    print(json.dumps(summary.value, sort_keys=True))
    print(summary.path.name)
    print(json.dumps(result.as_dict(), sort_keys=True))


def main() -> None:
    step = Step("summary", summarize)
    pipeline = Pipeline("inspect-output", [step], base_dir=Path(__file__).parent)
    show_result(pipeline.run("inspect-runs", run_id="first"))


if __name__ == "__main__":
    main()
