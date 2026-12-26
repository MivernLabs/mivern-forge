import sys
from pathlib import Path

from quickstart_steps import add, double

from mivern_forge import Pipeline, Step


def main() -> None:
    summed = Step("sum", add, inputs={"left": 2, "right": 3}, cache="reuse", replay_safe=True)
    doubled = Step(
        "doubled", double, inputs={"value": summed.output}, cache="reuse", replay_safe=True
    )
    pipeline = Pipeline("quickstart", [summed, doubled], base_dir=Path(__file__).parent)

    result = pipeline.run("python-runs", run_id=sys.argv[1])
    print("Result", result[doubled].value)


if __name__ == "__main__":
    main()
