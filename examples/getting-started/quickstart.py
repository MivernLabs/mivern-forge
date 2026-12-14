from pathlib import Path

from quickstart_steps import add, double

from mivern_forge import Pipeline, Step


def main() -> None:
    summed = Step("sum", add, inputs={"left": 2, "right": 3}, cache="reuse", replay_safe=True)
    doubled = Step(
        "doubled", double, inputs={"value": summed.output}, cache="reuse", replay_safe=True
    )
    pipeline = Pipeline("quickstart", [summed, doubled], base_dir=Path(__file__).parent)

    first = pipeline.run("python-runs", run_id="first")
    print("First run", first[doubled].value)

    second = pipeline.run("python-runs", run_id="second")
    print("Second run", second[doubled].value)


if __name__ == "__main__":
    main()
