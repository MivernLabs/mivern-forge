"""A complete application using only Forge's base installation."""

import json
from pathlib import Path

from mivern_forge import Pipeline, Step


def add(left: int, right: int) -> int:
    return left + right


def double(value: int) -> int:
    return value * 2


def make_pipeline() -> Pipeline:
    summed = Step("sum", add, inputs={"left": 2, "right": 3}, cache="reuse", replay_safe=True)
    doubled = Step(
        "doubled", double, inputs={"value": summed.output}, cache="reuse", replay_safe=True
    )
    return Pipeline("standalone-core", [summed, doubled], base_dir=Path(__file__).parent)


if __name__ == "__main__":
    result = make_pipeline().run("./core-runs", run_id="first")
    print(
        json.dumps(
            {
                "status": result.status,
                "value": result["doubled"].value,
                "path": str(result["doubled"].path),
                "ref": result["doubled"].ref.model_dump(mode="json"),
            }
        )
    )
