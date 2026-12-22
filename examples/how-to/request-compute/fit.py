import os
from pathlib import Path

from mivern_forge import Compute, Pipeline, Step


def load() -> list[float]:
    return [1.0, 2.0, 3.0, 6.0]


def fit(values: list[float]) -> dict[str, float | str]:
    gpus = os.environ["CUDA_VISIBLE_DEVICES"] or "none"
    print(f"Fitting {len(values)} values, GPUs: {gpus}")
    return {"mean": sum(values) / len(values), "gpus": gpus}


def main() -> None:
    data = Step("data", load)
    model = Step(
        "model",
        fit,
        inputs={"values": data.output},
        compute=Compute(cpu=1, memory=256, max_duration="10m"),
    )
    pipeline = Pipeline("request-compute", [data, model], base_dir=Path(__file__).parent)
    print(pipeline.run("compute-runs")[model].value)


if __name__ == "__main__":
    main()
