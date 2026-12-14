import hashlib
import json
from pathlib import Path

import pandas as pd
from dataset_steps import clean_text, count_by_split

from mivern_forge import DatasetBinding, Pipeline, Step
from mivern_forge.adapters.datasets import ParquetAdapter, SourceShard
from mivern_forge.datasets import DatasetRequirement, RoleRequirement


def write_fixture_shards() -> list[SourceShard]:
    frame = clean_text(pd.read_csv(Path(__file__).with_name("text.csv")))
    root = Path(__file__).with_name("shards")
    root.mkdir(exist_ok=True)
    pins: list[SourceShard] = []
    for index, rows in enumerate((frame.iloc[:2], frame.iloc[2:])):
        path = root / f"part-{index}.parquet"
        rows.to_parquet(path, index=False)
        data = path.read_bytes()
        pins.append(
            SourceShard(
                path=str(path.resolve()),
                size_bytes=len(data),
                sha256=hashlib.sha256(data).hexdigest(),
            )
        )
    return pins


def main() -> None:
    source = Step("source", ParquetAdapter().read_shards, inputs={"files": write_fixture_shards()})
    binding = DatasetBinding(
        source.output,
        fields={"text": "sentence", "split": "partition", "group": "family"},
        requirement=DatasetRequirement(
            roles={"text": RoleRequirement(kind="text")},
            required_splits=("train", "test"),
            disjoint_groups=True,
        ),
    )
    counts = Step("counts", count_by_split, inputs={"dataset": binding})
    pipeline = Pipeline("bind-shards", [source, counts], base_dir=Path(__file__).parent)
    result = pipeline.run("sharded-runs")
    print(result[source].ref.contract)
    print(json.dumps(result[counts].value, sort_keys=True))


if __name__ == "__main__":
    main()
