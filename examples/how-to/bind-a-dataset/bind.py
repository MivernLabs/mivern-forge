import json
from pathlib import Path

from dataset_steps import clean_text, count_by_split

from mivern_forge import DatasetBinding, Pipeline, Preparation, Step
from mivern_forge.adapters.datasets import PandasAdapter
from mivern_forge.datasets import DatasetRequirement, RoleRequirement


def main() -> None:
    source = Step("source", PandasAdapter().read_csv, inputs={"path": "text.csv"})
    binding = DatasetBinding(
        source.output,
        prepare=[Preparation(clean_text)],
        fields={"text": "sentence", "split": "partition", "group": "family"},
        requirement=DatasetRequirement(
            roles={"text": RoleRequirement(kind="text")},
            required_splits=("train", "test"),
            disjoint_groups=True,
        ),
    )
    counts = Step("counts", count_by_split, inputs={"dataset": binding})
    pipeline = Pipeline("bind-text", [source, counts], base_dir=Path(__file__).parent)
    print(json.dumps(pipeline.run("binding-runs")[counts].value, sort_keys=True))


if __name__ == "__main__":
    main()
