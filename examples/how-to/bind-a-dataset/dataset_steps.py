import pandas as pd

from mivern_forge.datasets import DatasetInput


def clean_text(dataset: pd.DataFrame) -> pd.DataFrame:
    return dataset.assign(sentence=dataset["sentence"].str.strip())


def count_by_split(dataset: DatasetInput) -> dict[str, int]:
    counts: dict[str, int] = {}
    for batch in dataset.scan(columns=("text", "split"), batch_size=2):
        for row in batch.to_pylist():
            split = row["split"]
            counts[split] = counts.get(split, 0) + 1
    return counts
