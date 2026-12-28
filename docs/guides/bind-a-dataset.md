---
title: Bind and validate a dataset
description: Attach preparation steps, map columns to semantic roles and scan CSV or sharded Parquet batches.
---

A bad column name, an empty text field, or a group leaked across train and test splits can ruin a training run hours in. Bind the dataset in Forge so preparation runs first, every row is checked before your step starts, and rows stream in batches.

## Install the pandas extra

Install Forge with the `pandas` extra (see [Install Forge](https://docs.mivern.ai/forge/getting-started/install)):

```bash
uv pip install "mivern-forge[pandas]"
```

From your [copy of the repository](https://docs.mivern.ai/forge/getting-started/install#get-the-examples), copy `examples/how-to/bind-a-dataset` to a working folder and run every command below from there.

## Inspect the data and step functions

[`examples/how-to/bind-a-dataset/text.csv`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/bind-a-dataset/text.csv)
```csv
sentence,partition,family
  alpha,train,a
beta  ,test,b
 gamma ,train,c
```

[`examples/how-to/bind-a-dataset/dataset_steps.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/bind-a-dataset/dataset_steps.py)
```python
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
```

## Bind and validate a CSV in Python

[`examples/how-to/bind-a-dataset/bind.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/bind-a-dataset/bind.py)
```python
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
```

Run the script:

```bash
python bind.py
```

```text
{"test": 1, "train": 2}
```

Forge adds two steps before `counts`. First `clean_text` trims spaces. Next, Forge checks every row for nonempty text, both required splits, and disjoint groups across splits. Only after every check passes does `count_by_split` receive the projected `DatasetInput`.

## Bind the same CSV in YAML

[`examples/how-to/bind-a-dataset/bind.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/bind-a-dataset/bind.yaml)
```yaml
apiVersion: mivern.forge/v1
kind: Pipeline
name: bind-text
adapters:
  tables: {type: pandas}
steps:
  source:
    operation: tables.read_csv
    inputs: {path: text.csv}
  counts:
    operation: {python: ./dataset_steps.py:count_by_split}
    inputs:
      dataset:
        from: step://source/result
        prepare:
          - operation: {python: ./dataset_steps.py:clean_text}
        fields: {text: sentence, split: partition, group: family}
        requirement:
          roles: {text: {kind: text}}
          required_splits: [train, test]
          disjoint_groups: true
```

Run the pipeline:

```bash
forge run bind.yaml --workspace yaml-runs --run-id first
```

Output shows the added preparation and validation steps (timestamps and path vary):

```text
forge: 19:47:14 Run first of pipeline bind-text, 4 steps
forge: 19:47:14 · source                    started   in this process
forge: 19:47:15 ✓ source                    done      in 0.13s
forge: 19:47:15 · counts.dataset.prepare.0  started   in this process
forge: 19:47:15 ✓ counts.dataset.prepare.0  done      in 0.06s
forge: 19:47:15 · counts.dataset.validate   started   in this process
forge: 19:47:15 ✓ counts.dataset.validate   done      in 0.02s
forge: 19:47:15 · counts                    started   in this process
forge: 19:47:15 ✓ counts                    done      in 0.21s
forge: 19:47:15 ✓ Run first succeeded in 0.62s, 4 steps done

Results of the last steps
  counts  result  yaml-runs/artifacts/attempts/0cd88d563e424a60a277e38c008300fe/result
→ forge show first --workspace yaml-runs
```

Outside a training request, a YAML binding needs at least one of `fields`, `prepare`, or `requirement` alongside `from`.

## Bind pinned Parquet shards

For datasets too large for a single CSV, pin Parquet shards with `ParquetAdapter().read_shards`. Your step then scans Arrow batches directly without loading a DataFrame.

[`examples/how-to/bind-a-dataset/sharded.py` (excerpt)](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/bind-a-dataset/sharded.py)
```python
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
```

```bash
python sharded.py
```

```text
mivern.forge.table/v1
{"test": 1, "train": 2}
```

In YAML, declare a `parquet` adapter and call its `read_shards` method. Give each file entry a `path`, `size_bytes`, and `sha256`.

For larger pinned sources, replace `ParquetAdapter()` in `sharded.py` with `ParquetAdapter(max_source_bytes=12 * 1024**3, max_shards=5_000)`. Run `python sharded.py` again. The fixture still prints `mivern.forge.table/v1` and `{"test": 1, "train": 2}`. The list of files must fit in 1 MiB of JSON, which is about 5,000 shards with paths of 80 characters. For more shards, write a step that returns `TableExport` and set `limits` on it.

A `Preparation` that returns a table keeps the default of 8 GiB and 4,096 files. For a larger saved result, use an ordinary step with `limits` instead.

## Limits and problems

| Component | Limit |
| --- | --- |
| `PandasAdapter` | 1 MiB per file by default (up to 64 MiB). |
| `ParquetAdapter` | 4,095 shards and 8 GiB by default (the 8 GiB cap includes `table.json`). Raise `max_shards` or `max_source_bytes` in the constructor. |
| `DatasetInput.scan` | Batch size from 1 through 65,536 rows. |
| `disjoint_groups` | Up to 1,000,000 distinct groups. |

See [Datasets](https://docs.mivern.ai/forge/concepts/datasets) for how bindings work, [Limits](https://docs.mivern.ai/forge/reference/limits) for `to_pandas()` bounds, and [Troubleshoot Forge](https://docs.mivern.ai/forge/troubleshooting) for validation errors.
