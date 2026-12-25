# Bind a dataset to a consumer

Use this guide when a Python step needs a validated CSV or sharded Parquet dataset outside a training adapter. It shows how to attach a preparation step, map semantic roles to physical columns, enforce split and group rules, and scan batches through `DatasetInput`.

## Prerequisites

- Install the base Forge package from [Installation](../getting-started/installation.md).
- Install the `pandas` extra from the Forge package root for Pandas and PyArrow support:

```bash
uv pip install --exclude-newer '7 days' --python .venv/bin/python '.[pandas]'
```

- Run the commands below from `examples/how-to/bind-a-dataset` with your virtual environment active.

## Step 1. Inspect the CSV data and step functions

The example reads [`examples/how-to/bind-a-dataset/text.csv`](../../examples/how-to/bind-a-dataset/text.csv):

```csv title="examples/how-to/bind-a-dataset/text.csv"
sentence,partition,family
  alpha,train,a
beta  ,test,b
 gamma ,train,c
```

The preparation and consumer functions live in [`examples/how-to/bind-a-dataset/dataset_steps.py`](../../examples/how-to/bind-a-dataset/dataset_steps.py):

```python title="examples/how-to/bind-a-dataset/dataset_steps.py"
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

`clean_text` trims leading and trailing spaces from `sentence`. `count_by_split` annotates its `dataset` parameter as `DatasetInput` and calls `dataset.scan(columns=("text", "split"), batch_size=2)` to read projected Arrow batches. `DatasetInput.scan` accepts `batch_size` values from `1` through `65,536` rows.

## Step 2. Bind and validate the CSV in Python

Open [`examples/how-to/bind-a-dataset/bind.py`](../../examples/how-to/bind-a-dataset/bind.py):

```python title="examples/how-to/bind-a-dataset/bind.py"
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

Forge inserts ordered preparation and validation steps before `counts`. `PandasAdapter` defaults to 1 MiB per source file and allows up to 64 MiB when configured. Validation checks every row against the `text` role requirement, required splits `train` and `test`, and `disjoint_groups=True` before handing the projected view to `count_by_split`. Exact `disjoint_groups` validation caps its group index at 1,000,000 groups.

Run `bind.py` from `examples/how-to/bind-a-dataset`:

```bash
python bind.py
```

The script prints the row counts by split:

```text
{"test": 1, "train": 2}
```

## Step 3. Bind and validate the same CSV in YAML

Open [`examples/how-to/bind-a-dataset/bind.yaml`](../../examples/how-to/bind-a-dataset/bind.yaml):

```yaml title="examples/how-to/bind-a-dataset/bind.yaml"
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

A YAML binding outside a training request requires an explicit binding key such as `fields` in addition to `from`.

Run the YAML pipeline:

```bash
forge run bind.yaml --workspace yaml-runs
```

The `counts` step publishes `{"test": 1, "train": 2}`. Its manifest records the 3 validated rows at `provenance["mivern.forge.input_checks/v1"]["dataset"]["reports"][0]["checked_rows"]`.

## Step 4. Bind a pinned sharded Parquet dataset

For an already prepared sharded source, pass `SourceShard` pins with `path`, `size_bytes`, and `sha256` to `ParquetAdapter().read_shards`. See the excerpt below from [`examples/how-to/bind-a-dataset/sharded.py`](../../examples/how-to/bind-a-dataset/sharded.py):

```python title="examples/how-to/bind-a-dataset/sharded.py (excerpt)"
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

In the full script [`examples/how-to/bind-a-dataset/sharded.py`](../../examples/how-to/bind-a-dataset/sharded.py), `write_fixture_shards()` cleans `text.csv` and writes two synthetic Parquet files into `shards/`. `count_by_split` scans the sharded table directly without converting it to a DataFrame. `ParquetAdapter` allows up to 4,095 shards and 8 GiB of declared source bytes, and the published table including `table.json` must stay within 8 GiB.

Run `sharded.py`:

```bash
python sharded.py
```

The script prints the sharded table contract and the split counts:

```text
mivern.forge.table/v1
{"test": 1, "train": 2}
```

In YAML, declare a `type: parquet` adapter (for example under alias `tables`) and call `operation: tables.read_shards`. Give each `inputs.files` entry `path`, `size_bytes`, and `sha256`, then point the consumer binding's `from` field at that step's `result`.

## Common errors

Try each edit below in a fresh copy of `examples/how-to/bind-a-dataset`, or undo the edit to `text.csv` before trying the next one. Each edit modifies `text.csv` before running `forge run bind.yaml --workspace yaml-runs`. In every case, Forge exits with status `1`, prints no JSON on stdout, and leaves the `counts` step in status `pending`.

### Missing required split

Changing `beta  ,test,b` to `beta  ,train,b` removes the `test` split and prints on stderr:

```text
forge: Step counts.dataset.validate failed. ValueError: Dataset is missing required splits: test
```

Ensure every split named in `required_splits` has at least one row, or adjust `required_splits`.

### Group split leakage

Changing `beta  ,test,b` to `beta  ,test,a` puts group `a` in both `train` and `test` and prints on stderr:

```text
forge: Step counts.dataset.validate failed. ValueError: Dataset group occurs in multiple splits
```

Assign each group identifier to a single split before validating with `disjoint_groups=True`.

### Invalid role value

Replacing `  alpha,train,a` with `   ,train,a` leaves the `text` role empty after `clean_text` runs and prints on stderr:

```text
forge: Step counts.dataset.validate failed. ValueError: Invalid dataset role 'text' at row 1
```

Remove or repair blank text rows during preparation before validation runs.

## Limits

See [Limits](../reference/limits.md) for all dataset adapter, `DatasetInput.to_pandas()`, and codec bounds.

## Related pages

- [Datasets](../concepts/datasets.md)
- [YAML schema reference](../reference/yaml-schema.md)
- [Optional extras](../reference/extras.md)
- [Limits](../reference/limits.md)
