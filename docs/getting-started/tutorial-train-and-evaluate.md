# Train and evaluate a model

In this tutorial, you prepare a pinned local embedding model and run [`examples/getting-started/tutorial.py`](../../examples/getting-started/tutorial.py). The pipeline reads CSV files with `PandasAdapter`, cleans and binds the training data with `DatasetBinding` and `Preparation`, fine-tunes the model on CPU with `SentenceTransformersAdapter`, and evaluates retrieval on a small held-out benchmark.

This tutorial downloads a model once and trains for one optimizer step on four synthetic pairs, then evaluates on two queries. The printed hit rate demonstrates that the pipeline runs end to end and is not a model quality result.

## Prerequisites

Complete [Installation](installation.md), then install the `sentence-transformers` extra in your active virtual environment from the Forge package root:

```bash
uv pip install --exclude-newer '7 days' --python .venv/bin/python '.[sentence-transformers]'
```

## Step 1. Prepare the pinned local model

`SentenceTransformersAdapter` requires an existing local model directory and never downloads weights from the network. Forge includes [`examples/learning/minilm-smoke/prepare_model.py`](../../examples/learning/minilm-smoke/prepare_model.py) to fetch and verify `sentence-transformers/all-MiniLM-L6-v2` (Apache-2.0) at revision `1110a243fdf4706b3f48f1d95db1a4f5529b4d41` (11 files, 91,578,415 bytes).

From the Forge package root, choose a new absolute directory whose parent exists and download the model:

```bash
MODEL_DIR="$PWD/.venv/minilm-model"
python examples/learning/minilm-smoke/prepare_model.py --destination "$MODEL_DIR" --download
```

The first run requires network access, at least 512 MiB of free disk space, and must finish within 120 seconds. The helper downloads only the 11 locked files, verifies every file's byte length and SHA-256 digest, and never overwrites an existing destination. If the download fails, delete `$MODEL_DIR` before retrying.

## Step 2. Inspect the CSV inputs

The tutorial uses two small CSV files in `examples/getting-started/`.

[`examples/getting-started/train.csv`](../../examples/getting-started/train.csv) has `question` and `paraphrase` columns, with leading and trailing spaces in the questions:

```csv title="examples/getting-started/train.csv"
question,paraphrase
" How do I tune a guitar? ",Adjust the strings until they match the target notes.
" Where should I plant mint? ",Choose a pot with room for the roots.
" How can I mend a torn sleeve? ",Sew along the edges of the tear.
" Why is the bicycle chain slipping? ",The chain may be worn or too loose.
```

[`examples/getting-started/benchmark.csv`](../../examples/getting-started/benchmark.csv) has two held-out `query` and `positive` pairs:

```csv title="examples/getting-started/benchmark.csv"
query,positive
How do clouds form?,Water vapor cools and condenses into droplets.
What does a library card let me do?,You can borrow books from the library.
```

## Step 3. Walk through `tutorial.py`

Read through the excerpts from [`examples/getting-started/tutorial.py`](../../examples/getting-started/tutorial.py) before running the script, or open the full file directly.

### Imports and preparation function

The script imports Forge's pipeline types and adapters, then defines `strip_questions` to trim whitespace from the `question` column:

```python title="examples/getting-started/tutorial.py (excerpt)"
import argparse
import json
from pathlib import Path

import pandas as pd

from mivern_forge import DatasetBinding, Pipeline, Preparation, Step
from mivern_forge.adapters.base import ModelExport
from mivern_forge.adapters.datasets import PandasAdapter
from mivern_forge.adapters.training import SentenceTransformersAdapter, TrainingRequest


def strip_questions(dataset: pd.DataFrame) -> pd.DataFrame:
    return dataset.assign(question=dataset["question"].str.strip())
```

### Evaluation function

The `evaluate` step receives a `ModelExport` from training and the benchmark `DataFrame`. It loads the exported model offline from `model.path`, encodes the benchmark queries and documents on CPU, checks that all dot-product scores are finite, and returns `queries` and `hit_rate_at_1` as JSON. Hit rate at rank 1 is the fraction of benchmark queries whose highest-scoring document is its paired positive document:

```python title="examples/getting-started/tutorial.py (excerpt)"
def evaluate(model: ModelExport, benchmark: pd.DataFrame) -> dict[str, int | float]:
    import numpy as np
    from sentence_transformers import SentenceTransformer

    encoder = SentenceTransformer(
        str(model.path),
        device="cpu",
        local_files_only=True,
        trust_remote_code=False,
        model_kwargs={"disable_mmap": True},
    )
    queries = benchmark["query"].tolist()
    documents = benchmark["positive"].tolist()
    query_vectors = encoder.encode(queries, normalize_embeddings=True, show_progress_bar=False)
    document_vectors = encoder.encode(documents, normalize_embeddings=True, show_progress_bar=False)
    scores = np.asarray(query_vectors) @ np.asarray(document_vectors).T
    if not np.isfinite(scores).all():
        raise ValueError("Evaluation scores must be finite")
    # Each benchmark row pairs a query with one relevant document.
    top_documents = scores.argmax(axis=1)
    hits = int(np.count_nonzero(top_documents == np.arange(len(queries))))
    return {"queries": len(queries), "hit_rate_at_1": hits / len(queries)}
```

### Read CSV, bind and prepare the dataset, train, and evaluate

`make_pipeline` creates `PandasAdapter` and `SentenceTransformersAdapter`, then wires four explicit steps:

```python title="examples/getting-started/tutorial.py (excerpt)"
def make_pipeline(model: Path) -> Pipeline:
    tables = PandasAdapter()
    trainer = SentenceTransformersAdapter(model=str(model.absolute()), device="cpu")
    pairs = Step("pairs", tables.read_csv, inputs={"path": "train.csv"})
    prepared_pairs = DatasetBinding(
        pairs.output,
        prepare=[Preparation(strip_questions, cache="reuse", replay_safe=True)],
        fields={"query": "question", "positive": "paraphrase"},
    )
    training = Step(
        "training",
        trainer.train,
        inputs={
            "request": TrainingRequest(
                dataset=prepared_pairs,
                recipe={"objective": "mnrl", "batch_size": 4, "max_steps": 1},
            )
        },
    )
    benchmark = Step("benchmark", tables.read_csv, inputs={"path": "benchmark.csv"})
    evaluation = Step(
        "evaluation",
        evaluate,
        inputs={"model": training.output, "benchmark": benchmark.output},
        packages=("sentence-transformers", "torch", "numpy"),
        cache="reuse",
        replay_safe=True,
    )
    return Pipeline(
        "minilm-tutorial", [pairs, training, benchmark, evaluation], base_dir=Path(__file__).parent
    )
```

Notice how each part works:

- `tables.read_csv` fingerprints the exact bytes of `train.csv` and `benchmark.csv` during planning and defaults to `cache="reuse"` and `replay_safe=True`.
- `DatasetBinding` runs `strip_questions` as a `Preparation` step, then maps the physical columns `question` and `paraphrase` to the semantic roles `query` and `positive` that the `mnrl` objective requires.
- When Forge compiles the pipeline, it adds the generated steps `training.dataset.prepare.0` and `training.dataset.validate` ahead of `training`.
- `TrainingRequest` pairs `prepared_pairs` with the training recipe (`objective="mnrl"`, `batch_size=4`, `max_steps=1`). Before training starts, Forge validates every row against the `mnrl` requirements.
- `evaluation` declares `packages=("sentence-transformers", "torch", "numpy")` so those installed library versions become part of the step's environment identity.

### Run and read results

`main` parses `--model` and `--workspace` (default `tutorial-runs`), runs the pipeline, and prints a JSON report containing `result.status` and the decoded `evaluation` output:

```python title="examples/getting-started/tutorial.py (excerpt)"
def main() -> None:
    parser = argparse.ArgumentParser(description="Train and evaluate MiniLM on tiny CSVs")
    parser.add_argument(
        "--model", required=True, type=Path, help="Path to the prepared MiniLM model"
    )
    parser.add_argument("--workspace", default="tutorial-runs", type=Path)
    args = parser.parse_args()
    result = make_pipeline(args.model).run(args.workspace)
    print(json.dumps({"status": result.status, "evaluation": result["evaluation"].value}))


if __name__ == "__main__":
    main()
```

Read the complete script in [`examples/getting-started/tutorial.py`](../../examples/getting-started/tutorial.py).

## Step 4. Run the tutorial offline on CPU

From the Forge package root, run the command in the same shell that set `$MODEL_DIR` (or replace `"$MODEL_DIR"` with the absolute path to the model directory). Change to `examples/getting-started` and run `tutorial.py` with offline environment variables and single-threaded CPU settings:

```bash
cd examples/getting-started
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 HF_DATASETS_OFFLINE=1 \
  TOKENIZERS_PARALLELISM=false OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 \
  python tutorial.py --model "$MODEL_DIR"
```

Library training logs can precede the final line on stdout. Example output at the end of stdout:

```text
{'train_runtime': '0.0958', 'train_samples_per_second': '41.74', 'train_steps_per_second': '10.43', 'train_loss': '0.004632', 'epoch': '1'}
{"status": "succeeded", "evaluation": {"hit_rate_at_1": 1.0, "queries": 2}}
```

The final JSON line confirms `"status": "succeeded"`, `"queries": 2`, and `"hit_rate_at_1": 1.0`. Because this run trained for one step on four synthetic pairs and evaluated two pairs, treat the score only as verification that the pipeline executed cleanly.

## Step 5. Reattach and recover

Because `tutorial.py` omits `run_id`, Forge derives the default run ID from the plan key (`run-<first 24 hex chars>`). From `examples/getting-started`, rerun the same command in the same workspace:

```bash
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 HF_DATASETS_OFFLINE=1 \
  TOKENIZERS_PARALLELISM=false OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 \
  python tutorial.py --model "$MODEL_DIR"
```

Forge reattaches to the completed run in `tutorial-runs`, verifies all outputs, and prints the JSON report without training again.

The `training` step is not replay-safe. If training fails or you press Ctrl-C during training, rerunning the same command fails because Forge refuses to replay an unverified training step under the same run ID. Start again with a new workspace, such as `--workspace tutorial-runs-2`, or delete `tutorial-runs`.

## Next steps

Read the concept guides to understand how Forge verifies and reuses work:

- [Pipelines, steps, and runs](../concepts/pipelines-steps-runs.md)
- [Artifacts](../concepts/artifacts.md)
- [Datasets](../concepts/datasets.md)
- [Reuse and recovery](../concepts/reuse-and-recovery.md)
