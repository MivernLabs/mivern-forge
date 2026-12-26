---
title: First ML pipeline
description: Read CSVs, bind dataset roles, fine-tune a local MiniLM model on CPU and evaluate retrieval in Python.
---

In this tutorial, you prepare a local embedding model and run [`examples/getting-started/tutorial.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/getting-started/tutorial.py). The pipeline reads CSV files with `PandasAdapter`, cleans and binds the training data with `DatasetBinding` and `Preparation`, fine-tunes the model on CPU with `SentenceTransformersAdapter`, and evaluates retrieval on a small held-out benchmark.

This tutorial downloads a model once, trains for one optimizer step on four synthetic pairs, and evaluates on two queries. The printed hit rate shows that the pipeline runs end to end and does not measure model quality.

## Prerequisites

Complete [Installation](https://docs.mivern.ai/forge/getting-started/install), then install the `sentence-transformers` extra in your active virtual environment from the Forge package root:

```bash
uv pip install --exclude-newer '7 days' --python .venv/bin/python '.[sentence-transformers]'
```

## Step 1. Prepare a local model

`SentenceTransformersAdapter` never downloads weights from the network. In this tutorial, it reads the model from a local directory. Forge includes [`examples/learning/minilm-smoke/prepare_model.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/learning/minilm-smoke/prepare_model.py) to fetch and verify a pinned copy of `sentence-transformers/all-MiniLM-L6-v2` (Apache-2.0). See [`examples/learning/minilm-smoke/README.md`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/learning/minilm-smoke/README.md) for the pinned revision and file inventory.

From the Forge package root, pick a new absolute directory whose parent exists and download the model:

```bash
MODEL_DIR="$PWD/.venv/minilm-model"
python examples/learning/minilm-smoke/prepare_model.py --destination "$MODEL_DIR" --download
```

What each flag changes:

- `--destination "$MODEL_DIR"` sets the target folder for the model files instead of the script's default folder.
- `--download` permits the one-time public download. Without `--download`, the script only checks an existing folder.

The first download needs network access and at least 512 MiB of free disk space. The script stops with an error if the download takes longer than 120 seconds. It checks every downloaded file and never overwrites an existing folder. If the download fails, delete `$MODEL_DIR` before trying again.

## Step 2. Inspect the CSV inputs

The tutorial uses two small CSV files in `examples/getting-started/`.

[`examples/getting-started/train.csv`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/getting-started/train.csv) has `question` and `paraphrase` columns, with extra spaces around the questions:

[`examples/getting-started/train.csv`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/getting-started/train.csv)
```csv
question,paraphrase
" How do I tune a guitar? ",Adjust the strings until they match the target notes.
" Where should I plant mint? ",Choose a pot with room for the roots.
" How can I mend a torn sleeve? ",Sew along the edges of the tear.
" Why is the bicycle chain slipping? ",The chain may be worn or too loose.
```

[`examples/getting-started/benchmark.csv`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/getting-started/benchmark.csv) has two held-out `query` and `positive` pairs:

[`examples/getting-started/benchmark.csv`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/getting-started/benchmark.csv)
```csv
query,positive
How do clouds form?,Water vapor cools and condenses into droplets.
What does a library card let me do?,You can borrow books from the library.
```

## Step 3. Walk through `tutorial.py`

Read the excerpts from [`examples/getting-started/tutorial.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/getting-started/tutorial.py) before running the script, or open the full file.

### Imports and preparation function

The script imports Forge's pipeline types and adapters, then defines `strip_questions` to trim whitespace from the `question` column:

[`examples/getting-started/tutorial.py` (excerpt)](https://github.com/MivernLabs/mivern-forge/blob/main/examples/getting-started/tutorial.py)
```python
import argparse
import json
from pathlib import Path

import pandas as pd

from mivern_forge import DatasetBinding, ModelExport, Pipeline, Preparation, Step
from mivern_forge.adapters.datasets import PandasAdapter
from mivern_forge.adapters.training import SentenceTransformersAdapter, TrainingRequest


def strip_questions(dataset: pd.DataFrame) -> pd.DataFrame:
    return dataset.assign(question=dataset["question"].str.strip())
```

### Evaluation function

The `evaluate` step receives a `ModelExport` from training and the benchmark `DataFrame`. It loads the exported model offline from `model.path` and encodes the benchmark queries and documents on CPU. It then checks that all dot-product scores are finite and returns `queries` and `hit_rate_at_1` as JSON. Hit rate at rank 1 is the fraction of benchmark queries whose top-scoring document is its paired positive document:

[`examples/getting-started/tutorial.py` (excerpt)](https://github.com/MivernLabs/mivern-forge/blob/main/examples/getting-started/tutorial.py)
```python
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

[`examples/getting-started/tutorial.py` (excerpt)](https://github.com/MivernLabs/mivern-forge/blob/main/examples/getting-started/tutorial.py)
```python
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

How each piece behaves:

- `tables.read_csv` records the exact contents of `train.csv` and `benchmark.csv` during planning and defaults to `cache="reuse"` and `replay_safe=True`.
- `DatasetBinding` runs `strip_questions` as a `Preparation` step, then maps the physical columns `question` and `paraphrase` to the semantic roles `query` and `positive` that `mnrl` requires.
- When Forge compiles the pipeline, it inserts `training.dataset.prepare.0` and `training.dataset.validate` ahead of `training`. The generated validation step defaults to `cache="reuse"` and `replay_safe=True`.
- `TrainingRequest` pairs `prepared_pairs` with the training recipe (`objective="mnrl"`, `batch_size=4`, `max_steps=1`). Forge validates every row before training starts. `SentenceTransformersAdapter.train` defaults to `cache="never"` and `replay_safe=False`.
- `evaluation` declares `packages=("sentence-transformers", "torch", "numpy")` so Forge refuses to plan it when one of these packages is not installed. Every installed package is part of its environment identity.

### Run and read results

`main` parses `--model`, `--workspace`, and `--run-id`, runs the pipeline, and prints a JSON report with `result.status` and the decoded `evaluation` output:

[`examples/getting-started/tutorial.py` (excerpt)](https://github.com/MivernLabs/mivern-forge/blob/main/examples/getting-started/tutorial.py)
```python
def main() -> None:
    parser = argparse.ArgumentParser(description="Train and evaluate MiniLM on tiny CSVs")
    parser.add_argument(
        "--model", required=True, type=Path, help="Path to the prepared MiniLM model"
    )
    parser.add_argument(
        "--workspace",
        default="tutorial-runs",
        type=Path,
        help="Directory for run state and outputs",
    )
    parser.add_argument("--run-id", help="Run ID within the workspace")
    args = parser.parse_args()
    result = make_pipeline(args.model).run(args.workspace, run_id=args.run_id)
    print(json.dumps({"status": result.status, "evaluation": result["evaluation"].value}))


if __name__ == "__main__":
    main()
```

Read the full file in [`examples/getting-started/tutorial.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/getting-started/tutorial.py).

## Step 4. Run the tutorial offline on CPU

From the Forge package root, run this command in the same shell that set `$MODEL_DIR` (or replace `"$MODEL_DIR"` with the absolute path to your model folder). Change into `examples/getting-started` and run `tutorial.py`:

```bash
cd examples/getting-started
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 HF_DATASETS_OFFLINE=1 \
  TOKENIZERS_PARALLELISM=false OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 \
  python tutorial.py --model "$MODEL_DIR" --run-id first
```

What the environment variables and flags change:

- `HF_HUB_OFFLINE=1`, `TRANSFORMERS_OFFLINE=1`, and `HF_DATASETS_OFFLINE=1` keep Hugging Face libraries offline.
- `TOKENIZERS_PARALLELISM=false`, `OMP_NUM_THREADS=1`, and `MKL_NUM_THREADS=1` keep CPU tokenization and math single-threaded.
- `--model "$MODEL_DIR"` passes the prepared local model directory to `SentenceTransformersAdapter`.
- `--workspace` (omitted here) defaults to `tutorial-runs`.
- `--run-id first` names this run `first` inside the workspace. If you omit `--run-id`, Forge derives a default run ID from the compiled plan. See [Identity](https://docs.mivern.ai/forge/concepts/identity).

Library training logs can precede the final line on stdout. Example output at the end of stdout:

```text
{'train_runtime': '0.0958', 'train_samples_per_second': '41.74', 'train_steps_per_second': '10.43', 'train_loss': '0.004632', 'epoch': '1'}
{"status": "succeeded", "evaluation": {"hit_rate_at_1": 1.0, "queries": 2}}
```

The final JSON line confirms `"status": "succeeded"`, `"queries": 2`, and `"hit_rate_at_1": 1.0`. Because this run trained for one step on four synthetic pairs and evaluated two pairs, treat the score only as proof that the pipeline finished.

## Step 5. Recover from an interrupted run

If you press Ctrl-C during `training`, rerunning with the same `--run-id first` fails with `Step training: No verified output. This step does not permit replay without explicit approval`. If `training` raises an error instead, the rerun fails with `Run needs an explicit pipeline resume`, and a resume would then stop on the same replay rule. `SentenceTransformersAdapter.train` defaults to `replay_safe=False`, and this pipeline saves no checkpoints, so `Pipeline.run` refuses to replay an unfinished training step under the same run ID. In Python, `Pipeline.retry("training", workspace, run_id="first")` approves one more attempt under the same run ID when repeating training is safe.

From `tutorial.py`, pass a new `--run-id` to start over in the same workspace without repeating finished data steps:

```bash
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 HF_DATASETS_OFFLINE=1 \
  TOKENIZERS_PARALLELISM=false OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 \
  python tutorial.py --model "$MODEL_DIR" --run-id second
```

When run `first` stops during `training`, run `second` reuses these four steps from the shared cache in `tutorial-runs` (all four finished before `training` and use `cache="reuse"`):

- `benchmark` (reads `benchmark.csv`)
- `pairs` (reads `train.csv`)
- `training.dataset.prepare.0` (runs `strip_questions`)
- `training.dataset.validate` (validates the dataset binding)

Run `second` runs these two steps:

- `training` (did not finish, and `SentenceTransformersAdapter.train` defaults to `cache="never"`)
- `evaluation` (waits for `training` and has not run yet)

Once run `second` finishes, running the same `--run-id second` command again reattaches to that completed run, verifies all six outputs including `training` and `evaluation`, and prints the JSON report without running any step again.

If you start a third run with `--run-id third` in the same workspace after `second` finishes, Forge still reuses the four data and validation steps from the shared cache and runs `training` again because `SentenceTransformersAdapter.train` uses `cache="never"`.

See [Reuse and recovery](https://docs.mivern.ai/forge/concepts/reuse-and-recovery) for the full cache, replay, and interruption rules.

## Next steps

Read the concept guides to see how Forge verifies and reuses work:

- [Pipelines, steps, and runs](https://docs.mivern.ai/forge/concepts/pipelines-steps-runs)
- [Artifacts](https://docs.mivern.ai/forge/concepts/artifacts)
- [Datasets](https://docs.mivern.ai/forge/concepts/datasets)
- [Reuse and recovery](https://docs.mivern.ai/forge/concepts/reuse-and-recovery)
