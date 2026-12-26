---
title: First ML pipeline
description: Fetch a MiniLM model from the Hub, bind CSV data, fine-tune on CPU, evaluate retrieval and reuse outputs across runs.
---

Train and score a small embedding model on your laptop with one command. The pipeline fetches a pinned MiniLM model from the Hugging Face Hub, cleans a CSV file and fine-tunes on CPU. It then scores retrieval on a small benchmark. At the end, you edit the benchmark and see Forge skip the work that did not change.

## What you need

Start from an active virtual environment with Forge installed. See [Install Forge](https://docs.mivern.ai/forge/getting-started/install) if you have not set one up yet.

Add the `hub` and `sentence-transformers` extras from any folder:

```bash
uv pip install "mivern-forge[hub,sentence-transformers] @ git+https://github.com/MivernLabs/mivern-forge"
```

The packages take about 1 GB on disk on macOS (more on Linux with CUDA wheels). The first run needs network access to download 8 model files (about 91 MB) for `sentence-transformers/all-MiniLM-L6-v2` (Apache-2.0). No Hugging Face token is needed for this public model.

## Get the example files

Create an empty folder. Copy `tutorial.py`, `tutorial_steps.py`, `train.csv` and `benchmark.csv` from [`examples/getting-started`](https://github.com/MivernLabs/mivern-forge/tree/main/examples/getting-started) into it.

`train.csv` holds four question and answer pairs with extra spaces around the questions:

[`examples/getting-started/train.csv`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/getting-started/train.csv)
```csv
question,paraphrase
" How do I tune a guitar? ",Adjust the strings until they match the target notes.
" Where should I plant mint? ",Choose a pot with room for the roots.
" How can I mend a torn sleeve? ",Sew along the edges of the tear.
" Why is the bicycle chain slipping? ",The chain may be worn or too loose.
```

`benchmark.csv` holds two held-out query and positive pairs:

[`examples/getting-started/benchmark.csv`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/getting-started/benchmark.csv)
```csv
query,positive
How do clouds form?,Water vapor cools and condenses into droplets.
What does a library card let me do?,You can borrow books from the library.
```

## Run the pipeline

From the folder holding all four files, with your virtual environment active, run:

```bash
python tutorial.py
```

Progress bars from the ML libraries print on stderr. On stdout, the script prints the trainer summary and a JSON line:

```text
{'train_runtime': '2.341', 'train_samples_per_second': '1.709', 'train_steps_per_second': '0.427', 'train_loss': '0.004632', 'epoch': '1'}
{"status": "succeeded", "evaluation": {"hit_rate_at_1": 1.0, "queries": 2}}
```

On an Apple M1 Max (32 GB RAM, Python 3.11), this first run fetched 91,336,293 bytes and finished in 36 seconds.

Run the same command again:

```bash
python tutorial.py
```

This time stdout prints only the final line:

```text
{"status": "succeeded", "evaluation": {"hit_rate_at_1": 1.0, "queries": 2}}
```

On the same machine, the second run finished in 4 seconds. Because nothing changed, Forge reopened the completed run in `tutorial-runs` (the [workspace](https://docs.mivern.ai/forge/reference/glossary)), verified all seven saved outputs (artifacts) and skipped every step.

## Read the result

The run succeeded on two benchmark queries. `hit_rate_at_1` is the fraction of queries whose top-ranked document is its paired answer (`1.0` here).

One training step on four rows proves that the pipeline runs end to end, not that the model is any good.

## How `tutorial.py` works

[`tutorial.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/getting-started/tutorial.py) connects the steps. [`tutorial_steps.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/getting-started/tutorial_steps.py) holds the two functions that are not part of Forge: `strip_questions` and `evaluate`.

### Fetch the model and prepare the training CSV

[`examples/getting-started/tutorial.py` (excerpt)](https://github.com/MivernLabs/mivern-forge/blob/main/examples/getting-started/tutorial.py)
```python
def make_pipeline() -> Pipeline:
    tables = PandasAdapter()
    trainer = SentenceTransformersAdapter(device="cpu")
    model = Step(
        "model",
        HubAdapter().fetch_model,
        inputs={
            "repo_id": "sentence-transformers/all-MiniLM-L6-v2",
            "revision": "1110a243fdf4706b3f48f1d95db1a4f5529b4d41",
            "include": [
                "modules.json",
                "config.json",
                "config_sentence_transformers.json",
                "sentence_bert_config.json",
                "tokenizer.json",
                "tokenizer_config.json",
                "model.safetensors",
                "1_Pooling/config.json",
            ],
        },
        limits=ArtifactLimits(max_bytes=100_000_000, max_files=8),
    )
    pairs = Step("pairs", tables.read_csv, inputs={"path": "train.csv"})
    prepared_pairs = DatasetBinding(
        pairs.output,
        prepare=[Preparation(strip_questions, cache="reuse", replay_safe=True)],
        fields={"query": "question", "positive": "paraphrase"},
    )
```

`HubAdapter().fetch_model` pins 8 files at one exact commit so later runs verify the same weights. `tables.read_csv` hashes `train.csv` during planning. `DatasetBinding` runs `strip_questions` to trim spaces from the questions. It then maps the CSV columns to the `query` and `positive` roles the trainer expects. Both adapters reuse outputs across runs by default.

### Train, score and wire the pipeline

[`examples/getting-started/tutorial.py` (excerpt)](https://github.com/MivernLabs/mivern-forge/blob/main/examples/getting-started/tutorial.py)
```python
    training = Step(
        "training",
        trainer.train,
        inputs={
            "request": TrainingRequest(
                model=model.output,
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
        "minilm-tutorial",
        [model, pairs, training, benchmark, evaluation],
        base_dir=Path(__file__).parent,
    )
```

`TrainingRequest` hands the fetched model, the prepared dataset and a one-step recipe to `trainer.train`. Before training, Forge inserts two dataset steps: `training.dataset.prepare.0` and `training.dataset.validate`. Bad rows fail there before training starts. The evaluation step lists its runtime `packages` so planning stops if one is missing.

### Score the exported model offline

[`examples/getting-started/tutorial_steps.py` (excerpt)](https://github.com/MivernLabs/mivern-forge/blob/main/examples/getting-started/tutorial_steps.py)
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

The evaluation step receives a `ModelExport`, a verified folder of model files. It loads the weights offline from `model.path`, encodes the benchmark on CPU and returns plain JSON.

### Run the pipeline and read one output

[`examples/getting-started/tutorial.py` (excerpt)](https://github.com/MivernLabs/mivern-forge/blob/main/examples/getting-started/tutorial.py)
```python
def main() -> None:
    parser = argparse.ArgumentParser(description="Train and evaluate MiniLM on tiny CSVs")
    parser.add_argument(
        "--workspace",
        default="tutorial-runs",
        type=Path,
        help="Directory for run state and outputs",
    )
    parser.add_argument("--run-id", help="Run ID within the workspace")
    args = parser.parse_args()
    result = make_pipeline().run(args.workspace, run_id=args.run_id)
    print(json.dumps({"status": result.status, "evaluation": result["evaluation"].value}))
```

`make_pipeline().run(...)` stores run state and artifacts in `tutorial-runs`. Reading `result["evaluation"].value` checks the stored file digest before decoding the JSON.

## Change the benchmark and run again

Suppose you add a third query to `benchmark.csv` and want a new score without re-downloading the model or cleaning `train.csv` again.

From the same folder, append one row to `benchmark.csv`, run under a new run ID and inspect the run:

```bash
printf 'How do I boil an egg?,Place the egg in boiling water for about ten minutes.\n' >> benchmark.csv
python tutorial.py --run-id second
forge show second --workspace tutorial-runs
```

`tutorial.py` prints `{"status": "succeeded", "evaluation": {"hit_rate_at_1": 1.0, "queries": 3}}` after the trainer summary. `forge show` lists every step (timestamps, timings and the trailing hint line vary):

```text
Run second  ✓ succeeded
Pipeline  minilm-tutorial
Started   today 20:00, last change today 20:00

  STEP                        STATUS       TIME   WHERE
  benchmark                   ✓ succeeded  0.23s  this machine
  model                       ✓ succeeded         this machine
  pairs                       ✓ succeeded         this machine
  training.dataset.prepare.0  ✓ succeeded         this machine
  training.dataset.validate   ✓ succeeded         this machine
  training                    ✓ succeeded  16s    this machine
  evaluation                  ✓ succeeded  0.95s  this machine
```

The four steps with a blank `TIME` column were reused from your first run. Forge did not fetch the model or prepare the training CSV again. The benchmark and evaluation steps ran because `benchmark.csv` changed.

Notice that `training` ran again too. `SentenceTransformersAdapter.train` defaults to `cache="never"`, so Forge never shares a training output across runs unless you opt in.

To share a trained model when its inputs and recipe stay the same, add `cache="reuse"` to the training step in `tutorial.py`:

```python
    training = Step(
        "training",
        trainer.train,
        inputs={
            "request": TrainingRequest(
                model=model.output,
                dataset=prepared_pairs,
                recipe={"objective": "mnrl", "batch_size": 4, "max_steps": 1},
            )
        },
        cache="reuse",
    )
```

Run once so Forge saves a reusable training output (runs saved under `cache="never"` are not shared retroactively). Then add a fourth row to `benchmark.csv` and run under a new run ID:

```bash
python tutorial.py --run-id cached-1
printf 'Why do leaves change color?,Chlorophyll breaks down as days shorten in autumn.\n' >> benchmark.csv
python tutorial.py --run-id cached-2
forge show cached-2 --workspace tutorial-runs
```

The second run prints only the JSON line with `"queries": 4` and no trainer summary. `forge show` confirms the training step was reused (trailing hint line omitted):

```text
Run cached-2  ✓ succeeded
Pipeline  minilm-tutorial
Started   today 20:01, last change today 20:01

  STEP                        STATUS       TIME   WHERE
  benchmark                   ✓ succeeded  0.17s  this machine
  model                       ✓ succeeded         this machine
  pairs                       ✓ succeeded         this machine
  training.dataset.prepare.0  ✓ succeeded         this machine
  training.dataset.validate   ✓ succeeded         this machine
  training                    ✓ succeeded         this machine
  evaluation                  ✓ succeeded  16s    this machine
```

Five steps were reused, including `training`. Only `benchmark` and `evaluation` ran.

The same holds for the code. `evaluate` is in `tutorial_steps.py`, not in the script that you start. You can edit it, and Forge keeps the trained model.

## Where to go next

Read [Identity](https://docs.mivern.ai/forge/concepts/identity) and [Reuse and recovery](https://docs.mivern.ai/forge/concepts/reuse-and-recovery) to see how Forge hashes steps and recovers stopped runs. For checkpoints, a Modal GPU and a checked release bundle, follow [Train an embedding model](https://docs.mivern.ai/forge/guides/train-embeddings). To inspect runs and compare scores, see [Inspect a run and its artifacts](https://docs.mivern.ai/forge/guides/inspect-a-run) and [Compare two runs](https://docs.mivern.ai/forge/guides/compare-runs).
