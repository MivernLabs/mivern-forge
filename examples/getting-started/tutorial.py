import argparse
import json
from pathlib import Path

import pandas as pd

from mivern_forge import ArtifactLimits, DatasetBinding, ModelExport, Pipeline, Preparation, Step
from mivern_forge.adapters.datasets import PandasAdapter
from mivern_forge.adapters.hub import HubAdapter
from mivern_forge.adapters.training import SentenceTransformersAdapter, TrainingRequest


def strip_questions(dataset: pd.DataFrame) -> pd.DataFrame:
    return dataset.assign(question=dataset["question"].str.strip())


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


if __name__ == "__main__":
    main()
