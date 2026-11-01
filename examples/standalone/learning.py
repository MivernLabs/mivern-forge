"""The same complete learning graph as learning.yaml, without registry wiring."""

import json
import math
from pathlib import Path

from pydantic import JsonValue, TypeAdapter

from mivern_forge import DatasetBinding, Pipeline, Step
from mivern_forge.adapters.base import ModelExport
from mivern_forge.adapters.datasets import PandasAdapter
from mivern_forge.adapters.training import SentenceTransformersAdapter, TrainingRequest


def verify_embeddings(model: ModelExport) -> dict[str, JsonValue]:
    from sentence_transformers import SentenceTransformer

    encoder = SentenceTransformer(
        str(model.path),
        device="cpu",
        local_files_only=True,
        trust_remote_code=False,
        model_kwargs={"disable_mmap": True},
    )
    encoded = encoder.encode(
        ["Where can I buy a train ticket?", "How do I purchase a rail ticket?"],
        normalize_embeddings=True,
        show_progress_bar=False,
    )
    vectors = TypeAdapter(list[list[float]]).validate_python(encoded.tolist())
    if len(vectors) != 2 or any(len(vector) != 384 for vector in vectors):
        raise ValueError("The MiniLM smoke test expects two 384-dimensional embeddings")
    if not all(math.isfinite(value) for vector in vectors for value in vector):
        raise ValueError("Inference produced nonfinite embeddings")
    norms = [math.sqrt(sum(value * value for value in vector)) for vector in vectors]
    if not all(abs(norm - 1.0) < 1e-5 for norm in norms):
        raise ValueError("Inference embeddings are not normalized")
    return {"examples": 2, "dimensions": 384, "all_finite": True, "normalized": True}


def make_pipeline() -> Pipeline:
    tables = PandasAdapter(max_source_bytes=16384)
    trainer = SentenceTransformersAdapter(model="model", device="cpu")
    pairs = Step("pairs", tables.read_csv, inputs={"path": "train.csv"})
    training = Step(
        "training",
        trainer.train,
        inputs={
            "request": TrainingRequest(
                dataset=DatasetBinding(
                    pairs.output,
                    fields={"query": "question", "positive": "paraphrase"},
                ),
                recipe={
                    "objective": "mnrl",
                    "epochs": 1.0,
                    "batch_size": 4,
                    "max_steps": 2,
                    "learning_rate": 0.00002,
                    "warmup_ratio": 0.0,
                    "seed": 42,
                },
            )
        },
    )
    inference = Step(
        "inference",
        verify_embeddings,
        inputs={"model": training.output},
        packages=("sentence-transformers", "torch", "numpy"),
    )
    return Pipeline(
        "standalone-minilm", [pairs, training, inference], base_dir=Path(__file__).parent
    )


if __name__ == "__main__":
    result = make_pipeline().run("./learning-runs", run_id="first")
    print(
        json.dumps(
            {
                "status": result.status,
                "inference": result["inference"].value,
                "model_path": str(result["training"].path),
                "model_ref": result["training"].ref.model_dump(mode="json"),
            }
        )
    )
