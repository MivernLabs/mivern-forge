"""Measure how well an embedding model finds the answer to a held-out question."""

from __future__ import annotations

from pandas import DataFrame

from mivern_forge import Evaluation, Metric, Score
from mivern_forge.adapters.base import ModelExport

RECIPROCAL_RANK = Metric("mean_reciprocal_rank", version="1", higher_is_better=True)


def evaluate(model: ModelExport, benchmark: DataFrame) -> Evaluation:
    import torch
    from sentence_transformers import SentenceTransformer

    device = "cuda" if torch.cuda.is_available() else "cpu"
    encoder = SentenceTransformer(str(model.path), device=device, local_files_only=True)
    answers = list(dict.fromkeys(benchmark["answer"]))
    similarity = encoder.similarity(
        encoder.encode(list(benchmark["question"])), encoder.encode(answers)
    )
    total = 0.0
    for scores, answer in zip(similarity, benchmark["answer"], strict=True):
        rank = 1 + int((scores > scores[answers.index(answer)]).sum())
        total += 1 / rank
    count = len(benchmark)
    return Evaluation(
        benchmark="benchmark",
        settings={"candidates": len(answers)},
        scores=[Score(RECIPROCAL_RANK, total / count, evaluated=count, expected=count)],
    )
