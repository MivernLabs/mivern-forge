"""Small, explicit retrieval evaluation for the composed MiniLM example."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

from pydantic import JsonValue

from mivern_forge.adapters.base import ModelExport, current_task_context
from mivern_forge.datasets.table import DatasetInput

if TYPE_CHECKING:
    import numpy as np
    from numpy.typing import NDArray

MAX_ROWS = 64
MAX_TEXT_BYTES = 4096
MAX_REPORT_BYTES = 16 * 1024
EMBEDDING_DIMENSION = 384


def _pairs(dataset: DatasetInput, label: str) -> list[tuple[str, str]]:
    context = current_task_context()
    declared_rows = dataset.describe().rows
    if declared_rows is None or not 1 <= declared_rows <= MAX_ROWS:
        raise ValueError(f"{label} requires between 1 and {MAX_ROWS} rows")
    pairs: list[tuple[str, str]] = []
    for batch in dataset.scan(columns=("query", "positive"), batch_size=16):
        context.check_cancelled()
        if batch.nbytes > 2 * MAX_ROWS * MAX_TEXT_BYTES:
            raise ValueError(f"{label} exceeds the text byte allowance")
        for row in batch.to_pylist():
            texts: list[str] = []
            for role in ("query", "positive"):
                value = row[role]
                if not isinstance(value, str) or not value.strip():
                    raise ValueError(f"{label} {role} must be nonempty scalar text")
                if len(value.encode("utf-8")) > MAX_TEXT_BYTES:
                    raise ValueError(f"{label} {role} exceeds the text byte allowance")
                texts.append(value.strip())
            pairs.append((texts[0], texts[1]))
            if len(pairs) > MAX_ROWS:
                raise ValueError(f"{label} exceeds its row allowance")
    if len(pairs) != declared_rows:
        raise ValueError(f"{label} row count changed during scanning")
    return pairs


def _embeddings(value: object, rows: int) -> NDArray[np.float64]:
    import numpy as np

    values = np.asarray(value, dtype=np.float64)
    if values.shape != (rows, EMBEDDING_DIMENSION) or not np.isfinite(values).all():
        raise ValueError("Encoder must return finite Nx384 embeddings")
    norms = np.linalg.norm(values, axis=1)
    if not np.allclose(norms, 1.0, rtol=0.0, atol=1e-5):
        raise ValueError("Encoder must return unit-normalized embeddings")
    return values


def evaluate(
    model: ModelExport,
    benchmark: DatasetInput,
    training: DatasetInput,
    batch_size: int = 4,
) -> dict[str, JsonValue]:
    """Score all explicit positives against the complete bounded benchmark corpus.

    This measures the authored sample only. It makes no release or quality decision.
    Every training text must be disjoint from every benchmark text after strip/casefold.
    """
    if type(batch_size) is not int or not 1 <= batch_size <= MAX_ROWS:
        raise ValueError("batch_size must be between 1 and 64")
    context = current_task_context()
    context.check_cancelled()
    training_pairs = _pairs(training, "training")
    benchmark_pairs = _pairs(benchmark, "benchmark")
    training_texts = {text.casefold() for pair in training_pairs for text in pair}
    benchmark_texts = {text.casefold() for pair in benchmark_pairs for text in pair}
    if training_texts & benchmark_texts:
        raise ValueError("Training and benchmark texts overlap after strip/casefold")

    positives: dict[str, set[str]] = {}
    corpus: dict[str, int] = {}
    for query, document in benchmark_pairs:
        positives.setdefault(query, set()).add(document)
        corpus.setdefault(document, len(corpus))
    queries = list(positives)
    documents = list(corpus)
    context.log("Benchmark admitted: bounded rows and no training text overlap")
    context.check_cancelled()

    from sentence_transformers import SentenceTransformer

    encoder = SentenceTransformer(
        str(model.path),
        device="cpu",
        local_files_only=True,
        trust_remote_code=False,
        model_kwargs={"disable_mmap": True},
    )
    context.check_cancelled()
    query_vectors = _embeddings(
        encoder.encode(
            queries,
            batch_size=batch_size,
            convert_to_numpy=True,
            normalize_embeddings=True,
            show_progress_bar=False,
        ),
        len(queries),
    )
    context.check_cancelled()
    document_vectors = _embeddings(
        encoder.encode(
            documents,
            batch_size=batch_size,
            convert_to_numpy=True,
            normalize_embeddings=True,
            show_progress_bar=False,
        ),
        len(documents),
    )
    context.check_cancelled()
    ranks: list[int] = []
    for index, query in enumerate(queries):
        context.check_cancelled()
        scores = document_vectors @ query_vectors[index]
        relevant = {corpus[document] for document in positives[query]}
        best_positive = max(float(scores[position]) for position in relevant)
        ranks.append(
            1
            + sum(
                float(score) >= best_positive
                for position, score in enumerate(scores)
                if position not in relevant
            )
        )
    report: dict[str, JsonValue] = {
        "protocol": "composed-minilm-retrieval/v1",
        "metrics": {
            "hit_rate_at_1": sum(rank == 1 for rank in ranks) / len(ranks),
            "mean_reciprocal_rank": sum(1 / rank for rank in ranks) / len(ranks),
        },
        "metric_definitions": {
            "hit_rate_at_1": "Fraction of unique queries whose first positive has rank one",
            "mean_reciprocal_rank": "Mean reciprocal rank of the first explicit positive",
            "aggregation": "macro average over unique benchmark queries",
            "score": "cosine dot product of validated unit-normalized embeddings",
        },
        "rank_policy": "1 + count(nonpositive documents with score >= best positive score)",
        "counts": {
            "benchmark_rows": len(benchmark_pairs),
            "training_rows": len(training_pairs),
            "unique_queries": len(queries),
            "unique_documents": len(documents),
            "positive_edges": sum(len(values) for values in positives.values()),
            "evaluated_queries": len(ranks),
        },
        "training_benchmark_disjoint": True,
        "overlap_policy": "strip/casefold exact text comparison across both roles",
        "quality_gate": None,
    }
    encoded = json.dumps(report, allow_nan=False, ensure_ascii=False).encode("utf-8")
    if len(encoded) > MAX_REPORT_BYTES:
        raise ValueError("Evaluation report exceeds its byte allowance")
    context.check_cancelled()
    context.log("Completed full-corpus retrieval evaluation; no model-quality gate applied")
    return report
