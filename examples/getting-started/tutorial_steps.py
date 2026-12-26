import pandas as pd

from mivern_forge import ModelExport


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
