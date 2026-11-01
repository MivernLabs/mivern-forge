"""Reload the published smoke-test model; this checks serving, not model quality."""

from __future__ import annotations

import json
from importlib.metadata import version

from pydantic import JsonValue

from mivern_forge.adapters.base import ModelExport

TEXTS = (
    "A blue kite floats above the empty beach.",
    "The old clock rings at noon in the quiet hall.",
)
DIMENSIONS = 384
NORM_TOLERANCE = 0.00001
MAX_REPORT_BYTES = 4096


def verify_embeddings(model: ModelExport) -> dict[str, JsonValue]:
    """Load only local inference files and validate two normalized CPU embeddings."""
    import numpy as np
    from sentence_transformers import SentenceTransformer

    encoder = SentenceTransformer(
        str(model.path),
        device="cpu",
        local_files_only=True,
        trust_remote_code=False,
        # A mounted Volume must be reloadable after this callback, even when
        # native model objects survive it. Keep weights in memory, not file maps.
        model_kwargs={"disable_mmap": True},
    )
    encoded = encoder.encode(
        list(TEXTS),
        batch_size=2,
        convert_to_numpy=True,
        normalize_embeddings=True,
        show_progress_bar=False,
    )
    embeddings = np.asarray(encoded, dtype=np.float64)
    if embeddings.shape != (len(TEXTS), DIMENSIONS):
        raise ValueError("Expected exactly two 384-dimensional MiniLM embeddings")
    if not np.isfinite(embeddings).all():
        raise ValueError("MiniLM smoke embeddings must contain only finite values")
    norms = np.linalg.norm(embeddings, axis=1)
    if not np.all(np.abs(norms - 1.0) <= NORM_TOLERANCE):
        raise ValueError("MiniLM smoke embeddings must have unit L2 norm")

    dependencies: dict[str, JsonValue] = {}
    for package in ("sentence-transformers", "torch", "numpy"):
        installed = version(package)
        if len(installed) > 128:
            raise ValueError("Dependency version exceeds the smoke report bound")
        dependencies[package] = installed
    report: dict[str, JsonValue] = {
        "kind": "minilm-inference-smoke",
        "examples": len(TEXTS),
        "dimensions": DIMENSIONS,
        "all_finite": True,
        "normalized": True,
        "norm_tolerance": NORM_TOLERANCE,
        "norms": [float(norm) for norm in norms],
        "dependency_versions": dependencies,
        "qualification": "Inference integration check only; no model-quality claim.",
    }
    if len(json.dumps(report, allow_nan=False).encode("utf-8")) > MAX_REPORT_BYTES:
        raise ValueError("MiniLM inference smoke report exceeds 4096 bytes")
    return report
