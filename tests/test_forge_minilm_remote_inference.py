from __future__ import annotations

import csv
import importlib.util
import json
import subprocess
import sys
from pathlib import Path
from types import ModuleType

import numpy as np
import pytest
import yaml
from numpy.typing import NDArray

from mivern_forge.adapters.base import ModelExport

SAMPLE = Path(__file__).parents[1] / "examples" / "learning" / "minilm-smoke"
HELPER = SAMPLE / "modal" / "inference.py"


def _helper() -> ModuleType:
    specification = importlib.util.spec_from_file_location("minilm_smoke_inference", HELPER)
    assert specification is not None and specification.loader is not None
    module = importlib.util.module_from_spec(specification)
    specification.loader.exec_module(module)
    return module


def _inject_encoder(
    monkeypatch: pytest.MonkeyPatch,
    embeddings: NDArray[np.float64],
    *,
    failure: Exception | None = None,
) -> dict[str, object]:
    calls: dict[str, object] = {}

    class FakeEncoder:
        def __init__(self, path: str, **kwargs: object) -> None:
            calls["load"] = {"path": path, **kwargs}
            if failure is not None:
                raise failure

        def encode(self, texts: list[str], **kwargs: object) -> NDArray[np.float64]:
            calls["encode"] = {"texts": texts, **kwargs}
            return embeddings

    runtime = ModuleType("sentence_transformers")
    runtime.__dict__["SentenceTransformer"] = FakeEncoder
    monkeypatch.setitem(sys.modules, "sentence_transformers", runtime)
    return calls


def _unit_embeddings() -> NDArray[np.float64]:
    values: NDArray[np.float64] = np.zeros((2, 384), dtype=np.float64)
    values[0, 0] = values[1, 1] = 1.0
    return values


def test_helper_loads_offline_on_cpu_and_returns_bounded_inference_report(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    helper = _helper()
    calls = _inject_encoder(monkeypatch, _unit_embeddings())

    def installed_version(package: str) -> str:
        return {"sentence-transformers": "5.6.0", "torch": "2.11.0", "numpy": "2.4.0"}[package]

    monkeypatch.setattr(helper, "version", installed_version)
    model = ModelExport(tmp_path / "verified-model")
    report = helper.verify_embeddings(model)
    assert calls["load"] == {
        "path": str(model.path),
        "device": "cpu",
        "local_files_only": True,
        "trust_remote_code": False,
        "model_kwargs": {"disable_mmap": True},
    }
    assert calls["encode"] == {
        "texts": list(helper.TEXTS),
        "batch_size": 2,
        "convert_to_numpy": True,
        "normalize_embeddings": True,
        "show_progress_bar": False,
    }
    assert report == {
        "kind": "minilm-inference-smoke",
        "examples": 2,
        "dimensions": 384,
        "all_finite": True,
        "normalized": True,
        "norm_tolerance": 0.00001,
        "norms": [1.0, 1.0],
        "dependency_versions": {
            "sentence-transformers": "5.6.0",
            "torch": "2.11.0",
            "numpy": "2.4.0",
        },
        "qualification": "Inference integration check only; no model-quality claim.",
    }
    assert len(json.dumps(report, allow_nan=False).encode()) < 4096
    with (SAMPLE / "data" / "train.csv").open(newline="") as stream:
        training_texts = {text for row in csv.DictReader(stream) for text in row.values()}
    assert training_texts.isdisjoint(helper.TEXTS)


@pytest.mark.parametrize("invalid", ["nan", "infinite", "dimensions", "examples", "zero", "scale"])
def test_invalid_embeddings_cannot_become_successful_reports(
    invalid: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    values = _unit_embeddings()
    if invalid == "nan":
        values[0, 0] = np.nan
    elif invalid == "infinite":
        values[0, 0] = np.inf
    elif invalid == "dimensions":
        values = np.ones((2, 383), dtype=np.float64)
    elif invalid == "examples":
        values = np.ones((1, 384), dtype=np.float64)
    elif invalid == "zero":
        values[0, 0] = 0.0
    else:
        values[0, 0] = 2.0
    _inject_encoder(monkeypatch, values)
    with pytest.raises(ValueError, match="embeddings"):
        _helper().verify_embeddings(ModelExport(tmp_path / "model"))


def test_corrupt_export_load_error_propagates_without_a_report(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    primary = ValueError("Corrupt model weights")
    _inject_encoder(monkeypatch, _unit_embeddings(), failure=primary)
    with pytest.raises(ValueError, match="Corrupt model weights") as caught:
        _helper().verify_embeddings(ModelExport(tmp_path / "model"))
    assert caught.value is primary


def test_dependency_versions_are_bounded(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    helper = _helper()
    _inject_encoder(monkeypatch, _unit_embeddings())

    def oversized_version(package: str) -> str:
        return "x" * 129

    monkeypatch.setattr(helper, "version", oversized_version)
    with pytest.raises(ValueError, match="version exceeds"):
        helper.verify_embeddings(ModelExport(tmp_path / "model"))


def test_importing_helper_does_not_import_optional_runtime() -> None:
    script = """
import importlib.abc
import importlib.util
import sys
class BlockRuntime(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] in {'torch', 'numpy', 'sentence_transformers', 'mivern_embed'}:
            raise AssertionError('Unexpected optional import: ' + fullname)
sys.meta_path.insert(0, BlockRuntime())
spec = importlib.util.spec_from_file_location('inference', sys.argv[1])
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
assert callable(module.verify_embeddings)
"""
    subprocess.run([sys.executable, "-B", "-c", script, str(HELPER)], check=True, timeout=15)


def test_remote_yaml_consumes_published_model_with_exact_admitted_python_reference() -> None:
    document = yaml.safe_load((SAMPLE / "pipeline.modal.yaml.example").read_text())
    reference = "/opt/forge-smoke/inference.py:verify_embeddings"
    assert document["executor"]["profile"]["python_references"] == [reference]
    assert document["steps"]["inference"] == {
        "operation": {"python": reference},
        "inputs": {"model": "step://training/result"},
        "packages": ["sentence-transformers", "torch", "numpy"],
    }
