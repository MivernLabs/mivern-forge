from __future__ import annotations

import importlib.util
import json
import subprocess
import sys
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from types import ModuleType
from typing import TYPE_CHECKING, Protocol, runtime_checkable

import pytest
from pydantic import JsonValue

from mivern_forge.adapters.base import ModelExport, task_context
from mivern_forge.datasets.table import DatasetInput
from mivern_forge.pipeline.operations import TaskContext

if TYPE_CHECKING:
    import numpy as np
    from numpy.typing import NDArray

EVALUATOR = Path(__file__).resolve().parents[1] / "examples/learning/minilm-composed/evaluate.py"


@runtime_checkable
class Evaluate(Protocol):
    def __call__(
        self,
        model: ModelExport,
        benchmark: DatasetInput,
        training: DatasetInput,
        batch_size: int = 4,
    ) -> dict[str, JsonValue]: ...


@pytest.fixture
def evaluate() -> Evaluate:
    spec = importlib.util.spec_from_file_location("composed_evaluator", EVALUATOR)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    result: object = module.evaluate
    assert isinstance(result, Evaluate)
    return result


def _dataset(rows: list[tuple[object, object]]) -> DatasetInput:
    import pyarrow as pa

    table = pa.table({"question": [row[0] for row in rows], "answer": [row[1] for row in rows]})
    return DatasetInput((), table.schema, table.num_rows, table).select(
        {"query": "question", "positive": "answer"}
    )


def _context(root: Path, check: Callable[[], None] | None = None) -> TaskContext:
    return TaskContext(
        workdir=root,
        inputs={},
        input_refs={},
        input_manifests={},
        semantic_parameters={},
        log=lambda message: None,
        check_cancelled=check or (lambda: None),
    )


def _vector(first: float = 1.0, second: float = 0.0) -> NDArray[np.float64]:
    import numpy as np

    value = np.zeros(384, dtype=np.float64)
    value[:2] = first, second
    return value


def _runtime(
    monkeypatch: pytest.MonkeyPatch,
    vectors: dict[str, NDArray[np.float64]],
    transform: Callable[[NDArray[np.float64]], object] | None = None,
) -> dict[str, object]:
    import numpy as np

    calls: dict[str, object] = {"texts": []}

    class Encoder:
        def __init__(self, path: str, **kwargs: object) -> None:
            calls["load"] = {"path": path, **kwargs}

        def encode(self, texts: list[str], **kwargs: object) -> object:
            calls["encode"] = kwargs
            recorded = calls["texts"]
            assert isinstance(recorded, list)
            recorded.append(texts)
            value = np.stack([vectors[text] for text in texts])
            return transform(value) if transform is not None else value

    module = ModuleType("sentence_transformers")
    monkeypatch.setattr(module, "SentenceTransformer", Encoder, raising=False)
    monkeypatch.setitem(sys.modules, "sentence_transformers", module)
    return calls


def _training() -> DatasetInput:
    return _dataset([("training question", "training document")])


def test_worked_ranks_and_local_loading_flags(
    evaluate: Evaluate, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    calls = _runtime(
        monkeypatch,
        {"q1": _vector(), "q2": _vector(), "a": _vector(), "b": _vector(0.8, 0.6)},
    )
    with task_context(_context(tmp_path)):
        result = evaluate(
            ModelExport(tmp_path / "model"), _dataset([("q1", "a"), ("q2", "b")]), _training()
        )
    assert result["metrics"] == {"hit_rate_at_1": 0.5, "mean_reciprocal_rank": 0.75}
    assert result["counts"] == {
        "benchmark_rows": 2,
        "training_rows": 1,
        "unique_queries": 2,
        "unique_documents": 2,
        "positive_edges": 2,
        "evaluated_queries": 2,
    }
    assert calls["load"] == {
        "path": str(tmp_path / "model"),
        "device": "cpu",
        "local_files_only": True,
        "trust_remote_code": False,
        "model_kwargs": {"disable_mmap": True},
    }
    assert calls["encode"] == {
        "batch_size": 4,
        "convert_to_numpy": True,
        "normalize_embeddings": True,
        "show_progress_bar": False,
    }
    assert len(json.dumps(result, allow_nan=False).encode()) <= 16 * 1024
    assert result["quality_gate"] is None


def test_repeated_queries_preserve_all_positives_and_deduplicate_corpus(
    evaluate: Evaluate, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    calls = _runtime(
        monkeypatch,
        {"q1": _vector(), "q2": _vector(0, 1), "a": _vector(), "b": _vector(0, 1)},
    )
    benchmark = _dataset([("q1", "a"), ("q1", "b"), ("q1", "a"), ("q2", "b")])
    with task_context(_context(tmp_path)):
        result = evaluate(ModelExport(tmp_path), benchmark, _training())
    assert calls["texts"] == [["q1", "q2"], ["a", "b"]]
    assert result["metrics"] == {"hit_rate_at_1": 1.0, "mean_reciprocal_rank": 1.0}
    counts = result["counts"]
    assert isinstance(counts, dict)
    assert counts["benchmark_rows"] == 4
    assert counts["positive_edges"] == 3


def test_nonpositive_ties_rank_before_positive(
    evaluate: Evaluate, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _runtime(monkeypatch, {text: _vector() for text in ("q1", "q2", "a", "b")})
    with task_context(_context(tmp_path)):
        result = evaluate(ModelExport(tmp_path), _dataset([("q1", "a"), ("q2", "b")]), _training())
    assert result["metrics"] == {"hit_rate_at_1": 0.0, "mean_reciprocal_rank": 0.5}


@pytest.mark.parametrize("training_row", [(" Q1 ", "other"), ("other", " A "), (" A ", "other")])
def test_overlap_in_either_role_rejects_before_loading(
    evaluate: Evaluate,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    training_row: tuple[str, str],
) -> None:
    calls = _runtime(monkeypatch, {})
    with task_context(_context(tmp_path)), pytest.raises(ValueError, match="overlap"):
        evaluate(ModelExport(tmp_path), _dataset([("q1", "a")]), _dataset([training_row]))
    assert "load" not in calls


@pytest.mark.parametrize("bad", [None, "", "  ", 3, ["nested"]])
def test_invalid_text_rejects_before_loading(
    evaluate: Evaluate, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, bad: object
) -> None:
    calls = _runtime(monkeypatch, {})
    with task_context(_context(tmp_path)), pytest.raises(ValueError, match="scalar text"):
        evaluate(ModelExport(tmp_path), _dataset([(bad, "a")]), _training())
    assert "load" not in calls


@pytest.mark.parametrize("rows", [0, 65])
def test_row_allowance_before_loading(
    evaluate: Evaluate, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, rows: int
) -> None:
    calls = _runtime(monkeypatch, {})
    with task_context(_context(tmp_path)), pytest.raises(ValueError, match="between 1 and 64"):
        evaluate(ModelExport(tmp_path), _dataset([("q", "a")] * rows), _training())
    assert "load" not in calls


def test_scan_enforces_bound_even_if_declared_count_is_wrong(
    evaluate: Evaluate, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    calls = _runtime(monkeypatch, {})
    source = replace(_dataset([("q", "a")] * 65), _rows=64)
    with task_context(_context(tmp_path)), pytest.raises(ValueError, match="row allowance"):
        evaluate(ModelExport(tmp_path), source, _training())
    assert "load" not in calls


def test_text_byte_bound_before_loading(
    evaluate: Evaluate, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    calls = _runtime(monkeypatch, {})
    with task_context(_context(tmp_path)), pytest.raises(ValueError, match="byte allowance"):
        evaluate(ModelExport(tmp_path), _dataset([("q" * 4097, "a")]), _training())
    assert "load" not in calls


def _bad_norm(value: NDArray[np.float64]) -> object:
    return value * 2


def _bad_shape(value: NDArray[np.float64]) -> object:
    return value[:, :383]


def _nan(value: NDArray[np.float64]) -> object:
    value[0, 0] = float("nan")
    return value


def _infinity(value: NDArray[np.float64]) -> object:
    value[0, 0] = float("inf")
    return value


@pytest.mark.parametrize("transform", [_bad_norm, _bad_shape, _nan, _infinity])
def test_invalid_embeddings_reject(
    evaluate: Evaluate,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    transform: Callable[[NDArray[np.float64]], object],
) -> None:
    _runtime(monkeypatch, {"q": _vector(), "a": _vector()}, transform)
    with task_context(_context(tmp_path)), pytest.raises(ValueError, match="embeddings"):
        evaluate(ModelExport(tmp_path), _dataset([("q", "a")]), _training())


def test_cancellation_before_loading(
    evaluate: Evaluate, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    calls = _runtime(monkeypatch, {})

    def cancel() -> None:
        raise RuntimeError("cancelled")

    with task_context(_context(tmp_path, cancel)), pytest.raises(RuntimeError, match="cancelled"):
        evaluate(ModelExport(tmp_path), _dataset([("q", "a")]), _training())
    assert "load" not in calls


def test_source_import_without_ml_or_embed() -> None:
    script = """
import importlib.abc
import importlib.util
import sys
class Block(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] in {'numpy','sentence_transformers','torch','mivern_embed'}:
            raise AssertionError('Unexpected import: ' + fullname)
sys.meta_path.insert(0, Block())
spec = importlib.util.spec_from_file_location('isolated_evaluate', sys.argv[1])
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
assert callable(module.evaluate)
"""
    result = subprocess.run(
        [sys.executable, "-B", "-c", script, str(EVALUATOR)],
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert result.returncode == 0, result.stderr
