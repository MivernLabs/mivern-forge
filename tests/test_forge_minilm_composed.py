from __future__ import annotations

import csv
import hashlib
import json
import os
import shutil
import socket
import subprocess
import sys
from pathlib import Path

import numpy as np
import pytest
import yaml
from numpy.typing import NDArray
from pandas import DataFrame
from test_forge_training_request import _inject_training

from mivern_forge.config import load_pipeline, load_pipeline_document
from mivern_forge.pipeline.authoring import ArtifactValue, PipelineResult

SAMPLE = Path(__file__).parents[1] / "examples" / "learning" / "minilm-composed"


def _copy_sample(root: Path) -> Path:
    shutil.copytree(SAMPLE, root, ignore=shutil.ignore_patterns("model", ".forge*", "__pycache__"))
    return root / "pipeline.yaml"


def _fixture(root: Path) -> Path:
    path = _copy_sample(root)
    model = root / "model"
    model.mkdir()
    (model / "modules.json").write_text("[]")
    (model / "model.safetensors").write_bytes(b"authored-model")
    return path


def _inject_evaluation(monkeypatch: pytest.MonkeyPatch) -> None:
    def load(self: object, path: str, **kwargs: object) -> None:
        assert (Path(path) / "model.safetensors").read_bytes() in {
            b"authored-model",
            b"trained-model",
        }

    def encode(self: object, texts: list[str], **kwargs: object) -> NDArray[np.float64]:
        values: NDArray[np.float64] = np.zeros((len(texts), 384), dtype=np.float64)
        for index in range(len(texts)):
            values[index, index] = 1.0
        return values

    encoder = sys.modules["sentence_transformers"].__dict__["SentenceTransformer"]
    monkeypatch.setattr(encoder, "__init__", load)
    monkeypatch.setattr(encoder, "encode", encode, raising=False)


def _assert_lineage(result: PipelineResult) -> None:
    manifests = {}
    for completed in result.outputs.values():
        value = completed.outputs["result"]
        assert isinstance(value, ArtifactValue)
        _, manifest = value.store.read(value.ref)
        manifests[value.ref.artifact_id] = manifest
    reached: set[str] = set()
    pending = [result["evaluation"].ref.identity()]
    while pending:
        current = pending.pop()
        if current.artifact_id in reached:
            continue
        reached.add(current.artifact_id)
        pending.extend(manifests[current.artifact_id].lineage)
    assert {
        result[name].ref.artifact_id
        for name in ("first", "second", "merged", "training", "benchmark")
    } <= reached


def test_authored_sources_have_distinct_shapes_and_disjoint_benchmark() -> None:
    training: set[str] = set()
    for filename, columns in [
        ("first.csv", ["question", "paraphrase"]),
        ("second.csv", ["prompt", "answer"]),
    ]:
        with (SAMPLE / "data" / filename).open(newline="") as source:
            reader = csv.DictReader(source)
            assert reader.fieldnames == columns
            rows = list(reader)
        assert len(rows) == 8
        training.update(value.strip().casefold() for row in rows for value in row.values())
    with (SAMPLE / "data/benchmark.csv").open(newline="") as source:
        benchmark = list(csv.DictReader(source))
    assert len(benchmark) == 8
    assert training.isdisjoint(
        value.strip().casefold() for row in benchmark for value in row.values()
    )


def test_staging_pins_survive_git_text_normalization() -> None:
    staging = json.loads((SAMPLE / "staging.json").read_text())
    assert staging["file_count"] == 14
    for pin in staging["files"]:
        if not pin["path"].startswith("data/"):
            continue
        content = (SAMPLE / pin["path"]).read_bytes()
        assert b"\r" not in content
        assert len(content) == pin["size_bytes"]
        assert hashlib.sha256(content).hexdigest() == pin["sha256"]
    assert sum(pin["size_bytes"] for pin in staging["files"]) == staging["total_bytes"]


def test_yaml_composes_mapping_merge_training_evaluation_and_reattachment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = _fixture(tmp_path / "sample")
    calls = _inject_training(monkeypatch)
    _inject_evaluation(monkeypatch)
    pipeline = load_pipeline(path)
    result = pipeline.run(tmp_path / "run", run_id="composed")
    assert result.status == "succeeded"
    rows = calls["rows"]
    assert isinstance(rows, list) and len(rows) == 16
    merged = result["merged"].value
    assert isinstance(merged, DataFrame)
    assert set(merged.columns) == {"query", "positive"} and len(merged) == 16
    first, second = result["first"].value, result["second"].value
    assert isinstance(first, DataFrame) and isinstance(second, DataFrame)
    assert list(first.columns) == ["question", "paraphrase"]
    assert list(second.columns) == ["prompt", "answer"]
    report = result["evaluation"].value
    assert isinstance(report, dict)
    assert report["counts"] == {
        "benchmark_rows": 8,
        "training_rows": 16,
        "unique_queries": 8,
        "unique_documents": 8,
        "positive_edges": 8,
        "evaluated_queries": 8,
    }
    assert report["metrics"] == {"hit_rate_at_1": 1.0, "mean_reciprocal_rank": 1.0}
    assert report["quality_gate"] is None
    _assert_lineage(result)
    trainer = calls["trainer"]
    restored = load_pipeline(path).run(tmp_path / "run", run_id="composed")
    assert restored["evaluation"].ref == result["evaluation"].ref
    assert restored["training"].ref == result["training"].ref
    assert calls["trainer"] is trainer


def test_bad_source_mapping_fails_before_optimizer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = _fixture(tmp_path / "sample")
    document = yaml.safe_load(path.read_text())
    document["steps"]["merged"]["inputs"]["right"]["fields"]["positive"] = "missing"
    calls = _inject_training(monkeypatch)
    with pytest.raises(ValueError, match="missing"):
        load_pipeline_document(document, base_dir=path.parent).run(tmp_path / "run")
    assert "trainer" not in calls


def test_mapping_and_recipe_changes_need_no_adapter_edits(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = _fixture(tmp_path / "sample")
    initial = load_pipeline(path).plan(tmp_path / "planning")
    document = yaml.safe_load(path.read_text())
    source = path.parent / "data/second.csv"
    source.write_text(source.read_text().replace("prompt,answer", "request,response", 1))
    fields = document["steps"]["merged"]["inputs"]["right"]["fields"]
    fields.update(query="request", positive="response")
    document["steps"]["training"]["inputs"]["request"]["recipe"].update(
        max_steps=1, learning_rate=0.00003
    )
    updated = load_pipeline_document(document, base_dir=path.parent)
    assert updated.plan(tmp_path / "planning").key != initial.key
    calls = _inject_training(monkeypatch)
    _inject_evaluation(monkeypatch)
    assert updated.run(tmp_path / "run").status == "succeeded"
    arguments = calls["arguments"]
    assert isinstance(arguments, dict)
    assert arguments["max_steps"] == 1
    assert arguments["learning_rate"] == 0.00003


@pytest.mark.parametrize("step", ["training", "evaluation"])
def test_corrupt_outputs_follow_declared_replay_policy_without_retraining(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, step: str
) -> None:
    path = _fixture(tmp_path / "sample")
    calls = _inject_training(monkeypatch)
    _inject_evaluation(monkeypatch)
    pipeline = load_pipeline(path)
    result = pipeline.run(tmp_path / "run", run_id="corrupt")
    expected_report = result["evaluation"].value
    trainer = calls["trainer"]
    value = result[step].outputs["result"]
    assert isinstance(value, ArtifactValue)
    _, manifest = value.store.read(value.ref)
    payload = value.path / manifest.payloads[0].path
    payload.chmod(0o644)
    payload.write_bytes(b"corrupt")
    with pytest.raises(ValueError):
        value.store.read(value.ref)
    if step == "training":
        with pytest.raises(ValueError, match="permit replay"):
            load_pipeline(path).run(tmp_path / "run", run_id="corrupt")
    else:
        restored = load_pipeline(path).run(tmp_path / "run", run_id="corrupt")
        assert restored["evaluation"].ref != value.ref
        assert restored["evaluation"].value == expected_report
    assert calls["trainer"] is trainer


def test_modal_document_defers_all_body_reads_and_preserves_graph() -> None:
    local = yaml.safe_load((SAMPLE / "pipeline.yaml").read_text())
    remote = yaml.safe_load((SAMPLE / "pipeline.modal.yaml.example").read_text())
    remote["executor"]["deadline"] = "2030-01-01T00:00:00Z"
    assert load_pipeline_document(remote, base_dir=SAMPLE).steps == ()
    remote["steps"]["evaluation"]["operation"] = local["steps"]["evaluation"]["operation"]
    assert remote["steps"] == local["steps"] and remote["adapters"] == local["adapters"]


@pytest.mark.skipif(
    os.environ.get("MIVERN_FORGE_TEST_COMPOSED_MINILM") != "1",
    reason="Explicit CPU integration opt-in and pinned local initialization required",
)
def test_opt_in_real_connected_training_and_benchmark(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    configured = os.environ.get("MIVERN_FORGE_MINILM_MODEL")
    assert configured
    model = Path(configured)
    assert model.is_absolute() and model.is_dir()
    verification = [
        sys.executable,
        "-B",
        str(SAMPLE.parent / "minilm-smoke/prepare_model.py"),
        "--destination",
        str(model),
    ]
    subprocess.run(verification, check=True, capture_output=True, text=True, timeout=30)
    before = hashlib.sha256((model / "model.safetensors").read_bytes()).hexdigest()

    def deny_network(*args: object, **kwargs: object) -> None:
        raise AssertionError("Connected MiniLM integration must remain offline")

    monkeypatch.setattr(socket.socket, "connect", deny_network)
    monkeypatch.setattr(socket, "create_connection", deny_network)
    for name in ("HF_HUB_OFFLINE", "TRANSFORMERS_OFFLINE", "HF_DATASETS_OFFLINE"):
        monkeypatch.setenv(name, "1")
    monkeypatch.setenv("TOKENIZERS_PARALLELISM", "false")
    import torch

    threads = torch.get_num_threads()
    torch.set_num_threads(1)
    try:
        path = _copy_sample(tmp_path / "sample")
        document = yaml.safe_load(path.read_text())
        document["adapters"]["trainer"]["config"]["model"] = str(model)
        pipeline = load_pipeline_document(document, base_dir=path.parent)
        result = pipeline.run(tmp_path / "run", run_id="real-composed")
        assert result.status == "succeeded"
        report = result["evaluation"].value
        assert isinstance(report, dict)
        assert report["counts"]["evaluated_queries"] == 8
        assert report["training_benchmark_disjoint"] is True
        assert all(0.0 <= metric <= 1.0 for metric in report["metrics"].values())
        print(json.dumps({"connected_minilm_report": report}, sort_keys=True))
        assert (
            hashlib.sha256((result["training"].path / "model.safetensors").read_bytes()).hexdigest()
            != before
        )
        _assert_lineage(result)
        restored = pipeline.run(tmp_path / "run", run_id="real-composed")
        assert restored["training"].ref == result["training"].ref
        assert restored["evaluation"].ref == result["evaluation"].ref
        assert hashlib.sha256((model / "model.safetensors").read_bytes()).hexdigest() == before
        subprocess.run(verification, check=True, capture_output=True, text=True, timeout=30)
    finally:
        torch.set_num_threads(threads)
