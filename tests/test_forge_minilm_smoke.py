from __future__ import annotations

import csv
import hashlib
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
import yaml
from test_forge_training_request import _inject_training

from mivern_forge.config import load_pipeline, load_pipeline_document
from mivern_forge.pipeline.authoring import ArtifactValue, Pipeline, PipelineResult

SAMPLE = Path(__file__).parents[1] / "examples" / "learning" / "minilm-smoke"


def _copy_sample(root: Path) -> Path:
    root.mkdir()
    (root / "data").mkdir()
    shutil.copyfile(SAMPLE / "pipeline.yaml", root / "pipeline.yaml")
    shutil.copyfile(SAMPLE / "data" / "train.csv", root / "data" / "train.csv")
    return root / "pipeline.yaml"


def _fixture_pipeline(root: Path) -> Pipeline:
    path = _copy_sample(root)
    model = root / "model"
    model.mkdir()
    (model / "modules.json").write_text("[]")
    (model / "model.safetensors").write_bytes(b"authored-model")
    return load_pipeline(path)


def _inventory(root: Path) -> dict[str, str]:
    result: dict[str, str] = {}
    for path in sorted(root.rglob("*")):
        if path.is_file():
            with path.open("rb") as stream:
                result[path.relative_to(root).as_posix()] = hashlib.file_digest(
                    stream, "sha256"
                ).hexdigest()
    return result


def _assert_training_lineage(result: PipelineResult) -> None:
    manifests = {}
    for step in result.outputs.values():
        value = step.outputs["result"]
        assert isinstance(value, ArtifactValue)
        _, manifest = value.store.read(value.ref)
        manifests[value.ref.artifact_id] = manifest
    target = result["pairs"].ref.identity()
    pending = [result["training"].ref.identity()]
    reached = set()
    while pending:
        identity = pending.pop()
        if identity.artifact_id in reached:
            continue
        reached.add(identity.artifact_id)
        manifest = manifests[identity.artifact_id]
        pending.extend(manifest.lineage)
    assert target.artifact_id in reached
    assert manifests[result["training"].ref.artifact_id].lineage


def test_smoke_sample_is_small_independent_and_explicit() -> None:
    with (SAMPLE / "data" / "train.csv").open(newline="") as stream:
        reader = csv.DictReader(stream)
        assert reader.fieldnames == ["question", "paraphrase"]
        rows = list(reader)
    assert len(rows) == 16
    assert len({row["question"] for row in rows}) == 16
    assert len({row["paraphrase"] for row in rows}) == 16
    assert all(row["question"].strip() and row["paraphrase"].strip() for row in rows)
    document = yaml.safe_load((SAMPLE / "pipeline.yaml").read_text())
    assert document["executor"] == {"type": "local", "concurrency": 1}
    assert document["adapters"] == {
        "tables": {"type": "pandas", "config": {"max_source_bytes": 16384}},
        "trainer": {"type": "sentence_transformers", "config": {"model": "model", "device": "cpu"}},
    }
    assert document["steps"]["training"]["inputs"]["request"] == {
        "dataset": {
            "from": "step://pairs/result",
            "fields": {"query": "question", "positive": "paraphrase"},
        },
        "recipe": {
            "objective": "mnrl",
            "epochs": 1.0,
            "batch_size": 4,
            "max_steps": 2,
            "learning_rate": 0.00002,
            "warmup_ratio": 0.0,
            "seed": 42,
        },
    }
    assert (SAMPLE / "data" / "train.csv").stat().st_size < 16384
    assert "mivern_embed" not in (SAMPLE / "pipeline.yaml").read_text()


def test_modal_template_preserves_the_same_graph_and_requires_launch_configuration() -> None:
    local = yaml.safe_load((SAMPLE / "pipeline.yaml").read_text())
    remote = yaml.safe_load((SAMPLE / "pipeline.modal.yaml.example").read_text())
    assert {key: value for key, value in local.items() if key not in {"executor", "steps"}} == {
        key: value for key, value in remote.items() if key not in {"executor", "steps"}
    }
    assert {name: remote["steps"][name] for name in local["steps"]} == local["steps"]
    assert set(remote["steps"]) == set(local["steps"]) | {"inference"}
    assert remote["executor"]["type"] == "modal"
    assert remote["executor"]["deadline"] == "REPLACE_WITH_FUTURE_UTC_DEADLINE"
    assert remote["executor"]["profile"]["paths"] == {
        "resources": "/workspace/resources",
        "artifacts": "/workspace/minilm-smoke-artifacts",
        "receipts": "/workspace/minilm-smoke-receipts",
        "base_dir": "/workspace/resources/minilm-smoke",
    }
    with pytest.raises(ValueError):
        load_pipeline_document(remote, base_dir=SAMPLE)
    remote["executor"]["deadline"] = "2030-10-29T12:00:00Z"
    configured = load_pipeline_document(remote, base_dir=SAMPLE)
    assert configured.name == "minilm-smoke"
    assert configured.steps == ()  # No laptop model/data reads for Modal compilation.


def test_smoke_yaml_plans_real_resource_bindings(tmp_path: Path) -> None:
    pipeline = _fixture_pipeline(tmp_path / "sample")
    first = pipeline.plan(tmp_path / "planning")
    assert first.steps[0].name == "pairs"
    training = next(step for step in first.steps if step.name == "training")
    assert training.cache == "never" and not training.operation.replay_safe
    source = tmp_path / "sample" / "data" / "train.csv"
    source.write_text(source.read_text().replace("bread fresh", "bread soft", 1))
    assert (
        load_pipeline(tmp_path / "sample" / "pipeline.yaml").plan(tmp_path / "later").key
        != first.key
    )


def test_smoke_yaml_runs_real_dataset_path_and_reattaches_without_training(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pipeline = _fixture_pipeline(tmp_path / "sample")
    initial = _inventory(tmp_path / "sample" / "model")
    calls = _inject_training(monkeypatch)
    result = pipeline.run(tmp_path / "run", run_id="smoke")
    assert result.status == "succeeded"
    rows = calls["rows"]
    assert isinstance(rows, list) and len(rows) == 16
    assert rows[0] == {
        "anchor": "How can I keep bread fresh longer?",
        "positive": "What is a good way to store bread so it stays fresh?",
    }
    arguments = calls["arguments"]
    assert isinstance(arguments, dict)
    assert arguments["max_steps"] == 2 and arguments["per_device_train_batch_size"] == 4
    assert arguments["use_cpu"] is True and arguments["push_to_hub"] is False
    assert calls["loss"] == "mnrl" and calls["resume"] is False
    assert (result["training"].path / "model.safetensors").read_bytes() == b"trained-model"
    _assert_training_lineage(result)
    trainer = calls["trainer"]
    before = set((tmp_path / "run" / "work").iterdir())
    restored = load_pipeline(tmp_path / "sample" / "pipeline.yaml").run(
        tmp_path / "run", run_id="smoke"
    )
    assert restored.status == "succeeded"
    assert restored["training"].ref == result["training"].ref
    assert calls["trainer"] is trainer
    assert set((tmp_path / "run" / "work").iterdir()) == before
    assert _inventory(tmp_path / "sample" / "model") == initial


def test_corrupt_trained_artifact_rejects_reattachment_without_replay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pipeline = _fixture_pipeline(tmp_path / "sample")
    calls = _inject_training(monkeypatch)
    result = pipeline.run(tmp_path / "run", run_id="smoke")
    trainer = calls["trainer"]
    payload = result["training"].path / "model.safetensors"
    payload.chmod(0o644)
    payload.write_bytes(b"corrupt")
    with pytest.raises(ValueError, match="permit replay"):
        pipeline.run(tmp_path / "run", run_id="smoke")
    assert calls["trainer"] is trainer


@pytest.mark.skipif(
    os.environ.get("MIVERN_FORGE_TEST_MINILM") != "1",
    reason="Explicit opt-in and a separately prepared pinned MiniLM export are required",
)
def test_opt_in_real_minilm_two_step_training_and_inference(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    configured = os.environ.get("MIVERN_FORGE_MINILM_MODEL")
    assert configured, "Set MIVERN_FORGE_MINILM_MODEL to the prepared model's absolute directory"
    model = Path(configured)
    assert model.is_absolute() and model.is_dir()
    subprocess.run(
        [sys.executable, "-B", str(SAMPLE / "prepare_model.py"), "--destination", str(model)],
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    )
    initial = _inventory(model)
    for name in ("HF_HUB_OFFLINE", "TRANSFORMERS_OFFLINE", "HF_DATASETS_OFFLINE"):
        monkeypatch.setenv(name, "1")
    monkeypatch.setenv("TOKENIZERS_PARALLELISM", "false")
    import socket

    def deny_network(*args: object, **kwargs: object) -> None:
        raise AssertionError("The pinned MiniLM training smoke test must stay offline")

    monkeypatch.setattr(socket.socket, "connect", deny_network)
    monkeypatch.setattr(socket, "create_connection", deny_network)
    import numpy as np
    import torch
    from safetensors import safe_open
    from sentence_transformers import SentenceTransformer

    previous_threads = torch.get_num_threads()
    torch.set_num_threads(1)
    try:
        path = _copy_sample(tmp_path / "sample")
        document = yaml.safe_load(path.read_text())
        document["adapters"]["trainer"]["config"]["model"] = str(model)
        pipeline = load_pipeline_document(document, base_dir=path.parent)
        result = pipeline.run(tmp_path / "run", run_id="actual-minilm")
        assert result.status == "succeeded"
        exported = result["training"].path
        loaded = SentenceTransformer(
            str(exported), local_files_only=True, trust_remote_code=False, device="cpu"
        )
        embeddings = loaded.encode(
            ["Where can I buy a train ticket?", "How do I purchase a rail ticket?"],
            normalize_embeddings=True,
            show_progress_bar=False,
        )
        assert embeddings.shape == (2, 384)
        assert np.isfinite(embeddings).all()
        assert np.allclose(np.linalg.norm(embeddings, axis=1), 1.0, atol=1e-5)
        with (
            safe_open(model / "model.safetensors", framework="pt", device="cpu") as before,
            safe_open(exported / "model.safetensors", framework="pt", device="cpu") as after,
        ):
            # This older upstream checkpoint persists a position-ID buffer that
            # current Transformers regenerates instead of serializing.
            parameters = set(before.keys()) - {"embeddings.position_ids"}
            assert parameters == set(after.keys())
            assert any(
                not torch.equal(before.get_tensor(name), after.get_tensor(name))
                for name in parameters
            )
        _assert_training_lineage(result)
        workdirs = set((tmp_path / "run" / "work").iterdir())
        restored = pipeline.run(tmp_path / "run", run_id="actual-minilm")
        assert restored.status == "succeeded"
        assert restored["training"].ref == result["training"].ref
        assert set((tmp_path / "run" / "work").iterdir()) == workdirs
        assert _inventory(model) == initial
    finally:
        torch.set_num_threads(previous_threads)
