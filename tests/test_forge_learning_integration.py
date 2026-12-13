"""Authored framework consumption; no Embed, optimization or model runtime."""

from __future__ import annotations

import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from mivern_forge.execution.tasks import OperationTaskAdapter
from mivern_forge.pipeline.artifacts import ArtifactDraft, Producer, canonical_bytes
from mivern_forge.pipeline.learning import (
    TRAINING_PROVENANCE_KEY,
    EvaluationParameters,
    EvaluationReport,
    TrainingProvenance,
)
from mivern_forge.pipeline.runner import LocalRunner
from mivern_forge.pipeline.state import StateStore

ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = ROOT / "examples"


def test_standalone_dataset_model_report_and_reattachment(tmp_path: Path) -> None:
    command = [
        sys.executable,
        "-I",
        str(ROOT / "tests/fixtures/forge/run_invocation_isolated.py"),
        str(ROOT / "src"),
        str(EXAMPLES / "learning_pipeline.py"),
        str(tmp_path / "workspace"),
    ]
    results = []
    for _ in range(2):
        process = subprocess.run(
            command, cwd=tmp_path, capture_output=True, text=True, timeout=20, check=True
        )
        payload = json.loads(process.stdout)
        assert payload["fixture_only"] is True
        results.append(EvaluationReport.model_validate_json(json.dumps(payload["report"])))
    first, second = results
    assert first == second
    assert first.model.kind == "model"
    assert first.benchmark.kind == "dataset"
    assert first.values[0].value == 0.0
    assert first.values[0].coverage.expected == first.values[0].coverage.observed == 2
    events = StateStore(tmp_path / "workspace/pipeline").logs("fixture-construction")
    assert sum(event["event"] == "started" for event in events) == 1


def test_model_artifact_records_dataset_and_independent_resource_lineage(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.syspath_prepend(str(EXAMPLES))
    import learning_pipeline as example

    workspace = tmp_path / "full"
    report = example.run_example(workspace)
    registry = example.make_registry()
    runner = LocalRunner(workspace / "pipeline", registry)
    model_manifest_paths = list((workspace / "pipeline/artifacts").rglob("artifact.json"))
    manifests = [json.loads(path.read_bytes()) for path in model_manifest_paths]
    model = next(manifest for manifest in manifests if manifest["kind"] == "model")
    provenance = TrainingProvenance.model_validate(model["provenance"][TRAINING_PROVENANCE_KEY])
    assert provenance.dataset.kind == "dataset"
    assert provenance.dataset.artifact_id != report.benchmark.artifact_id
    assert provenance.model_key.startswith("model-")
    assert provenance.recipe_key.startswith("recipe-")
    assert provenance.model_capability == example.CAPABILITY
    assert model["lineage"] == [provenance.dataset.model_dump(mode="json")]
    assert model["provenance"]["fixture_only"] is True
    assert runner.state.logs("fixture-evaluation")


def test_existing_external_model_evaluates_without_recipe_or_training_history(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.syspath_prepend(str(EXAMPLES))
    import learning_pipeline as example
    from dataset_invocation import deliver_task, job_id

    registry = example.make_registry()
    runner = LocalRunner(tmp_path / "pipeline", registry)
    benchmark = example.prepare_dataset(
        runner,
        registry,
        example.RESOURCES / "benchmark.yaml",
        label="benchmark",
        workspace=tmp_path,
    )
    source = tmp_path / "external-source"
    source.mkdir()
    source.joinpath("model.json").write_bytes(
        canonical_bytes(
            example.ScalarModel(factor=2, bias=1, fixture_only=True).model_dump(mode="json")
        )
    )
    external = runner.store.publish(
        ArtifactDraft(
            kind="model", contract=example.MODEL_CONTRACT, files={"model.json": "application/json"}
        ),
        source,
        Producer(
            operation="example.external@1",
            code_sha256="a" * 64,
            environment_sha256="b" * 64,
            task_key="c" * 64,
        ),
        (),
        "external",
        "model",
    )
    evaluation = OperationTaskAdapter(
        operation_name="example.fixture.evaluate@1",
        parameters_model=EvaluationParameters,
        registry=registry,
        runner=runner,
    )
    request = evaluation.prepare(
        EvaluationParameters(protocol=str(example.RESOURCES / "protocol.yaml")),
        job_id=job_id(tmp_path, "external-evaluation"),
        invocation_id="2" * 32,
        run_id="external-evaluation",
        base_dir=example.RESOURCES,
        inputs={"model": external, "benchmark": benchmark},
    )
    result = deliver_task(evaluation, request, tmp_path / "evaluation")
    root, _ = runner.store.read(result.outputs["report"])
    report = EvaluationReport.model_validate_json(example.read_fixture(root / "report.json"))
    assert report.model == external.identity()
    assert report.values[0].value == 0.0
    with pytest.raises(ValueError, match="Unknown"):
        runner.state.logs("fixture-construction")


def test_reattached_report_cannot_hide_corrupt_model_payload(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.syspath_prepend(str(EXAMPLES))
    import learning_pipeline as example

    example.run_example(tmp_path)
    models = list((tmp_path / "pipeline/artifacts").rglob("model.json"))
    assert len(models) == 1
    models[0].write_bytes(b"corrupt model")
    with pytest.raises(ValueError, match="digest/size"):
        example.run_example(tmp_path)


def test_changed_recipe_requires_a_new_accepted_plan(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.syspath_prepend(str(EXAMPLES))
    import learning_pipeline as example

    resources = tmp_path / "resources"
    shutil.copytree(example.RESOURCES, resources)
    monkeypatch.setattr(example, "RESOURCES", resources)
    first = example.run_example(tmp_path / "run")
    recipe = resources / "recipe.yaml"
    recipe.write_text(recipe.read_text().replace("factor_increment: 1", "factor_increment: 2"))
    with pytest.raises(ValueError, match="identity|different|content"):
        example.run_example(tmp_path / "run")
    second = example.run_example(tmp_path / "fresh")
    assert first.model != second.model
    assert first.values[0].value == 0.0
    assert second.values[0].value == 4.5


@pytest.mark.parametrize(
    "field,replacement",
    [
        (
            "definition: example.mean_absolute_error/v1",
            "definition: example.mean_absolute_error/v2",
        ),
        ("unit: scalar", "unit: percent"),
        ("direction: minimize", "direction: maximize"),
        ("aggregation: mean", "aggregation: sum"),
    ],
)
def test_fixture_rejects_relabelled_metric_semantics(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    field: str,
    replacement: str,
) -> None:
    monkeypatch.syspath_prepend(str(EXAMPLES))
    import learning_pipeline as example

    resources = tmp_path / "resources"
    shutil.copytree(example.RESOURCES, resources)
    protocol = resources / "protocol.yaml"
    text = protocol.read_text()
    assert field in text
    protocol.write_text(text.replace(field, replacement))
    monkeypatch.setattr(example, "RESOURCES", resources)
    with pytest.raises(ValueError, match="metric definition"):
        example.run_example(tmp_path / "workspace")
    artifacts = list((tmp_path / "workspace/pipeline/artifacts").rglob("report.json"))
    assert artifacts == []
