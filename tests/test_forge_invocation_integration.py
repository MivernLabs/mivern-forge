"""Stable records and isolated dataset consumption of the invocation lifecycle."""

from __future__ import annotations

import shutil
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path

import pytest
from pydantic import BaseModel, ValidationError

from mivern_forge.execution.invocations import InvocationContext, InvocationRecord
from mivern_forge.execution.tasks import OperationTaskAdapter
from mivern_forge.pipeline.planning import PipelineSpec
from mivern_forge.pipeline.runner import LocalRunner

ROOT = Path(__file__).resolve().parents[1]


def test_invocation_serialized_fields_are_preserved() -> None:
    payload = b'{"job_id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","invocation_id":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}'
    assert InvocationRecord.model_validate_json(payload).model_dump_json().encode() == payload


@pytest.mark.parametrize("field", ["job_id", "invocation_id"])
def test_identity_fields_keep_strict_lowercase_hex_validation(field: str) -> None:
    values = {"job_id": "a" * 32, "invocation_id": "b" * 32}
    values[field] = "A" * 32
    with pytest.raises(ValidationError, match=field):
        InvocationRecord.model_validate(values)


class ExampleResult(BaseModel):
    state: str
    invocation_id: str
    artifact_id: str
    pipeline_run_id: str
    pipeline_started_events: int
    report_artifact_id: str
    summary: dict[str, str | int]


def test_standalone_invocation_executes_dataset_once_and_reconciles_from_disk(
    tmp_path: Path,
) -> None:
    command = [
        sys.executable,
        "-I",
        str(ROOT / "tests/fixtures/forge/run_invocation_isolated.py"),
        str(ROOT / "src"),
        str(ROOT / "examples/dataset_invocation.py"),
        str(tmp_path / "workspace"),
    ]
    results = []
    for _ in range(2):
        process = subprocess.run(
            command, cwd=tmp_path, capture_output=True, text=True, timeout=20, check=True
        )
        results.append(ExampleResult.model_validate_json(process.stdout))
    first, second = results
    assert first.state == second.state == "succeeded"
    assert first.invocation_id == second.invocation_id
    assert first.artifact_id == second.artifact_id
    assert first.pipeline_run_id == second.pipeline_run_id
    assert first.pipeline_started_events == second.pipeline_started_events == 1
    assert first.report_artifact_id == second.report_artifact_id
    assert first.summary == {
        "label": "authored numbers",
        "rows": 3,
        "total": 12,
        "minimum": 2,
        "maximum": 6,
        "source_artifact_id": first.artifact_id,
    }
    process = subprocess.run(
        [*command, "--invocation-id", "2" * 32],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=20,
        check=True,
    )
    third = ExampleResult.model_validate_json(process.stdout)
    assert third.invocation_id != first.invocation_id
    assert third.artifact_id == first.artifact_id
    assert third.pipeline_run_id == first.pipeline_run_id
    assert third.pipeline_started_events == 1
    assert third.report_artifact_id == first.report_artifact_id


def test_reattached_dataset_receipt_does_not_hide_corrupt_artifacts(tmp_path: Path) -> None:
    workspace = tmp_path / "workspace"
    command = [
        sys.executable,
        "-I",
        str(ROOT / "tests/fixtures/forge/run_invocation_isolated.py"),
        str(ROOT / "src"),
        str(ROOT / "examples/dataset_invocation.py"),
        str(workspace),
    ]
    subprocess.run(command, cwd=tmp_path, capture_output=True, timeout=20, check=True)
    payloads = list((workspace / "pipeline/artifacts").rglob("rows.jsonl"))
    assert len(payloads) == 1
    payloads[0].write_bytes(b"corrupt\n")
    repeated = subprocess.run(
        command, cwd=tmp_path, capture_output=True, text=True, timeout=20, check=False
    )
    assert repeated.returncode != 0
    assert "digest/size mismatch" in repeated.stderr
    assert len(list((workspace / "pipeline/artifacts").rglob("rows.jsonl"))) == 1


def test_changed_recipe_during_planning_cannot_succeed_under_original_intent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    examples = ROOT / "examples"
    monkeypatch.syspath_prepend(str(examples))
    import dataset_invocation as example
    import dataset_pipeline

    shutil.copytree(examples / "datasets", tmp_path / "datasets")
    resource = tmp_path / "datasets/numbers.yaml"
    registry = example.make_registry()
    runner = LocalRunner(tmp_path / "pipeline", registry)
    adapter = OperationTaskAdapter(
        operation_name="example.dataset.prepare@1",
        parameters_model=dataset_pipeline.PrepareParameters,
        registry=registry,
        runner=runner,
    )
    request = adapter.prepare(
        dataset_pipeline.PrepareParameters(resource=str(resource)),
        job_id="a" * 32,
        invocation_id="b" * 32,
        run_id="resource-binding",
        base_dir=resource.parent,
        inputs={},
    )
    original = LocalRunner.run_spec

    def change_before_plan(
        self: LocalRunner,
        spec: PipelineSpec,
        *,
        base_dir: str | Path,
        run_id: str | None = None,
        resume: bool = False,
        expected_plan_key: str | None = None,
        check_cancelled: Callable[[], None] | None = None,
        log: Callable[[str], None] | None = None,
    ) -> dict[str, object]:
        text = resource.read_text()
        assert "multiplier: 2" in text
        resource.write_text(text.replace("multiplier: 2", "multiplier: 3"))
        return original(
            self,
            spec,
            base_dir=base_dir,
            run_id=run_id,
            resume=resume,
            expected_plan_key=expected_plan_key,
            check_cancelled=check_cancelled,
            log=log,
        )

    monkeypatch.setattr(LocalRunner, "run_spec", change_before_plan)
    context = InvocationContext(log=lambda message: None, check_cancelled=lambda: None)
    with pytest.raises(ValueError, match="plan"):
        adapter.worker(request, context)
    assert not runner.state.path.exists()
