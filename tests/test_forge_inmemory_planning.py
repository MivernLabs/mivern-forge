from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path

import pytest
from forge_number_fixture import FIXTURES, Baseline, fixture_registry, unexpected_execution
from pydantic import BaseModel

from mivern_forge.pipeline.operations import BoundParameters
from mivern_forge.pipeline.planning import (
    PipelineSpec,
    StepSpec,
    compile_pipeline,
    compile_pipeline_spec,
)


def test_inmemory_compilation_keeps_fixed_file_plan_identity() -> None:
    registry = fixture_registry(unexpected_execution)
    spec = PipelineSpec.model_validate_json((FIXTURES / "pipeline.json").read_bytes())
    inline = compile_pipeline_spec(spec, FIXTURES, registry)
    loaded = compile_pipeline(FIXTURES / "pipeline.json", registry)
    baseline = Baseline.model_validate_json((FIXTURES / "baseline.json").read_bytes())
    assert inline.snapshot == loaded.snapshot
    assert inline.key == baseline.plan_key
    assert inline.default_run_id == baseline.run_id


def test_inmemory_binding_uses_declared_base_without_writing_config(tmp_path: Path) -> None:
    registry = fixture_registry(unexpected_execution)
    operation = registry.require("example.number@1")

    def bind(raw: BaseModel, base: Path) -> BoundParameters:
        return BoundParameters(raw, {"base": str(base), "value": raw.model_dump()})

    replaced = type(registry)(registry.contracts)
    replaced.register(replace(operation, bind=bind))
    spec = PipelineSpec(
        apiVersion="mivern.pipeline/v1",
        kind="Pipeline",
        name="inline",
        steps={"number": StepSpec(operation=operation.name, params={"value": 7})},
    )
    base = tmp_path / "not-created"
    plan = compile_pipeline_spec(spec, base, replaced)
    assert plan.steps[0].parameters.semantic == {"base": str(base.resolve()), "value": {"value": 7}}
    assert not base.exists()
    assert list(tmp_path.iterdir()) == []


def test_inmemory_compile_rejects_forged_spec_before_binding(tmp_path: Path) -> None:
    registry = fixture_registry(unexpected_execution)
    original = PipelineSpec.model_validate_json((FIXTURES / "pipeline.json").read_bytes())
    invalid = original.model_copy(update={"steps": {}})
    with pytest.raises(ValueError, match="steps"):
        compile_pipeline_spec(invalid, tmp_path, registry)
    assert list(tmp_path.iterdir()) == []


def test_file_and_inmemory_reject_the_same_undeclared_input(tmp_path: Path) -> None:
    registry = fixture_registry(unexpected_execution)
    payload = json.loads((FIXTURES / "pipeline.json").read_bytes())
    payload["steps"]["number"]["inputs"] = {"unexpected": "step://number/number"}
    spec = PipelineSpec.model_validate(payload)
    config = tmp_path / "invalid.json"
    config.write_text(json.dumps(payload))
    with pytest.raises(ValueError, match="Input ports"):
        compile_pipeline_spec(spec, tmp_path, registry)
    with pytest.raises(ValueError, match="Input ports"):
        compile_pipeline(config, registry)
