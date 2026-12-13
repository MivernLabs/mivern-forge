"""Authored numeric operation and identity pins captured before extraction."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

import pytest
from pydantic import BaseModel

from mivern_forge.pipeline.artifacts import (
    ArtifactDraft,
    ArtifactManifest,
    ContractRegistry,
    Record,
    canonical_bytes,
)
from mivern_forge.pipeline.operations import (
    BoundParameters,
    Operation,
    OperationRegistry,
    Port,
    TaskContext,
)

FIXTURES = Path(__file__).resolve().parent / "fixtures/forge"


class Number(Record):
    value: int


class Baseline(Record):
    plan_key: str
    run_id: str
    task_key: str
    manifest_sha256: str


def validate_number(root: Path, manifest: ArtifactManifest) -> None:
    if {payload.path for payload in manifest.payloads} != {"number.json"}:
        raise ValueError("Expected a single number payload")
    Number.model_validate_json((root / "number.json").read_bytes())


def fixture_registry(on_execute: Callable[[], None]) -> OperationRegistry:
    def bind(raw: BaseModel, base: Path) -> BoundParameters:
        return BoundParameters(raw, raw.model_dump(mode="json"))

    def execute(context: TaskContext, raw: BaseModel) -> dict[str, ArtifactDraft]:
        on_execute()
        output = context.workdir / "number"
        output.mkdir()
        (output / "number.json").write_bytes(canonical_bytes(raw.model_dump(mode="json")))
        return {
            "number": ArtifactDraft(
                kind="number",
                contract="example.number/v1",
                files={"number.json": "application/json"},
            )
        }

    contracts = ContractRegistry()
    contracts.register("example.number/v1", validate_number)
    registry = OperationRegistry(contracts)
    registry.register(
        Operation(
            name="example.number@1",
            parameters=Number,
            bind=bind,
            execute=execute,
            inputs={},
            outputs={"number": Port(kind="number", contract="example.number/v1")},
            # Fixed authored fixture fingerprints match the pre-extraction producer.
            code_sha256="1" * 64,
            environment_sha256="2" * 64,
            replay_safe=True,
            default_cache="reuse",
        )
    )
    return registry


def unexpected_execution() -> None:
    pytest.fail("The fixed completed number task must be reused")
