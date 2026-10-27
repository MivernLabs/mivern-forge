"""Build and reuse a tiny authored dataset without model or provider dependencies."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from pydantic import BaseModel, Field

from mivern_forge.pipeline import artifacts, operations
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
    code_identity,
    environment_identity,
)
from mivern_forge.pipeline.runner import LocalRunner
from mivern_forge.resources import dataset as resource_format
from mivern_forge.resources.dataset import (
    ResolvedLocalDataset,
    load_dataset_resource,
    resolve_local_inputs,
)

MAX_BYTES = 32 * 1024
CONTRACT = "example.number_rows/v1"


class NumberRow(Record):
    item_id: str = Field(min_length=1, max_length=64)
    value: int = Field(ge=-1_000_000, le=1_000_000)


class BuildConfig(Record):
    multiplier: int = Field(ge=-100, le=100)


class PrepareParameters(Record):
    resource: str = Field(min_length=1)


def resolve_recipe(path: Path) -> ResolvedLocalDataset:
    spec = load_dataset_resource(path)
    if spec.adapter != "example.number_rows@1" or set(spec.inputs) != {"rows"}:
        raise ValueError("This example requires the number-rows adapter and one rows input")
    BuildConfig.model_validate(spec.config)
    return resolve_local_inputs(spec, path.parent, max_input_bytes=MAX_BYTES)


def read_rows(payload: bytes) -> list[NumberRow]:
    if len(payload) > MAX_BYTES:
        raise ValueError("Number rows exceed the authored example's byte limit")
    rows = [NumberRow.model_validate_json(line) for line in payload.splitlines()]
    if not rows or len(rows) > 100 or len({row.item_id for row in rows}) != len(rows):
        raise ValueError("The example requires 1–100 rows with distinct item IDs")
    return rows


def validate_dataset(root: Path, manifest: ArtifactManifest) -> None:
    if {payload.path for payload in manifest.payloads} != {"rows.jsonl"}:
        raise ValueError("A number dataset requires exactly rows.jsonl")
    with (root / "rows.jsonl").open("rb") as stream:
        read_rows(stream.read(MAX_BYTES + 1))


def bind_dataset(raw: BaseModel, base: Path) -> BoundParameters:
    if not isinstance(raw, PrepareParameters):
        raise TypeError("Expected dataset preparation parameters")
    path = (base / raw.resource).resolve()
    resolved = resolve_recipe(path)
    return BoundParameters(PrepareParameters(resource=str(path)), resolved.snapshot())


def prepare_dataset(context: TaskContext, raw: BaseModel) -> dict[str, ArtifactDraft]:
    if not isinstance(raw, PrepareParameters):
        raise TypeError("Expected dataset preparation parameters")
    resolved = resolve_recipe(Path(raw.resource))
    if resolved.snapshot() != context.semantic_parameters:
        raise ValueError("Dataset resource changed after planning")
    config = BuildConfig.model_validate(resolved.snapshot()["config"])
    output_rows = []
    for row in read_rows(resolved.input("rows").payload):
        context.check_cancelled()
        output_rows.append(NumberRow(item_id=row.item_id, value=row.value * config.multiplier))
    output = context.workdir / "dataset"
    output.mkdir()
    (output / "rows.jsonl").write_bytes(
        b"".join(canonical_bytes(row.model_dump(mode="json")) + b"\n" for row in output_rows)
    )
    return {
        "dataset": ArtifactDraft(
            kind="dataset",
            contract=CONTRACT,
            files={"rows.jsonl": "application/x-ndjson"},
            provenance={"authored_example": True, "resource": resolved.snapshot()},
            metadata={"rows": len(output_rows)},
        )
    }


def make_registry() -> OperationRegistry:
    contracts = ContractRegistry()
    contracts.register(CONTRACT, validate_dataset)
    registry = OperationRegistry(contracts)
    registry.register(
        Operation(
            name="example.dataset.prepare@1",
            parameters=PrepareParameters,
            bind=bind_dataset,
            execute=prepare_dataset,
            inputs={},
            outputs={"dataset": Port(kind="dataset", contract=CONTRACT)},
            code_sha256=code_identity(
                Path(__file__),
                Path(resource_format.__file__),
                Path(artifacts.__file__),
                Path(operations.__file__),
            ),
            environment_sha256=environment_identity("pydantic", "pyyaml"),
            replay_safe=True,
            default_cache="reuse",
        )
    )
    return registry


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workspace", type=Path)
    parser.add_argument(
        "--resource", type=Path, default=Path(__file__).parent / "datasets/numbers.yaml"
    )
    args = parser.parse_args()
    workspace = args.workspace.resolve()
    workspace.mkdir(parents=True, exist_ok=True)
    config = workspace / "dataset-pipeline.json"
    config.write_bytes(
        canonical_bytes(
            {
                "apiVersion": "mivern.pipeline/v1",
                "kind": "Pipeline",
                "name": "dataset-example",
                "steps": {
                    "prepare": {
                        "operation": "example.dataset.prepare@1",
                        "params": {"resource": str(args.resource.resolve())},
                    }
                },
            }
        )
    )
    runner = LocalRunner(workspace, make_registry())
    status = runner.run(config)
    print(json.dumps({"status": status, "events": runner.state.logs(status["run_id"])}))


if __name__ == "__main__":
    main()
