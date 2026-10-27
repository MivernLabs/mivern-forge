"""Write an authored number artifact and verify reuse on repeated invocation."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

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
    code_identity,
    environment_identity,
)
from mivern_forge.pipeline.runner import LocalRunner


class Number(Record):
    value: int


def validate_number(root: Path, manifest: ArtifactManifest) -> None:
    if {payload.path for payload in manifest.payloads} != {"number.json"}:
        raise ValueError("A number artifact requires exactly number.json")
    Number.model_validate_json((root / "number.json").read_bytes())


def bind_number(raw: BaseModel, base: Path) -> BoundParameters:
    return BoundParameters(raw, raw.model_dump(mode="json"))


def write_number(context: TaskContext, raw: BaseModel) -> dict[str, ArtifactDraft]:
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


def make_registry() -> OperationRegistry:
    contracts = ContractRegistry()
    contracts.register("example.number/v1", validate_number)
    registry = OperationRegistry(contracts)
    registry.register(
        Operation(
            name="example.number@1",
            parameters=Number,
            bind=bind_number,
            execute=write_number,
            inputs={},
            outputs={"number": Port(kind="number", contract="example.number/v1")},
            code_sha256=code_identity(Path(__file__)),
            environment_sha256=environment_identity("pydantic", "pyyaml"),
            replay_safe=True,
            default_cache="reuse",
        )
    )
    return registry


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workspace", type=Path)
    args = parser.parse_args()
    workspace = Path(args.workspace).resolve()
    workspace.mkdir(parents=True, exist_ok=True)
    config = workspace / "number-pipeline.json"
    config.write_bytes(
        canonical_bytes(
            {
                "apiVersion": "mivern.pipeline/v1",
                "kind": "Pipeline",
                "name": "number-example",
                "steps": {"number": {"operation": "example.number@1", "params": {"value": 7}}},
            }
        )
    )
    runner = LocalRunner(workspace, make_registry())
    status = runner.run(config)
    print(json.dumps({"status": status, "events": runner.state.logs(status["run_id"])}))


if __name__ == "__main__":
    main()
