"""Queue, execute and reconcile a typed dataset invocation on local POSIX storage."""

from __future__ import annotations

import argparse
import hashlib
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import dataset_pipeline
from pydantic import Field

from mivern_forge.execution.invocations import (
    InvocationContext,
    InvocationController,
    InvocationRecord,
)
from mivern_forge.execution.local import QueuedLocalProvider
from mivern_forge.pipeline.artifacts import ArtifactRef, canonical_bytes
from mivern_forge.pipeline.operations import code_identity
from mivern_forge.pipeline.runner import LocalRunner
from mivern_forge.resources.dataset import ResolvedLocalDataset


class DatasetRequest(InvocationRecord):
    resource: str = Field(min_length=1)
    resource_key: str = Field(pattern=r"^dataset-[0-9a-f]{64}$")
    pipeline_workspace: str = Field(min_length=1)


class DatasetResult(InvocationRecord):
    dataset: ArtifactRef
    pipeline_run_id: str


def verify_dataset_binding(
    runner: LocalRunner, dataset: ArtifactRef, expected: ResolvedLocalDataset
) -> None:
    _, manifest = runner.store.read(dataset)
    if manifest.provenance.get("resource") != expected.snapshot():
        raise ValueError("Prepared artifact differs from the accepted invocation dataset resource")


def build_dataset(request: DatasetRequest, context: InvocationContext) -> DatasetResult:
    context.check_cancelled()
    resource = Path(request.resource)
    expected = dataset_pipeline.resolve_recipe(resource)
    if expected.key != request.resource_key:
        raise ValueError("Dataset inputs changed after invocation submission")
    workspace = Path(request.pipeline_workspace)
    workspace.mkdir(parents=True, exist_ok=True)
    config = workspace / "dataset-pipeline.json"
    config.write_bytes(
        canonical_bytes(
            {
                "apiVersion": "mivern.pipeline/v1",
                "kind": "Pipeline",
                "name": "dataset-invocation-example",
                "steps": {
                    "prepare": {
                        "operation": "example.dataset.prepare@1",
                        "params": {"resource": request.resource},
                    }
                },
            }
        )
    )
    runner = LocalRunner(workspace, dataset_pipeline.make_registry())
    status = runner.run(config)
    context.check_cancelled()
    task = runner.state.task(status["run_id"], "prepare")
    dataset = ArtifactRef.model_validate(json.loads(task["outputs_json"])["dataset"])
    verify_dataset_binding(runner, dataset, expected)
    context.log(f"Verified prepared dataset {dataset.artifact_id}")
    return DatasetResult(
        job_id=request.job_id,
        invocation_id=request.invocation_id,
        dataset=dataset,
        pipeline_run_id=status["run_id"],
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workspace", type=Path)
    parser.add_argument("--invocation-id", default="1" * 32)
    parser.add_argument(
        "--resource", type=Path, default=Path(__file__).parent / "datasets/numbers.yaml"
    )
    args = parser.parse_args()
    workspace = args.workspace.resolve()
    resource = args.resource.resolve()
    registry = dataset_pipeline.make_registry()
    worker_key = (
        "example.dataset@1:"
        + code_identity(Path(__file__), Path(dataset_pipeline.__file__))
        + ":"
        + registry.require("example.dataset.prepare@1").code_sha256
    )
    provider = QueuedLocalProvider(
        workspace / "provider",
        request_model=DatasetRequest,
        result_model=DatasetResult,
        worker_key=worker_key,
        worker=build_dataset,
    )
    controller = InvocationController(
        workspace / "controller",
        provider,
        DatasetRequest,
        DatasetResult,
        worker_key=worker_key,
    )
    expected = dataset_pipeline.resolve_recipe(resource)
    request = DatasetRequest(
        job_id=hashlib.sha256(str(workspace).encode()).hexdigest()[:32],
        invocation_id=args.invocation_id,
        resource=str(resource),
        resource_key=expected.key,
        pipeline_workspace=str(workspace / "pipeline"),
    )
    previous = controller.status(request.invocation_id)
    latest = controller.status()
    if previous is not None and latest is not None:
        if latest.intent.invocation_id != request.invocation_id:
            raise ValueError("This example only reattaches the latest invocation")
    deadline = previous.intent.deadline if previous else datetime.now(UTC) + timedelta(seconds=60)
    queued = controller.submit(request, deadline=deadline)
    if queued.outcome.state == "pending":
        if queued.handle is None:
            raise ValueError("Pending local work must have an accepted provider handle")
        provider.run(queued.handle)
    status = controller.reconcile()
    result = controller.result()
    runner = LocalRunner(workspace / "pipeline", registry)
    verify_dataset_binding(runner, result.dataset, expected)
    events = runner.state.logs(result.pipeline_run_id)
    print(
        json.dumps(
            {
                "state": status.outcome.state,
                "invocation_id": result.invocation_id,
                "artifact_id": result.dataset.artifact_id,
                "pipeline_run_id": result.pipeline_run_id,
                "pipeline_started_events": sum(event["event"] == "started" for event in events),
            }
        )
    )


if __name__ == "__main__":
    main()
