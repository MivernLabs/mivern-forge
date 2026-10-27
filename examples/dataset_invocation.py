"""Deliver dataset preparation and reporting through the same typed task bridge."""

from __future__ import annotations

import argparse
import hashlib
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TypeVar

import dataset_pipeline
from pydantic import BaseModel, Field

from mivern_forge.execution.invocations import InvocationController
from mivern_forge.execution.local import QueuedLocalProvider
from mivern_forge.execution.tasks import OperationTaskAdapter, TaskInvocation, TaskResult
from mivern_forge.pipeline.artifacts import (
    ArtifactDraft,
    ArtifactManifest,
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

ParametersT = TypeVar("ParametersT", bound=BaseModel)
REPORT_CONTRACT = "example.number_summary/v1"


class SummaryParameters(Record):
    label: str = Field(default="authored numbers", min_length=1, max_length=100)


class NumberSummary(Record):
    label: str
    rows: int = Field(ge=1, le=100)
    total: int
    minimum: int
    maximum: int
    source_artifact_id: str = Field(pattern=r"^[0-9a-f]{64}$")


def bind_summary(raw: BaseModel, base: Path) -> BoundParameters:
    if not isinstance(raw, SummaryParameters):
        raise TypeError("Expected summary parameters")
    return BoundParameters(raw, raw.model_dump(mode="json"))


def summarize_dataset(context: TaskContext, raw: BaseModel) -> dict[str, ArtifactDraft]:
    if not isinstance(raw, SummaryParameters):
        raise TypeError("Expected summary parameters")
    rows = dataset_pipeline.read_rows((context.inputs["dataset"] / "rows.jsonl").read_bytes())
    values = []
    for row in rows:
        context.check_cancelled()
        values.append(row.value)
    report = NumberSummary(
        label=raw.label,
        rows=len(values),
        total=sum(values),
        minimum=min(values),
        maximum=max(values),
        source_artifact_id=context.input_refs["dataset"].artifact_id,
    )
    output = context.workdir / "report"
    output.mkdir()
    (output / "summary.json").write_bytes(canonical_bytes(report.model_dump(mode="json")))
    context.log(f"Summarized {report.rows} authored rows")
    return {
        "report": ArtifactDraft(
            kind="report",
            contract=REPORT_CONTRACT,
            files={"summary.json": "application/json"},
            metadata={"authored_example": True},
        )
    }


def validate_summary(root: Path, manifest: ArtifactManifest) -> None:
    if {item.path for item in manifest.payloads} != {"summary.json"}:
        raise ValueError("A number summary requires exactly summary.json")
    NumberSummary.model_validate_json((root / "summary.json").read_bytes())


def make_registry() -> OperationRegistry:
    registry = dataset_pipeline.make_registry()
    registry.contracts.register(REPORT_CONTRACT, validate_summary)
    registry.register(
        Operation(
            name="example.dataset.summarize@1",
            parameters=SummaryParameters,
            bind=bind_summary,
            execute=summarize_dataset,
            inputs={"dataset": Port(kind="dataset", contract=dataset_pipeline.CONTRACT)},
            outputs={"report": Port(kind="report", contract=REPORT_CONTRACT)},
            code_sha256=code_identity(Path(__file__), Path(dataset_pipeline.__file__)),
            environment_sha256=environment_identity("pydantic", "pyyaml"),
            replay_safe=True,
            default_cache="reuse",
        )
    )
    return registry


def deliver_task(
    adapter: OperationTaskAdapter[ParametersT],
    request: TaskInvocation[ParametersT],
    workspace: Path,
) -> TaskResult:
    provider = QueuedLocalProvider(
        workspace / "provider",
        request_model=adapter.request_model,
        result_model=TaskResult,
        worker_key=adapter.worker_key,
        worker=adapter.worker,
    )
    controller = InvocationController(
        workspace / "controller",
        provider,
        adapter.request_model,
        TaskResult,
        worker_key=adapter.worker_key,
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
            raise ValueError("Pending local work must have an accepted handle")
        provider.run(queued.handle)
    controller.reconcile()
    result = controller.result()
    adapter.verify_result(request, result)
    return result


def job_id(workspace: Path, operation: str) -> str:
    return hashlib.sha256(f"{workspace}:{operation}".encode()).hexdigest()[:32]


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
    registry = make_registry()
    runner = LocalRunner(workspace / "pipeline", registry)
    preparation = OperationTaskAdapter(
        operation_name="example.dataset.prepare@1",
        parameters_model=dataset_pipeline.PrepareParameters,
        registry=registry,
        runner=runner,
    )
    prepare_request = preparation.prepare(
        dataset_pipeline.PrepareParameters(resource=str(resource)),
        job_id=job_id(workspace, "prepare"),
        invocation_id=args.invocation_id,
        run_id="dataset-example",
        base_dir=resource.parent,
        inputs={},
    )
    prepared = deliver_task(preparation, prepare_request, workspace / "preparation")
    summary = OperationTaskAdapter(
        operation_name="example.dataset.summarize@1",
        parameters_model=SummaryParameters,
        registry=registry,
        runner=runner,
    )
    summary_request = summary.prepare(
        SummaryParameters(),
        job_id=job_id(workspace, "summary"),
        invocation_id=args.invocation_id,
        run_id="summary-example",
        base_dir=resource.parent,
        inputs={"dataset": prepared.outputs["dataset"]},
    )
    summarized = deliver_task(summary, summary_request, workspace / "summary")
    report_root, _ = runner.store.read(summarized.outputs["report"])
    report = NumberSummary.model_validate_json((report_root / "summary.json").read_bytes())
    events = runner.state.logs(prepared.run_id)
    print(
        json.dumps(
            {
                "state": "succeeded",
                "invocation_id": prepared.invocation_id,
                "artifact_id": prepared.outputs["dataset"].artifact_id,
                "report_artifact_id": summarized.outputs["report"].artifact_id,
                "pipeline_run_id": prepared.run_id,
                "pipeline_started_events": sum(event["event"] == "started" for event in events),
                "summary": report.model_dump(mode="json"),
            }
        )
    )


if __name__ == "__main__":
    main()
