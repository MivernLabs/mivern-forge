"""Exercise training/evaluation contracts with arithmetic fixtures, without fitting a model."""

from __future__ import annotations

import argparse
import json
from collections.abc import Mapping
from pathlib import Path
from typing import Literal

import dataset_pipeline
from pydantic import BaseModel, Field

from mivern_forge.pipeline.artifacts import (
    ArtifactDraft,
    ArtifactManifest,
    ArtifactRef,
    Record,
    canonical_bytes,
)
from mivern_forge.pipeline.learning import (
    Coverage,
    EvaluationParameters,
    EvaluationReport,
    ScopedMetric,
    TrainingParameters,
    make_evaluation_operation,
    make_training_operation,
    register_learning_contracts,
)
from mivern_forge.pipeline.operations import (
    OperationRegistry,
    Port,
    TaskContext,
    code_identity,
    environment_identity,
)
from mivern_forge.pipeline.planning import PipelineSpec, StepSpec
from mivern_forge.pipeline.runner import LocalRunner, PipelineCancelled
from mivern_forge.pipeline.verification import StepCompletion
from mivern_forge.resources.learning import (
    BoundResource,
    EvaluationProtocol,
    MetricDefinition,
    ModelResource,
    TrainingRecipe,
)

MODEL_CONTRACT = "example.scalar_model/v1"
CAPABILITY = "example.scalar_predictor/v1"
MAX_BYTES = 32 * 1024
RESOURCES = Path(__file__).parent / "learning"
METRIC = MetricDefinition(
    id="mae",
    definition="example.mean_absolute_error/v1",
    unit="scalar",
    direction="minimize",
    aggregation="mean",
)


class ScalarModel(Record):
    factor: int = Field(ge=-100, le=100)
    bias: int = Field(ge=-100, le=100)
    fixture_only: Literal[True]
    construction_rows: int = Field(default=0, ge=0, le=100)


class ConstructionConfig(Record):
    factor_increment: int = Field(ge=-10, le=10)
    bias_increment: int = Field(ge=-10, le=10)


class EvaluationConfig(Record):
    expected_factor: int = Field(ge=-100, le=100)
    expected_bias: int = Field(ge=-100, le=100)


def read_fixture(path: Path) -> bytes:
    with path.open("rb") as stream:
        payload = stream.read(MAX_BYTES + 1)
    if len(payload) > MAX_BYTES:
        raise ValueError("Authored fixture exceeds its byte limit")
    return payload


def validate_model(root: Path, manifest: ArtifactManifest) -> None:
    if {payload.path for payload in manifest.payloads} != {"model.json"}:
        raise ValueError("The scalar fixture requires exactly model.json")
    ScalarModel.model_validate_json(read_fixture(root / "model.json"))


def construct_model(
    context: TaskContext, model: BoundResource[ModelResource], recipe: BoundResource[TrainingRecipe]
) -> ArtifactDraft:
    if model.spec.adapter != "example.fixture.scalar@1":
        raise ValueError("This fixture requires the scalar initialization adapter")
    if set(model.spec.inputs) != {"initialization"} or model.spec.config != {"fixture_only": True}:
        raise ValueError("The fixture requires one declared initialization and fixture-only config")
    initial = ScalarModel.model_validate_json(model.input("initialization").payload)
    config = ConstructionConfig.model_validate(recipe.spec.config)
    rows = dataset_pipeline.read_rows(read_fixture(context.inputs["dataset"] / "rows.jsonl"))
    for _ in rows:
        context.check_cancelled()
    # This authored construction performs no optimization or model fitting.
    result = ScalarModel(
        factor=initial.factor + config.factor_increment,
        bias=initial.bias + config.bias_increment,
        fixture_only=True,
        construction_rows=len(rows),
    )
    destination = context.workdir / "model"
    destination.mkdir()
    (destination / "model.json").write_bytes(canonical_bytes(result.model_dump(mode="json")))
    context.log("Constructed an authored arithmetic model fixture")
    return ArtifactDraft(
        kind="model",
        contract=MODEL_CONTRACT,
        files={"model.json": "application/json"},
        provenance={"fixture_only": True},
    )


def evaluate_model(
    context: TaskContext, protocol: BoundResource[EvaluationProtocol]
) -> EvaluationReport:
    if protocol.spec.metrics != (METRIC,):
        raise ValueError("The fixture metric definition does not match its supported semantics")
    if protocol.spec.required_scopes != ("authored-benchmark",):
        raise ValueError("This fixture requires its authored benchmark scope")
    config = EvaluationConfig.model_validate(protocol.spec.config)
    model = ScalarModel.model_validate_json(read_fixture(context.inputs["model"] / "model.json"))
    rows = dataset_pipeline.read_rows(read_fixture(context.inputs["benchmark"] / "rows.jsonl"))
    errors = []
    for row in rows:
        context.check_cancelled()
        actual = model.factor * row.value + model.bias
        expected = config.expected_factor * row.value + config.expected_bias
        errors.append(abs(actual - expected))
    return EvaluationReport(
        model=context.input_refs["model"].identity(),
        benchmark=context.input_refs["benchmark"].identity(),
        protocol_key=protocol.key,
        protocol_snapshot=protocol.snapshot(),
        metrics=protocol.spec.metrics,
        values=(
            ScopedMetric(
                metric="mae",
                scope="authored-benchmark",
                value=float(sum(errors) / len(errors)),
                coverage=Coverage(expected=len(rows), observed=len(rows), status="evaluated"),
            ),
        ),
    )


def make_registry() -> OperationRegistry:
    registry = dataset_pipeline.make_registry()
    register_learning_contracts(registry.contracts)
    registry.contracts.register(MODEL_CONTRACT, validate_model)
    code = code_identity(Path(__file__), Path(dataset_pipeline.__file__))
    environment = environment_identity("pydantic", "pyyaml")
    registry.register(
        make_training_operation(
            name="example.fixture.train@1",
            dataset=Port(kind="dataset", contract=dataset_pipeline.CONTRACT),
            model=Port(kind="model", contract=MODEL_CONTRACT),
            model_capability=CAPABILITY,
            train=construct_model,
            code_sha256=code,
            environment_sha256=environment,
            max_model_input_bytes=MAX_BYTES,
        )
    )
    registry.register(
        make_evaluation_operation(
            name="example.fixture.evaluate@1",
            model=Port(kind="model", contract=MODEL_CONTRACT),
            benchmark=Port(kind="dataset", contract=dataset_pipeline.CONTRACT),
            model_capability=CAPABILITY,
            evaluate=evaluate_model,
            code_sha256=code,
            environment_sha256=environment,
        )
    )
    return registry


def run_operation(
    runner: LocalRunner,
    operation: str,
    parameters: BaseModel,
    *,
    base_dir: Path,
    run_id: str,
    inputs: Mapping[str, ArtifactRef] | None = None,
) -> dict[str, ArtifactRef]:
    # Keep the plan name and step name used by existing example workspaces.
    spec = PipelineSpec(
        apiVersion="mivern.pipeline/v1",
        kind="Pipeline",
        name="operation-task",
        steps={
            "operation": StepSpec(
                operation=operation,
                params=parameters.model_dump(mode="python"),
                inputs={} if inputs is None else dict(inputs),
                cache=runner.registry.require(operation).default_cache,
            )
        },
    )
    completed: list[StepCompletion] = []
    status = runner.run_spec(
        spec, base_dir=base_dir, run_id=run_id, on_step_completed=completed.append
    )
    if status["status"] == "cancelled":
        raise PipelineCancelled(f"Cancelled {run_id}")
    return completed[0].outputs


def prepare_dataset(runner: LocalRunner, resource: Path, *, label: str) -> ArtifactRef:
    outputs = run_operation(
        runner,
        "example.dataset.prepare@1",
        dataset_pipeline.PrepareParameters(resource=str(resource.resolve())),
        base_dir=resource.parent,
        run_id=label,
    )
    return outputs["dataset"]


def run_example(workspace: Path) -> EvaluationReport:
    runner = LocalRunner(workspace.resolve() / "pipeline", make_registry())
    dataset = prepare_dataset(
        runner,
        Path(dataset_pipeline.__file__).parent / "datasets/numbers.yaml",
        label="training-data",
    )
    benchmark = prepare_dataset(runner, RESOURCES / "benchmark.yaml", label="benchmark-data")
    model = run_operation(
        runner,
        "example.fixture.train@1",
        TrainingParameters(
            model=str(RESOURCES / "model.yaml"), recipe=str(RESOURCES / "recipe.yaml")
        ),
        base_dir=RESOURCES,
        run_id="fixture-construction",
        inputs={"dataset": dataset},
    )["model"]
    report = run_operation(
        runner,
        "example.fixture.evaluate@1",
        EvaluationParameters(protocol=str(RESOURCES / "protocol.yaml")),
        base_dir=RESOURCES,
        run_id="fixture-evaluation",
        inputs={"model": model, "benchmark": benchmark},
    )["report"]
    report_root, _ = runner.store.read(report)
    return EvaluationReport.model_validate_json(read_fixture(report_root / "report.json"))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workspace", type=Path)
    args = parser.parse_args()
    report = run_example(args.workspace)
    print(json.dumps({"fixture_only": True, "report": report.model_dump(mode="json")}))


if __name__ == "__main__":
    main()
