"""Learning operations use ordinary Forge tasks and application-owned model contracts."""

from __future__ import annotations

import re
from collections.abc import Callable
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, JsonValue, model_validator

from mivern_forge.pipeline.artifacts import (
    CONTRACT,
    SHA256,
    ArtifactDraft,
    ArtifactIdentity,
    ArtifactManifest,
    ContractRegistry,
    Record,
    canonical_bytes,
    digest,
)
from mivern_forge.pipeline.operations import (
    BoundParameters,
    Operation,
    Port,
    TaskContext,
    code_identity,
)
from mivern_forge.resources import dataset as dataset_resources
from mivern_forge.resources import learning as learning_resources
from mivern_forge.resources.learning import (
    BoundResource,
    EvaluationProtocol,
    MetricDefinition,
    ModelResource,
    TrainingRecipe,
    bind_protocol,
    bind_recipe,
    load_evaluation_protocol,
    load_model_resource,
    load_training_recipe,
    resolve_model,
)

REPORT_CONTRACT = "mivern.evaluation_report/v1"
MAX_REPORT_BYTES = 1024 * 1024
TRAINING_PROVENANCE_KEY = "mivern.forge.training/v1"


class _LearningRecord(Record):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)


class TrainingParameters(_LearningRecord):
    model: str = Field(min_length=1)
    recipe: str = Field(min_length=1)


class EvaluationParameters(_LearningRecord):
    protocol: str = Field(min_length=1)


class TrainingProvenance(_LearningRecord):
    dataset: ArtifactIdentity
    model_key: str = Field(pattern=r"^model-[0-9a-f]{64}$")
    model_snapshot: dict[str, JsonValue]
    recipe_key: str = Field(pattern=r"^recipe-[0-9a-f]{64}$")
    recipe_snapshot: dict[str, JsonValue]
    model_capability: str = Field(pattern=CONTRACT)


class Coverage(_LearningRecord):
    """Counts describe coverage, not a quality threshold or a passing result."""

    expected: int = Field(ge=0)
    observed: int = Field(ge=0)
    status: Literal["evaluated", "failed", "omitted", "unknown"]
    reason: str | None = Field(default=None, min_length=1)

    @model_validator(mode="after")
    def consistent_counts(self) -> Coverage:
        if self.observed > self.expected:
            raise ValueError("Observed coverage exceeds expected coverage")
        if self.reason is not None and not self.reason.strip():
            raise ValueError("Coverage reason must contain text")
        if self.status == "evaluated":
            if not self.observed:
                raise ValueError("Evaluated coverage requires observations")
            if self.observed < self.expected and self.reason is None:
                raise ValueError("Partial evaluated coverage requires a reason")
            return self
        if self.reason is None:
            raise ValueError("Non-evaluated coverage requires a reason")
        if self.status == "omitted" and self.observed:
            raise ValueError("Omitted coverage cannot contain observations")
        return self


class ScopedMetric(_LearningRecord):
    metric: str = Field(min_length=1, max_length=128)
    scope: str = Field(min_length=1, max_length=256)
    value: float | None = Field(allow_inf_nan=False)
    coverage: Coverage

    @model_validator(mode="after")
    def consistent_value(self) -> ScopedMetric:
        if (self.coverage.status == "evaluated") != (self.value is not None):
            raise ValueError("Only evaluated metrics require a finite value")
        return self


def _report_protocol(snapshot: dict[str, JsonValue]) -> BoundResource[EvaluationProtocol]:
    spec = EvaluationProtocol.model_validate_json(
        canonical_bytes({"name": "accepted-protocol", **snapshot})
    )
    protocol = bind_protocol(spec)
    if canonical_bytes(protocol.snapshot()) != canonical_bytes(snapshot):
        raise ValueError("Report protocol snapshot is not an exact semantic snapshot")
    return protocol


class EvaluationReport(_LearningRecord):
    model: ArtifactIdentity
    benchmark: ArtifactIdentity
    protocol_key: str = Field(pattern=r"^protocol-[0-9a-f]{64}$")
    protocol_snapshot: dict[str, JsonValue]
    metrics: tuple[MetricDefinition, ...] = Field(min_length=1, max_length=64)
    values: tuple[ScopedMetric, ...] = Field(min_length=1, max_length=4096)

    @model_validator(mode="after")
    def complete_protocol_matrix(self) -> EvaluationReport:
        protocol = _report_protocol(self.protocol_snapshot)
        if self.protocol_key != protocol.key:
            raise ValueError("Report protocol key does not match its snapshot")
        if self.metrics != protocol.spec.metrics:
            raise ValueError("Report metric definitions do not match its protocol")
        expected = {
            (metric.id, scope) for metric in self.metrics for scope in protocol.spec.required_scopes
        }
        actual = {(value.metric, value.scope) for value in self.values}
        if len(actual) != len(self.values):
            raise ValueError("Duplicate report metric/scope pair")
        if actual != expected:
            raise ValueError("Report requires exactly every declared metric/scope pair")
        return self


def _validate_report(root: Path, manifest: ArtifactManifest) -> None:
    if (manifest.kind, manifest.contract) != ("evaluation_report", REPORT_CONTRACT):
        raise ValueError("Invalid evaluation report kind or contract")
    if len(manifest.payloads) != 1 or manifest.payloads[0].path != "report.json":
        raise ValueError("Evaluation reports require exactly report.json")
    if manifest.payloads[0].media_type != "application/json":
        raise ValueError("Evaluation report payload must use application/json")
    with (root / "report.json").open("rb") as stream:
        payload = stream.read(MAX_REPORT_BYTES + 1)
    if len(payload) > MAX_REPORT_BYTES:
        raise ValueError("Evaluation report exceeds byte limit")
    report = EvaluationReport.model_validate_json(payload)
    if manifest.lineage != (report.benchmark, report.model):
        raise ValueError("Report identities do not match artifact lineage")
    protocol = _report_protocol(report.protocol_snapshot)
    if manifest.producer.operation != protocol.spec.adapter:
        raise ValueError("Report producer does not match protocol adapter")


def register_learning_contracts(registry: ContractRegistry) -> None:
    """Explicitly register the generic report validator; model formats belong to callers."""
    registry.register(REPORT_CONTRACT, _validate_report)


def _implementation_identity(caller_sha256: str) -> str:
    if not re.fullmatch(SHA256, caller_sha256):
        raise ValueError("Caller code identity must be a SHA-256 digest")
    return digest(
        {
            "caller_sha256": caller_sha256,
            "learning_sha256": code_identity(
                Path(__file__), Path(learning_resources.__file__), Path(dataset_resources.__file__)
            ),
        }
    )


def _require_capability(value: str) -> None:
    if not re.fullmatch(CONTRACT, value):
        raise ValueError("Model capability must be a versioned contract")


def _check_semantics(context: TaskContext, bound: BoundParameters) -> None:
    if canonical_bytes(context.semantic_parameters) != canonical_bytes(bound.semantic):
        raise ValueError("Learning resource bindings changed before execution")


def make_training_operation(
    *,
    name: str,
    dataset: Port,
    model: Port,
    model_capability: str,
    train: Callable[
        [TaskContext, BoundResource[ModelResource], BoundResource[TrainingRecipe]], ArtifactDraft
    ],
    code_sha256: str,
    environment_sha256: str,
    max_model_input_bytes: int = 64 * 1024,
) -> Operation:
    """Wrap a trainer without owning execution, retries, publication or model validation."""
    _require_capability(model_capability)
    if type(max_model_input_bytes) is not int or max_model_input_bytes < 1:
        raise ValueError("Model input byte limit must be a positive integer")

    def resources(
        parameters: TrainingParameters,
    ) -> tuple[BoundResource[ModelResource], BoundResource[TrainingRecipe]]:
        model_path = Path(parameters.model)
        bound_model = resolve_model(
            load_model_resource(model_path),
            model_path.parent,
            max_input_bytes=max_model_input_bytes,
        )
        recipe = bind_recipe(load_training_recipe(parameters.recipe))
        if recipe.spec.adapter != name:
            raise ValueError("Training recipe adapter does not match operation")
        if recipe.spec.dataset_contract != dataset.contract:
            raise ValueError("Training recipe dataset contract does not match input port")
        if (
            bound_model.spec.capability != model_capability
            or recipe.spec.model_capability != model_capability
        ):
            raise ValueError("Training model capability does not match resources")
        return bound_model, recipe

    def binding(
        raw: BaseModel, base: Path
    ) -> tuple[BoundParameters, BoundResource[ModelResource], BoundResource[TrainingRecipe]]:
        parameters = TrainingParameters.model_validate(raw.model_dump(mode="python"), strict=True)
        parameters = TrainingParameters(
            model=str((base / Path(parameters.model).expanduser()).resolve()),
            recipe=str((base / Path(parameters.recipe).expanduser()).resolve()),
        )
        bound_model, recipe = resources(parameters)
        return (
            BoundParameters(
                parameters,
                {
                    "model": bound_model.snapshot(),
                    "recipe": recipe.snapshot(),
                    "model_capability": model_capability,
                },
            ),
            bound_model,
            recipe,
        )

    def bind(raw: BaseModel, base: Path) -> BoundParameters:
        return binding(raw, base)[0]

    def execute(context: TaskContext, raw: BaseModel) -> dict[str, ArtifactDraft]:
        context.check_cancelled()
        rebound, bound_model, recipe = binding(raw, Path("/"))
        _check_semantics(context, rebound)
        provenance = TrainingProvenance(
            dataset=context.input_refs["dataset"].identity(),
            model_key=bound_model.key,
            model_snapshot=bound_model.snapshot(),
            recipe_key=recipe.key,
            recipe_snapshot=recipe.snapshot(),
            model_capability=model_capability,
        )
        context.check_cancelled()
        draft = train(context, bound_model, recipe)
        context.check_cancelled()
        draft = ArtifactDraft.model_validate(draft.model_dump(mode="python"), strict=True)
        if TRAINING_PROVENANCE_KEY in draft.provenance:
            raise ValueError("Trainer supplied reserved training provenance")
        if (draft.kind, draft.contract) != (model.kind, model.contract):
            raise ValueError("Trainer output does not match model port")
        return {
            "model": draft.model_copy(
                update={
                    "provenance": {
                        **draft.provenance,
                        TRAINING_PROVENANCE_KEY: provenance.model_dump(mode="json"),
                    }
                }
            )
        }

    return Operation(
        name=name,
        parameters=TrainingParameters,
        bind=bind,
        execute=execute,
        inputs={"dataset": dataset},
        outputs={"model": model},
        code_sha256=_implementation_identity(code_sha256),
        environment_sha256=environment_sha256,
        replay_safe=False,
        default_cache="never",
    )


def make_evaluation_operation(
    *,
    name: str,
    model: Port,
    benchmark: Port,
    model_capability: str,
    evaluate: Callable[[TaskContext, BoundResource[EvaluationProtocol]], EvaluationReport],
    code_sha256: str,
    environment_sha256: str,
) -> Operation:
    """Accept models validated by their declared contract, including external models."""
    _require_capability(model_capability)

    def resource(parameters: EvaluationParameters) -> BoundResource[EvaluationProtocol]:
        protocol = bind_protocol(load_evaluation_protocol(parameters.protocol))
        if protocol.spec.adapter != name:
            raise ValueError("Evaluation protocol adapter does not match operation")
        if protocol.spec.benchmark_contract != benchmark.contract:
            raise ValueError("Evaluation benchmark contract does not match input port")
        if protocol.spec.model_capability != model_capability:
            raise ValueError("Evaluation model capability does not match protocol")
        return protocol

    def binding(
        raw: BaseModel, base: Path
    ) -> tuple[BoundParameters, BoundResource[EvaluationProtocol]]:
        parameters = EvaluationParameters.model_validate(raw.model_dump(mode="python"), strict=True)
        parameters = EvaluationParameters(
            protocol=str((base / Path(parameters.protocol).expanduser()).resolve())
        )
        protocol = resource(parameters)
        return (
            BoundParameters(
                parameters,
                {"protocol": protocol.snapshot(), "model_capability": model_capability},
            ),
            protocol,
        )

    def bind(raw: BaseModel, base: Path) -> BoundParameters:
        return binding(raw, base)[0]

    def execute(context: TaskContext, raw: BaseModel) -> dict[str, ArtifactDraft]:
        context.check_cancelled()
        rebound, protocol = binding(raw, Path("/"))
        _check_semantics(context, rebound)
        context.check_cancelled()
        returned = evaluate(context, protocol)
        context.check_cancelled()
        report = EvaluationReport.model_validate(
            returned.model_dump(mode="python", warnings="error"), strict=True
        )
        if (
            report.model != context.input_refs["model"].identity()
            or report.benchmark != context.input_refs["benchmark"].identity()
            or report.protocol_key != protocol.key
            or canonical_bytes(report.protocol_snapshot) != canonical_bytes(protocol.snapshot())
            or report.metrics != protocol.spec.metrics
        ):
            raise ValueError("Evaluation report does not match accepted input/resource bindings")
        payload = canonical_bytes(report.model_dump(mode="json"))
        if len(payload) > MAX_REPORT_BYTES:
            raise ValueError("Evaluation report exceeds byte limit")
        context.check_cancelled()
        output = context.workdir / "report"
        output.mkdir()
        (output / "report.json").write_bytes(payload)
        return {
            "report": ArtifactDraft(
                kind="evaluation_report",
                contract=REPORT_CONTRACT,
                files={"report.json": "application/json"},
            )
        }

    return Operation(
        name=name,
        parameters=EvaluationParameters,
        bind=bind,
        execute=execute,
        inputs={"model": model, "benchmark": benchmark},
        outputs={"report": Port(kind="evaluation_report", contract=REPORT_CONTRACT)},
        code_sha256=_implementation_identity(code_sha256),
        environment_sha256=environment_sha256,
        replay_safe=False,
        default_cache="never",
    )
