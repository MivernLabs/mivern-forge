"""Authored byte fixtures exercise learning through the existing operation task bridge."""

from __future__ import annotations

import hashlib
from collections.abc import Callable
from pathlib import Path
from typing import Literal

import pytest
from pydantic import JsonValue, ValidationError

from mivern_forge.execution.invocations import InvocationCancelled, InvocationContext
from mivern_forge.execution.tasks import OperationTaskAdapter, TaskInvocation
from mivern_forge.pipeline.artifacts import (
    ArtifactDraft,
    ArtifactIdentity,
    ArtifactManifest,
    ArtifactRef,
    ContractRegistry,
    Licence,
    Producer,
    canonical_bytes,
    digest,
)
from mivern_forge.pipeline.learning import (
    MAX_REPORT_BYTES,
    REPORT_CONTRACT,
    TRAINING_PROVENANCE_KEY,
    Coverage,
    EvaluationParameters,
    EvaluationReport,
    ScopedMetric,
    TrainingParameters,
    TrainingProvenance,
    make_evaluation_operation,
    make_training_operation,
    register_learning_contracts,
)
from mivern_forge.pipeline.operations import Operation, OperationRegistry, Port, TaskContext
from mivern_forge.pipeline.runner import LocalRunner
from mivern_forge.resources.learning import (
    BoundResource,
    EvaluationProtocol,
    ModelResource,
    TrainingRecipe,
    bind_protocol,
    load_evaluation_protocol,
)

DATASET_CONTRACT = "fixture.learning_data/v1"
MODEL_CONTRACT = "fixture.model_format/v1"
CAPABILITY = "fixture.prediction/v1"
MAX_FIXTURE_BYTES = 32 * 1024
LICENCE = Licence(expression="Apache-2.0", scope="authored-fixture")


def write_json(path: Path, value: object) -> None:
    payload = canonical_bytes(value)
    assert len(payload) <= MAX_FIXTURE_BYTES
    path.write_bytes(payload)


def validate_fixture(root: Path, manifest: ArtifactManifest) -> None:
    if {item.path for item in manifest.payloads} != {"fixture.txt"}:
        raise ValueError("Fixture requires fixture.txt")
    with (root / "fixture.txt").open("rb") as stream:
        if stream.read(MAX_FIXTURE_BYTES + 1) != b"authored fixture\n":
            raise ValueError("Unexpected authored fixture bytes")


class Harness:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.base = root / "resources"
        self.base.mkdir()
        (self.base / "initial.txt").write_bytes(b"initial fixture\n")
        self.model_spec: dict[str, JsonValue] = {
            "apiVersion": "mivern.forge.learning/v1",
            "kind": "Model",
            "name": "initial model",
            "adapter": "fixture.model_loader@1",
            "source": {"id": "authored-fixture", "sha256": digest("declared source")},
            "capability": CAPABILITY,
            "inputs": {
                "initialization": {
                    "path": "initial.txt",
                    "sha256": hashlib.sha256(b"initial fixture\n").hexdigest(),
                }
            },
            "config": {},
        }
        self.recipe_spec: dict[str, JsonValue] = {
            "apiVersion": "mivern.forge.learning/v1",
            "kind": "TrainingRecipe",
            "name": "authored recipe",
            "adapter": "fixture.train@1",
            "dataset_contract": DATASET_CONTRACT,
            "model_capability": CAPABILITY,
            "config": {},
        }
        self.protocol_spec: dict[str, JsonValue] = {
            "apiVersion": "mivern.forge.learning/v1",
            "kind": "EvaluationProtocol",
            "name": "authored protocol",
            "adapter": "fixture.evaluate@1",
            "benchmark_contract": DATASET_CONTRACT,
            "model_capability": CAPABILITY,
            "metrics": [
                {
                    "id": "error",
                    "definition": "fixture.absolute_error/v1",
                    "unit": "fixture-units",
                    "direction": "minimize",
                    "aggregation": "arithmetic mean over observed rows",
                }
            ],
            "required_scopes": ["all", "small"],
            "config": {},
        }
        self.write_resources()
        self.training_calls = 0
        self.evaluation_calls = 0
        self.callback_started = False
        self.forge_provenance = False
        self.fail_callback = False
        self.report_transform: Callable[[EvaluationReport], EvaluationReport] = lambda report: (
            report
        )
        contracts = ContractRegistry()
        contracts.register(DATASET_CONTRACT, validate_fixture)
        contracts.register(MODEL_CONTRACT, validate_fixture)
        register_learning_contracts(contracts)
        self.registry = OperationRegistry(contracts)
        self.training = make_training_operation(
            name="fixture.train@1",
            dataset=Port(kind="dataset", contract=DATASET_CONTRACT),
            model=Port(kind="model", contract=MODEL_CONTRACT),
            model_capability=CAPABILITY,
            train=self.train,
            code_sha256=digest("authored trainer"),
            environment_sha256=digest("fixture environment"),
            max_model_input_bytes=MAX_FIXTURE_BYTES,
        )
        self.evaluation = make_evaluation_operation(
            name="fixture.evaluate@1",
            model=Port(kind="model", contract=MODEL_CONTRACT),
            benchmark=Port(kind="dataset", contract=DATASET_CONTRACT),
            model_capability=CAPABILITY,
            evaluate=self.evaluate,
            code_sha256=digest("authored evaluator"),
            environment_sha256=digest("fixture environment"),
        )
        self.registry.register(self.training)
        self.registry.register(self.evaluation)
        self.runner = LocalRunner(root / "pipeline", self.registry)
        self.training_adapter = OperationTaskAdapter(
            operation_name=self.training.name,
            parameters_model=TrainingParameters,
            registry=self.registry,
            runner=self.runner,
        )
        self.evaluation_adapter = OperationTaskAdapter(
            operation_name=self.evaluation.name,
            parameters_model=EvaluationParameters,
            registry=self.registry,
            runner=self.runner,
        )
        self.dataset = self.publish("dataset", DATASET_CONTRACT)
        self.external_model = self.publish("model", MODEL_CONTRACT)

    def write_resources(self) -> None:
        write_json(self.base / "model.json", self.model_spec)
        write_json(self.base / "recipe.json", self.recipe_spec)
        write_json(self.base / "protocol.json", self.protocol_spec)

    def publish(self, kind: str, contract: str) -> ArtifactRef:
        source = self.root / kind
        source.mkdir()
        (source / "fixture.txt").write_bytes(b"authored fixture\n")
        return self.runner.store.publish(
            ArtifactDraft(
                kind=kind,
                contract=contract,
                files={"fixture.txt": "text/plain"},
                licences=(LICENCE,),
            ),
            source,
            Producer(
                operation="fixture.external@1",
                code_sha256=digest("fixture source"),
                environment_sha256=digest("fixture environment"),
                task_key=digest(kind),
            ),
            (),
            "external-" + kind,
            kind,
        )

    def train(
        self,
        context: TaskContext,
        model: BoundResource[ModelResource],
        recipe: BoundResource[TrainingRecipe],
    ) -> ArtifactDraft:
        self.training_calls += 1
        self.callback_started = True
        context.check_cancelled()
        if self.fail_callback:
            raise RuntimeError("Authored operational failure")
        assert model.spec.adapter == "fixture.model_loader@1"
        assert recipe.spec.adapter == "fixture.train@1"
        assert model.input("initialization").payload == b"initial fixture\n"
        destination = context.workdir / "model"
        destination.mkdir()
        (destination / "fixture.txt").write_bytes(b"authored fixture\n")
        return ArtifactDraft(
            kind="model",
            contract=MODEL_CONTRACT,
            files={"fixture.txt": "text/plain"},
            licences=(LICENCE,),
            provenance={TRAINING_PROVENANCE_KEY: {}}
            if self.forge_provenance
            else {"source": "mine"},
            metadata={"authored": True},
        )

    def report(self, protocol: BoundResource[EvaluationProtocol]) -> EvaluationReport:
        return EvaluationReport(
            model=self.external_model.identity(),
            benchmark=self.dataset.identity(),
            protocol_key=protocol.key,
            protocol_snapshot=protocol.snapshot(),
            metrics=protocol.spec.metrics,
            values=(
                ScopedMetric(
                    metric="error",
                    scope="all",
                    value=0.0,
                    coverage=Coverage(expected=2, observed=2, status="evaluated"),
                ),
                ScopedMetric(
                    metric="error",
                    scope="small",
                    value=None,
                    coverage=Coverage(
                        expected=1, observed=0, status="omitted", reason="Authored omission"
                    ),
                ),
            ),
        )

    def evaluate(
        self, context: TaskContext, protocol: BoundResource[EvaluationProtocol]
    ) -> EvaluationReport:
        self.evaluation_calls += 1
        self.callback_started = True
        context.check_cancelled()
        if self.fail_callback:
            raise RuntimeError("Authored operational failure")
        return self.report_transform(self.report(protocol))

    def training_request(self, *, resume: bool = False) -> TaskInvocation[TrainingParameters]:
        return self.training_adapter.prepare(
            TrainingParameters(model="model.json", recipe="recipe.json"),
            job_id="a" * 32,
            invocation_id="b" * 32,
            run_id="training",
            base_dir=self.base,
            inputs={"dataset": self.dataset},
            resume=resume,
        )

    def evaluation_request(self) -> TaskInvocation[EvaluationParameters]:
        return self.evaluation_adapter.prepare(
            EvaluationParameters(protocol="protocol.json"),
            job_id="c" * 32,
            invocation_id="d" * 32,
            run_id="evaluation",
            base_dir=self.base,
            inputs={"model": self.external_model, "benchmark": self.dataset},
        )


@pytest.fixture
def harness(tmp_path: Path) -> Harness:
    return Harness(tmp_path)


def invocation_context(check: Callable[[], None] | None = None) -> InvocationContext:
    return InvocationContext(log=lambda message: None, check_cancelled=check or (lambda: None))


def assert_unpublished(harness: Harness, run: str, output: str) -> None:
    task = harness.runner.state.task(run, "operation")
    attempt = harness.runner.store.root / "attempts" / task["attempt_id"] / output
    assert not (attempt / "artifact.json").exists()


def test_training_preserves_callback_metadata_and_injects_typed_provenance(
    harness: Harness,
) -> None:
    request = harness.training_request()
    result = harness.training_adapter.worker(request, invocation_context())
    assert harness.training_adapter.verify_result(request, result) == result.outputs
    _, manifest = harness.runner.store.read(result.outputs["model"])
    provenance = TrainingProvenance.model_validate_json(
        canonical_bytes(manifest.provenance[TRAINING_PROVENANCE_KEY])
    )
    assert provenance.dataset == harness.dataset.identity()
    assert provenance.model_capability == CAPABILITY != MODEL_CONTRACT
    assert provenance.model_snapshot["adapter"] == "fixture.model_loader@1"
    assert provenance.recipe_snapshot["adapter"] == "fixture.train@1"
    assert provenance.model_key == "model-" + digest(provenance.model_snapshot)
    assert provenance.recipe_key == "recipe-" + digest(provenance.recipe_snapshot)
    assert manifest.provenance["source"] == "mine"
    assert manifest.licences == (LICENCE,)
    assert manifest.metadata == {"authored": True}
    assert manifest.lineage == (harness.dataset.identity(),)
    assert request.spec.cache == "never"
    assert not harness.training.replay_safe


def test_trainer_cannot_supply_reserved_provenance(harness: Harness) -> None:
    harness.forge_provenance = True
    with pytest.raises(ValueError, match="reserved training provenance"):
        harness.training_adapter.worker(harness.training_request(), invocation_context())
    assert harness.runner.state.status("training")["status"] == "failed"
    assert_unpublished(harness, "training", "model")


def test_external_model_evaluation_accepts_explicit_omission_and_validates_report(
    harness: Harness,
) -> None:
    _, external = harness.runner.store.read(harness.external_model)
    assert TRAINING_PROVENANCE_KEY not in external.provenance
    request = harness.evaluation_request()
    result = harness.evaluation_adapter.worker(request, invocation_context())
    assert harness.evaluation_adapter.verify_result(request, result) == result.outputs
    root, manifest = harness.runner.store.read(result.outputs["report"])
    report = EvaluationReport.model_validate_json((root / "report.json").read_bytes())
    assert report.model == harness.external_model.identity()
    assert report.benchmark == harness.dataset.identity()
    assert report.values[1].coverage.status == "omitted"
    assert report.values[1].value is None
    assert manifest.contract == REPORT_CONTRACT
    assert len((root / "report.json").read_bytes()) < MAX_FIXTURE_BYTES < MAX_REPORT_BYTES


@pytest.mark.parametrize(
    ("resource", "field", "value", "message"),
    [
        ("model", "capability", "fixture.other/v1", "capability"),
        ("recipe", "model_capability", "fixture.other/v1", "capability"),
        ("recipe", "dataset_contract", "fixture.other/v1", "dataset contract"),
        ("recipe", "adapter", "fixture.other@1", "adapter"),
        ("protocol", "model_capability", "fixture.other/v1", "capability"),
        ("protocol", "benchmark_contract", "fixture.other/v1", "benchmark contract"),
        ("protocol", "adapter", "fixture.other@1", "adapter"),
    ],
)
def test_binding_rejects_incompatible_resources_without_callback(
    harness: Harness, resource: str, field: str, value: str, message: str
) -> None:
    specification: dict[str, JsonValue] = getattr(harness, resource + "_spec")
    specification[field] = value
    harness.write_resources()
    with pytest.raises(ValueError, match=message):
        if resource == "protocol":
            harness.evaluation_request()
        else:
            harness.training_request()
    assert not harness.callback_started
    assert not harness.runner.state.path.exists()


@pytest.mark.parametrize("resource", ["model", "recipe", "protocol"])
def test_task_bridge_rejects_semantic_drift_before_callback(
    harness: Harness, resource: str
) -> None:
    training = resource != "protocol"
    request = harness.training_request() if training else harness.evaluation_request()
    specification: dict[str, JsonValue] = getattr(harness, resource + "_spec")
    specification["config"] = {"changed": True}
    harness.write_resources()
    with pytest.raises(ValueError, match="bindings changed"):
        if training:
            harness.training_adapter.worker(
                harness.training_adapter.request_model.model_validate_json(
                    request.model_dump_json()
                ),
                invocation_context(),
            )
        else:
            harness.evaluation_adapter.worker(
                harness.evaluation_adapter.request_model.model_validate_json(
                    request.model_dump_json()
                ),
                invocation_context(),
            )
    assert not harness.callback_started
    assert not harness.runner.state.path.exists()


@pytest.mark.parametrize("training", [True, False])
def test_execute_rebinds_and_checks_exact_semantics_before_callback(
    harness: Harness, training: bool
) -> None:
    operation = harness.training if training else harness.evaluation
    parameters = (
        TrainingParameters(model="model.json", recipe="recipe.json")
        if training
        else EvaluationParameters(protocol="protocol.json")
    )
    bound = operation.bind(parameters, harness.base)
    context = TaskContext(
        workdir=harness.root / "unused-work",
        inputs={},
        input_refs={"dataset": harness.dataset},
        input_manifests={},
        semantic_parameters=bound.semantic,
        log=lambda message: None,
        check_cancelled=lambda: None,
    )
    specification = harness.recipe_spec if training else harness.protocol_spec
    specification["config"] = {"changed": True}
    harness.write_resources()
    with pytest.raises(ValueError, match="bindings changed before execution"):
        operation.execute(context, bound.value)
    assert not harness.callback_started
    assert not context.workdir.exists()


@pytest.mark.parametrize("training", [True, False])
def test_display_names_do_not_change_operation_semantics(harness: Harness, training: bool) -> None:
    first = harness.training_request() if training else harness.evaluation_request()
    for specification in (harness.model_spec, harness.recipe_spec, harness.protocol_spec):
        specification["name"] = "another display name"
    harness.write_resources()
    second = harness.training_request() if training else harness.evaluation_request()
    assert first.spec.key == second.spec.key


def test_modified_model_input_is_rejected_before_callback(harness: Harness) -> None:
    request = harness.training_request()
    (harness.base / "initial.txt").write_bytes(b"changed fixture\n")
    with pytest.raises(ValueError, match="digest mismatch"):
        harness.training_adapter.worker(request, invocation_context())
    assert not harness.callback_started
    assert not harness.runner.state.path.exists()


@pytest.mark.parametrize(
    ("expected", "observed", "status", "reason"),
    [
        (1, 2, "evaluated", None),
        (1, 0, "evaluated", None),
        (2, 1, "evaluated", None),
        (1, 0, "failed", None),
        (1, 0, "unknown", " "),
        (1, 1, "omitted", "not observed"),
    ],
)
def test_coverage_rejects_inconsistent_counts(
    expected: int,
    observed: int,
    status: Literal["evaluated", "failed", "omitted", "unknown"],
    reason: str | None,
) -> None:
    with pytest.raises(ValidationError):
        Coverage(expected=expected, observed=observed, status=status, reason=reason)


@pytest.mark.parametrize("value", [float("nan"), float("inf"), -float("inf"), None])
def test_evaluated_values_must_be_finite(value: float | None) -> None:
    with pytest.raises(ValidationError):
        ScopedMetric(
            metric="error",
            scope="all",
            value=value,
            coverage=Coverage(expected=1, observed=1, status="evaluated"),
        )


def test_partial_and_failed_scopes_remain_explicit() -> None:
    partial = ScopedMetric(
        metric="error",
        scope="partial",
        value=3.0,
        coverage=Coverage(expected=3, observed=2, status="evaluated", reason="One row failed"),
    )
    assert partial.coverage.observed == 2
    for status in ("failed", "unknown", "omitted"):
        coverage = Coverage(expected=2, observed=0, status=status, reason="No result available")
        assert (
            ScopedMetric(metric="error", scope="all", value=None, coverage=coverage).value is None
        )
        with pytest.raises(ValidationError, match="Only evaluated"):
            ScopedMetric(metric="error", scope="all", value=0.0, coverage=coverage)


@pytest.mark.parametrize("change", ["duplicate", "metric", "scope", "missing", "definition", "key"])
def test_reports_reject_incomplete_or_unlisted_results(harness: Harness, change: str) -> None:
    protocol = bind_protocol(load_evaluation_protocol(harness.base / "protocol.json"))
    report = harness.report(protocol)
    payload = report.model_dump(mode="json")
    if change == "duplicate":
        payload["values"].append(payload["values"][0])
    elif change in {"metric", "scope"}:
        payload["values"][0][change] = "unlisted"
    elif change == "missing":
        payload["values"].pop()
    elif change == "definition":
        payload["metrics"][0]["definition"] = "fixture.other/v1"
    else:
        payload["protocol_key"] = "protocol-" + "0" * 64
    with pytest.raises(ValidationError):
        EvaluationReport.model_validate_json(canonical_bytes(payload))


@pytest.mark.parametrize("field", ["model", "benchmark", "protocol_snapshot", "metrics"])
def test_factory_revalidates_callback_report_and_exact_bindings(
    harness: Harness, field: str
) -> None:
    def forge(report: EvaluationReport) -> EvaluationReport:
        if field in {"model", "benchmark"}:
            replacement: object = ArtifactIdentity(
                artifact_id="0" * 64,
                kind="model" if field == "model" else "dataset",
                contract=MODEL_CONTRACT if field == "model" else DATASET_CONTRACT,
            )
        elif field == "metrics":
            replacement = ()
        else:
            replacement = {**report.protocol_snapshot, "config": {"changed": True}}
        return report.model_copy(update={field: replacement})

    harness.report_transform = forge
    with pytest.raises(ValueError):
        harness.evaluation_adapter.worker(harness.evaluation_request(), invocation_context())
    assert harness.runner.state.status("evaluation")["status"] == "failed"
    assert not list(harness.runner.store.root.glob("attempts/*/report/artifact.json"))


@pytest.mark.parametrize("training", [True, False])
def test_cooperative_cancellation_never_publishes_success(harness: Harness, training: bool) -> None:
    def check() -> None:
        if harness.callback_started:
            raise InvocationCancelled("Authored cancellation")

    with pytest.raises(InvocationCancelled, match="Authored cancellation"):
        if training:
            harness.training_adapter.worker(harness.training_request(), invocation_context(check))
        else:
            harness.evaluation_adapter.worker(
                harness.evaluation_request(), invocation_context(check)
            )
    run = "training" if training else "evaluation"
    assert harness.runner.state.status(run)["status"] == "cancelled"
    assert harness.training_calls + harness.evaluation_calls == 1
    assert_unpublished(harness, run, "model" if training else "report")


@pytest.mark.parametrize("value", [float("nan"), float("inf"), -float("inf")])
@pytest.mark.parametrize("status", ["omitted", "failed", "unknown"])
def test_nonfinite_forged_callback_values_reject_before_json_serialization(
    harness: Harness,
    value: float,
    status: Literal["omitted", "failed", "unknown"],
) -> None:
    def forge(report: EvaluationReport) -> EvaluationReport:
        original = report.values[1]
        valid = ScopedMetric(
            metric=original.metric,
            scope=original.scope,
            value=None,
            coverage=Coverage(expected=1, observed=0, status=status, reason="No result"),
        )
        forged = valid.model_copy(update={"value": value})
        assert valid.value is None
        assert report.values[1].value is None
        return report.model_copy(update={"values": (report.values[0], forged)})

    harness.report_transform = forge
    with pytest.raises(ValidationError, match="finite"):
        harness.evaluation_adapter.worker(harness.evaluation_request(), invocation_context())
    assert harness.evaluation_calls == 1
    assert harness.runner.state.status("evaluation")["status"] == "failed"
    assert_unpublished(harness, "evaluation", "report")
    task = harness.runner.state.task("evaluation", "operation")
    assert not (harness.runner.workspace / "work" / task["attempt_id"] / "report").exists()


def test_partial_publication_cannot_succeed_or_replay(
    harness: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    request = harness.training_request()

    def fail_commit(directory: Path) -> None:
        raise OSError("Authored publication interruption")

    monkeypatch.setattr(harness.runner.store, "_commit", fail_commit)
    with pytest.raises(OSError, match="publication interruption"):
        harness.training_adapter.worker(request, invocation_context())
    assert harness.runner.state.status("training")["status"] == "failed"
    assert_unpublished(harness, "training", "model")
    task = harness.runner.state.task("training", "operation")
    assert task["outputs_json"] is None
    with pytest.raises(ValueError, match="not committed"):
        harness.runner.store.recover(task["attempt_id"], "model")
    with pytest.raises(ValueError, match="does not permit replay"):
        harness.training_adapter.worker(harness.training_request(resume=True), invocation_context())
    assert harness.training_calls == 1


@pytest.mark.parametrize("training", [True, False])
def test_operational_exceptions_fail_task_instead_of_becoming_scope_results(
    harness: Harness, training: bool
) -> None:
    harness.fail_callback = True
    with pytest.raises(RuntimeError, match="operational failure"):
        if training:
            harness.training_adapter.worker(harness.training_request(), invocation_context())
        else:
            harness.evaluation_adapter.worker(harness.evaluation_request(), invocation_context())
    assert (
        harness.runner.state.status("training" if training else "evaluation")["status"] == "failed"
    )


def test_explicit_contract_registration_rejects_duplicate_registration() -> None:
    registry = ContractRegistry()
    register_learning_contracts(registry)
    with pytest.raises(ValueError, match="Duplicate contract registration"):
        register_learning_contracts(registry)


def test_generic_report_contract_rejects_forged_lineage(harness: Harness) -> None:
    request = harness.evaluation_request()
    result = harness.evaluation_adapter.worker(request, invocation_context())
    root, manifest = harness.runner.store.read(result.outputs["report"])
    with pytest.raises(ValueError, match="identities.*lineage"):
        harness.registry.contracts.validate(root, manifest.model_copy(update={"lineage": ()}))


def test_report_byte_limit_prevents_output_write(
    harness: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    import mivern_forge.pipeline.learning as learning

    monkeypatch.setattr(learning, "MAX_REPORT_BYTES", 64)
    with pytest.raises(ValueError, match="exceeds byte limit"):
        harness.evaluation_adapter.worker(harness.evaluation_request(), invocation_context())
    assert_unpublished(harness, "evaluation", "report")
    task = harness.runner.state.task("evaluation", "operation")
    assert not (harness.runner.workspace / "work" / task["attempt_id"] / "report").exists()


def test_code_identity_includes_framework_and_caller(
    harness: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    import mivern_forge.pipeline.learning as learning

    def make(caller: str) -> Operation:
        return make_evaluation_operation(
            name="fixture.evaluate@1",
            model=Port(kind="model", contract=MODEL_CONTRACT),
            benchmark=Port(kind="dataset", contract=DATASET_CONTRACT),
            model_capability=CAPABILITY,
            evaluate=harness.evaluate,
            code_sha256=caller,
            environment_sha256=digest("fixture environment"),
        )

    first = make(digest("one"))
    assert first.code_sha256 != digest("one")
    assert first.code_sha256 != make(digest("two")).code_sha256
    monkeypatch.setattr(learning, "code_identity", lambda *paths: digest("changed framework"))
    assert first.code_sha256 != make(digest("one")).code_sha256
