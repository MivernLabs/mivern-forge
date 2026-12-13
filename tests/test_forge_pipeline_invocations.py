"""Whole-pipeline invocation contracts on tiny authored local artifact bodies."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pydantic import BaseModel

from mivern_forge.execution.invocations import (
    InvocationCancelled,
    InvocationContext,
    InvocationController,
)
from mivern_forge.execution.local import QueuedLocalProvider
from mivern_forge.execution.pipelines import (
    STEP_COMPLETED_PREFIX,
    ExecutedPipeline,
    ExecutePipeline,
    PipelineDocument,
    PipelineInvocation,
    PipelineResult,
    PipelineTaskAdapter,
    PlanPipeline,
    PreparedPipeline,
    VerifiedPipeline,
    VerifyPipeline,
)
from mivern_forge.pipeline import storage as storage_module
from mivern_forge.pipeline.artifacts import (
    ArtifactDraft,
    ArtifactManifest,
    ContractRegistry,
    Record,
)
from mivern_forge.pipeline.checkpoint_publication import CheckpointLimits
from mivern_forge.pipeline.operations import (
    BoundParameters,
    Operation,
    OperationRegistry,
    Port,
    TaskContext,
)
from mivern_forge.pipeline.planning import PipelineSpec, StepSpec
from mivern_forge.pipeline.runner import LocalRunner
from mivern_forge.pipeline.verification import StepCompletion, verify_task_outputs

NOW = datetime(2026, 10, 27, tzinfo=UTC)
NAMES = ("fixture.emit@1", "fixture.multiply@1")


class Params(Record):
    value: int = 3
    resource: str | None = None


def validate_integer(root: Path, manifest: ArtifactManifest) -> None:
    if {item.path for item in manifest.payloads} != {"value.txt"}:
        raise ValueError("Expected value.txt")
    int((root / "value.txt").read_text())


@dataclass(frozen=True)
class Case:
    adapter: PipelineTaskAdapter
    document: PipelineDocument
    executions: list[str]
    logs: list[str]

    def call(
        self, action: PlanPipeline | ExecutePipeline | VerifyPipeline, sequence: int = 1
    ) -> tuple[PipelineInvocation, PipelineResult]:
        request = PipelineInvocation(
            job_id="1" * 32, invocation_id=f"{sequence:032x}", action=action
        )
        context = InvocationContext(log=self.logs.append, check_cancelled=lambda: None)
        result = self.adapter.worker(request, context)
        return request, self.adapter.validate_receipt(request, result)

    def prepare(self) -> PreparedPipeline:
        _, result = self.call(PlanPipeline(document=self.document))
        assert isinstance(result.outcome, PreparedPipeline)
        return result.outcome


@pytest.fixture
def case(tmp_path: Path) -> Case:
    executions: list[str] = []
    registry = OperationRegistry(ContractRegistry())
    registry.contracts.register("fixture.integer/v1", validate_integer)

    def bind(raw: BaseModel, base: Path) -> BoundParameters:
        params = Params.model_validate(raw.model_dump())
        semantic = {"value": params.value}
        if params.resource is not None:
            semantic["resource_value"] = int((base / params.resource).read_text())
        return BoundParameters(params, semantic)

    def emit(context: TaskContext, raw: BaseModel) -> dict[str, ArtifactDraft]:
        params = Params.model_validate(raw.model_dump())
        executions.append("multiply" if context.inputs else "emit")
        value = params.value
        if context.inputs:
            value *= int((context.inputs["input"] / "value.txt").read_text())
        context.check_cancelled()
        output = context.workdir / "output"
        output.mkdir()
        (output / "value.txt").write_text(str(value))
        return {
            "output": ArtifactDraft(
                kind="dataset", contract="fixture.integer/v1", files={"value.txt": "text/plain"}
            )
        }

    for name, inputs in (
        (NAMES[0], {}),
        (NAMES[1], {"input": Port(kind="dataset", contract="fixture.integer/v1")}),
    ):
        registry.register(
            Operation(
                name=name,
                parameters=Params,
                bind=bind,
                execute=emit,
                inputs=inputs,
                outputs={"output": Port(kind="dataset", contract="fixture.integer/v1")},
                code_sha256="a" * 64,
                environment_sha256="b" * 64,
                replay_safe=False,
            )
        )
    document = PipelineDocument(
        spec=PipelineSpec(
            apiVersion="mivern.pipeline/v1",
            kind="Pipeline",
            name="Authored pipeline",
            steps={
                "emit": StepSpec(operation=NAMES[0], params={"value": 3}),
                "multiply": StepSpec(
                    operation=NAMES[1], params={"value": 4}, inputs={"input": "step://emit/output"}
                ),
            },
        ),
        base_dir=str(tmp_path),
        run_id="authored-run",
    )
    runner = LocalRunner(tmp_path / "control", registry)
    return Case(
        PipelineTaskAdapter(
            registry=registry, operation_names=NAMES, runner=runner, profile_key="cpu"
        ),
        document,
        executions,
        [],
    )


def test_plan_execute_verify_and_controller_reattachment(case: Case, tmp_path: Path) -> None:
    provider = QueuedLocalProvider(
        tmp_path / "queue",
        request_model=PipelineInvocation,
        result_model=PipelineResult,
        worker_key=case.adapter.worker_key,
        worker=case.adapter.worker,
    )
    controller = InvocationController(
        tmp_path / "controller",
        provider,
        PipelineInvocation,
        PipelineResult,
        worker_key=case.adapter.worker_key,
        clock=lambda: NOW,
    )
    request = PipelineInvocation(
        job_id="1" * 32, invocation_id="2" * 32, action=PlanPipeline(document=case.document)
    )
    deadline = datetime.now(UTC) + timedelta(minutes=5)
    accepted = controller.submit(request, deadline=deadline)
    assert accepted.handle is not None
    provider.run(accepted.handle)
    controller.reconcile()
    prepared = controller.result().outcome
    assert isinstance(prepared, PreparedPipeline)
    assert case.executions == []
    assert not case.adapter.runner.state.path.exists()
    request, result = case.call(ExecutePipeline(document=case.document, expected=prepared), 3)
    assert isinstance(result.outcome, ExecutedPipeline)
    executed = result.outcome
    output = executed.steps["multiply"].outputs["output"]
    root, _ = case.adapter.runner.store.read(output)
    assert (root / "value.txt").read_text() == "12"
    assert case.executions == ["emit", "multiply"]
    assert len(case.logs) == 2
    assert case.adapter.validate_receipt(request, result) == result
    _, verified = case.call(
        VerifyPipeline(document=case.document, expected=prepared, execution=executed), 4
    )
    assert isinstance(verified.outcome, VerifiedPipeline)
    assert case.executions == ["emit", "multiply"]
    status = controller.status()
    assert status is not None
    assert (
        controller.submit(status.intent.request, deadline=deadline).intent.request
        == status.intent.request
    )


def test_receipt_validation_reads_no_bodies_but_verify_detects_corruption(
    case: Case, monkeypatch: pytest.MonkeyPatch
) -> None:
    prepared = case.prepare()
    request, result = case.call(ExecutePipeline(document=case.document, expected=prepared), 2)
    assert isinstance(result.outcome, ExecutedPipeline)
    executed = result.outcome
    output = executed.steps["emit"].outputs["output"]
    root, _ = case.adapter.runner.store.read(output)
    (root / "value.txt").write_text("999")
    original_read = case.adapter.runner.store.read

    def unexpected_read(*args: object, **kwargs: object) -> None:
        raise AssertionError("Controller receipt validation must not read artifact bodies")

    monkeypatch.setattr(case.adapter.runner.store, "read", unexpected_read)
    assert case.adapter.validate_receipt(request, result) == result
    monkeypatch.setattr(case.adapter.runner.store, "read", original_read)
    with pytest.raises(ValueError, match="digest/size mismatch"):
        case.call(VerifyPipeline(document=case.document, expected=prepared, execution=executed), 3)


@pytest.mark.parametrize("change", ["document", "placement", "run", "policy"])
def test_admission_rejects_changes_that_semantic_plan_may_exclude(case: Case, change: str) -> None:
    prepared = case.prepare()
    document = case.document.model_copy(deep=True)
    if change == "document":
        document.spec.steps["emit"] = StepSpec(
            operation=NAMES[0], params={"value": 3, "resource": None}
        )
    elif change == "placement":
        document = document.model_copy(update={"base_dir": document.base_dir + "/other"})
    elif change == "run":
        document = document.model_copy(update={"run_id": "other-run"})
    else:
        registry = case.adapter.registry
        registry._operations[NAMES[0]] = replace(registry.require(NAMES[0]), replay_safe=True)
    with pytest.raises(ValueError, match="changed|does not match"):
        case.call(ExecutePipeline(document=document, expected=prepared), 2)
    assert case.executions == []


def test_worker_rebinds_resource_before_execution(case: Case, tmp_path: Path) -> None:
    source = tmp_path / "source.txt"
    source.write_text("1")
    document = case.document.model_copy(deep=True)
    document.spec.steps["emit"] = StepSpec(operation=NAMES[0], params={"resource": "source.txt"})
    _, result = case.call(PlanPipeline(document=document))
    assert isinstance(result.outcome, PreparedPipeline)
    source.write_text("2")
    with pytest.raises(ValueError, match="bindings changed"):
        case.call(ExecutePipeline(document=document, expected=result.outcome), 2)
    assert case.executions == []
    assert not case.adapter.runner.state.path.exists()


@pytest.mark.parametrize("change", ["missing_step", "missing_port", "task_key", "identity"])
def test_exact_execution_bindings(case: Case, change: str) -> None:
    prepared = case.prepare()
    request, result = case.call(ExecutePipeline(document=case.document, expected=prepared), 2)
    changed = result.model_copy(deep=True)
    assert isinstance(changed.outcome, ExecutedPipeline)
    if change == "missing_step":
        del changed.outcome.steps["multiply"]
    elif change == "missing_port":
        changed.outcome.steps["multiply"].outputs.clear()
    elif change == "task_key":
        changed.outcome.steps["multiply"] = changed.outcome.steps["multiply"].model_copy(
            update={"task_key": "0" * 64}
        )
    else:
        changed = changed.model_copy(update={"invocation_id": "f" * 32})
    with pytest.raises(ValueError):
        case.adapter.validate_receipt(request, changed)


def test_cancellation_crosses_runner_boundary(case: Case) -> None:
    prepared = case.prepare()
    request = PipelineInvocation(
        job_id="1" * 32,
        invocation_id="2" * 32,
        action=ExecutePipeline(document=case.document, expected=prepared),
    )

    def cancel() -> None:
        raise InvocationCancelled("cancelled fixture")

    with pytest.raises(InvocationCancelled, match="cancelled fixture"):
        case.adapter.worker(
            request, InvocationContext(log=case.logs.append, check_cancelled=cancel)
        )
    assert case.executions == []


def test_execute_reverifies_earlier_outputs_before_final_receipt(case: Case) -> None:
    prepared = case.prepare()
    completed: dict[str, StepCompletion] = {}

    def observe(message: str) -> None:
        item = StepCompletion.model_validate_json(message.removeprefix(STEP_COMPLETED_PREFIX))
        completed[item.step] = item
        if item.step == "multiply":
            earlier = completed["emit"].outputs["output"]
            root, _ = case.adapter.runner.store.read(earlier)
            (root / "value.txt").write_text("999")

    request = PipelineInvocation(
        job_id="1" * 32,
        invocation_id="2" * 32,
        action=ExecutePipeline(document=case.document, expected=prepared),
    )
    with pytest.raises(ValueError, match="digest/size mismatch"):
        case.adapter.worker(request, InvocationContext(log=observe, check_cancelled=lambda: None))
    assert case.executions == ["emit", "multiply"]


def test_host_limits_and_allowlist(case: Case) -> None:
    document = case.document.model_copy(deep=True)
    document.spec.steps["emit"] = StepSpec(operation="fixture.other@1")
    with pytest.raises(ValueError, match="allowlist"):
        case.call(PlanPipeline(document=document))
    with pytest.raises(ValueError, match="64-step"):
        PipelineDocument(
            spec=case.document.spec.model_copy(
                update={"steps": {f"step{i}": StepSpec(operation=NAMES[0]) for i in range(65)}}
            ),
            base_dir=case.document.base_dir,
            run_id="too-many",
        )
    oversized = case.document.model_copy(deep=True)
    oversized.spec.steps["emit"] = StepSpec(operation=NAMES[0], params={"value": "x" * 1024**2})
    with pytest.raises(ValueError, match="byte bound"):
        case.call(PlanPipeline(document=oversized))
    runner = LocalRunner(
        case.adapter.runner.workspace / "other",
        case.adapter.registry,
        checkpoint_limits=CheckpointLimits(max_generations=1),
    )
    other = PipelineTaskAdapter(
        registry=case.adapter.registry, operation_names=NAMES, runner=runner, profile_key="cpu"
    )
    assert other.worker_key != case.adapter.worker_key


def multi_output_case(case: Case, output_names: tuple[str, ...]) -> Case:
    registry = OperationRegistry(case.adapter.registry.contracts)
    executions: list[str] = []

    def execute(context: TaskContext, raw: BaseModel) -> dict[str, ArtifactDraft]:
        executions.append("split")
        drafts: dict[str, ArtifactDraft] = {}
        for value, name in enumerate(output_names, start=1):
            output = context.workdir / name
            output.mkdir()
            (output / "value.txt").write_text(str(value))
            drafts[name] = ArtifactDraft(
                kind="dataset", contract="fixture.integer/v1", files={"value.txt": "text/plain"}
            )
        return drafts

    operation = replace(
        case.adapter.registry.require(NAMES[0]),
        name="fixture.split@1",
        execute=execute,
        outputs={
            name: Port(kind="dataset", contract="fixture.integer/v1") for name in output_names
        },
    )
    registry.register(operation)
    document = PipelineDocument(
        spec=PipelineSpec(
            apiVersion="mivern.pipeline/v1",
            kind="Pipeline",
            name="Explicit named outputs",
            steps={"split": StepSpec(operation=operation.name)},
        ),
        base_dir=case.document.base_dir,
        run_id="split-run",
    )
    return Case(
        PipelineTaskAdapter(
            registry=registry,
            operation_names=(operation.name,),
            runner=LocalRunner(case.adapter.runner.workspace / "split", registry),
            profile_key="cpu",
        ),
        document,
        executions,
        [],
    )


@pytest.mark.parametrize("change", ["swap", "mixed_attempt", "relocated"])
def test_pipeline_completion_binds_native_output_ports_and_shared_attempt(
    case: Case, change: str
) -> None:
    split = multi_output_case(case, ("left", "right"))
    prepared = split.prepare()
    request, result = split.call(ExecutePipeline(document=split.document, expected=prepared), 2)
    assert isinstance(result.outcome, ExecutedPipeline)
    original = result.outcome
    split.call(VerifyPipeline(document=split.document, expected=prepared, execution=original), 3)
    forged = original.model_copy(deep=True)
    outputs = forged.steps["split"].outputs
    if change == "swap":
        outputs["left"], outputs["right"] = outputs["right"], outputs["left"]
        # Generic artifact verification remains independent of placement and output
        # relocation. The new pipeline receipt protocol supplies the port binding.
        verify_task_outputs(
            split.adapter.runner.store,
            split.adapter.registry.require("fixture.split@1"),
            forged.steps["split"].task_key,
            {},
            outputs,
        )
    elif change == "mixed_attempt":
        fresh = PipelineTaskAdapter(
            registry=split.adapter.registry,
            operation_names=("fixture.split@1",),
            profile_key="cpu",
            runner=LocalRunner(
                split.adapter.runner.workspace / "fresh",
                split.adapter.registry,
                split.adapter.runner.store,
            ),
        )
        other = Case(fresh, split.document, split.executions, [])
        _, second = other.call(ExecutePipeline(document=split.document, expected=prepared), 4)
        assert isinstance(second.outcome, ExecutedPipeline)
        outputs["right"] = second.outcome.steps["split"].outputs["right"]
    else:
        outputs["left"] = outputs["left"].model_copy(update={"path": "relocated/left"})
    with pytest.raises(ValueError, match="native.*(port|attempt)"):
        split.adapter.validate_receipt(request, result.model_copy(update={"outcome": forged}))
    with pytest.raises(ValueError, match="native.*(port|attempt)"):
        split.call(VerifyPipeline(document=split.document, expected=prepared, execution=forged), 5)


def test_planning_rejects_output_set_that_cannot_fit_completion_evidence(case: Case) -> None:
    wide = multi_output_case(case, tuple(f"output{i}" for i in range(20)))
    with pytest.raises(ValueError, match="step evidence.*log message bound"):
        wide.prepare()
    assert wide.executions == []
    assert wide.logs == []
    assert not wide.adapter.runner.state.path.exists()


def test_worker_key_pins_storage_implementation(
    case: Case, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    storage_source = storage_module.__file__
    assert storage_source is not None
    original_storage = Path(storage_source)
    changed_storage = tmp_path / "storage.py"
    changed_storage.write_bytes(
        original_storage.read_bytes() + b"\n# Changed publication behavior.\n"
    )
    monkeypatch.setattr(storage_module, "__file__", str(changed_storage))
    changed = PipelineTaskAdapter(
        registry=case.adapter.registry,
        operation_names=NAMES,
        runner=case.adapter.runner,
        profile_key="cpu",
    )
    assert changed.worker_key != case.adapter.worker_key


def test_planning_rejects_preparation_without_capacity_for_followup_requests(case: Case) -> None:
    class TextParameters(Record):
        text: str

    def bind(raw: BaseModel, base: Path) -> BoundParameters:
        parameters = TextParameters.model_validate(raw.model_dump())
        return BoundParameters(parameters, {"text": parameters.text})

    registry = OperationRegistry(case.adapter.registry.contracts)
    operation = replace(
        case.adapter.registry.require(NAMES[0]),
        parameters=TextParameters,
        bind=bind,
    )
    registry.register(operation)
    document = PipelineDocument(
        spec=PipelineSpec(
            apiVersion="mivern.pipeline/v1",
            kind="Pipeline",
            name="Large bound semantics",
            steps={"emit": StepSpec(operation=operation.name, params={"text": "x" * 350000})},
        ),
        base_dir=case.document.base_dir,
        run_id="large-plan",
    )
    adapter = PipelineTaskAdapter(
        registry=registry,
        operation_names=(operation.name,),
        profile_key="cpu",
        runner=LocalRunner(case.adapter.runner.workspace / "large-plan", registry),
    )
    request = PipelineInvocation(
        job_id="1" * 32, invocation_id="2" * 32, action=PlanPipeline(document=document)
    )
    with pytest.raises(ValueError, match="follow-up.*capacity"):
        adapter.worker(
            request, InvocationContext(log=case.logs.append, check_cancelled=lambda: None)
        )
    assert case.executions == []
    assert not adapter.runner.state.path.exists()
