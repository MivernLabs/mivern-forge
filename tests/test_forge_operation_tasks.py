"""Typed single-operation delivery preserves runner ownership and verification."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Literal

import pytest
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from mivern_forge.execution.invocations import (
    InvocationCancelled,
    InvocationContext,
    InvocationController,
)
from mivern_forge.execution.local import QueuedLocalProvider
from mivern_forge.execution.tasks import OperationTaskAdapter, TaskInvocation, TaskResult
from mivern_forge.pipeline.artifacts import (
    ArtifactDraft,
    ArtifactManifest,
    ArtifactRef,
    ContractRegistry,
    Producer,
    Record,
    canonical_bytes,
    digest,
)
from mivern_forge.pipeline.operations import (
    BoundParameters,
    Operation,
    OperationRegistry,
    Port,
    TaskContext,
)
from mivern_forge.pipeline.planning import PipelineSpec
from mivern_forge.pipeline.runner import LocalRunner
from mivern_forge.pipeline.tasks import OperationIdentity, TaskSpec, semantic_task_key

CONTRACT = "fixture.number/v1"


class Parameters(Record):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    resource: str = "number.txt"
    offset: int = Field(default=1, ge=-10, le=10)
    day: date = date(2026, 10, 27)


class BoundExecutionParameters(Record):
    value: int
    offset: int


class OtherParameters(Record):
    unrelated: str = "other"


class NumberPayload(Record):
    value: int


def validate_number(root: Path, manifest: ArtifactManifest) -> None:
    if {payload.path for payload in manifest.payloads} != {"number.json"}:
        raise ValueError("Number artifacts require exactly number.json")
    NumberPayload.model_validate_json((root / "number.json").read_bytes())


class Harness:
    def __init__(
        self, root: Path, *, consumes_input: bool = False, replay_safe: bool = True
    ) -> None:
        self.root = root
        self.base = root / "resources"
        self.base.mkdir()
        self.resource = self.base / "number.txt"
        self.resource.write_text("7", encoding="utf-8")
        self.calls = 0
        self.executing = False
        self.fail = False
        self.pipeline_cancel = False
        self.bind_bases: list[Path] = []
        contracts = ContractRegistry()
        contracts.register(CONTRACT, validate_number)
        self.registry = OperationRegistry(contracts)
        self.operation = Operation(
            name="fixture.operation@1",
            parameters=Parameters,
            bind=self.bind,
            execute=self.execute,
            inputs={"source": Port(kind="dataset", contract=CONTRACT)} if consumes_input else {},
            outputs={"report": Port(kind="report", contract=CONTRACT)},
            code_sha256=digest("fixture-operation"),
            environment_sha256=digest("fixture-environment"),
            replay_safe=replay_safe,
            default_cache="reuse",
        )
        self.registry.register(self.operation)
        self.runner = LocalRunner(root / "pipeline", self.registry)
        self.adapter = OperationTaskAdapter(
            operation_name=self.operation.name,
            parameters_model=Parameters,
            registry=self.registry,
            runner=self.runner,
        )

    def bind(self, raw: BaseModel, base: Path) -> BoundParameters:
        if not isinstance(raw, Parameters):
            raise TypeError(
                "Binding requires original parameters, never normalized execution values"
            )
        self.bind_bases.append(base)
        value = int((base / raw.resource).read_text(encoding="utf-8"))
        return BoundParameters(
            BoundExecutionParameters(value=value, offset=raw.offset),
            {"value": value, "offset": raw.offset, "day": raw.day.isoformat()},
        )

    def execute(self, context: TaskContext, raw: BaseModel) -> dict[str, ArtifactDraft]:
        if not isinstance(raw, BoundExecutionParameters):
            raise TypeError("Execution requires the binder's distinct normalized schema")
        self.calls += 1
        self.executing = True
        context.log("Executing authored number operation")
        if self.pipeline_cancel:
            self.runner.state.cancel("owned")
        context.check_cancelled()
        if self.fail:
            raise ValueError("Authored operation failure")
        value = raw.value + raw.offset
        for path in context.inputs.values():
            value += NumberPayload.model_validate_json((path / "number.json").read_bytes()).value
        output = context.workdir / "report"
        output.mkdir()
        (output / "number.json").write_bytes(canonical_bytes({"value": value}))
        return {
            "report": ArtifactDraft(
                kind="report",
                contract=CONTRACT,
                files={"number.json": "application/json"},
            )
        }

    def request(
        self,
        *,
        invocation_id: str = "b" * 32,
        run_id: str = "owned",
        base_dir: Path | None = None,
        inputs: Mapping[str, ArtifactRef] | None = None,
        parameters: Parameters | None = None,
        cache: Literal["reuse", "never"] | None = None,
        resume: bool = False,
    ) -> TaskInvocation[Parameters]:
        return self.adapter.prepare(
            parameters or Parameters(),
            job_id="a" * 32,
            invocation_id=invocation_id,
            run_id=run_id,
            base_dir=base_dir or self.base,
            inputs=inputs or {},
            cache=cache,
            resume=resume,
        )

    def input(self, value: int = 3) -> ArtifactRef:
        source = self.root / f"authored-{value}"
        source.mkdir()
        (source / "number.json").write_bytes(canonical_bytes({"value": value}))
        return self.runner.store.publish(
            ArtifactDraft(
                kind="dataset",
                contract=CONTRACT,
                files={"number.json": "application/json"},
            ),
            source,
            Producer(
                operation="fixture.source@1",
                code_sha256=digest("source"),
                environment_sha256=digest("environment"),
                task_key=digest(value),
            ),
            (),
            f"source-{value}",
            "dataset",
        )


@pytest.fixture
def harness(tmp_path: Path) -> Harness:
    return Harness(tmp_path)


def context(
    *, log: Callable[[str], None] | None = None, check: Callable[[], None] | None = None
) -> InvocationContext:
    return InvocationContext(
        log=log or (lambda message: None), check_cancelled=check or (lambda: None)
    )


def test_original_parameters_and_exact_base_survive_non_idempotent_binding(
    harness: Harness,
) -> None:
    request = harness.request()
    assert type(request) is harness.adapter.request_model
    assert type(request.spec.parameters) is Parameters
    assert request.spec.parameters.resource == "number.txt"
    assert request.spec.parameters.day == date(2026, 10, 27)
    assert request.base_dir == str(harness.base.resolve())
    result = harness.adapter.worker(request, context())
    assert harness.calls == 1
    assert set(harness.bind_bases) == {harness.base.resolve()}
    outputs = harness.adapter.verify_result(request, result)
    root, manifest = harness.runner.store.read(outputs["report"])
    assert NumberPayload.model_validate_json((root / "number.json").read_bytes()).value == 8
    assert manifest.producer.task_key == request.spec.key == result.task_key


def test_semantic_identity_excludes_delivery_run_and_equivalent_resource_placement(
    harness: Harness,
) -> None:
    first = harness.request()
    alternate = harness.root / "alternate"
    alternate.mkdir()
    (alternate / "number.txt").write_text("7", encoding="utf-8")
    second = harness.request(invocation_id="c" * 32, run_id="another", base_dir=alternate)
    assert first.spec.key == second.spec.key
    assert digest(first.model_dump(mode="json")) != digest(second.model_dump(mode="json"))
    changed = harness.request(parameters=Parameters(offset=2))
    assert changed.spec.key != first.spec.key
    identity = first.spec.operation
    assert semantic_task_key(identity, first.spec.semantic_parameters, {}) == first.spec.key
    for field in ("code_sha256", "environment_sha256"):
        other = identity.model_copy(update={field: digest("different")})
        assert semantic_task_key(other, first.spec.semantic_parameters, {}) != first.spec.key


def test_input_placement_is_excluded_but_input_identity_is_semantic(tmp_path: Path) -> None:
    harness = Harness(tmp_path, consumes_input=True)
    first_ref = harness.input(3)
    first = harness.request(inputs={"source": first_ref})
    relocated = first_ref.model_copy(update={"path": "another/location"})
    assert first.spec.key == semantic_task_key(
        first.spec.operation, first.spec.semantic_parameters, {"source": relocated}
    )
    second = harness.request(inputs={"source": harness.input(4)})
    assert first.spec.key != second.spec.key
    result = harness.adapter.worker(first, context())
    _, manifest = harness.runner.store.read(result.outputs["report"])
    assert manifest.lineage == (first_ref.identity(),)
    assert harness.adapter.verify_result(first, result) == result.outputs


def test_unknown_operation_model_mismatch_and_different_registry_reject(harness: Harness) -> None:
    with pytest.raises(ValueError, match="Unsupported pipeline operation"):
        OperationTaskAdapter(
            operation_name="missing.operation@1",
            parameters_model=Parameters,
            registry=harness.registry,
            runner=harness.runner,
        )
    with pytest.raises(ValueError, match="registered operation schema"):
        OperationTaskAdapter(
            operation_name=harness.operation.name,
            parameters_model=OtherParameters,
            registry=harness.registry,
            runner=harness.runner,
        )
    with pytest.raises(ValueError, match="exact operation registry"):
        OperationTaskAdapter(
            operation_name=harness.operation.name,
            parameters_model=Parameters,
            registry=OperationRegistry(harness.registry.contracts),
            runner=harness.runner,
        )
    assert not harness.runner.state.path.exists()


@pytest.mark.parametrize(
    "field", ["code_sha256", "environment_sha256", "replay_safe", "default_cache"]
)
def test_registered_identity_and_execution_policy_drift_reject_before_writes(
    harness: Harness, monkeypatch: pytest.MonkeyPatch, field: str
) -> None:
    request = harness.request()
    operation = harness.operation
    if field == "code_sha256":
        changed = replace(operation, code_sha256=digest("new-code"))
    elif field == "environment_sha256":
        changed = replace(operation, environment_sha256=digest("new-environment"))
    elif field == "replay_safe":
        changed = replace(operation, replay_safe=False)
    else:
        changed = replace(operation, default_cache="never")
    monkeypatch.setattr(harness.registry, "require", lambda name: changed)
    with pytest.raises(
        ValueError, match="Registered operation (identity|execution policy) changed"
    ):
        harness.adapter.worker(request, context())
    with pytest.raises(
        ValueError, match="Registered operation (identity|execution policy) changed"
    ):
        harness.request()
    assert harness.calls == 0
    assert not harness.runner.state.path.exists()


def test_registered_parameter_schema_drift_rejects(
    harness: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    request = harness.request()
    changed = replace(harness.operation, parameters=OtherParameters)
    monkeypatch.setattr(harness.registry, "require", lambda name: changed)
    with pytest.raises(ValueError, match="parameter schema changed"):
        harness.adapter.worker(request, context())
    assert not harness.runner.state.path.exists()


def test_funded_operation_rejected_at_construction_and_worker(
    harness: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    request = harness.request()
    funded = replace(harness.operation, funded=True)
    monkeypatch.setattr(harness.registry, "require", lambda name: funded)
    with pytest.raises(ValueError, match="funded operations"):
        OperationTaskAdapter(
            operation_name=harness.operation.name,
            parameters_model=Parameters,
            registry=harness.registry,
            runner=harness.runner,
        )
    with pytest.raises(ValueError, match="funded operations"):
        harness.adapter.worker(request, context())
    assert not harness.runner.state.path.exists()


def test_changed_resource_and_forged_semantics_reject_before_writes(harness: Harness) -> None:
    request = harness.request()
    forged_spec = request.spec.model_copy(update={"semantic_parameters": {"value": 999}})
    forged = request.model_copy(update={"spec": forged_spec})
    with pytest.raises(ValueError, match="resource bindings changed"):
        harness.adapter.worker(forged, context())
    harness.resource.write_text("9", encoding="utf-8")
    with pytest.raises(ValueError, match="resource bindings changed"):
        harness.adapter.worker(request, context())
    assert harness.calls == 0
    assert not harness.runner.state.path.exists()


def test_resource_change_between_adapter_and_runner_compilation_rejects_before_state(
    harness: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    request = harness.request()
    run_spec = harness.runner.run_spec

    def change_then_run(
        spec: PipelineSpec,
        *,
        base_dir: Path,
        run_id: str | None = None,
        resume: bool = False,
        expected_plan_key: str | None = None,
        check_cancelled: Callable[[], None] | None = None,
        log: Callable[[str], None] | None = None,
    ) -> dict[str, object]:
        harness.resource.write_text("11", encoding="utf-8")
        return run_spec(
            spec,
            base_dir=base_dir,
            run_id=run_id,
            resume=resume,
            expected_plan_key=expected_plan_key,
            check_cancelled=check_cancelled,
            log=log,
        )

    monkeypatch.setattr(harness.runner, "run_spec", change_then_run)
    with pytest.raises(ValueError, match="expected plan key"):
        harness.adapter.worker(request, context())
    assert harness.calls == 0
    assert not harness.runner.state.path.exists()


def test_input_ports_contracts_and_bytes_checked_during_prepare_and_consumption(
    tmp_path: Path,
) -> None:
    harness = Harness(tmp_path, consumes_input=True)
    with pytest.raises(ValueError, match="Input ports"):
        harness.request()
    ref = harness.input()
    with pytest.raises(ValueError):
        harness.request(inputs={"source": ref.model_copy(update={"kind": "model"})})
    request = harness.request(inputs={"source": ref})
    result = harness.adapter.worker(request, context())
    payload, _ = harness.runner.store.read(ref)
    (payload / "number.json").write_bytes(b"corrupt")
    with pytest.raises(ValueError, match="digest/size mismatch"):
        harness.adapter.verify_result(request, result)
    assert harness.calls == 1


@pytest.mark.parametrize("field", ["job_id", "invocation_id", "run_id", "task_key"])
def test_result_identity_must_match_exact_request(harness: Harness, field: str) -> None:
    request = harness.request()
    result = harness.adapter.worker(request, context())
    replacements = {
        "job_id": "d" * 32,
        "invocation_id": "e" * 32,
        "run_id": "different",
        "task_key": "f" * 64,
    }
    forged = result.model_copy(update={field: replacements[field]})
    with pytest.raises(ValueError, match="result identity"):
        harness.adapter.verify_result(request, forged)


def test_receipt_cannot_hide_output_corruption_or_forged_output_set(harness: Harness) -> None:
    request = harness.request()
    result = harness.adapter.worker(request, context())
    swapped = result.model_copy(update={"outputs": {"undeclared": result.outputs["report"]}})
    with pytest.raises(ValueError, match="result outputs"):
        harness.adapter.verify_result(request, swapped)
    output, _ = harness.runner.store.read(result.outputs["report"])
    (output / "number.json").write_bytes(b"corrupt")
    with pytest.raises(ValueError, match="digest/size mismatch"):
        harness.adapter.verify_result(request, result)
    assert harness.calls == 1


def test_strict_concrete_request_revalidates_parameters_and_safe_placement(
    harness: Harness,
) -> None:
    request = harness.request()
    malformed = Parameters.model_construct(offset="2")
    forged = request.model_copy(
        update={"spec": request.spec.model_copy(update={"parameters": malformed})}
    )
    with pytest.raises((ValidationError, ValueError)):
        harness.adapter.worker(forged, context())
    for field, value in (("run_id", "../escape"), ("base_dir", "relative"), ("resume", 1)):
        payload = request.model_dump(mode="python")
        payload[field] = value
        with pytest.raises(ValidationError):
            harness.adapter.request_model.model_validate(payload, strict=True)
    assert not harness.runner.state.path.exists()


def test_task_models_preserve_frozen_strict_envelopes(harness: Harness) -> None:
    request = harness.request()
    for model in (OperationIdentity, TaskSpec, harness.adapter.request_model, TaskResult):
        assert model.model_config["strict"] is True
        assert model.model_config["frozen"] is True
        assert model.model_config["extra"] == "forbid"
    with pytest.raises(ValidationError, match="frozen"):
        request.run_id = "changed"


def test_invocation_delivery_and_new_run_reuse_preserve_single_execution(harness: Harness) -> None:
    adapter = harness.adapter
    provider = QueuedLocalProvider(
        harness.root / "provider",
        request_model=adapter.request_model,
        result_model=TaskResult,
        worker_key=adapter.worker_key,
        worker=adapter.worker,
    )
    controller = InvocationController(
        harness.root / "controller",
        provider,
        adapter.request_model,
        TaskResult,
        worker_key=adapter.worker_key,
    )
    request = harness.request()
    deadline = datetime.now(UTC) + timedelta(seconds=30)
    queued = controller.submit(request, deadline=deadline)
    assert queued.handle is not None
    assert harness.calls == 0
    provider.run(queued.handle)
    controller.reconcile()
    first = controller.result()
    assert controller.submit(request, deadline=deadline).outcome.state == "succeeded"
    adapter.verify_result(request, first)
    second_request = harness.request(invocation_id="c" * 32, run_id="new-run")
    second = controller.submit(second_request, deadline=deadline)
    assert second.handle is not None
    provider.run(second.handle)
    controller.reconcile()
    second_result = controller.result()
    assert first.invocation_id != second_result.invocation_id
    assert first.task_key == second_result.task_key
    assert first.outputs == second_result.outputs
    assert harness.calls == 1
    adapter.verify_result(second_request, second_result)
    assert controller.logs().entries == ()  # Reuse emits no operation execution log.


def test_operation_logs_forward_and_cooperative_invocation_cancel_maps_to_pipeline(
    harness: Harness,
) -> None:
    logs: list[str] = []

    def check() -> None:
        if harness.executing:
            raise InvocationCancelled("Authored cancellation during the operation")

    with pytest.raises(InvocationCancelled, match="Authored cancellation"):
        harness.adapter.worker(harness.request(), context(log=logs.append, check=check))
    assert logs == ["Executing authored number operation"]
    assert harness.runner.state.status("owned")["status"] == "cancelled"
    assert harness.calls == 1


def test_pipeline_cancellation_maps_back_to_invocation(harness: Harness) -> None:
    harness.pipeline_cancel = True
    with pytest.raises(InvocationCancelled, match="Pipeline acknowledged cancellation"):
        harness.adapter.worker(harness.request(), context())
    assert harness.runner.state.status("owned")["status"] == "cancelled"


def test_explicit_resume_keeps_nonreplayable_attempt_protection(tmp_path: Path) -> None:
    harness = Harness(tmp_path, replay_safe=False)
    harness.fail = True
    request = harness.request(cache="never")
    with pytest.raises(ValueError, match="Authored operation failure"):
        harness.adapter.worker(request, context())
    harness.fail = False
    with pytest.raises(ValueError, match="explicit pipeline resume"):
        harness.adapter.worker(harness.request(invocation_id="c" * 32, cache="never"), context())
    resumed = harness.request(invocation_id="d" * 32, cache="never", resume=True)
    with pytest.raises(ValueError, match="does not permit replay"):
        harness.adapter.worker(resumed, context())
    assert harness.calls == 1


def test_explicit_resume_can_replay_an_admitted_operation(harness: Harness) -> None:
    harness.fail = True
    with pytest.raises(ValueError, match="Authored operation failure"):
        harness.adapter.worker(harness.request(cache="never"), context())
    harness.fail = False
    resumed = harness.request(invocation_id="c" * 32, cache="never", resume=True)
    result = harness.adapter.worker(resumed, context())
    assert harness.calls == 2
    assert harness.adapter.verify_result(resumed, result) == result.outputs
