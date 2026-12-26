from __future__ import annotations

import shutil
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path

import pytest
from forge_number_fixture import FIXTURES, Baseline, Number, fixture_registry
from pydantic import BaseModel, ValidationError

from mivern_forge.pipeline.artifacts import ArtifactDraft, ArtifactRef, digest
from mivern_forge.pipeline.operations import (
    BoundParameters,
    OperationRegistry,
    Port,
    TaskContext,
)
from mivern_forge.pipeline.planning import (
    CompiledPlan,
    PipelineSpec,
    StepSpec,
    compile_pipeline_spec,
)
from mivern_forge.pipeline.runner import LocalRunner, PipelineCancelled
from mivern_forge.pipeline.tasks import OperationIdentity


def make_runner(tmp_path: Path, action: Callable[[TaskContext], None] | None = None) -> LocalRunner:
    registry = fixture_registry(lambda: None)
    operation = registry.require("example.number@1")

    def execute(context: TaskContext, raw: BaseModel) -> dict[str, ArtifactDraft]:
        if action is not None:
            action(context)
        return operation.execute(context, raw)

    wrapped = OperationRegistry(registry.contracts)
    wrapped.register(replace(operation, execute=execute))
    return LocalRunner(tmp_path / "workspace", wrapped)


def test_changed_code_replaces_a_result_even_if_the_payload_matches(tmp_path: Path) -> None:
    calls: list[Path] = []
    runner = make_runner(tmp_path, lambda context: calls.append(context.workdir))
    config = FIXTURES / "pipeline.json"
    first_run = runner.run(config, run_id="original")

    operation = runner.registry.require("example.number@1")
    updated = OperationRegistry(runner.registry.contracts)
    updated.register(replace(operation, code_sha256=digest("new implementation")))
    other = LocalRunner(runner.workspace, updated)
    second_run = other.run(config, run_id="changed")

    first = ArtifactRef.model_validate(first_run["tasks"][0]["outputs"]["number"])
    second = ArtifactRef.model_validate(second_run["tasks"][0]["outputs"]["number"])
    assert first.artifact_id != second.artifact_id
    assert runner.store.read(first)[1].payloads == other.store.read(second)[1].payloads
    assert len(calls) == 2


@pytest.mark.parametrize("require_key", [False, True])
def test_accepted_plan_preserves_fixed_default_keys(tmp_path: Path, require_key: bool) -> None:
    runner = make_runner(tmp_path)
    baseline = Baseline.model_validate_json((FIXTURES / "baseline.json").read_bytes())
    result = runner.run(
        FIXTURES / "pipeline.json",
        expected_plan_key=baseline.plan_key if require_key else None,
    )
    assert result["status"] == "succeeded"
    assert result["plan_key"] == baseline.plan_key
    assert result["run_id"] == baseline.run_id
    task = runner.state.task(baseline.run_id, "number")
    assert task["task_key"] == baseline.task_key
    ref = ArtifactRef.model_validate(result["tasks"][0]["outputs"]["number"])
    assert ref.artifact_id == baseline.manifest_sha256


def test_mismatched_key_checks_actual_plan_before_creating_state(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runner = make_runner(tmp_path)
    planned: list[CompiledPlan] = []
    original = runner.plan

    def plan(config: str | Path) -> CompiledPlan:
        actual = original(config)
        planned.append(actual)
        return actual

    monkeypatch.setattr(runner, "plan", plan)
    with pytest.raises(ValueError, match="expected plan key"):
        runner.run(FIXTURES / "pipeline.json", expected_plan_key="0" * 64)
    assert len(planned) == 1
    assert not runner.workspace.exists()


@pytest.mark.parametrize("change", ["resource", "operation"])
def test_prepare_to_run_changes_are_rejected_by_actual_plan(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, change: str
) -> None:
    runner = make_runner(tmp_path)
    resource = tmp_path / "resource.txt"
    resource.write_text("original recipe")
    operation = runner.registry.require("example.number@1")

    def bind(raw: BaseModel, base: Path) -> BoundParameters:
        return BoundParameters(raw, {"resource_key": digest(resource.read_text())})

    registry = OperationRegistry(runner.registry.contracts)
    registry.register(replace(operation, bind=bind))
    runner.registry = registry
    accepted = runner.plan(FIXTURES / "pipeline.json")
    original = runner.plan
    actual: list[CompiledPlan] = []

    def change_before_actual_plan(config: str | Path) -> CompiledPlan:
        if change == "resource":
            resource.write_text("changed recipe")
        else:
            changed = OperationRegistry(registry.contracts)
            changed.register(replace(registry.require(operation.name), code_sha256="3" * 64))
            runner.registry = changed
        plan = original(config)
        actual.append(plan)
        return plan

    monkeypatch.setattr(runner, "plan", change_before_actual_plan)
    with pytest.raises(ValueError, match="expected plan key"):
        runner.run(FIXTURES / "pipeline.json", expected_plan_key=accepted.key)
    assert len(actual) == 1 and actual[0].key != accepted.key
    assert not runner.workspace.exists()


@pytest.mark.parametrize("where", ["inside", "after"])
def test_external_cancellation_in_operation_uses_cancelled_path_without_outputs(
    tmp_path: Path, where: str
) -> None:
    cancelled = False
    calls: list[str] = []

    def action(context: TaskContext) -> None:
        nonlocal cancelled
        calls.append("execute")
        cancelled = True
        if where == "inside":
            context.check_cancelled()

    def check_cancelled() -> None:
        if cancelled:
            raise PipelineCancelled("caller cancellation")

    runner = make_runner(tmp_path, action)
    result = runner.run(FIXTURES / "pipeline.json", check_cancelled=check_cancelled)
    assert result["status"] == "cancelled"
    assert calls == ["execute"]
    task = runner.state.task(result["run_id"], "number")
    assert task["status"] == "cancelled" and not task["outputs_json"]
    assert runner.state.cached(task["task_key"]) is None
    assert not list(runner.store.root.rglob("artifact.json"))
    with runner.state.connection() as db:
        attempt = db.execute("SELECT status, error FROM attempts").fetchone()
        assert tuple(attempt) == ("cancelled", "caller cancellation")
    assert runner.state.logs(result["run_id"])[-1]["event"] == "cancelled"
    # Callbacks belong to this run invocation, including when the same runner resumes.
    assert runner.run(FIXTURES / "pipeline.json", resume=True)["status"] == "succeeded"


def test_external_cancellation_at_boundary_prevents_cached_reuse(tmp_path: Path) -> None:
    calls: list[str] = []
    runner = make_runner(tmp_path, lambda context: calls.append("execute"))
    runner.run(FIXTURES / "pipeline.json", run_id="first")

    def check_cancelled() -> None:
        raise PipelineCancelled("cancel before reuse")

    result = runner.run(
        FIXTURES / "pipeline.json", run_id="second", check_cancelled=check_cancelled
    )
    assert result["status"] == "cancelled"
    assert result["tasks"][0]["status"] == "pending"
    assert result["tasks"][0]["outputs"] == {}
    assert calls == ["execute"]


def test_state_cancellation_still_checked_with_external_callback(tmp_path: Path) -> None:
    checks: list[str] = []

    def action(context: TaskContext) -> None:
        runner.state.cancel("owned")
        context.check_cancelled()

    runner = make_runner(tmp_path, action)
    result = runner.run(
        FIXTURES / "pipeline.json",
        run_id="owned",
        check_cancelled=lambda: checks.append("external check"),
    )
    assert result["status"] == "cancelled"
    assert result["tasks"][0]["status"] == "cancelled"
    assert not result["tasks"][0]["outputs"]
    assert checks  # External and persisted cancellation both participate.


def test_external_logs_are_forwarded_and_original_events_retained(tmp_path: Path) -> None:
    messages: list[str] = []

    def action(context: TaskContext) -> None:
        context.log("first message")
        context.log("second message")

    runner = make_runner(tmp_path, action)
    result = runner.run(FIXTURES / "pipeline.json", log=messages.append)
    events = runner.state.logs(result["run_id"])
    assert [(event["step"], event["event"]) for event in events] == [
        (None, "run-started"),
        ("number", "started"),
        ("number", "log"),
        ("number", "log"),
        ("number", "succeeded"),
        (None, "succeeded"),
    ]
    assert [(event["step"], event["detail"]) for event in events if event["event"] == "log"] == [
        ("number", "first message"),
        ("number", "second message"),
    ]
    assert messages == ["first message", "second message"]
    runner.run(FIXTURES / "pipeline.json", run_id="next")
    assert messages == ["first message", "second message"]


@pytest.mark.parametrize("callback", ["check_cancelled", "log"])
def test_other_callback_exceptions_are_failures(tmp_path: Path, callback: str) -> None:
    entered = False

    def action(context: TaskContext) -> None:
        nonlocal entered
        entered = True
        if callback == "check_cancelled":
            context.check_cancelled()
        else:
            context.log("retained before sink failure")

    def fail() -> None:
        if entered:
            raise RuntimeError("external callback failure")

    def log(message: str) -> None:
        fail()

    runner = make_runner(tmp_path, action)
    with pytest.raises(RuntimeError, match="external callback failure"):
        runner.run(
            FIXTURES / "pipeline.json",
            run_id="failed",
            check_cancelled=fail if callback == "check_cancelled" else None,
            log=log if callback == "log" else None,
        )
    result = runner.state.status("failed")
    assert result["status"] == "failed"
    assert result["tasks"][0]["status"] == "failed"
    assert result["tasks"][0]["outputs"] == {}
    assert not list(runner.store.root.rglob("artifact.json"))
    events = runner.state.logs("failed")
    # The attempt and then the run.
    assert [event["event"] for event in events[-2:]] == ["failed", "failed"]
    if callback == "log":
        assert events[-3]["event"] == "log"
        assert events[-3]["detail"] == "retained before sink failure"


def test_run_spec_compiles_once_with_base_dir_and_preserves_fixed_keys(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runner = make_runner(tmp_path)
    spec = PipelineSpec.model_validate_json((FIXTURES / "pipeline.json").read_bytes())
    baseline = Baseline.model_validate_json((FIXTURES / "baseline.json").read_bytes())
    operation = runner.registry.require("example.number@1")
    bound_directories: list[Path] = []

    def bind(raw: BaseModel, base: Path) -> BoundParameters:
        bound_directories.append(base)
        return operation.bind(raw, base)

    def unexpected_path_plan(config: str | Path) -> CompiledPlan:
        pytest.fail("In-memory execution must not load a pipeline file")

    registry = OperationRegistry(runner.registry.contracts)
    registry.register(replace(operation, bind=bind))
    runner.registry = registry
    monkeypatch.setattr(runner, "plan", unexpected_path_plan)
    base_dir = tmp_path / "resources"
    result = runner.run_spec(spec, base_dir=base_dir, expected_plan_key=baseline.plan_key)
    assert result["status"] == "succeeded"
    assert result["plan_key"] == baseline.plan_key
    assert result["run_id"] == baseline.run_id
    assert runner.state.task(baseline.run_id, "number")["task_key"] == baseline.task_key
    assert bound_directories == [base_dir.resolve()]
    assert list(tmp_path.iterdir()) == [runner.workspace]


@pytest.mark.parametrize("invalid", ["plan_key", "operation"])
def test_run_spec_rejects_invalid_plan_before_state(tmp_path: Path, invalid: str) -> None:
    runner = make_runner(tmp_path)
    spec = PipelineSpec.model_validate_json((FIXTURES / "pipeline.json").read_bytes())
    if invalid == "operation":
        spec.steps["number"] = spec.steps["number"].model_copy(
            update={"operation": "missing.operation@1"}
        )
    with pytest.raises(ValueError, match="expected plan key|Unsupported pipeline operation"):
        runner.run_spec(spec, base_dir=tmp_path, expected_plan_key="0" * 64)
    assert not runner.workspace.exists()


@pytest.mark.parametrize(
    "change",
    [
        {"operation": "Example"},
        {"code_sha256": "short"},
        {"environment_sha256": "short"},
        {"outputs": {}},
        {"inputs": {"../escape": {"kind": "value", "contract": "example.number/v1"}}},
        {"job_id": "1"},
    ],
)
def test_operation_identity_is_strict_and_frozen(tmp_path: Path, change: dict[str, object]) -> None:
    operation = make_runner(tmp_path).registry.require("example.number@1")
    identity = OperationIdentity.from_operation(operation)
    with pytest.raises(ValidationError, match="frozen"):
        identity.operation = "example.other@1"
    fields = {name: getattr(identity, name) for name in OperationIdentity.model_fields}
    assert OperationIdentity(**fields) == identity
    with pytest.raises(ValidationError):
        OperationIdentity(**{**fields, **change})
    with pytest.raises(ValidationError):
        OperationIdentity(**{**fields, "code_sha256": fields["code_sha256"].encode()})


def test_run_spec_rejects_funded_operation_before_state(tmp_path: Path) -> None:
    registry = make_runner(tmp_path).registry
    paid = OperationRegistry(registry.contracts)
    paid.register(replace(registry.require("example.number@1"), funded=True))
    runner = LocalRunner(tmp_path / "workspace", paid)
    spec = PipelineSpec.model_validate_json((FIXTURES / "pipeline.json").read_bytes())
    with pytest.raises(ValueError, match="Funded operations"):
        runner.run_spec(spec, base_dir=tmp_path)
    assert not runner.workspace.exists()


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"inputs": {"source": "step://missing/number"}}, "Missing artifact producer/output"),
        ({"inputs": {"source": "step://number/missing"}}, "Missing artifact producer/output"),
        ({"needs": ("missing",)}, "Missing ordering dependency at consumer"),
        ({"operation": "example.other@1"}, "Incompatible artifact contract at consumer/source"),
    ],
)
def test_run_spec_rejects_a_wrong_connection_before_state(
    tmp_path: Path, change: dict[str, object], message: str
) -> None:
    runner = make_runner(tmp_path)
    number = runner.registry.require("example.number@1")
    port = number.outputs["number"]
    for name, source in {"next": port, "other": port.model_copy(update={"kind": "other"})}.items():
        runner.registry.register(
            replace(number, name=f"example.{name}@1", inputs={"source": source})
        )
    spec = PipelineSpec.model_validate_json((FIXTURES / "pipeline.json").read_bytes())
    step = spec.steps["number"].model_copy(
        update={"operation": "example.next@1", "inputs": {"source": "step://number/number"}}
    )
    spec.steps["consumer"] = step
    assert compile_pipeline_spec(spec, tmp_path, runner.registry).key

    spec.steps["consumer"] = step.model_copy(update=change)
    with pytest.raises(ValueError, match=message):
        runner.run_spec(spec, base_dir=tmp_path)
    assert not runner.workspace.exists()


def test_step_spec_refuses_another_executor() -> None:
    with pytest.raises(ValidationError, match="executor"):
        StepSpec.model_validate({"operation": "example.number@1", "executor": "modal"})


def test_run_spec_shares_callbacks_cancellation_resume_and_reuse(tmp_path: Path) -> None:
    cancelled = False
    calls: list[str] = []
    messages: list[str] = []

    def action(context: TaskContext) -> None:
        nonlocal cancelled
        calls.append("execute")
        context.log("operation running")
        cancelled = True
        context.check_cancelled()

    def check_cancelled() -> None:
        if cancelled:
            raise PipelineCancelled("external spec cancellation")

    runner = make_runner(tmp_path, action)
    spec = PipelineSpec.model_validate_json((FIXTURES / "pipeline.json").read_bytes())
    result = runner.run_spec(
        spec,
        base_dir=tmp_path,
        check_cancelled=check_cancelled,
        log=messages.append,
    )
    assert result["status"] == "cancelled"
    assert not result["tasks"][0]["outputs"]
    assert not list(runner.store.root.rglob("artifact.json"))
    assert messages == ["operation running"]
    events = runner.state.logs(result["run_id"])
    assert [(event["step"], event["event"]) for event in events] == [
        (None, "run-started"),
        ("number", "started"),
        ("number", "log"),
        ("number", "cancelled"),
        (None, "cancelled"),
    ]
    with pytest.raises(ValueError, match="explicit pipeline resume"):
        runner.run_spec(spec, base_dir=tmp_path)
    resumed = runner.run_spec(spec, base_dir=tmp_path, resume=True)
    assert resumed["status"] == "succeeded"
    assert runner.run_spec(spec, base_dir=tmp_path)["status"] == "succeeded"
    assert calls == ["execute", "execute"]
    assert messages == ["operation running"]


def test_verified_step_outputs_reads_and_revalidates_succeeded_artifact(tmp_path: Path) -> None:
    runner = make_runner(tmp_path)
    plan = runner.plan(FIXTURES / "pipeline.json")
    result = runner.run(FIXTURES / "pipeline.json")
    refs = runner.verified_step_outputs(result["run_id"], plan.steps[0], {})
    assert refs == {"number": ArtifactRef.model_validate(result["tasks"][0]["outputs"]["number"])}
    payload, _ = runner.store.read(refs["number"])
    (payload / "number.json").write_text("corrupt")
    with pytest.raises(ValueError, match="digest/size mismatch"):
        runner.verified_step_outputs(result["run_id"], plan.steps[0], {})


@pytest.mark.parametrize("change", ["parameters", "operation", "inputs"])
def test_verified_step_outputs_requires_matching_semantic_task_key(
    tmp_path: Path, change: str
) -> None:
    runner = make_runner(tmp_path)
    plan = runner.plan(FIXTURES / "pipeline.json")
    result = runner.run(FIXTURES / "pipeline.json")
    step = plan.steps[0]
    inputs: dict[str, ArtifactRef] = {}
    if change == "parameters":
        step = replace(step, parameters=BoundParameters(step.parameters.value, {"value": 8}))
    elif change == "operation":
        step = replace(step, operation=replace(step.operation, code_sha256="3" * 64))
    else:
        inputs["unexpected"] = ArtifactRef.model_validate(result["tasks"][0]["outputs"]["number"])
    with pytest.raises(ValueError, match="expected semantic task key"):
        runner.verified_step_outputs(result["run_id"], step, inputs)


@pytest.mark.parametrize("status", ["pending", "failed", "cancelled"])
def test_verified_step_outputs_rejects_unsucceeded_task(tmp_path: Path, status: str) -> None:
    runner = make_runner(tmp_path)
    plan = runner.plan(FIXTURES / "pipeline.json")
    # Even existing valid output references do not make an unfinished task admissible.
    result = runner.run(FIXTURES / "pipeline.json")
    with runner.state.connection(write=True) as db:
        db.execute("UPDATE tasks SET status=?", (status,))
    with pytest.raises(ValueError, match="has not succeeded"):
        runner.verified_step_outputs(result["run_id"], plan.steps[0], {})


@pytest.mark.parametrize("change", ["corrupt", "deleted", "missing_path", "relocated"])
def test_verified_consumer_outputs_revalidate_input_bytes_and_supplied_location(
    tmp_path: Path, change: str
) -> None:
    runner = make_runner(tmp_path)
    source_result = runner.run(FIXTURES / "pipeline.json", run_id="source")
    source = ArtifactRef.model_validate(source_result["tasks"][0]["outputs"]["number"])
    operation = runner.registry.require("example.number@1")

    def consume(context: TaskContext, raw: BaseModel) -> dict[str, ArtifactDraft]:
        number = Number.model_validate_json((context.inputs["source"] / "number.json").read_bytes())
        return operation.execute(context, Number(value=number.value + 1))

    runner.registry.register(
        replace(
            operation,
            name="example.consume@1",
            inputs={"source": Port(kind="number", contract="example.number/v1")},
            execute=consume,
        )
    )
    spec = PipelineSpec(
        apiVersion="mivern.pipeline/v1",
        kind="Pipeline",
        name="consumer",
        steps={
            "consumer": StepSpec(
                operation="example.consume@1", params={"value": 0}, inputs={"source": source}
            )
        },
    )
    plan = compile_pipeline_spec(spec, tmp_path, runner.registry, runner.store)
    result = runner.run_spec(spec, base_dir=tmp_path, run_id="consumer")
    inputs = {"source": source}
    expected = runner.verified_step_outputs("consumer", plan.steps[0], inputs)
    output, manifest = runner.store.read(expected["number"])
    assert Number.model_validate_json((output / "number.json").read_bytes()).value == 8
    assert manifest.lineage == (source.identity(),)
    if change == "corrupt":
        payload, _ = runner.store.read(source)
        (payload / "number.json").write_text('{"value": 99}')
    elif change == "deleted":
        shutil.rmtree(runner.store.root / source.path)
    elif change == "missing_path":
        inputs["source"] = source.model_copy(update={"path": "attempts/missing/number"})
    else:
        replica = "attempts/relocated/number"
        shutil.copytree(runner.store.root / source.path, runner.store.root / replica)
        shutil.rmtree(runner.store.root / source.path)
        inputs["source"] = source.model_copy(update={"path": replica})
    assert inputs["source"].identity() == source.identity()
    assert result["status"] == "succeeded"
    if change == "relocated":
        assert runner.verified_step_outputs("consumer", plan.steps[0], inputs) == expected
        spec.steps["consumer"] = spec.steps["consumer"].model_copy(update={"inputs": inputs})
        relocated = compile_pipeline_spec(spec, tmp_path, runner.registry, runner.store)
        assert relocated.key == plan.key
        assert runner.run_spec(spec, base_dir=tmp_path, run_id="consumer")["status"] == "succeeded"
    else:
        with pytest.raises(ValueError, match="Unverified artifact"):
            runner.verified_step_outputs("consumer", plan.steps[0], inputs)
