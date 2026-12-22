"""Host a complete pipeline where its resources and artifact bodies are readable.

Controller-side receipt validation checks accepted bindings only. Resource binding
and artifact-body verification belong to the injected worker runner; a receipt is
not evidence that the controller has read remote payloads.

Pipeline completion receipts retain native ``attempts/<uuid>/<output-port>``
locations with one attempt per step. Output relocation is outside this protocol;
generic artifact identities and relocated input references remain unchanged.

Requests and results reserve 64 KiB beneath the 1 MiB control-record ceiling for
outer intent, binding and receipt metadata. Mounted hosts bound bindings to 32 KiB
and require the full ceiling; smaller transport allocations are not supported.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path, PurePosixPath
from typing import Annotated, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, JsonValue, TypeAdapter, model_validator

from mivern_forge.execution.invocations import (
    InvocationCancelled,
    InvocationContext,
    InvocationRecord,
)
from mivern_forge.pipeline import checkpoint_publication as checkpoint_module
from mivern_forge.pipeline import planning as planning_module
from mivern_forge.pipeline import runner as runner_module
from mivern_forge.pipeline import storage as storage_module
from mivern_forge.pipeline import tasks as task_module
from mivern_forge.pipeline import verification as verification_module
from mivern_forge.pipeline.artifacts import (
    NAME,
    SHA256,
    ArtifactRef,
    Record,
    canonical_bytes,
    digest,
)
from mivern_forge.pipeline.operations import OperationRegistry, Port, code_identity
from mivern_forge.pipeline.planning import (
    CompiledPlan,
    PipelineSpec,
    compile_pipeline_spec,
    step_reference,
)
from mivern_forge.pipeline.runner import LocalRunner, PipelineCancelled
from mivern_forge.pipeline.tasks import OperationIdentity, semantic_task_key
from mivern_forge.pipeline.verification import StepCompletion, verify_task_outputs

MAX_PIPELINE_BYTES = 1024 * 1024
PIPELINE_CONTROL_HEADROOM_BYTES = 64 * 1024
MAX_PIPELINE_PAYLOAD_BYTES = MAX_PIPELINE_BYTES - PIPELINE_CONTROL_HEADROOM_BYTES
MAX_PIPELINE_BINDING_BYTES = PIPELINE_CONTROL_HEADROOM_BYTES // 2
MAX_PIPELINE_STEPS = 64
STEP_COMPLETED_PREFIX = "pipeline_step_completed "
_RUN_ID = r"^[A-Za-z0-9][A-Za-z0-9._-]*$"
_NATIVE_ATTEMPT = re.compile(r"[0-9a-f]{32}")
_JSON_OBJECT = TypeAdapter(dict[str, JsonValue])


def _check_size(record: BaseModel, *, limit: int = MAX_PIPELINE_BYTES) -> None:
    canonical_bytes(record.model_dump(mode="json"))  # Reject nonfinite JSON before serialization.
    if len(record.model_dump_json(warnings="error").encode("utf-8")) > limit:
        raise ValueError("Pipeline control record exceeds its byte bound")


class _StrictRecord(Record):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)


class PipelineDocument(_StrictRecord):
    """Original document and fixed host placement, without local resource binding."""

    spec: PipelineSpec
    base_dir: str
    run_id: str = Field(pattern=_RUN_ID)

    @model_validator(mode="after")
    def bounded_document(self) -> Self:
        path = PurePosixPath(self.base_dir)
        if (
            not path.is_absolute()
            or str(path) != self.base_dir
            or ".." in path.parts
            or "\\" in self.base_dir
            or "\x00" in self.base_dir
            or self.base_dir.startswith("//")
        ):
            raise ValueError("Pipeline base directory must be canonical and absolute")
        if len(self.spec.steps) > MAX_PIPELINE_STEPS:
            raise ValueError("Pipeline exceeds its 64-step bound")
        _check_size(self)
        return self

    @property
    def key(self) -> str:
        return digest(self.model_dump(mode="json"))


class PipelineStepSnapshot(_StrictRecord):
    step: str = Field(pattern=NAME)
    operation: OperationIdentity
    semantic_parameters: dict[str, JsonValue]
    inputs: dict[str, str | ArtifactRef]
    dependencies: tuple[str, ...]
    cache: Literal["reuse", "never"]
    replay_safe: bool
    funded: bool


class PreparedPipeline(_StrictRecord):
    kind: Literal["prepared"] = "prepared"
    document_sha256: str = Field(pattern=SHA256)
    plan_key: str = Field(pattern=SHA256)
    snapshot: dict[str, JsonValue]
    steps: tuple[PipelineStepSnapshot, ...] = Field(min_length=1, max_length=MAX_PIPELINE_STEPS)
    profile_key: str = Field(min_length=1, max_length=256)
    registry_key: str = Field(pattern=SHA256)
    worker_key: str = Field(min_length=1, max_length=256)
    admission_sha256: str = Field(pattern=SHA256)

    def admission_content(self) -> dict[str, JsonValue]:
        return _JSON_OBJECT.validate_python(
            self.model_dump(mode="json", exclude={"kind", "admission_sha256"}), strict=True
        )

    @model_validator(mode="after")
    def exact_preparation(self) -> Self:
        if self.plan_key != digest(self.snapshot):
            raise ValueError("Prepared pipeline plan digest does not match its snapshot")
        if self.admission_sha256 != digest(self.admission_content()):
            raise ValueError("Prepared pipeline admission digest does not match its bindings")
        names = [step.step for step in self.steps]
        if len(names) != len(set(names)):
            raise ValueError("Prepared pipeline contains duplicate steps")
        entries = self.snapshot.get("steps")
        with_replay_safe = {
            name
            for name, entry in (entries.items() if isinstance(entries, dict) else ())
            if isinstance(entry, dict) and "replay_safe" in entry
        }
        expected_snapshot = {
            "apiVersion": "mivern.pipeline/v1",
            "steps": {
                step.step: {
                    "operation": step.operation.model_dump(mode="json"),
                    "params": step.semantic_parameters,
                    "inputs": {
                        name: value if isinstance(value, str) else value.identity().model_dump()
                        for name, value in sorted(step.inputs.items())
                    },
                    "needs": list(step.dependencies),
                    "cache": step.cache,
                    # Only the plan entry of a callable step has it.
                    **({"replay_safe": step.replay_safe} if step.step in with_replay_safe else {}),
                }
                for step in self.steps
            },
        }
        if digest(expected_snapshot) != self.plan_key:
            raise ValueError("Prepared step semantics do not match the complete plan snapshot")
        _check_size(self)
        return self


class ExecutedPipeline(_StrictRecord):
    kind: Literal["executed"] = "executed"
    admission_sha256: str = Field(pattern=SHA256)
    plan_key: str = Field(pattern=SHA256)
    run_id: str = Field(pattern=_RUN_ID)
    steps: dict[str, StepCompletion] = Field(min_length=1, max_length=MAX_PIPELINE_STEPS)


class VerifiedPipeline(_StrictRecord):
    kind: Literal["verified"] = "verified"
    admission_sha256: str = Field(pattern=SHA256)
    plan_key: str = Field(pattern=SHA256)
    run_id: str = Field(pattern=_RUN_ID)
    execution_sha256: str = Field(pattern=SHA256)


class PlanPipeline(_StrictRecord):
    action: Literal["plan"] = "plan"
    document: PipelineDocument


class ExecutePipeline(_StrictRecord):
    action: Literal["execute"] = "execute"
    document: PipelineDocument
    expected: PreparedPipeline


class VerifyPipeline(_StrictRecord):
    action: Literal["verify"] = "verify"
    document: PipelineDocument
    expected: PreparedPipeline
    execution: ExecutedPipeline


class PipelineInvocation(InvocationRecord):
    action: Annotated[
        PlanPipeline | ExecutePipeline | VerifyPipeline, Field(discriminator="action")
    ]

    @model_validator(mode="after")
    def bounded_action(self) -> Self:
        _check_size(self, limit=MAX_PIPELINE_PAYLOAD_BYTES)
        return self


class PipelineResult(InvocationRecord):
    outcome: Annotated[
        PreparedPipeline | ExecutedPipeline | VerifiedPipeline, Field(discriminator="kind")
    ]

    @model_validator(mode="after")
    def bounded_result(self) -> Self:
        _check_size(self, limit=MAX_PIPELINE_PAYLOAD_BYTES)
        return self


def _inputs(
    step: PipelineStepSnapshot, completed: Mapping[str, StepCompletion]
) -> dict[str, ArtifactRef]:
    inputs: dict[str, ArtifactRef] = {}
    for name, value in step.inputs.items():
        if isinstance(value, str):
            producer, output = step_reference(value)
            inputs[name] = completed[producer].outputs[output]
        else:
            inputs[name] = value
    return inputs


def _step_completion_message(completion: StepCompletion) -> str:
    message = STEP_COMPLETED_PREFIX + completion.model_dump_json(warnings="error")
    if len(message) > 4096:
        raise ValueError("Pipeline step evidence exceeds the invocation log message bound")
    return message


def _sized_completion(step: str, outputs: Mapping[str, Port]) -> StepCompletion:
    """Bound native completion size without predicting future output contents or hashes."""
    return StepCompletion(
        step=step,
        task_key="f" * 64,
        outputs={
            name: ArtifactRef(
                artifact_id="f" * 64,
                manifest_sha256="f" * 64,
                kind=port.kind,
                contract=port.contract,
                path=f"attempts/{'f' * 32}/{name}",
            )
            for name, port in outputs.items()
        },
    )


def _check_step_evidence_capacity(step: str, outputs: Mapping[str, Port]) -> None:
    # Hashes and native UUID attempts have fixed lengths. Every remaining serialized
    # field comes from the accepted step/port declarations, so this bounds all receipts.
    _step_completion_message(_sized_completion(step, outputs))


def _check_followup_capacity(document: PipelineDocument, prepared: PreparedPipeline) -> None:
    executed = ExecutedPipeline(
        admission_sha256=prepared.admission_sha256,
        plan_key=prepared.plan_key,
        run_id=document.run_id,
        steps={
            step.step: _sized_completion(step.step, step.operation.outputs)
            for step in prepared.steps
        },
    )
    verified = VerifiedPipeline(
        admission_sha256=prepared.admission_sha256,
        plan_key=prepared.plan_key,
        run_id=document.run_id,
        execution_sha256="f" * 64,
    )
    try:
        PipelineInvocation(
            job_id="f" * 32,
            invocation_id="f" * 32,
            action=ExecutePipeline(document=document, expected=prepared),
        )
        PipelineInvocation(
            job_id="f" * 32,
            invocation_id="f" * 32,
            action=VerifyPipeline(document=document, expected=prepared, execution=executed),
        )
        for outcome in (prepared, executed, verified):
            PipelineResult(job_id="f" * 32, invocation_id="f" * 32, outcome=outcome)
    except ValueError as error:
        raise ValueError("Prepared pipeline lacks follow-up request/result capacity") from error


def _check_native_outputs(completion: StepCompletion) -> None:
    attempts: set[str] = set()
    for name, ref in completion.outputs.items():
        parts = ref.path.split("/")
        if (
            len(parts) != 3
            or parts[0] != "attempts"
            or _NATIVE_ATTEMPT.fullmatch(parts[1]) is None
            or parts[2] != name
        ):
            raise ValueError(
                "Pipeline output path does not bind its native attempt and output port"
            )
        attempts.add(parts[1])
    if len(attempts) != 1:
        raise ValueError("Pipeline step outputs must share one native publication attempt")


def validate_prepared_pipeline(document: PipelineDocument, prepared: PreparedPipeline) -> None:
    """Check preparation structure without resource reads or a local operation registry.

    This establishes consistency with the declared graph, not authority for its
    implementation pins. A trusted worker still compiles the exact document and
    compares the entire preparation before executing or verifying bodies.
    """
    _check_followup_capacity(document, prepared)
    if prepared.document_sha256 != document.key:
        raise ValueError("Prepared pipeline does not match its document")
    if set(document.spec.steps) != {step.step for step in prepared.steps}:
        raise ValueError("Prepared pipeline does not contain the exact document step set")
    seen: dict[str, PipelineStepSnapshot] = {}
    for step in prepared.steps:
        _check_step_evidence_capacity(step.step, step.operation.outputs)
        declaration = document.spec.steps[step.step]
        if (
            declaration.operation != step.operation.operation
            or declaration.executor != "local"
            or step.funded
            or set(declaration.inputs) != set(step.operation.inputs)
        ):
            raise ValueError("Prepared pipeline has unexpected operation or input declarations")
        dependencies = set(declaration.needs)
        for name, value in declaration.inputs.items():
            if isinstance(value, str):
                producer, output = step_reference(value)
                dependencies.add(producer)
                if producer not in seen or output not in seen[producer].operation.outputs:
                    raise ValueError("Prepared pipeline has an invalid artifact dependency")
                source = seen[producer].operation.outputs[output]
                actual = (source.kind, source.contract)
            else:
                actual = (value.kind, value.contract)
            port = step.operation.inputs[name]
            if actual != (port.kind, port.contract):
                raise ValueError("Prepared pipeline has an incompatible input contract")
        if (
            step.inputs != declaration.inputs
            or step.dependencies != tuple(sorted(dependencies))
            or not dependencies <= seen.keys()
            or (declaration.cache is not None and step.cache != declaration.cache)
        ):
            raise ValueError("Prepared pipeline step does not match its declaration")
        seen[step.step] = step


def validate_pipeline_execution(
    document: PipelineDocument, prepared: PreparedPipeline, executed: ExecutedPipeline
) -> None:
    """Check exact completion identities, output ports and lineage-derived task keys without I/O."""
    if (
        executed.admission_sha256 != prepared.admission_sha256
        or executed.plan_key != prepared.plan_key
        or executed.run_id != document.run_id
        or set(executed.steps) != {step.step for step in prepared.steps}
    ):
        raise ValueError("Pipeline execution does not match the accepted plan or step set")
    completed: dict[str, StepCompletion] = {}
    for step in prepared.steps:
        item = executed.steps[step.step]
        inputs = _inputs(step, completed)
        if (
            item.step != step.step
            or item.task_key != semantic_task_key(step.operation, step.semantic_parameters, inputs)
            or set(item.outputs) != set(step.operation.outputs)
        ):
            raise ValueError("Pipeline completion has an unexpected task key or output set")
        _check_native_outputs(item)
        for name, ref in item.outputs.items():
            port = step.operation.outputs[name]
            if (ref.kind, ref.contract) != (port.kind, port.contract):
                raise ValueError("Pipeline completion has an unexpected output contract")
        completed[step.step] = item


class PipelineTaskAdapter:
    """Inject one fixed registry and runner into generic invocation delivery.

    All resource and body access occurs in ``worker``. ``validate_receipt`` is
    suitable for a controller without the mounted filesystem and does no I/O.
    This hosts serial pipelines; executor placement inside a graph is not added.
    """

    request_model = PipelineInvocation
    result_model = PipelineResult

    def __init__(
        self,
        *,
        registry: OperationRegistry,
        operation_names: Sequence[str],
        runner: LocalRunner,
        profile_key: str,
        resolve_base_dir: Callable[[Path], Path] | None = None,
    ) -> None:
        if runner.registry is not registry:
            raise ValueError("Pipeline adapter and runner must share the exact registry")
        if not operation_names or len(set(operation_names)) != len(operation_names):
            raise ValueError("Pipeline host requires a nonempty, unique operation allowlist")
        if not profile_key or len(profile_key) > 256:
            raise ValueError("Invalid pipeline host profile key")
        self.registry = registry
        self.runner = runner
        self.operation_names = tuple(sorted(operation_names))
        self.profile_key = profile_key
        self.resolve_base_dir = resolve_base_dir
        self._checkpoint_limits = runner.checkpoint_limits
        self.registry_key = self._registry_key()
        self.worker_key = "forge.pipeline-task/v1:" + digest(
            {
                "bridge_sha256": code_identity(
                    Path(__file__),
                    Path(planning_module.__file__),
                    Path(runner_module.__file__),
                    Path(verification_module.__file__),
                    Path(checkpoint_module.__file__),
                    Path(task_module.__file__),
                    Path(storage_module.__file__),
                ),
                "registry_key": self.registry_key,
                "profile_key": profile_key,
                "checkpoint_limits": (
                    self._checkpoint_limits.model_dump(mode="json")
                    if self._checkpoint_limits is not None
                    else None
                ),
            }
        )

    def _registry_key(self) -> str:
        registrations = {}
        for name in self.operation_names:
            operation = self.registry.require(name)
            if operation.funded:
                raise ValueError("Pipeline host does not admit funded operations")
            registrations[name] = {
                "operation": operation.identity(),
                "parameters_schema": operation.parameters.model_json_schema(),
                "replay_safe": operation.replay_safe,
                "default_cache": operation.default_cache,
                "funded": operation.funded,
            }
        return digest(registrations)

    def _check_registry(self) -> None:
        if self.runner.registry is not self.registry or self._registry_key() != self.registry_key:
            raise ValueError("Pipeline host registry changed after composition")
        if self.runner.checkpoint_limits != self._checkpoint_limits:
            raise ValueError("Pipeline host checkpoint allocation changed after composition")

    def _request(self, request: PipelineInvocation) -> PipelineInvocation:
        _check_size(request)
        request = PipelineInvocation.model_validate_json(request.model_dump_json(warnings="error"))
        self._check_registry()
        for name, step in request.action.document.spec.steps.items():
            if step.operation not in self.operation_names:
                raise ValueError("Pipeline operation is outside the fixed host allowlist")
            if step.executor != "local":
                raise ValueError("Pipeline host admits only execution within its fixed placement")
            _check_step_evidence_capacity(name, self.registry.require(step.operation).outputs)
        return request

    def _prepared(self, document: PipelineDocument) -> tuple[CompiledPlan, PreparedPipeline]:
        base = Path(document.base_dir)
        if self.resolve_base_dir is None and base.resolve() != base:
            raise ValueError("Pipeline base directory may not redirect through symlinks")
        if self.resolve_base_dir is not None:
            base = self.resolve_base_dir(base)
        plan = compile_pipeline_spec(document.spec, base, self.registry, self.runner.store)
        steps = tuple(
            PipelineStepSnapshot(
                step=step.name,
                operation=OperationIdentity.from_operation(step.operation),
                semantic_parameters=_JSON_OBJECT.validate_python(
                    step.parameters.semantic, strict=True
                ),
                inputs=step.spec.inputs,
                dependencies=step.dependencies,
                cache=step.cache,
                replay_safe=step.operation.replay_safe,
                funded=step.operation.funded,
            )
            for step in plan.steps
        )
        content = _JSON_OBJECT.validate_python(
            {
                "document_sha256": document.key,
                "plan_key": plan.key,
                "snapshot": _JSON_OBJECT.validate_python(plan.snapshot, strict=True),
                "steps": [step.model_dump(mode="json") for step in steps],
                "profile_key": self.profile_key,
                "registry_key": self.registry_key,
                "worker_key": self.worker_key,
            },
            strict=True,
        )
        prepared = PreparedPipeline.model_validate_json(
            _JSON_OBJECT.dump_json({**content, "admission_sha256": digest(content)})
        )
        _check_followup_capacity(document, prepared)
        return plan, prepared

    def _accepted(self, document: PipelineDocument, prepared: PreparedPipeline) -> None:
        validate_prepared_pipeline(document, prepared)
        if (
            prepared.document_sha256 != document.key
            or prepared.profile_key != self.profile_key
            or prepared.registry_key != self.registry_key
            or prepared.worker_key != self.worker_key
        ):
            raise ValueError("Prepared pipeline does not match its document or fixed host")
        if set(document.spec.steps) != {step.step for step in prepared.steps}:
            raise ValueError("Prepared pipeline does not contain the exact document step set")
        seen: dict[str, PipelineStepSnapshot] = {}
        for step in prepared.steps:
            declaration = document.spec.steps[step.step]
            operation = self.registry.require(declaration.operation)
            if set(declaration.inputs) != set(operation.inputs):
                raise ValueError("Prepared pipeline input ports do not match the operation")
            dependencies = set(declaration.needs)
            for name, value in declaration.inputs.items():
                if isinstance(value, str):
                    producer, output = step_reference(value)
                    dependencies.add(producer)
                    if producer not in seen or output not in seen[producer].operation.outputs:
                        raise ValueError("Prepared pipeline has an invalid artifact dependency")
                    source = seen[producer].operation.outputs[output]
                    actual_contract = (source.kind, source.contract)
                else:
                    actual_contract = (value.kind, value.contract)
                expected = operation.inputs[name]
                if actual_contract != (expected.kind, expected.contract):
                    raise ValueError("Prepared pipeline has an incompatible input contract")
            if (
                step.operation != OperationIdentity.from_operation(operation)
                or step.inputs != declaration.inputs
                or step.dependencies != tuple(sorted(dependencies))
                or not dependencies <= seen.keys()
                or step.cache != (declaration.cache or operation.default_cache)
                or step.replay_safe != operation.replay_safe
                or step.funded != operation.funded
            ):
                raise ValueError("Prepared pipeline step does not match its declaration or policy")
            seen[step.step] = step

    def _execution(
        self, document: PipelineDocument, prepared: PreparedPipeline, executed: ExecutedPipeline
    ) -> None:
        validate_pipeline_execution(document, prepared, executed)

    def _verify_execution(
        self,
        document: PipelineDocument,
        prepared: PreparedPipeline,
        executed: ExecutedPipeline,
        context: InvocationContext,
    ) -> None:
        self._execution(document, prepared, executed)
        completed: dict[str, StepCompletion] = {}
        for step in prepared.steps:
            context.check_cancelled()
            inputs = _inputs(step, completed)
            for ref in inputs.values():
                self.runner.store.read(ref)
            item = executed.steps[step.step]
            verify_task_outputs(
                self.runner.store,
                self.registry.require(step.operation.operation),
                item.task_key,
                inputs,
                item.outputs,
            )
            completed[step.step] = item
        context.check_cancelled()

    def validate_receipt(
        self, request: PipelineInvocation, result: PipelineResult
    ) -> PipelineResult:
        """Check exact receipt bindings without reading resources, state or artifact bodies."""
        request = self._request(request)
        _check_size(result)
        result = PipelineResult.model_validate_json(result.model_dump_json(warnings="error"))
        if (result.job_id, result.invocation_id) != (request.job_id, request.invocation_id):
            raise ValueError("Pipeline result does not belong to its invocation")
        action, outcome = request.action, result.outcome
        if isinstance(action, PlanPipeline):
            if not isinstance(outcome, PreparedPipeline):
                raise ValueError("Planning requires a prepared-pipeline receipt")
            self._accepted(action.document, outcome)
            return result
        self._accepted(action.document, action.expected)
        if isinstance(action, ExecutePipeline):
            if not isinstance(outcome, ExecutedPipeline):
                raise ValueError("Execution requires an executed-pipeline receipt")
            self._execution(action.document, action.expected, outcome)
            return result
        self._execution(action.document, action.expected, action.execution)
        if not isinstance(outcome, VerifiedPipeline) or (
            outcome.admission_sha256 != action.expected.admission_sha256
            or outcome.plan_key != action.expected.plan_key
            or outcome.run_id != action.document.run_id
            or outcome.execution_sha256 != digest(action.execution.model_dump(mode="json"))
        ):
            raise ValueError("Verification receipt does not bind the exact expected outputs")
        return result

    def worker(self, request: PipelineInvocation, context: InvocationContext) -> PipelineResult:
        request = self._request(request)
        context.check_cancelled()
        action = request.action
        plan, prepared = self._prepared(action.document)
        context.check_cancelled()
        if isinstance(action, PlanPipeline):
            return PipelineResult(
                job_id=request.job_id, invocation_id=request.invocation_id, outcome=prepared
            )
        self._accepted(action.document, action.expected)
        if prepared != action.expected:
            raise ValueError("Pipeline resources, semantics or admission bindings changed")
        if isinstance(action, VerifyPipeline):
            self._verify_execution(action.document, prepared, action.execution, context)
            return PipelineResult(
                job_id=request.job_id,
                invocation_id=request.invocation_id,
                outcome=VerifiedPipeline(
                    admission_sha256=prepared.admission_sha256,
                    plan_key=prepared.plan_key,
                    run_id=action.document.run_id,
                    execution_sha256=digest(action.execution.model_dump(mode="json")),
                ),
            )
        completed: dict[str, StepCompletion] = {}
        cancellation: InvocationCancelled | None = None

        def check_cancelled() -> None:
            nonlocal cancellation
            try:
                context.check_cancelled()
            except InvocationCancelled as error:
                cancellation = error
                raise PipelineCancelled(str(error)) from error

        def on_step_completed(completion: StepCompletion) -> None:
            context.check_cancelled()
            completion = StepCompletion.model_validate_json(completion.model_dump_json())
            _check_native_outputs(completion)
            context.log(_step_completion_message(completion))
            completed[completion.step] = completion

        status = self.runner.run_spec(
            action.document.spec,
            base_dir=action.document.base_dir,
            run_id=action.document.run_id,
            expected_plan_key=plan.key,
            check_cancelled=check_cancelled,
            log=context.log,
            on_step_completed=on_step_completed,
        )
        if cancellation is not None:
            raise cancellation
        if status["status"] == "cancelled":
            raise InvocationCancelled("Pipeline acknowledged cancellation")
        if status["status"] != "succeeded":
            raise ValueError("Hosted pipeline did not succeed")
        context.check_cancelled()
        executed = ExecutedPipeline(
            admission_sha256=prepared.admission_sha256,
            plan_key=prepared.plan_key,
            run_id=action.document.run_id,
            steps=completed,
        )
        self._verify_execution(action.document, prepared, executed, context)
        result = PipelineResult(
            job_id=request.job_id, invocation_id=request.invocation_id, outcome=executed
        )
        return self.validate_receipt(request, result)
