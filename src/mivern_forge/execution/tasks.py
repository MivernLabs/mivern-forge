"""Deliver a registered operation through the existing local pipeline runner."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Generic, Literal, TypeVar

from pydantic import BaseModel, Field, JsonValue, TypeAdapter, field_validator

from mivern_forge.execution.invocations import (
    InvocationCancelled,
    InvocationContext,
    InvocationRecord,
    specialize_model,
)
from mivern_forge.pipeline import checkpoint_publication as checkpoint_module
from mivern_forge.pipeline import planning as planning_module
from mivern_forge.pipeline import runner as runner_module
from mivern_forge.pipeline import storage as storage_module
from mivern_forge.pipeline import tasks as task_contracts
from mivern_forge.pipeline import verification as verification_module
from mivern_forge.pipeline.artifacts import SHA256, ArtifactRef, digest
from mivern_forge.pipeline.operations import Operation, OperationRegistry, code_identity
from mivern_forge.pipeline.planning import (
    CompiledPlan,
    PipelineSpec,
    StepSpec,
    compile_pipeline_spec,
)
from mivern_forge.pipeline.runner import LocalRunner, PipelineCancelled
from mivern_forge.pipeline.tasks import OperationIdentity, TaskSpec, semantic_task_key

ParametersT = TypeVar("ParametersT", bound=BaseModel)
_RUN_ID = r"^[A-Za-z0-9][A-Za-z0-9._-]*$"
_STEP_NAME = "operation"
_SEMANTIC_PARAMETERS = TypeAdapter(dict[str, JsonValue])


class TaskInvocation(InvocationRecord, Generic[ParametersT]):
    spec: TaskSpec[ParametersT]
    run_id: str = Field(pattern=_RUN_ID)
    base_dir: str = Field(min_length=1)
    resume: bool = False

    @field_validator("base_dir")
    @classmethod
    def absolute_base_dir(cls, value: str) -> str:
        path = Path(value)
        if not path.is_absolute() or str(path.resolve()) != value:
            raise ValueError("Task base directory must be normalized and absolute")
        return value


class TaskResult(InvocationRecord):
    run_id: str = Field(pattern=_RUN_ID)
    task_key: str = Field(pattern=SHA256)
    outputs: dict[str, ArtifactRef] = Field(min_length=1)


class OperationTaskAdapter(Generic[ParametersT]):
    """Bind one explicitly registered operation to typed invocation delivery.

    Placement is trusted local configuration. Resource binding and artifact
    verification happen again at execution and consumption; receipts alone do
    not establish that referenced bytes remain valid.
    """

    result_model = TaskResult

    def __init__(
        self,
        *,
        operation_name: str,
        parameters_model: type[ParametersT],
        registry: OperationRegistry,
        runner: LocalRunner,
    ) -> None:
        if runner.registry is not registry:
            raise ValueError("Task adapter and runner must share the exact operation registry")
        operation = registry.require(operation_name)
        if operation.parameters is not parameters_model:
            raise ValueError("Parameter model must be the registered operation schema")
        if operation.funded:
            raise ValueError("The local task bridge does not admit funded operations")
        self.operation_name = operation_name
        self.parameters_model = parameters_model
        self.registry = registry
        self.runner = runner
        self._identity = OperationIdentity.from_operation(operation)
        self._policy = (operation.replay_safe, operation.default_cache)
        self._checkpoint_limits = runner.checkpoint_limits
        self.request_model = specialize_model(TaskInvocation[ParametersT], parameters_model)
        self.worker_key = "forge.operation-task/v1:" + digest(
            {
                "bridge_sha256": code_identity(
                    Path(__file__),
                    Path(task_contracts.__file__),
                    Path(planning_module.__file__),
                    Path(runner_module.__file__),
                    Path(checkpoint_module.__file__),
                    Path(storage_module.__file__),
                    Path(verification_module.__file__),
                ),
                "operation": self._identity.model_dump(mode="json"),
                "parameters_schema": parameters_model.model_json_schema(),
                "replay_safe": operation.replay_safe,
                "default_cache": operation.default_cache,
                "checkpoint_limits": (
                    self._checkpoint_limits.model_dump(mode="json")
                    if self._checkpoint_limits is not None
                    else None
                ),
            }
        )

    def _operation(self) -> Operation:
        if self.runner.registry is not self.registry:
            raise ValueError("Task adapter and runner no longer share the operation registry")
        operation = self.registry.require(self.operation_name)
        if operation.parameters is not self.parameters_model:
            raise ValueError("Registered operation parameter schema changed")
        if operation.funded:
            raise ValueError("The local task bridge does not admit funded operations")
        if OperationIdentity.from_operation(operation) != self._identity:
            raise ValueError("Registered operation identity changed")
        if (operation.replay_safe, operation.default_cache) != self._policy:
            raise ValueError("Registered operation execution policy changed")
        if self.runner.checkpoint_limits != self._checkpoint_limits:
            raise ValueError("Task runner checkpoint allocation changed")
        return operation

    def _pipeline_spec(
        self,
        parameters: ParametersT,
        inputs: Mapping[str, ArtifactRef],
        cache: Literal["reuse", "never"],
    ) -> PipelineSpec:
        return PipelineSpec(
            apiVersion="mivern.pipeline/v1",
            kind="Pipeline",
            name="operation-task",
            steps={
                _STEP_NAME: StepSpec(
                    operation=self.operation_name,
                    params=parameters.model_dump(mode="python"),
                    inputs=dict(inputs),
                    cache=cache,
                )
            },
        )

    def prepare(
        self,
        parameters: ParametersT,
        *,
        job_id: str,
        invocation_id: str,
        run_id: str,
        base_dir: Path,
        inputs: Mapping[str, ArtifactRef],
        cache: Literal["reuse", "never"] | None = None,
        resume: bool = False,
    ) -> TaskInvocation[ParametersT]:
        """Validate original parameters and freeze their currently resolved semantics."""
        operation = self._operation()
        if type(parameters) is not self.parameters_model:
            raise ValueError("Parameters must use the registered operation schema")
        parameters = self.parameters_model.model_validate(
            parameters.model_dump(mode="python", warnings="error"), strict=True
        )
        selected_cache = operation.default_cache if cache is None else cache
        base_dir = base_dir.resolve()
        pipeline = self._pipeline_spec(parameters, inputs, selected_cache)
        plan = compile_pipeline_spec(pipeline, base_dir, self.registry, self.runner.store)
        semantic = _SEMANTIC_PARAMETERS.validate_python(
            plan.steps[0].parameters.semantic, strict=True
        )
        spec = TaskSpec[ParametersT](
            operation=OperationIdentity.from_operation(operation),
            parameters=parameters,
            semantic_parameters=semantic,
            inputs=dict(inputs),
            cache=selected_cache,
        )
        _ = spec.key  # Reject nonfinite semantic numbers before accepting an invocation.
        request = self.request_model(
            job_id=job_id,
            invocation_id=invocation_id,
            spec=spec,
            run_id=run_id,
            base_dir=str(base_dir),
            resume=resume,
        )
        return self.request_model.model_validate_json(request.model_dump_json(warnings="error"))

    def _validated_plan(
        self, request: TaskInvocation[ParametersT]
    ) -> tuple[TaskInvocation[ParametersT], PipelineSpec, CompiledPlan]:
        if type(request) is not self.request_model:
            raise ValueError("Task request must use the adapter's concrete request schema")
        request = self.request_model.model_validate_json(
            request.model_dump_json(warnings="error"), strict=True
        )
        operation = self._operation()
        if request.spec.operation != OperationIdentity.from_operation(operation):
            raise ValueError(
                "Task request operation identity does not match the registered operation"
            )
        pipeline = self._pipeline_spec(
            request.spec.parameters, request.spec.inputs, request.spec.cache
        )
        plan = compile_pipeline_spec(
            pipeline, Path(request.base_dir), self.registry, self.runner.store
        )
        step = plan.steps[0]
        semantic = _SEMANTIC_PARAMETERS.validate_python(step.parameters.semantic, strict=True)
        actual_key = semantic_task_key(
            OperationIdentity.from_operation(step.operation), semantic, request.spec.inputs
        )
        if actual_key != request.spec.key:
            raise ValueError("Task resource bindings changed after invocation preparation")
        return request, pipeline, plan

    def worker(
        self, request: TaskInvocation[ParametersT], context: InvocationContext
    ) -> TaskResult:
        context.check_cancelled()
        request, pipeline, plan = self._validated_plan(request)
        cancellation: InvocationCancelled | None = None

        def check_cancelled() -> None:
            nonlocal cancellation
            try:
                context.check_cancelled()
            except InvocationCancelled as error:
                cancellation = error
                raise PipelineCancelled(str(error)) from error

        try:
            status = self.runner.run_spec(
                pipeline,
                base_dir=Path(request.base_dir),
                run_id=request.run_id,
                resume=request.resume,
                expected_plan_key=plan.key,
                check_cancelled=check_cancelled,
                log=context.log,
            )
        except PipelineCancelled as error:
            raise InvocationCancelled(str(error)) from error
        if cancellation is not None:
            raise cancellation
        if status["status"] == "cancelled":
            raise InvocationCancelled("Pipeline acknowledged cancellation")
        if status["status"] != "succeeded":
            raise ValueError("Operation pipeline did not succeed")
        context.check_cancelled()
        outputs = self.runner.verified_step_outputs(
            request.run_id, plan.steps[0], request.spec.inputs
        )
        context.check_cancelled()
        return TaskResult(
            job_id=request.job_id,
            invocation_id=request.invocation_id,
            run_id=request.run_id,
            task_key=request.spec.key,
            outputs=outputs,
        )

    def verify_result(
        self, request: TaskInvocation[ParametersT], result: TaskResult
    ) -> dict[str, ArtifactRef]:
        """Reverify exact runner-owned outputs, including on receipt reattachment."""
        request, _, plan = self._validated_plan(request)
        result = TaskResult.model_validate_json(result.model_dump_json(warnings="error"))
        if (
            result.job_id != request.job_id
            or result.invocation_id != request.invocation_id
            or result.run_id != request.run_id
            or result.task_key != request.spec.key
        ):
            raise ValueError("Task result identity does not match its invocation")
        outputs = self.runner.verified_step_outputs(
            request.run_id, plan.steps[0], request.spec.inputs
        )
        if result.outputs != outputs:
            raise ValueError("Task result outputs do not match the verified runner outputs")
        return outputs
