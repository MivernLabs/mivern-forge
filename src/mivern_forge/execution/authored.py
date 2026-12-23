"""Compile an authored frontend document inside its admitted execution environment.

The application supplies a trusted loader, document admission and code identity.
The controller validates bounded structural evidence without importing application
code or opening resources. The worker delegates graph execution and artifact
verification to PipelineTaskAdapter and its exact guarded runner store.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path, PurePosixPath
from typing import Annotated, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, JsonValue, model_validator

from mivern_forge.execution.invocations import InvocationContext, InvocationRecord
from mivern_forge.execution.pipelines import (
    MAX_PIPELINE_PAYLOAD_BYTES,
    ExecutedPipeline,
    ExecutePipeline,
    PipelineDocument,
    PipelineInvocation,
    PipelineTaskAdapter,
    PlanPipeline,
    PreparedPipeline,
    VerifiedPipeline,
    VerifyPipeline,
    validate_pipeline_execution,
    validate_prepared_pipeline,
)
from mivern_forge.pipeline.artifacts import SHA256, ArtifactRef, Record, canonical_bytes, digest
from mivern_forge.pipeline.authoring import Pipeline
from mivern_forge.pipeline.checkpoint_publication import CheckpointLimits
from mivern_forge.pipeline.identity_environment import SourceInventory
from mivern_forge.pipeline.operations import code_identity
from mivern_forge.pipeline.runner import LocalRunner
from mivern_forge.pipeline.verification import StepCompletion


def _check_size(record: BaseModel) -> None:
    canonical_bytes(record.model_dump(mode="json"))
    if len(record.model_dump_json(warnings="error").encode("utf-8")) > MAX_PIPELINE_PAYLOAD_BYTES:
        raise ValueError("Authored pipeline control payload exceeds its 960 KiB bound")


class _StrictRecord(Record):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)


class AuthoredDocument(_StrictRecord):
    """Exact original frontend data plus its mounted declaring directory and logical run."""

    data: dict[str, JsonValue] = Field(min_length=1)
    base_dir: str
    run_id: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]*$")

    @model_validator(mode="after")
    def canonical_document(self) -> Self:
        path = PurePosixPath(self.base_dir)
        if (
            not path.is_absolute()
            or str(path) != self.base_dir
            or ".." in path.parts
            or "\\" in self.base_dir
            or "\x00" in self.base_dir
            or self.base_dir.startswith("//")
        ):
            raise ValueError("Authored base directory must be canonical and absolute")
        _check_size(self)
        return self

    @property
    def key(self) -> str:
        return digest(self.model_dump(mode="json"))


class PreparedAuthoredPipeline(_StrictRecord):
    kind: Literal["prepared"] = "prepared"
    authored_sha256: str = Field(pattern=SHA256)
    worker_key: str = Field(min_length=1, max_length=256)
    document: PipelineDocument
    preparation: PreparedPipeline

    @model_validator(mode="after")
    def exact_inner_document(self) -> Self:
        validate_prepared_pipeline(self.document, self.preparation)
        _check_size(self)
        return self

    @property
    def key(self) -> str:
        return digest(self.model_dump(mode="json"))


class ExecutedAuthoredPipeline(_StrictRecord):
    kind: Literal["executed"] = "executed"
    authored_sha256: str = Field(pattern=SHA256)
    worker_key: str = Field(min_length=1, max_length=256)
    prepared_sha256: str = Field(pattern=SHA256)
    execution: ExecutedPipeline


class VerifiedAuthoredPipeline(_StrictRecord):
    kind: Literal["verified"] = "verified"
    authored_sha256: str = Field(pattern=SHA256)
    worker_key: str = Field(min_length=1, max_length=256)
    prepared_sha256: str = Field(pattern=SHA256)
    verification: VerifiedPipeline


class PlanAuthoredPipeline(_StrictRecord):
    action: Literal["plan"] = "plan"
    document: AuthoredDocument


class ExecuteAuthoredPipeline(_StrictRecord):
    action: Literal["execute"] = "execute"
    document: AuthoredDocument
    expected: PreparedAuthoredPipeline


class VerifyAuthoredPipeline(_StrictRecord):
    action: Literal["verify"] = "verify"
    document: AuthoredDocument
    expected: PreparedAuthoredPipeline
    execution: ExecutedAuthoredPipeline


class AuthoredInvocation(InvocationRecord):
    action: Annotated[
        PlanAuthoredPipeline | ExecuteAuthoredPipeline | VerifyAuthoredPipeline,
        Field(discriminator="action"),
    ]

    @model_validator(mode="after")
    def bounded_request(self) -> Self:
        _check_size(self)
        return self


class AuthoredResult(InvocationRecord):
    outcome: Annotated[
        PreparedAuthoredPipeline | ExecutedAuthoredPipeline | VerifiedAuthoredPipeline,
        Field(discriminator="kind"),
    ]

    @model_validator(mode="after")
    def bounded_result(self) -> Self:
        _check_size(self)
        return self


def authored_worker_key(
    *, profile_key: str, code_sha256: str, checkpoint_limits: CheckpointLimits | None = None
) -> str:
    """Compose a pre-plan identity from trusted packaged code, never remote resource bodies."""
    if not profile_key or len(profile_key) > 256:
        raise ValueError("Invalid authored host profile key")
    if len(code_sha256) != 64 or any(value not in "0123456789abcdef" for value in code_sha256):
        raise ValueError("Authored application code identity must be lowercase SHA-256")
    package = Path(__file__).parents[1]
    implementation = (
        "execution/authored.py",
        "execution/pipelines.py",
        "execution/modal_worker.py",
        "execution/mounted_paths.py",
        "execution/invocations.py",
        "execution/_persistence.py",
        "config.py",
        "adapters/base.py",
        "adapters/datasets/pandas.py",
        "adapters/datasets/parquet.py",
        "adapters/execution/base.py",
        "adapters/execution/local.py",
        "adapters/training/request.py",
        "adapters/training/sentence_transformers.py",
        "compute/acceptance.py",
        "compute/checkpoints.py",
        "compute/copies.py",
        "compute/images.py",
        "compute/inventory.py",
        "compute/local.py",
        "compute/modal_limits.py",
        "compute/profile.py",
        "compute/records.py",
        "compute/recovery.py",
        "compute/remote.py",
        "compute/remote_follow.py",
        "compute/remote_job.py",
        "compute/remote_results.py",
        "compute/steps.py",
        "compute/targets.py",
        "datasets/contracts.py",
        "datasets/table.py",
        "pipeline/artifacts.py",
        "pipeline/authoring.py",
        "pipeline/bindings.py",
        "pipeline/checkpoint_publication.py",
        "pipeline/dataset_operations.py",
        "pipeline/files.py",
        "pipeline/identity_callable.py",
        "pipeline/identity_code.py",
        "pipeline/identity_environment.py",
        "pipeline/identity_imports.py",
        "pipeline/identity_keys.py",
        "pipeline/identity_loaded.py",
        "pipeline/identity_syntax.py",
        "pipeline/lowering.py",
        "pipeline/operations.py",
        "pipeline/planning.py",
        "pipeline/runner.py",
        "pipeline/state.py",
        "pipeline/state_schema.py",
        "pipeline/storage.py",
        "pipeline/tasks.py",
        "pipeline/values.py",
        "pipeline/verification.py",
        "storage/modal_volume.py",
    )
    return "forge.authored-pipeline/v1:" + digest(
        {
            "implementation_sha256": code_identity(*(package / path for path in implementation)),
            "profile_key": profile_key,
            "application_code_sha256": code_sha256,
            "checkpoint_limits": (
                checkpoint_limits.model_dump(mode="json") if checkpoint_limits is not None else None
            ),
        }
    )


def _capacity_execution(expected: PreparedAuthoredPipeline) -> ExecutedAuthoredPipeline:
    return ExecutedAuthoredPipeline(
        authored_sha256=expected.authored_sha256,
        worker_key=expected.worker_key,
        prepared_sha256=expected.key,
        execution=ExecutedPipeline(
            admission_sha256=expected.preparation.admission_sha256,
            plan_key=expected.preparation.plan_key,
            run_id=expected.document.run_id,
            steps={
                step.step: StepCompletion(
                    step=step.step,
                    task_key="f" * 64,
                    outputs={
                        name: ArtifactRef(
                            artifact_id="f" * 64,
                            manifest_sha256="f" * 64,
                            kind=port.kind,
                            contract=port.contract,
                            path=f"attempts/{'f' * 32}/{name}",
                        )
                        for name, port in step.operation.outputs.items()
                    },
                )
                for step in expected.preparation.steps
            },
        ),
    )


def _check_followups(document: AuthoredDocument, prepared: PreparedAuthoredPipeline) -> None:
    """Reserve complete outer requests/results before returning an accepted preparation."""
    execution = _capacity_execution(prepared)
    verified = VerifiedAuthoredPipeline(
        authored_sha256=prepared.authored_sha256,
        worker_key=prepared.worker_key,
        prepared_sha256=prepared.key,
        verification=VerifiedPipeline(
            admission_sha256=prepared.preparation.admission_sha256,
            plan_key=prepared.preparation.plan_key,
            run_id=document.run_id,
            execution_sha256="f" * 64,
        ),
    )
    try:
        AuthoredInvocation(
            job_id="f" * 32,
            invocation_id="f" * 32,
            action=ExecuteAuthoredPipeline(document=document, expected=prepared),
        )
        AuthoredInvocation(
            job_id="f" * 32,
            invocation_id="f" * 32,
            action=VerifyAuthoredPipeline(
                document=document, expected=prepared, execution=execution
            ),
        )
        for outcome in (prepared, execution, verified):
            AuthoredResult(job_id="f" * 32, invocation_id="f" * 32, outcome=outcome)
    except ValueError as error:
        raise ValueError("Authored preparation lacks follow-up request/result capacity") from error


def _request(request: AuthoredInvocation) -> AuthoredInvocation:
    _check_size(request)
    return AuthoredInvocation.model_validate_json(request.model_dump_json(warnings="error"))


def _accepted(
    document: AuthoredDocument,
    prepared: PreparedAuthoredPipeline,
    *,
    worker_key: str,
    profile_key: str | None,
) -> None:
    if (
        prepared.authored_sha256 != document.key
        or prepared.worker_key != worker_key
        or prepared.document.base_dir != document.base_dir
        or prepared.document.run_id != document.run_id
        or (profile_key is not None and prepared.preparation.profile_key != profile_key)
    ):
        raise ValueError("Authored preparation does not match the exact document or host")
    validate_prepared_pipeline(prepared.document, prepared.preparation)
    _check_followups(document, prepared)


def _execution(
    prepared: PreparedAuthoredPipeline, executed: ExecutedAuthoredPipeline, *, worker_key: str
) -> None:
    if (
        executed.authored_sha256 != prepared.authored_sha256
        or executed.worker_key != worker_key
        or executed.prepared_sha256 != prepared.key
    ):
        raise ValueError("Authored execution does not match the accepted preparation")
    validate_pipeline_execution(prepared.document, prepared.preparation, executed.execution)


def validate_authored_result(
    request: AuthoredInvocation,
    result: AuthoredResult,
    *,
    worker_key: str,
    profile_key: str | None = None,
) -> AuthoredResult:
    """Validate exact bounded receipt bindings without loading code or reading artifact bodies."""
    request = _request(request)
    _check_size(result)
    result = AuthoredResult.model_validate_json(result.model_dump_json(warnings="error"))
    if (result.job_id, result.invocation_id) != (request.job_id, request.invocation_id):
        raise ValueError("Authored result does not belong to its invocation")
    action, outcome = request.action, result.outcome
    if isinstance(action, PlanAuthoredPipeline):
        if not isinstance(outcome, PreparedAuthoredPipeline):
            raise ValueError("Authored planning requires a prepared receipt")
        _accepted(action.document, outcome, worker_key=worker_key, profile_key=profile_key)
        return result
    _accepted(action.document, action.expected, worker_key=worker_key, profile_key=profile_key)
    if isinstance(action, ExecuteAuthoredPipeline):
        if not isinstance(outcome, ExecutedAuthoredPipeline):
            raise ValueError("Authored execution requires an executed receipt")
        _execution(action.expected, outcome, worker_key=worker_key)
        return result
    _execution(action.expected, action.execution, worker_key=worker_key)
    if not isinstance(outcome, VerifiedAuthoredPipeline) or (
        outcome.authored_sha256 != action.document.key
        or outcome.worker_key != worker_key
        or outcome.prepared_sha256 != action.expected.key
        or outcome.verification.admission_sha256 != action.expected.preparation.admission_sha256
        or outcome.verification.plan_key != action.expected.preparation.plan_key
        or outcome.verification.run_id != action.document.run_id
        or outcome.verification.execution_sha256
        != digest(action.execution.execution.model_dump(mode="json"))
    ):
        raise ValueError("Authored verification does not bind the exact expected outputs")
    return result


class AuthoredPipelineAdapter:
    """Load admitted application code only in the worker and reuse the ordinary pipeline host.

    ``code_sha256`` is a trusted application declaration covering loader/admission
    behavior and allowed packaged code. This class does not attest an image or
    infer whether arbitrary application parameters are safe mounted paths.
    """

    request_model = AuthoredInvocation
    result_model = AuthoredResult

    def __init__(
        self,
        *,
        runner: LocalRunner,
        profile_key: str,
        load_pipeline: Callable[[dict[str, JsonValue], Path], Pipeline],
        admit_document: Callable[[AuthoredDocument], None],
        code_sha256: str,
        resolve_base_dir: Callable[[Path], Path] | None = None,
    ) -> None:
        self.runner = runner
        self.profile_key = profile_key
        self.load_pipeline = load_pipeline
        self.admit_document = admit_document
        self.resolve_base_dir = resolve_base_dir
        self.worker_key = authored_worker_key(
            profile_key=profile_key,
            code_sha256=code_sha256,
            checkpoint_limits=runner.checkpoint_limits,
        )

    def verify_result(self, request: AuthoredInvocation, result: AuthoredResult) -> AuthoredResult:
        """Validate exact bounded receipt bindings without loading code or reading artifact bodies."""
        return validate_authored_result(
            request, result, worker_key=self.worker_key, profile_key=self.profile_key
        )

    def worker(self, request: AuthoredInvocation, context: InvocationContext) -> AuthoredResult:
        request = _request(request)
        context.check_cancelled()
        action = request.action
        if not isinstance(action, PlanAuthoredPipeline):
            _accepted(
                action.document,
                action.expected,
                worker_key=self.worker_key,
                profile_key=self.profile_key,
            )
        document = AuthoredDocument.model_validate_json(action.document.model_dump_json())
        self.admit_document(document)
        if document != action.document:
            raise ValueError("Application admission mutated the authored document")
        base = Path(document.base_dir)
        if self.resolve_base_dir is None and base.resolve() != base:
            raise ValueError("Authored base directory may not redirect through symlinks")
        resolved_base = self.resolve_base_dir(base) if self.resolve_base_dir else base
        pipeline = self.load_pipeline(document.data, resolved_base)
        if document != action.document:
            raise ValueError("Application loader mutated the authored document")
        if not isinstance(pipeline, Pipeline) or pipeline.base_dir != resolved_base:
            raise ValueError(
                "Application loader returned a pipeline with a different base directory"
            )
        spec, registry = pipeline._compile(SourceInventory(resolved_base))
        inner_document = PipelineDocument(
            spec=spec, base_dir=document.base_dir, run_id=document.run_id
        )
        if (
            not isinstance(action, PlanAuthoredPipeline)
            and inner_document != action.expected.document
        ):
            raise ValueError("Authored pipeline compilation changed after preparation")
        # The runner and its guarded store are private to this host invocation. Only
        # admitted compilation supplies their contracts; storage and lifecycle stay intact.
        self.runner.registry = registry
        self.runner.store.contracts = registry.contracts
        adapter = PipelineTaskAdapter(
            registry=registry,
            operation_names=tuple(dict.fromkeys(step.operation for step in spec.steps.values())),
            runner=self.runner,
            profile_key=self.profile_key,
            resolve_base_dir=self.resolve_base_dir,
        )
        if isinstance(action, PlanAuthoredPipeline):
            inner_action: PlanPipeline | ExecutePipeline | VerifyPipeline = PlanPipeline(
                document=inner_document
            )
        elif isinstance(action, ExecuteAuthoredPipeline):
            inner_action = ExecutePipeline(
                document=inner_document, expected=action.expected.preparation
            )
        else:
            _execution(action.expected, action.execution, worker_key=self.worker_key)
            inner_action = VerifyPipeline(
                document=inner_document,
                expected=action.expected.preparation,
                execution=action.execution.execution,
            )
        inner_request = PipelineInvocation(
            job_id=request.job_id, invocation_id=request.invocation_id, action=inner_action
        )
        inner_result = adapter.worker(inner_request, context)
        adapter.validate_receipt(inner_request, inner_result)
        outcome = inner_result.outcome
        if isinstance(outcome, PreparedPipeline):
            wrapped: (
                PreparedAuthoredPipeline | ExecutedAuthoredPipeline | VerifiedAuthoredPipeline
            ) = PreparedAuthoredPipeline(
                authored_sha256=document.key,
                worker_key=self.worker_key,
                document=inner_document,
                preparation=outcome,
            )
        elif isinstance(outcome, ExecutedPipeline):
            if isinstance(action, PlanAuthoredPipeline):
                raise ValueError("Unexpected execution result for authored planning")
            wrapped = ExecutedAuthoredPipeline(
                authored_sha256=document.key,
                worker_key=self.worker_key,
                prepared_sha256=action.expected.key,
                execution=outcome,
            )
        else:
            if isinstance(action, PlanAuthoredPipeline):
                raise ValueError("Unexpected verification result for authored planning")
            wrapped = VerifiedAuthoredPipeline(
                authored_sha256=document.key,
                worker_key=self.worker_key,
                prepared_sha256=action.expected.key,
                verification=outcome,
            )
        result = AuthoredResult(
            job_id=request.job_id, invocation_id=request.invocation_id, outcome=wrapped
        )
        return self.verify_result(request, result)
