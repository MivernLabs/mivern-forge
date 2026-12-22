"""Remote authored pipelines through an explicitly admitted controller factory.

The application owns fixed image/code, mounted namespace, spending admission and
one durable controller workspace per invocation. This module never constructs an
SDK client, grants network access, or interprets a remote artifact path locally.
"""

from __future__ import annotations

import math
import re
import time
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING

from mivern_forge.adapters.execution.base import ExecutionAdapter, single_worker_document
from mivern_forge.execution.authored import (
    AuthoredDocument,
    AuthoredInvocation,
    AuthoredResult,
    ExecuteAuthoredPipeline,
    ExecutedAuthoredPipeline,
    PlanAuthoredPipeline,
    PreparedAuthoredPipeline,
    VerifiedAuthoredPipeline,
    VerifyAuthoredPipeline,
    validate_authored_result,
)
from mivern_forge.execution.invocations import (
    InvocationController,
    InvocationStatus,
    Stopped,
    Succeeded,
)
from mivern_forge.pipeline.artifacts import digest
from mivern_forge.pipeline.planning import CompiledPlan

if TYPE_CHECKING:
    from mivern_forge.pipeline.authoring import Pipeline, PipelineResult


AuthoredAction = PlanAuthoredPipeline | ExecuteAuthoredPipeline | VerifyAuthoredPipeline


class ModalPipelineClient:
    """Poll exact owned invocations without retrying uncertain or failed execution.

    The controller factory must return the same durable workspace, provider and
    worker identity for each identical request. It must not submit work itself.
    Network admission remains a separate trusted application responsibility.
    """

    def __init__(
        self,
        controller_factory: Callable[
            [AuthoredInvocation], InvocationController[AuthoredInvocation, AuthoredResult]
        ],
        *,
        job_id: str,
        deadline: datetime,
        max_polls: int = 120,
        poll_interval: float = 1.0,
        clock: Callable[[], datetime] | None = None,
        sleep: Callable[[float], None] | None = None,
    ) -> None:
        if re.fullmatch(r"[0-9a-f]{32}", job_id) is None:
            raise ValueError("Modal pipeline job_id must be 32 lowercase hexadecimal characters")
        if deadline.tzinfo is None or deadline.utcoffset() is None:
            raise ValueError("Modal pipeline deadline requires a timezone")
        if type(max_polls) is not int or not 1 <= max_polls <= 1000:
            raise ValueError("Modal pipeline max_polls must be between 1 and 1000")
        if (
            isinstance(poll_interval, bool)
            or not math.isfinite(poll_interval)
            or not 0 <= poll_interval <= 60
        ):
            raise ValueError(
                "Modal pipeline poll interval must be finite and between 0 and 60 seconds"
            )
        self.controller_factory = controller_factory
        self.job_id = job_id
        self.deadline = deadline
        self.max_polls = max_polls
        self.poll_interval = poll_interval
        self.clock = clock or (lambda: datetime.now(UTC))
        self.sleep = sleep or time.sleep

    def _now(self) -> datetime:
        now = self.clock()
        if now.tzinfo is None or now.utcoffset() is None:
            raise ValueError("Modal pipeline clock requires timezone-aware timestamps")
        return now

    @staticmethod
    def _diagnostic(request: AuthoredInvocation) -> str:
        return (
            f"job {request.job_id}, invocation {request.invocation_id}; reattach using the same "
            "controller workspace, document, job identity and original absolute deadline"
        )

    def _completed(
        self,
        request: AuthoredInvocation,
        status: InvocationStatus[AuthoredInvocation, AuthoredResult],
        controller: InvocationController[AuthoredInvocation, AuthoredResult],
    ) -> AuthoredResult | None:
        if isinstance(status.outcome, Succeeded):
            return validate_authored_result(
                request, controller.result(), worker_key=controller.worker_key
            )
        if isinstance(status.outcome, Stopped):
            raise RuntimeError(
                f"Modal pipeline {status.outcome.state}: {status.outcome.detail}; "
                f"{self._diagnostic(request)}. No automatic retry was attempted."
            )
        if status.outcome.state == "unknown":
            raise RuntimeError(
                f"Modal pipeline ownership is unknown: {status.outcome.detail}; "
                f"{self._diagnostic(request)}. Reconcile before any replacement work."
            )
        return None

    def perform(self, action: AuthoredAction) -> AuthoredResult:
        request = AuthoredInvocation(
            job_id=self.job_id,
            invocation_id=digest(action.model_dump(mode="json"))[:32],
            action=action,
        )
        # Round-trip even constructed/copied models before handing them to a
        # trusted factory, which may admit the exact request for paid submission.
        request = AuthoredInvocation.model_validate_json(request.model_dump_json(warnings="error"))
        frozen_request = request.model_dump_json(warnings="error")
        controller = self.controller_factory(request)
        if request.model_dump_json(warnings="error") != frozen_request:
            raise ValueError("Modal controller factory mutated the exact authored request")
        previous = controller.status(request.invocation_id)
        if previous is None:
            if self._now() >= self.deadline:
                raise TimeoutError("Modal pipeline deadline expired before submission")
            status = controller.submit(request, deadline=self.deadline)
        else:
            if (
                previous.intent.request != request
                or previous.intent.deadline != self.deadline
                or controller.status() != previous
            ):
                raise ValueError(
                    "Modal phase controller does not own this exact request and deadline"
                )
            status = previous
        completed = self._completed(request, status, controller)
        if completed is not None:
            return completed
        for attempt in range(self.max_polls):
            if self._now() >= self.deadline:
                cancelled = controller.cancel()
                completed = self._completed(request, cancelled, controller)
                if completed is not None:
                    return completed
                raise TimeoutError(
                    "Modal pipeline deadline expired; cancellation was requested but shutdown "
                    f"is not established; {self._diagnostic(request)}"
                )
            status = controller.reconcile()
            completed = self._completed(request, status, controller)
            if completed is not None:
                return completed
            if attempt + 1 < self.max_polls:
                remaining = (self.deadline - self._now()).total_seconds()
                if remaining > 0:
                    self.sleep(min(self.poll_interval, remaining))
        raise TimeoutError(
            f"Modal pipeline exceeded its bounded polling window; {self._diagnostic(request)}"
        )


class ModalExecutor(ExecutionAdapter):
    """Place an entire authored graph in one admitted mounted Modal worker.

    Python pipelines export explicit references to packaged module-level code.
    Python callables/closures are never pickled or silently uploaded. The remote
    application loader must substitute local execution while loading the document
    so that its executor factory is not recursively constructed inside the host;
    the original full document remains bound by the authored request digest.
    """

    def __init__(
        self,
        client: ModalPipelineClient,
        *,
        base_dir: str,
        run_id: str | None = None,
    ) -> None:
        path = PurePosixPath(base_dir)
        if (
            not path.is_absolute()
            or str(path) != base_dir
            or ".." in path.parts
            or "\\" in base_dir
            or "\x00" in base_dir
            or base_dir.startswith("//")
        ):
            raise ValueError("Modal executor base_dir must be a canonical absolute mounted path")
        if run_id is not None and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", run_id) is None:
            raise ValueError("Invalid Modal pipeline run_id")
        self.client = client
        self.base_dir = base_dir
        self.run_id = run_id

    def _document(self, pipeline: Pipeline, run_id: str | None = None) -> AuthoredDocument:
        declaration = single_worker_document(pipeline)
        if self.run_id is not None and run_id is not None and self.run_id != run_id:
            raise ValueError("Modal executor already binds a different logical run_id")
        selected = run_id or self.run_id
        if selected is None:
            selected = "run-" + digest({"data": declaration, "base_dir": self.base_dir})[:24]
        return AuthoredDocument(data=declaration, base_dir=self.base_dir, run_id=selected)

    def _prepare(self, document: AuthoredDocument) -> PreparedAuthoredPipeline:
        result = self.client.perform(PlanAuthoredPipeline(document=document))
        if not isinstance(result.outcome, PreparedAuthoredPipeline):
            raise ValueError("Modal pipeline planning did not produce accepted preparation")
        return result.outcome

    def plan(self, pipeline: Pipeline, *, workspace: str | Path) -> CompiledPlan:
        prepared = self._prepare(self._document(pipeline))
        return CompiledPlan(steps=(), snapshot=prepared.preparation.snapshot)

    def run(
        self,
        pipeline: Pipeline,
        *,
        workspace: str | Path,
        run_id: str | None,
        resume: bool,
    ) -> PipelineResult:
        from mivern_forge.pipeline.authoring import PipelineResult, RemoteArtifactValue, StepResult

        if resume:
            raise ValueError(
                "Modal pipeline resume cannot restore discarded worker SQLite state; "
                "reattach the same invocation or submit an explicit checkpoint recovery pipeline"
            )
        document = self._document(pipeline, run_id)
        prepared = self._prepare(document)
        executed = self.client.perform(
            ExecuteAuthoredPipeline(document=document, expected=prepared)
        )
        if not isinstance(executed.outcome, ExecutedAuthoredPipeline):
            raise ValueError("Modal pipeline execution did not produce complete execution evidence")
        verified = self.client.perform(
            VerifyAuthoredPipeline(document=document, expected=prepared, execution=executed.outcome)
        )
        if not isinstance(verified.outcome, VerifiedAuthoredPipeline):
            raise ValueError("Modal pipeline verification did not produce verification evidence")
        return PipelineResult(
            run_id=document.run_id,
            plan_key=prepared.preparation.plan_key,
            status="succeeded",
            outputs={
                name: StepResult(
                    {port: RemoteArtifactValue(ref) for port, ref in completion.outputs.items()}
                )
                for name, completion in executed.outcome.execution.steps.items()
            },
        )
