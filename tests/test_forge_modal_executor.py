from __future__ import annotations

import copy
import sys
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Literal

import pytest
from pydantic import JsonValue

from mivern_forge.adapters.execution import LocalExecutor
from mivern_forge.adapters.execution.modal import ModalExecutor, ModalPipelineClient
from mivern_forge.config import load_pipeline_document
from mivern_forge.execution.authored import (
    AuthoredDocument,
    AuthoredInvocation,
    AuthoredPipelineAdapter,
    AuthoredResult,
    PlanAuthoredPipeline,
)
from mivern_forge.execution.invocations import (
    Active,
    InvocationContext,
    InvocationController,
    InvocationIntent,
    LogPage,
    ProviderHandle,
    ProviderObservation,
    Stopped,
    Succeeded,
)
from mivern_forge.pipeline.artifacts import ContractRegistry
from mivern_forge.pipeline.authoring import Pipeline, Step
from mivern_forge.pipeline.operations import OperationRegistry
from mivern_forge.pipeline.runner import LocalRunner

START = datetime(2026, 10, 28, tzinfo=UTC)
DEADLINE = START + timedelta(minutes=5)
_CONFIG_EXECUTOR: ModalExecutor | None = None


def configured_executor() -> ModalExecutor:
    if _CONFIG_EXECUTOR is None:
        raise ValueError("Fixture executor is not configured")
    return _CONFIG_EXECUTOR


def wrong_executor() -> LocalExecutor:
    return LocalExecutor()


def _remote_source(value: int) -> dict[str, int]:
    return {"value": value * 2}


def _document() -> dict[str, JsonValue]:
    # This code exists only in the injected worker loader, not beside the laptop
    # document. The public executor must not import it or compile this graph.
    return {
        "apiVersion": "mivern.forge/v1",
        "kind": "Pipeline",
        "name": "remote",
        "steps": {
            "source": {
                "operation": {"python": "./remote_only.py:source"},
                "inputs": {"value": 3},
            }
        },
    }


class FixtureProvider:
    provider_id = "fixture-authored-modal"

    def __init__(
        self,
        host: AuthoredPipelineAdapter,
        *,
        state: Literal["success", "unknown", "failed", "pending"] = "success",
        transform: Callable[[AuthoredResult], AuthoredResult] | None = None,
    ) -> None:
        self.host = host
        self.state = state
        self.transform = transform
        self.submissions = 0
        self.reconciliations = 0
        self.cancellations = 0
        self.executions = 0
        self.result_value: AuthoredResult | None = None
        self.messages: list[str] = []

    def submit(
        self,
        intent: InvocationIntent[AuthoredInvocation],
        accepted: Callable[[ProviderHandle], None],
    ) -> None:
        self.submissions += 1
        accepted(
            ProviderHandle(
                provider_id=self.provider_id,
                token=intent.invocation_id,
                job_id=intent.job_id,
                invocation_id=intent.invocation_id,
            )
        )

    def reconcile(
        self, intent: InvocationIntent[AuthoredInvocation], handle: ProviderHandle | None
    ) -> ProviderObservation[AuthoredResult]:
        self.reconciliations += 1
        if self.state in {"unknown", "pending"}:
            return ProviderObservation[AuthoredResult](
                handle=handle,
                outcome=Active(state="unknown" if self.state == "unknown" else "running"),
            )
        if self.state == "failed":
            return ProviderObservation[AuthoredResult](
                handle=handle,
                outcome=Stopped(state="failed", detail="worker failure", ended_at=START),
            )
        if self.result_value is None:
            self.executions += 1
            self.result_value = self.host.worker(
                intent.request,
                InvocationContext(log=self.messages.append, check_cancelled=lambda: None),
            )
            if self.transform is not None:
                self.result_value = self.transform(self.result_value)
            # Completed work alone is insufficient. A later observation provides
            # the fixture's separate quiescent ownership evidence.
            return ProviderObservation[AuthoredResult](
                handle=handle, outcome=Active(state="running")
            )
        return ProviderObservation[AuthoredResult](
            handle=handle,
            outcome=Succeeded[AuthoredResult](result=self.result_value, ended_at=START),
        )

    def cancel(
        self, intent: InvocationIntent[AuthoredInvocation], handle: ProviderHandle | None
    ) -> ProviderObservation[AuthoredResult]:
        self.cancellations += 1
        return ProviderObservation[AuthoredResult](
            handle=handle, outcome=Active(state="cancelling")
        )

    def result(
        self, intent: InvocationIntent[AuthoredInvocation], handle: ProviderHandle
    ) -> AuthoredResult:
        if self.result_value is None:
            raise ValueError("No fixture result")
        return self.result_value

    def logs(
        self,
        intent: InvocationIntent[AuthoredInvocation],
        handle: ProviderHandle,
        *,
        after: int = 0,
        limit: int = 100,
    ) -> LogPage:
        return LogPage(entries=(), next_sequence=after)


class Harness:
    def __init__(self, root: Path) -> None:
        self.root = root.resolve()
        self.mounted = self.root / "mounted"
        self.mounted.mkdir()
        self.loads = 0
        self.admissions = 0
        self.providers: dict[str, FixtureProvider] = {}
        self.phase_states: dict[str, Literal["success", "unknown", "failed", "pending"]] = {}
        self.phase_transforms: dict[str, Callable[[AuthoredResult], AuthoredResult]] = {}
        self.sleeps: list[float] = []
        self.host = AuthoredPipelineAdapter(
            runner=LocalRunner(self.root / "worker-state", OperationRegistry(ContractRegistry())),
            profile_key="fixed-fixture-profile",
            load_pipeline=self.load,
            admit_document=self.admit,
            code_sha256="a" * 64,
        )

    def admit(self, document: AuthoredDocument) -> None:
        assert document.base_dir == str(self.mounted)
        self.admissions += 1

    def load(self, document: dict[str, JsonValue], base_dir: Path) -> Pipeline:
        self.loads += 1
        assert document["name"] == "remote"
        return Pipeline(
            "remote", [Step("source", _remote_source, inputs={"value": 3})], base_dir=base_dir
        )

    def controller(
        self, request: AuthoredInvocation
    ) -> InvocationController[AuthoredInvocation, AuthoredResult]:
        if request.invocation_id not in self.providers:
            self.providers[request.invocation_id] = FixtureProvider(
                self.host,
                state=self.phase_states.get(request.action.action, "success"),
                transform=self.phase_transforms.get(request.action.action),
            )
        return InvocationController(
            self.root / "journals" / request.invocation_id,
            self.providers[request.invocation_id],
            AuthoredInvocation,
            AuthoredResult,
            worker_key=self.host.worker_key,
            clock=lambda: START,
        )

    def client(self) -> ModalPipelineClient:
        return ModalPipelineClient(
            self.controller,
            job_id="1" * 32,
            deadline=DEADLINE,
            clock=lambda: START,
            sleep=self.sleeps.append,
            poll_interval=0,
        )

    def executor(self) -> ModalExecutor:
        return ModalExecutor(self.client(), base_dir=str(self.mounted))

    def pipeline(self, executor: ModalExecutor | None = None) -> Pipeline:
        return Pipeline("remote", (), executor=executor or self.executor(), document=_document())


def test_remote_plan_execute_verify_and_reattach_use_exact_controller_history(
    tmp_path: Path,
) -> None:
    harness = Harness(tmp_path)
    pipeline = harness.pipeline()
    plan = pipeline.plan(tmp_path / "laptop-state")
    assert plan.steps == ()
    result = pipeline.run(tmp_path / "laptop-state")
    assert result.status == "succeeded" and result.plan_key == plan.key
    assert set(result.outputs) == {"source"}
    assert result["source"].ref.path.startswith("attempts/")
    with pytest.raises(ValueError, match="Remote artifacts"):
        _ = result["source"].path
    with pytest.raises(ValueError, match="Remote artifacts"):
        _ = result["source"].value
    assert not (tmp_path / "laptop-state").exists()
    assert len(harness.providers) == 3
    assert all(
        provider.submissions == provider.executions == 1 for provider in harness.providers.values()
    )
    assert all(provider.reconciliations == 2 for provider in harness.providers.values())
    before = harness.loads
    reentered = harness.pipeline().run(tmp_path / "another-laptop-state")
    assert reentered.as_dict() == result.as_dict()
    assert harness.loads == before
    assert all(
        provider.submissions == provider.executions == 1 for provider in harness.providers.values()
    )


def test_modal_executor_never_compiles_or_opens_data_on_laptop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    harness = Harness(tmp_path)
    pipeline = harness.pipeline()

    def forbidden() -> tuple[object, object]:
        raise AssertionError("laptop compilation is forbidden")

    monkeypatch.setattr(pipeline, "_compile", forbidden)
    assert pipeline.run(tmp_path / "local").status == "succeeded"


@pytest.mark.parametrize("state", ["unknown", "failed"])
def test_uncertain_or_failed_phase_never_starts_downstream_or_resubmits(
    tmp_path: Path, state: Literal["unknown", "failed"]
) -> None:
    harness = Harness(tmp_path)
    harness.phase_states["plan"] = state
    pipeline = harness.pipeline()
    for _ in range(2):
        with pytest.raises(RuntimeError, match="unknown|failed"):
            pipeline.run(tmp_path / "local")
    assert len(harness.providers) == 1
    provider = next(iter(harness.providers.values()))
    assert provider.submissions == 1 and provider.executions == 0


def test_bounded_polling_reattaches_without_dispatching_again(tmp_path: Path) -> None:
    harness = Harness(tmp_path)
    harness.phase_states["plan"] = "pending"
    client = ModalPipelineClient(
        harness.controller,
        job_id="1" * 32,
        deadline=DEADLINE,
        max_polls=2,
        poll_interval=0.25,
        clock=lambda: START,
        sleep=harness.sleeps.append,
    )
    executor = ModalExecutor(client, base_dir=str(harness.mounted))
    for _ in range(2):
        with pytest.raises(TimeoutError, match="bounded polling.*reattach"):
            harness.pipeline(executor).plan(tmp_path / "local")
    provider = next(iter(harness.providers.values()))
    assert provider.submissions == 1 and provider.reconciliations == 4
    assert harness.sleeps == [0.25, 0.25]


def test_expired_deadline_does_not_submit_new_work(tmp_path: Path) -> None:
    harness = Harness(tmp_path)
    client = ModalPipelineClient(
        harness.controller, job_id="1" * 32, deadline=START, clock=lambda: START
    )
    action = PlanAuthoredPipeline(
        document=AuthoredDocument(data=_document(), base_dir=str(harness.mounted), run_id="test")
    )
    with pytest.raises(TimeoutError, match="before submission"):
        client.perform(action)
    assert all(provider.submissions == 0 for provider in harness.providers.values())


def test_deadline_cancellation_request_does_not_claim_shutdown(tmp_path: Path) -> None:
    harness = Harness(tmp_path)
    harness.phase_states["plan"] = "pending"
    ticks = iter((START, DEADLINE))
    client = ModalPipelineClient(
        harness.controller, job_id="1" * 32, deadline=DEADLINE, clock=lambda: next(ticks)
    )
    action = PlanAuthoredPipeline(
        document=AuthoredDocument(data=_document(), base_dir=str(harness.mounted), run_id="test")
    )
    with pytest.raises(TimeoutError, match="shutdown is not established"):
        client.perform(action)
    provider = next(iter(harness.providers.values()))
    assert provider.cancellations == 1 and provider.executions == 0


def test_foreign_result_cannot_become_public_pipeline_success(tmp_path: Path) -> None:
    harness = Harness(tmp_path)
    harness.phase_transforms["plan"] = lambda result: result.model_copy(update={"job_id": "f" * 32})
    with pytest.raises(ValueError, match="identity"):
        harness.pipeline().run(tmp_path / "local")
    assert len(harness.providers) == 1


def test_wrong_worker_receipt_cannot_become_accepted_plan(tmp_path: Path) -> None:
    harness = Harness(tmp_path)

    def forge(result: AuthoredResult) -> AuthoredResult:
        return result.model_copy(
            update={"outcome": result.outcome.model_copy(update={"worker_key": "foreign"})}
        )

    harness.phase_transforms["plan"] = forge
    with pytest.raises(ValueError, match="host|worker"):
        harness.pipeline().run(tmp_path / "local")
    assert len(harness.providers) == 1


def test_resume_and_python_object_upload_are_explicitly_unsupported(tmp_path: Path) -> None:
    harness = Harness(tmp_path)
    with pytest.raises(ValueError, match="SQLite"):
        harness.pipeline().run(tmp_path / "local", resume=True)
    pipeline = Pipeline(
        "plain", [Step("source", _remote_source, inputs={"value": 3})], executor=harness.executor()
    )
    with pytest.raises(ValueError, match="module-level"):
        pipeline.plan(tmp_path / "local")
    assert not harness.providers


def test_changed_deadline_cannot_reattach_existing_invocation(tmp_path: Path) -> None:
    harness = Harness(tmp_path)
    document = AuthoredDocument(data=_document(), base_dir=str(harness.mounted), run_id="test")
    harness.client().perform(PlanAuthoredPipeline(document=document))
    changed = ModalPipelineClient(
        harness.controller,
        job_id="1" * 32,
        deadline=DEADLINE + timedelta(seconds=1),
        clock=lambda: START,
    )
    with pytest.raises(ValueError, match="exact request and deadline"):
        changed.perform(PlanAuthoredPipeline(document=document))
    assert next(iter(harness.providers.values())).submissions == 1


def test_yaml_modal_requires_explicit_trusted_factory_and_preserves_document(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    harness = Harness(tmp_path)
    executor = harness.executor()
    monkeypatch.setattr(sys.modules[__name__], "_CONFIG_EXECUTOR", executor)
    raw: dict[str, JsonValue] = {
        "apiVersion": "mivern.forge/v1",
        "kind": "Pipeline",
        "name": "remote",
        "executor": {"type": "modal", "python": f"{__name__}:configured_executor"},
        "steps": {
            "source": {
                "operation": {"python": f"{__name__}:_remote_source"},
                "inputs": {"value": 3},
            }
        },
    }
    # Python references must select public attributes; use the public factory
    # itself as an inert operation because this document executes only remotely.
    raw["steps"] = {"source": {"operation": {"python": f"{__name__}:configured_executor"}}}
    pipeline = load_pipeline_document(raw, base_dir=tmp_path)
    assert pipeline.executor is executor
    assert pipeline.document is not None
    assert pipeline.document["executor"] == {
        "type": "modal",
        "python": f"{__name__}:configured_executor",
        "config": {},
    }
    replayed = load_pipeline_document(copy.deepcopy(pipeline.document), base_dir=tmp_path)
    assert replayed.executor is executor
    assert not harness.providers


@pytest.mark.parametrize(
    "executor",
    [
        {"type": "modal"},
        {"type": "modal", "python": f"{__name__}:wrong_executor"},
        {"type": "modal", "python": f"{__name__}:configured_executor", "concurrency": 2},
        {"type": "local", "python": f"{__name__}:configured_executor"},
        {"type": "local", "config": {}},
    ],
)
def test_yaml_rejects_implicit_authority_and_mixed_executor_settings(
    tmp_path: Path, executor: dict[str, JsonValue]
) -> None:
    raw: dict[str, JsonValue] = {
        "apiVersion": "mivern.forge/v1",
        "kind": "Pipeline",
        "name": "remote",
        "executor": executor,
        "steps": {"source": {"operation": {"python": f"{__name__}:configured_executor"}}},
    }
    with pytest.raises(ValueError):
        load_pipeline_document(raw, base_dir=tmp_path)


def test_controller_factory_cannot_mutate_authored_document_before_submission(
    tmp_path: Path,
) -> None:
    harness = Harness(tmp_path)

    def mutate(
        request: AuthoredInvocation,
    ) -> InvocationController[AuthoredInvocation, AuthoredResult]:
        request.action.document.data["name"] = "changed"
        return harness.controller(request)

    client = ModalPipelineClient(mutate, job_id="1" * 32, deadline=DEADLINE, clock=lambda: START)
    action = PlanAuthoredPipeline(
        document=AuthoredDocument(data=_document(), base_dir=str(harness.mounted), run_id="test")
    )
    with pytest.raises(ValueError, match="factory mutated"):
        client.perform(action)
    assert all(provider.submissions == 0 for provider in harness.providers.values())


def test_yaml_modal_defers_remote_only_code_and_dependencies(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    harness = Harness(tmp_path)
    executor = harness.executor()
    monkeypatch.setattr(sys.modules[__name__], "_CONFIG_EXECUTOR", executor)
    document = _document()
    document["executor"] = {"type": "modal", "python": f"{__name__}:configured_executor"}
    document["adapters"] = {"remote": {"python": "./worker_only_adapter.py:Adapter"}}
    steps = document["steps"]
    if not isinstance(steps, dict) or not isinstance(steps["source"], dict):
        raise TypeError("Invalid fixture document")
    steps["source"]["code_dependencies"] = ["worker_only_helper.py"]
    pipeline = load_pipeline_document(document, base_dir=tmp_path)
    assert harness.loads == 0
    assert pipeline.steps == ()
    result = pipeline.run(tmp_path / "laptop")
    assert result.status == "succeeded"
    assert harness.loads > 0
