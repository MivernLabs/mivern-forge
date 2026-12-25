"""Bounded local DAG execution shares artifact, observer and resume contracts."""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from threading import Barrier, Event, Lock, get_ident
from time import sleep
from typing import Any

import pytest
from pydantic import BaseModel

from mivern_forge.pipeline.artifacts import (
    ArtifactDraft,
    ArtifactManifest,
    ArtifactRef,
    ContractRegistry,
    Record,
)
from mivern_forge.pipeline.operations import (
    BoundParameters,
    Operation,
    OperationRegistry,
    Port,
    TaskContext,
)
from mivern_forge.pipeline.planning import PipelineSpec, StepSpec
from mivern_forge.pipeline.runner import LocalRunner, PipelineCancelled
from mivern_forge.pipeline.verification import StepCompletion


class Parameters(Record):
    label: str


def validate(root: Path, manifest: ArtifactManifest) -> None:
    if {item.path for item in manifest.payloads} != {"data.txt"}:
        raise ValueError("Expected exactly data.txt")
    if (root / "data.txt").read_bytes() != b"authored fixture":
        raise ValueError("Unexpected authored fixture")


class Scenario:
    def __init__(self, action: Callable[[str, TaskContext], None] | None = None) -> None:
        self.calls: Counter[str] = Counter()
        self.lock = Lock()
        contracts = ContractRegistry()
        contracts.register("fixture.parallel/v1", validate)
        self.registry = OperationRegistry(contracts)
        port = Port(kind="dataset", contract="fixture.parallel/v1")

        def bind(raw: BaseModel, base: Path) -> BoundParameters:
            return BoundParameters(raw, raw.model_dump(mode="json"))

        def execute(context: TaskContext, raw: BaseModel) -> dict[str, ArtifactDraft]:
            label = Parameters.model_validate(raw.model_dump()).label
            with self.lock:
                self.calls[label] += 1
            if action is not None:
                action(label, context)
            destination = context.workdir / "data"
            destination.mkdir()
            (destination / "data.txt").write_bytes(b"authored fixture")
            return {
                "data": ArtifactDraft(
                    kind=port.kind, contract=port.contract, files={"data.txt": "text/plain"}
                )
            }

        operation = Operation(
            name="fixture.source@1",
            parameters=Parameters,
            bind=bind,
            execute=execute,
            inputs={},
            outputs={"data": port},
            code_sha256="a" * 64,
            environment_sha256="b" * 64,
            replay_safe=True,
        )
        self.registry.register(operation)
        self.registry.register(replace(operation, name="fixture.consume@1", inputs={"data": port}))
        self.registry.register(replace(operation, name="fixture.once@1", replay_safe=False))


def step(label: str, *, needs: tuple[str, ...] = (), source: str | None = None) -> StepSpec:
    return StepSpec(
        operation="fixture.source@1" if source is None else "fixture.consume@1",
        params={"label": label},
        inputs={} if source is None else {"data": f"step://{source}/data"},
        needs=needs,
    )


def pipeline(steps: dict[str, StepSpec]) -> PipelineSpec:
    return PipelineSpec(
        apiVersion="mivern.pipeline/v1", kind="Pipeline", name="parallel fixture", steps=steps
    )


@pytest.mark.parametrize("concurrency", [True, False, 0, -1, 65, 1.5, "2"])
def test_concurrency_must_be_bounded_positive_integer(tmp_path: Path, concurrency: Any) -> None:
    scenario = Scenario()
    with pytest.raises(ValueError, match="integer between 1 and 64"):
        LocalRunner(tmp_path / "workspace", scenario.registry, concurrency=concurrency)
    assert not (tmp_path / "workspace").exists()


def test_independent_branches_overlap_and_join_waits_for_both(tmp_path: Path) -> None:
    branches = Barrier(2, timeout=5)
    finished: set[str] = set()
    lock = Lock()

    def action(label: str, context: TaskContext) -> None:
        if label == "join":
            assert finished == {"left", "right"}
            return
        branches.wait()
        with lock:
            finished.add(label)
        context.log(label)

    scenario = Scenario(action)
    runner = LocalRunner(tmp_path / "workspace", scenario.registry, concurrency=2)
    spec = pipeline(
        {
            "left": step("left"),
            "right": step("right"),
            "join": step("join", needs=("left", "right")),
        }
    )
    config = tmp_path / "pipeline.yaml"
    config.write_text(spec.model_dump_json())
    coordinator = get_ident()
    observed: list[str] = []

    def observe(completion: StepCompletion) -> None:
        assert get_ident() == coordinator
        assert runner.state.task("overlap", completion.step)["status"] == "succeeded"
        for ref in completion.outputs.values():
            runner.store.read(ref)
        observed.append(completion.step)

    assert runner.run(config, run_id="overlap", on_step_completed=observe)["status"] == "succeeded"
    assert set(observed[:2]) == {"left", "right"}
    assert observed[-1] == "join"
    assert scenario.calls == {"left": 1, "right": 1, "join": 1}


def test_data_and_control_edges_wait_for_verified_observers(tmp_path: Path) -> None:
    observed: set[str] = set()

    def action(label: str, context: TaskContext) -> None:
        if label in {"data", "control"}:
            assert "source" in observed
        if label == "data":
            assert (context.inputs["data"] / "data.txt").read_bytes() == b"authored fixture"

    scenario = Scenario(action)
    runner = LocalRunner(tmp_path / "workspace", scenario.registry, concurrency=2)
    spec = pipeline(
        {
            "source": step("source"),
            "data": step("data", source="source"),
            "control": step("control", needs=("source",)),
        }
    )

    def observe(completion: StepCompletion) -> None:
        observed.add(completion.step)
        completion.outputs.clear()

    assert (
        runner.run_spec(spec, base_dir=tmp_path, on_step_completed=observe)["status"] == "succeeded"
    )
    assert observed == {"source", "data", "control"}


def test_active_work_is_bounded_by_concurrency(tmp_path: Path) -> None:
    first_two = Barrier(3, timeout=5)
    release, third_started = Event(), Event()

    def action(label: str, context: TaskContext) -> None:
        if label == "c":
            third_started.set()
            return
        first_two.wait()
        assert release.wait(5)

    scenario = Scenario(action)
    runner = LocalRunner(tmp_path / "workspace", scenario.registry, concurrency=2)
    spec = pipeline({name: step(name) for name in ("a", "b", "c")})
    with ThreadPoolExecutor(max_workers=1) as executor:
        result = executor.submit(runner.run_spec, spec, base_dir=tmp_path, run_id="bounded")
        try:
            first_two.wait()
            assert not third_started.is_set()
            assert runner.state.task("bounded", "c")["status"] == "pending"
        finally:
            release.set()
        assert result.result(timeout=5)["status"] == "succeeded"
    assert third_started.is_set()


def test_failure_cancels_peers_joins_workers_and_preserves_cause(tmp_path: Path) -> None:
    started, failed, cancelling, release = Event(), Event(), Event(), Event()

    def action(label: str, context: TaskContext) -> None:
        if label == "source":
            return
        if label == "fail":
            assert started.wait(5)
            failed.set()
            raise RuntimeError("primary operation failure")
        if label == "active":
            started.set()
            assert failed.wait(5)
            try:
                for _ in range(10000):
                    context.check_cancelled()
                pytest.fail("Peer never received cooperative cancellation")
            except PipelineCancelled:
                cancelling.set()
                assert release.wait(5)
                raise
        pytest.fail("A descendant was executed after failure")

    scenario = Scenario(action)
    runner = LocalRunner(tmp_path / "workspace", scenario.registry, concurrency=2)
    spec = pipeline(
        {
            "source": step("source"),
            "fail": step("fail", needs=("source",)),
            "active": step("active", needs=("source",)),
            "dependent": step("dependent", needs=("fail",)),
        }
    )
    with ThreadPoolExecutor(max_workers=1) as executor:
        result = executor.submit(runner.run_spec, spec, base_dir=tmp_path, run_id="failed")
        try:
            assert cancelling.wait(5)
            assert not result.done()
            assert runner.state.status("failed")["status"] == "running"
        finally:
            release.set()
        with pytest.raises(RuntimeError, match="primary operation failure"):
            result.result(timeout=5)
    assert runner.state.status("failed")["status"] == "failed"
    assert runner.state.task("failed", "dependent")["status"] == "pending"
    source_task = next(
        task for task in runner.state.status("failed")["tasks"] if task["name"] == "source"
    )
    assert source_task["status"] == "succeeded"
    runner.store.read(ArtifactRef.model_validate(source_task["outputs"]["data"]))
    assert scenario.calls == {"source": 1, "active": 1, "fail": 1}


def test_observer_failure_blocks_descendants_and_resume_reuses_completed_task(
    tmp_path: Path,
) -> None:
    scenario = Scenario()
    runner = LocalRunner(tmp_path / "workspace", scenario.registry, concurrency=2)
    spec = pipeline({"source": step("source"), "dependent": step("dependent", source="source")})

    def fail(completion: StepCompletion) -> None:
        raise RuntimeError("observer persistence failed")

    with pytest.raises(RuntimeError, match="observer persistence failed"):
        runner.run_spec(spec, base_dir=tmp_path, run_id="observer", on_step_completed=fail)
    assert runner.state.task("observer", "source")["status"] == "succeeded"
    assert scenario.calls == {"source": 1}
    seen: list[StepCompletion] = []
    status = runner.run_spec(
        spec, base_dir=tmp_path, run_id="observer", resume=True, on_step_completed=seen.append
    )
    assert status["status"] == "succeeded"
    assert scenario.calls == {"source": 1, "dependent": 1}
    assert [completion.step for completion in seen] == ["source", "dependent"]


@pytest.mark.parametrize("concurrency", [1, 2])
def test_exit_that_no_step_raised_keeps_the_run_open(tmp_path: Path, concurrency: int) -> None:
    scenario = Scenario()
    runner = LocalRunner(tmp_path / "workspace", scenario.registry, concurrency=concurrency)
    spec = pipeline({"source": step("source"), "dependent": step("dependent", source="source")})

    def leave(completion: StepCompletion) -> None:
        raise SystemExit(143)

    with pytest.raises(SystemExit):
        runner.run_spec(spec, base_dir=tmp_path, run_id="left", on_step_completed=leave)
    assert runner.state.status("left")["status"] == "running"
    assert runner.run_spec(spec, base_dir=tmp_path, run_id="left")["status"] == "succeeded"
    assert scenario.calls == {"source": 1, "dependent": 1}


def test_exit_before_an_automatic_retry_keeps_the_run_open(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def leave(self: LocalRunner, run_id: str, *args: object, **kwargs: object) -> None:
        with self.state.connection(write=True) as db:  # As between two automatic attempts.
            db.execute("UPDATE tasks SET status='failed' WHERE run_id=?", (run_id,))
        raise SystemExit(143)

    monkeypatch.setattr(LocalRunner, "_complete_step", leave)
    runner = LocalRunner(tmp_path / "workspace", Scenario().registry)
    with pytest.raises(SystemExit):
        runner.run_spec(pipeline({"source": step("source")}), base_dir=tmp_path, run_id="left")
    assert runner.state.status("left")["status"] == "running"


def test_interrupt_while_forge_stops_the_steps_waits_for_them(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    running, interrupted, ended = Event(), Event(), Event()

    def action(label: str, context: TaskContext) -> None:
        if label == "fail":
            assert running.wait(timeout=15)
            raise ValueError("bad step")
        running.set()
        assert interrupted.wait(timeout=15)
        sleep(0.2)
        ended.set()

    def interrupt(future: Future[Any]) -> bool:
        if interrupted.is_set():
            return False
        interrupted.set()
        raise KeyboardInterrupt

    monkeypatch.setattr(Future, "cancel", interrupt)
    runner = LocalRunner(tmp_path / "workspace", Scenario(action).registry, concurrency=2)
    with pytest.raises(KeyboardInterrupt):
        runner.run_spec(
            pipeline({"fail": step("fail"), "hold": step("hold")}), base_dir=tmp_path, run_id="bad"
        )
    assert ended.is_set()
    assert runner.state.status("bad")["status"] == "running"


def test_step_that_fails_after_a_cancel_does_not_replace_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    running, stopping = Event(), Event()

    def action(label: str, context: TaskContext) -> None:
        running.set()
        assert stopping.wait(timeout=15)
        raise RuntimeError("the step failed later")

    def cancel() -> None:
        if running.is_set():
            raise PipelineCancelled("stop")

    def stop(future: Future[Any]) -> bool:
        stopping.set()
        return False

    monkeypatch.setattr(Future, "cancel", stop)
    runner = LocalRunner(tmp_path / "workspace", Scenario(action).registry, concurrency=2)
    status = runner.run_spec(
        pipeline({"hold": step("hold")}), base_dir=tmp_path, run_id="stop", check_cancelled=cancel
    )
    assert status["status"] == "cancelled"


def test_cancellation_keeps_outputs_and_does_not_replay_interrupted_operation(
    tmp_path: Path,
) -> None:
    runner: LocalRunner

    def action(label: str, context: TaskContext) -> None:
        if label == "cancel":
            runner.state.cancel("cancelled")
            context.check_cancelled()

    scenario = Scenario(action)
    runner = LocalRunner(tmp_path / "workspace", scenario.registry, concurrency=2)
    spec = pipeline(
        {
            "source": step("source"),
            "cancel": StepSpec(
                operation="fixture.once@1", params={"label": "cancel"}, needs=("source",)
            ),
        }
    )
    status = runner.run_spec(spec, base_dir=tmp_path, run_id="cancelled")
    assert status["status"] == "cancelled"
    assert runner.state.task("cancelled", "source")["status"] == "succeeded"
    with pytest.raises(ValueError, match="explicit pipeline resume"):
        runner.run_spec(spec, base_dir=tmp_path, run_id="cancelled")
    with pytest.raises(ValueError, match="does not permit replay"):
        runner.run_spec(spec, base_dir=tmp_path, run_id="cancelled", resume=True)
    assert scenario.calls == {"source": 1, "cancel": 1}


def test_default_concurrency_preserves_serial_execution(tmp_path: Path) -> None:
    calls: list[str] = []
    scenario = Scenario(lambda label, context: calls.append(label))
    runner = LocalRunner(tmp_path / "workspace", scenario.registry)
    assert runner.concurrency == 1
    assert (
        runner.run_spec(pipeline({"b": step("b"), "a": step("a")}), base_dir=tmp_path)["status"]
        == "succeeded"
    )
    assert calls == ["a", "b"]
