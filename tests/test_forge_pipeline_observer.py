"""Completion observers see verified state before any dependent operation starts."""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable, Mapping
from dataclasses import replace
from pathlib import Path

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
from mivern_forge.pipeline.planning import PipelineSpec, PlannedStep, StepSpec
from mivern_forge.pipeline.runner import LocalRunner, _InputSource
from mivern_forge.pipeline.state import AttemptCause
from mivern_forge.pipeline.verification import StepCompletion, verify_task_outputs


class Params(Record):
    label: str


def validate(root: Path, manifest: ArtifactManifest) -> None:
    if {item.path for item in manifest.payloads} != {"data.json"}:
        raise ValueError("Expected exactly data.json")
    if (root / "data.json").read_bytes() != b'"authored fixture"':
        raise ValueError("Unexpected authored fixture")


class Scenario:
    def __init__(self) -> None:
        self.calls: Counter[str] = Counter()
        contracts = ContractRegistry()
        contracts.register("fixture.observer_data/v1", validate)
        contracts.register("fixture.observer_model/v1", validate)
        self.registry = OperationRegistry(contracts)
        dataset = Port(kind="dataset", contract="fixture.observer_data/v1")
        model = Port(kind="model", contract="fixture.observer_model/v1")

        def bind(raw: BaseModel, base: Path) -> BoundParameters:
            return BoundParameters(raw, raw.model_dump(mode="json"))

        def execute(context: TaskContext, raw: BaseModel) -> dict[str, ArtifactDraft]:
            parameters = Params.model_validate(raw.model_dump(mode="python"))
            self.calls[parameters.label] += 1
            output, port = ("model", model) if context.inputs else ("dataset", dataset)
            destination = context.workdir / output
            destination.mkdir()
            (destination / "data.json").write_bytes(b'"authored fixture"')
            return {
                output: ArtifactDraft(
                    kind=port.kind, contract=port.contract, files={"data.json": "application/json"}
                )
            }

        operation = Operation(
            name="test.source@1",
            parameters=Params,
            bind=bind,
            execute=execute,
            inputs={},
            outputs={"dataset": dataset},
            code_sha256="a" * 64,
            environment_sha256="b" * 64,
            default_cache="reuse",
        )
        self.registry.register(operation)
        self.registry.register(
            replace(
                operation,
                name="test.train@1",
                inputs={"dataset": dataset},
                outputs={"model": model},
                default_cache="never",
            )
        )


def source() -> StepSpec:
    return StepSpec(operation="test.source@1", params={"label": "source"})


def consumer(label: str) -> StepSpec:
    return StepSpec(
        operation="test.train@1",
        params={"label": label},
        inputs={"dataset": "step://source/dataset"},
    )


def write_pipeline(root: Path, steps: dict[str, StepSpec]) -> Path:
    spec = PipelineSpec(
        apiVersion="mivern.pipeline/v1", kind="Pipeline", name="observer fixture", steps=steps
    )
    config = root / "pipeline.json"
    config.write_text(spec.model_dump_json())
    return config


def test_observer_sees_finished_verified_task_before_downstream(tmp_path: Path) -> None:
    scenario = Scenario()
    runner = LocalRunner(tmp_path / "workspace", scenario.registry)
    config = write_pipeline(tmp_path, {"source": source(), "train": consumer("train")})
    completions: list[StepCompletion] = []

    def observe(completion: StepCompletion) -> None:
        task = runner.state.task("observed", completion.step)
        assert task["status"] == "succeeded"
        assert task["task_key"] == completion.task_key
        assert completion.outputs
        for ref in completion.outputs.values():
            runner.store.read(ref)
        if completion.step == "source":
            assert scenario.calls == {"source": 1}
        completions.append(completion)

    status = runner.run(config, run_id="observed", on_step_completed=observe)
    assert status["status"] == "succeeded"
    assert [completion.step for completion in completions] == ["source", "train"]


def test_observer_failure_preserves_task_and_blocks_downstream(tmp_path: Path) -> None:
    scenario = Scenario()
    runner = LocalRunner(tmp_path / "workspace", scenario.registry)
    config = write_pipeline(tmp_path, {"source": source(), "train": consumer("train")})

    def fail(completion: StepCompletion) -> None:
        raise RuntimeError("completion persistence failed")

    with pytest.raises(RuntimeError, match="completion persistence failed"):
        runner.run(config, run_id="observed", on_step_completed=fail)
    assert runner.state.status("observed")["status"] == "failed"
    assert runner.state.task("observed", "source")["status"] == "succeeded"
    assert scenario.calls == {"source": 1}
    assert runner.state.task("observed", "source")["outputs_json"] is not None

    seen: list[StepCompletion] = []
    status = runner.run(config, run_id="observed", resume=True, on_step_completed=seen.append)
    assert status["status"] == "succeeded"
    assert scenario.calls == {"source": 1, "train": 1}
    assert [completion.step for completion in seen] == ["source", "train"]


def test_run_spec_observer_cannot_mutate_downstream_inputs(tmp_path: Path) -> None:
    scenario = Scenario()
    runner = LocalRunner(tmp_path / "workspace", scenario.registry)
    config = write_pipeline(tmp_path, {"source": source(), "train": consumer("train")})

    def discard(completion: StepCompletion) -> None:
        completion.outputs.clear()

    pipeline = PipelineSpec.model_validate_json(config.read_bytes())
    status = runner.run_spec(
        pipeline, base_dir=tmp_path, run_id="inline", on_step_completed=discard
    )
    assert status["status"] == "succeeded"
    assert runner.state.task("inline", "train")["status"] == "succeeded"


def test_observer_reverifies_returned_outputs_even_with_step_override(tmp_path: Path) -> None:
    scenario = Scenario()

    class CorruptingRunner(LocalRunner):
        def _execute(
            self,
            run_id: str,
            step: PlannedStep,
            sources: Mapping[str, _InputSource],
            *,
            cause: AttemptCause | None,
            replaced: Mapping[int, str],
            check_cancelled: Callable[[], None] | None = None,
            log: Callable[[str], None] | None = None,
        ) -> dict[str, ArtifactRef]:
            refs = super()._execute(
                run_id,
                step,
                sources,
                cause=cause,
                replaced=replaced,
                check_cancelled=check_cancelled,
                log=log,
            )
            ref = refs["dataset"]
            payload = self.store.root / ref.path / "payload/data.json"
            payload.write_bytes(b"changed after step finish")
            return refs

    runner = CorruptingRunner(tmp_path / "workspace", scenario.registry)
    config = write_pipeline(tmp_path, {"source": source()})
    seen: list[StepCompletion] = []
    with pytest.raises(ValueError, match="digest/size mismatch"):
        runner.run(config, run_id="corrupt", on_step_completed=seen.append)
    assert seen == []
    assert runner.state.task("corrupt", "source")["status"] == "succeeded"
    assert runner.state.status("corrupt")["status"] == "failed"


def test_shared_verifier_rejects_wrong_output_set_and_task_producer(tmp_path: Path) -> None:
    scenario = Scenario()
    runner = LocalRunner(tmp_path / "workspace", scenario.registry)
    config = write_pipeline(tmp_path, {"source": source()})
    seen: list[StepCompletion] = []
    runner.run(config, run_id="verify", on_step_completed=seen.append)
    completion = seen[0]
    operation = scenario.registry.require("test.source@1")
    values: dict[str, object] = dict(completion.outputs)
    assert verify_task_outputs(runner.store, operation, completion.task_key, {}, values) == (
        completion.outputs
    )
    with pytest.raises(ValueError, match="Incomplete operation output set"):
        verify_task_outputs(runner.store, operation, completion.task_key, {}, {})
    with pytest.raises(ValueError, match="producer, contract or lineage"):
        verify_task_outputs(runner.store, operation, "f" * 64, {}, values)
    with pytest.raises(ValueError, match="producer, contract or lineage"):
        verify_task_outputs(
            runner.store,
            operation,
            completion.task_key,
            {"unexpected": completion.outputs["dataset"]},
            values,
        )


def test_shared_verifier_accepts_matching_artifacts_independent_of_storage_path(
    tmp_path: Path,
) -> None:
    scenario = Scenario()
    store = LocalRunner(tmp_path / "workspace", scenario.registry).store
    operation = scenario.registry.require("test.source@1")
    port = operation.outputs["dataset"]
    operation = replace(operation, outputs={"left": port, "right": port})
    task_key = "a" * 64
    producer = operation.producer(task_key)
    source = tmp_path / "source"
    source.mkdir()
    (source / "data.json").write_text('"authored fixture"')
    draft = ArtifactDraft(
        kind=port.kind, contract=port.contract, files={"data.json": "application/json"}
    )
    left = store.publish(draft, source, producer, (), "attempt", "left")
    right = store.publish(draft, source, producer, (), "attempt", "right")

    refs = {"left": right, "right": left}
    assert verify_task_outputs(store, operation, task_key, {}, refs) == refs
