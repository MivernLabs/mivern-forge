"""Build one step in a new Python process, run it and write its outputs."""

from __future__ import annotations

import sys
import traceback
from pathlib import Path

from pydantic import JsonValue

from mivern_forge.adapters.base import TrainingAdapter
from mivern_forge.compute.records import (
    AttemptIdentity,
    ComputeRecord,
    StepReport,
    StepSource,
    write_atomic,
)
from mivern_forge.config import load_pipeline_document
from mivern_forge.pipeline.artifacts import (
    ArtifactManifest,
    ArtifactRef,
    ContractRegistry,
    Producer,
    canonical_bytes,
    digest,
    file_digest,
)
from mivern_forge.pipeline.authoring import loading_step
from mivern_forge.pipeline.identity_code import CodeTrace
from mivern_forge.pipeline.identity_environment import SourceInventory, module_file
from mivern_forge.pipeline.lowering import TrainingCall
from mivern_forge.pipeline.operations import BoundParameters, Operation, TaskContext
from mivern_forge.pipeline.storage import FileArtifactStore
from mivern_forge.pipeline.verification import publish_task_outputs


class StepTask(ComputeRecord):
    """Everything that the plan says about one attempt of a step.

    ``files`` has the SHA-256 of each source file that counts for the result key, by its path from
    ``base_dir``.
    """

    attempt: AttemptIdentity
    source: StepSource
    base_dir: Path
    import_path: tuple[str, ...]
    files: dict[str, str]
    operation: dict[str, JsonValue]
    semantic_parameters: dict[str, JsonValue]
    producer: Producer
    inputs: dict[str, ArtifactRef]
    input_stores: dict[str, Path]
    output_store: Path
    workdir: Path


class _InputCorrupt(ValueError):
    def __init__(self, name: str, problem: str) -> None:
        super().__init__(f"Input {name} failed its check. {problem}")
        self.name = name


def _check_files(task: StepTask) -> None:
    for name, expected in task.files.items():
        path = task.base_dir / name
        if not path.is_file() or file_digest(path)[0] != expected:
            raise ValueError(f"{name} changed after planning. Start the run again")


def _check_code(task: StepTask, trace: CodeTrace) -> None:
    step = task.attempt.step
    found = {file.path for file in trace.files}
    if other := sorted(found - task.files.keys()):
        raise ValueError(
            f"Step {step} finds {', '.join(other)} in a new Python process, and the plan has "
            "another file or none in its place. Do not change sys.path before the run, and list "
            "helper files in code_dependencies of the step"
        )
    if trace.code_sha256 != task.operation["code_sha256"]:
        raise ValueError(
            f"The code of step {step} is not the same in a new Python process as in the plan. "
            "Start Python again if you edited a file after it was imported"
        )


def _unordered(value: JsonValue) -> JsonValue:
    if isinstance(value, dict):
        return {name: _unordered(item) for name, item in value.items()}
    if isinstance(value, list):
        return sorted(map(_unordered, value), key=canonical_bytes)
    return value


def _check_plan(task: StepTask, operation: Operation, bound: BoundParameters) -> None:
    found, planned = operation.identity(), task.operation
    if operation.trace is not None:
        _check_code(task, operation.trace)
    if found["environment_sha256"] != planned["environment_sha256"]:
        raise ValueError("The installed packages changed after planning. Start the run again")
    if found != planned:
        raise ValueError(f"Operation {operation.name} differs from the plan in a new process")
    semantic, planned_semantic = bound.semantic, task.semantic_parameters
    if operation.trace is not None:
        # The arguments come from the plan. Only the order of a set can differ in this process.
        semantic, planned_semantic = (
            {**item, "binding": _unordered(item["binding"])}
            for item in (semantic, planned_semantic)
        )
    if digest(semantic) != digest(planned_semantic):
        raise ValueError(
            f"The parameters, default values or settings of step {task.attempt.step} are not the "
            "same in a new Python process as in the plan. Set them in the file that defines the "
            "step, or pass them through inputs. Start Python again if you edited that file after "
            "it was imported"
        )


def _read_inputs(
    task: StepTask, stores: dict[Path, FileArtifactStore]
) -> tuple[dict[str, Path], dict[str, ArtifactManifest]]:
    paths, manifests = {}, {}
    for name, ref in task.inputs.items():
        try:
            paths[name], manifests[name] = stores[task.input_stores[name]].read(ref)
        except ValueError as error:
            raise _InputCorrupt(name, str(error)) from error
    return paths, manifests


def _untraced_files(task: StepTask) -> tuple[str, ...]:
    counted = {(task.base_dir / name).resolve() for name in task.files}
    inventory = SourceInventory(task.base_dir)
    loaded = {module_file(module) for module in inventory.modules.values()}
    return tuple(
        sorted(
            str(path)
            for path in loaded
            if path is not None and path not in counted and inventory.is_user_source(path)
        )
    )


def _build_step(task: StepTask) -> tuple[Operation, BoundParameters, ContractRegistry]:
    """Load the code of the step and compile it with the inputs that the plan has."""
    source = task.source
    with loading_step(task.attempt.step):
        pipeline = load_pipeline_document(
            source.document, base_dir=task.base_dir, _code_dependencies=source.code_dependencies
        )
    (step,) = pipeline.steps
    inventory = SourceInventory(task.base_dir)
    step.inputs = {**task.inputs, **source.arguments}
    step._dataset_checks = source.dataset_checks
    if source.training:
        adapter = getattr(step.operation, "__self__", None)
        assert not isinstance(step.operation, Operation) and isinstance(adapter, TrainingAdapter)
        step._traced = step.operation
        step.operation = TrainingCall(adapter, inventory).invoke
    spec, registry = pipeline._compile_steps((step,), inventory)
    operation = registry.require(spec.steps[step.name].operation)
    raw = operation.parameters.model_validate(spec.steps[step.name].params)
    return operation, operation.bind(raw, task.base_dir), registry.contracts


def run_step(task: StepTask) -> StepReport:
    _check_files(task)
    operation, bound, contracts = _build_step(task)
    _check_plan(task, operation, bound)

    roots = {task.output_store, *task.input_stores.values()}
    stores = {root: FileArtifactStore(root, contracts) for root in roots}
    paths, manifests = _read_inputs(task, stores)
    context = TaskContext(
        workdir=task.workdir,
        inputs=paths,
        input_refs=task.inputs,
        input_manifests=manifests,
        semantic_parameters=bound.semantic,
        log=lambda message: print(message, flush=True),
        # The wrapper stops the whole process group, so the step has nothing to check.
        check_cancelled=lambda: None,
    )
    drafts = operation.execute(context, bound.value)
    _read_inputs(task, stores)
    publish_task_outputs(
        stores[task.output_store],
        operation,
        drafts,
        workdir=task.workdir,
        producer=task.producer,
        inputs=task.inputs,
        directory=f"{task.attempt.directory.removeprefix('attempts/')}/outputs",
    )
    if operation.trace is None:
        return StepReport()
    return StepReport(untraced_files=_untraced_files(task))


def main(task_file: Path, report_file: Path) -> int:
    task = StepTask.model_validate_json(task_file.read_bytes())
    sys.path[:] = task.import_path
    try:
        report = run_step(task)
    except BaseException as error:  # noqa: BLE001 - this process ends here and reports the reason
        traceback.print_exc()
        name = error.name if isinstance(error, _InputCorrupt) else None
        detail = str(error)
        message = detail if isinstance(error, ValueError) and detail else repr(error)
        write_atomic(
            report_file, StepReport(message=message, input=name).model_dump_json().encode()
        )
        return 1
    write_atomic(report_file, report.model_dump_json().encode())
    return 0


if __name__ == "__main__":
    sys.exit(main(Path(sys.argv[1]), Path(sys.argv[2])))
