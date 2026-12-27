"""Build one step in a new Python process, run it and write its outputs."""

from __future__ import annotations

import os
import sys
import traceback
from collections.abc import Mapping, Sequence
from functools import cached_property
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
from mivern_forge.pipeline.diagnostics import exception_message
from mivern_forge.pipeline.identity_code import CodeTrace
from mivern_forge.pipeline.identity_environment import (
    LocalEnvironment,
    SourceInventory,
    module_file,
)
from mivern_forge.pipeline.identity_imports import ImportSources
from mivern_forge.pipeline.lowering import TrainingCall
from mivern_forge.pipeline.operations import BoundParameters, Operation, TaskContext
from mivern_forge.pipeline.storage import FileArtifactStore, failure_reason
from mivern_forge.pipeline.verification import publish_task_outputs


class SentCode(ComputeRecord):
    """The code that Forge sent to a remote worker.

    ``modules`` has the path from ``folder`` to which each module name must lead.
    """

    folder: Path
    modules: dict[str, str]


class StepTask(ComputeRecord):
    """Everything that the plan says about one attempt of a step.

    ``files`` has the SHA-256 of each source file that counts for the result key, by its path from
    ``base_dir``. On a remote worker, ``import_path`` comes before the import path of the image.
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
    node_rank: int = 0
    # Only on a remote worker. The image digest and the digests in the plan count there.
    sent: SentCode | None = None


class _SentInventory(SourceInventory):
    """Take the code digest from the plan, and list no packages of the image."""

    def __init__(self, base_dir: Path, code_sha256: str) -> None:
        super().__init__(base_dir)
        self.planned_trace = CodeTrace(code_sha256, (), (), (), False)

    @cached_property
    def environment(self) -> LocalEnvironment:
        return LocalEnvironment(("", "", 0), ("", ""), ())

    def require(self, names: Sequence[str]) -> None:
        pass


class _InputFailed(ValueError):
    def __init__(self, task: StepTask, name: str, problem: str, error: Exception) -> None:
        super().__init__(f"Input {name} failed its check. {problem}")
        self.name = name
        # An upload can show up late on a remote worker, and a read can fail there for a moment.
        # Only content that differs may make Forge discard the saved result.
        self.unavailable = task.sent is not None and failure_reason(error) != "corrupt"


def _check_files(task: StepTask) -> None:
    for name, expected in task.files.items():
        path = task.base_dir / name
        if not path.is_file() or file_digest(path)[0] != expected:
            raise ValueError(f"{name} changed after planning. Start the run again")


def _check_modules(task: StepTask, sent: SentCode) -> None:
    """Stop if the image has a module that hides a sent one."""
    sources = ImportSources(None, SourceInventory(task.base_dir), loaded=True)
    for name, path in sent.modules.items():
        found = sources.file(name)
        if found != sent.folder / path:
            other = "no source file" if found is None else str(found)
            raise ValueError(
                f"Module {name} leads to {other} on the worker, and not to {path}, which Forge "
                "sent. Rename the module, or remove the package of that name from the image"
            )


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
    if task.sent is not None:
        found = {**found, "environment_sha256": planned["environment_sha256"]}
    elif operation.trace is not None:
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


def _verify_inputs(task: StepTask) -> dict[str, tuple[Path, ArtifactManifest]]:
    """Compare every file of each input with its digest. This needs no code of the step."""
    verified = {}
    for name, ref in task.inputs.items():
        try:
            verified[name] = FileArtifactStore(task.input_stores[name], ContractRegistry()).verify(
                ref
            )
        except ValueError as error:
            raise _InputFailed(task, name, str(error), error) from error
    return verified


def _check_contracts(
    task: StepTask,
    inputs: Mapping[str, tuple[Path, ArtifactManifest]],
    contracts: ContractRegistry,
) -> None:
    for name, (path, manifest) in inputs.items():
        try:
            contracts.validate(path, manifest)
        except (OSError, ValueError) as error:
            problem = f"Unverified artifact at {task.inputs[name].path}: {error}"
            raise _InputFailed(task, name, problem, error) from error


def _untraced_files(task: StepTask) -> tuple[str, ...]:
    counted = {(task.base_dir / name).resolve() for name in task.files}
    inventory = SourceInventory(task.base_dir)
    loaded = {module_file(module) for module in inventory.modules.values()}
    untraced = {
        path
        for path in loaded
        if path is not None and path not in counted and inventory.is_user_source(path)
    }
    if task.sent is None:
        return tuple(sorted(map(str, untraced)))
    # The image digest covers every module that Forge did not send.
    folder = task.sent.folder
    sent = (path.relative_to(folder) for path in untraced if path.is_relative_to(folder))
    return tuple(sorted(path.as_posix() for path in sent))


def _build_step(
    task: StepTask, *, worker: bool = False
) -> tuple[Operation, BoundParameters, ContractRegistry]:
    """Load the code of the step and compile it with the inputs that the plan has."""
    source = task.source
    with loading_step(task.attempt.step):
        pipeline = load_pipeline_document(
            source.document, base_dir=task.base_dir, _code_dependencies=source.code_dependencies
        )
    (step,) = pipeline.steps
    if worker and task.sent is None and step._source_file is not None:
        sys.path.insert(0, str(step._source_file.parent))
    inventory = (
        SourceInventory(task.base_dir)
        if task.sent is None
        else _SentInventory(task.base_dir, str(task.operation["code_sha256"]))
    )
    step.inputs = {**task.inputs, **source.arguments}
    step._dataset_checks = source.dataset_checks
    step._input_lists = source.input_lists
    if source.training:
        adapter = getattr(step.operation, "__self__", None)
        assert not isinstance(step.operation, Operation) and isinstance(adapter, TrainingAdapter)
        step._traced = step.operation
        step.operation = TrainingCall(adapter, inventory).operation(step.inputs)
    spec, registry = pipeline._compile_steps((step,), inventory)
    operation = registry.require(spec.steps[step.name].operation)
    raw = operation.parameters.model_validate(spec.steps[step.name].params)
    return operation, operation.bind(raw, task.base_dir), registry.contracts


def run_step(task: StepTask, *, worker: bool = False) -> StepReport:
    _check_files(task)
    if task.sent is not None:
        _check_modules(task, task.sent)
        # Loading the step runs code of the user, and a worker checks the inputs before that.
        inputs = _verify_inputs(task)
    operation, bound, contracts = _build_step(task, worker=worker)
    _check_plan(task, operation, bound)
    if task.sent is None:
        inputs = _verify_inputs(task)
    _check_contracts(task, inputs, contracts)
    context = TaskContext(
        workdir=task.workdir,
        inputs={name: path for name, (path, _) in inputs.items()},
        input_refs=task.inputs,
        input_manifests={name: manifest for name, (_, manifest) in inputs.items()},
        semantic_parameters=bound.semantic,
        log=lambda message: print(message, flush=True),
        # The wrapper stops the whole process group, so the step has nothing to check.
        check_cancelled=lambda: None,
        remote=task.sent is not None,
        node_rank=task.node_rank,
    )
    drafts = operation.execute(context, bound.value)
    _check_contracts(task, _verify_inputs(task), contracts)
    if task.node_rank == 0:
        publish_task_outputs(
            FileArtifactStore(task.output_store, contracts),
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
    if task.sent is None:
        sys.path[:] = task.import_path
    else:
        # The Python processes that the step starts have to find the sent files too.
        path = filter(None, (*task.import_path, os.environ.get("PYTHONPATH")))
        os.environ["PYTHONPATH"] = os.pathsep.join(path)
        sys.path[:0] = task.import_path
        os.chdir(task.base_dir)
    try:
        report = run_step(task, worker=True)
    except BaseException as error:  # noqa: BLE001 - this process ends here and reports the reason
        traceback.print_exc()
        failure = StepReport(
            message=str(error) if isinstance(error, _InputFailed) else exception_message(error),
            input=error.name if isinstance(error, _InputFailed) else None,
            input_unavailable=isinstance(error, _InputFailed) and error.unavailable,
        )
        write_atomic(report_file, failure.model_dump_json().encode())
        return 1
    write_atomic(report_file, report.model_dump_json().encode())
    return 0


if __name__ == "__main__":
    sys.exit(main(Path(sys.argv[1]), Path(sys.argv[2])))
