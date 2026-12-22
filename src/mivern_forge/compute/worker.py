"""Build one step in a new Python process, run it and write its outputs."""

from __future__ import annotations

import sys
import traceback
from pathlib import Path

from pydantic import JsonValue

from mivern_forge.compute.records import AttemptIdentity, ComputeRecord, StepReport, write_atomic
from mivern_forge.config import load_pipeline_document
from mivern_forge.pipeline.artifacts import (
    ArtifactManifest,
    ArtifactRef,
    Producer,
    digest,
    file_digest,
)
from mivern_forge.pipeline.authoring import loading_step
from mivern_forge.pipeline.identity_environment import SourceInventory, module_file
from mivern_forge.pipeline.operations import BoundParameters, Operation, TaskContext
from mivern_forge.pipeline.storage import FileArtifactStore
from mivern_forge.pipeline.verification import publish_task_outputs


class StepTask(ComputeRecord):
    """Everything that the plan says about one attempt of a step.

    ``finished`` has the outputs of earlier steps, to which the document can refer. ``files`` has
    the SHA-256 of each source file that counts for the result key, by its path from ``base_dir``.
    """

    attempt: AttemptIdentity
    document: dict[str, JsonValue]
    base_dir: Path
    import_path: tuple[str, ...]
    finished: dict[str, dict[str, ArtifactRef]]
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


def _check_plan(task: StepTask, operation: Operation, bound: BoundParameters) -> None:
    found = operation.identity()
    planned = dict(task.operation)
    if operation.trace is not None:
        # The files were compared. Code under the main guard of a script counts only in the
        # process that runs the script, so this digest can differ.
        planned["code_sha256"] = found["code_sha256"]
    if found["environment_sha256"] != planned["environment_sha256"]:
        raise ValueError("The installed packages changed after planning. Start the run again")
    if found != planned:
        raise ValueError(f"Operation {operation.name} differs from the plan in a new process")
    if digest(bound.semantic) != digest(task.semantic_parameters):
        raise ValueError(
            f"The parameters, default values or settings of step {task.attempt.step} are not the "
            "same in a new Python process as in the plan. Set them in the file that defines the "
            "step, or pass them through inputs"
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


def _untraced_files(base_dir: Path, counted: set[Path]) -> tuple[str, ...]:
    inventory = SourceInventory(base_dir)
    loaded = {module_file(module) for module in inventory.modules.values()}
    return tuple(
        sorted(
            str(path)
            for path in loaded
            if path is not None and path not in counted and inventory.is_user_source(path)
        )
    )


def run_step(task: StepTask) -> StepReport:
    _check_files(task)
    step = task.attempt.step
    with loading_step(step):
        pipeline = load_pipeline_document(
            task.document, base_dir=task.base_dir, _finished=task.finished
        )
    spec, registry = pipeline._compile(SourceInventory(task.base_dir))
    operation = registry.require(spec.steps[step].operation)
    raw = operation.parameters.model_validate(spec.steps[step].params)
    bound = operation.bind(raw, task.base_dir)
    _check_plan(task, operation, bound)

    roots = {task.output_store, *task.input_stores.values()}
    stores = {root: FileArtifactStore(root, registry.contracts) for root in roots}
    paths, manifests = _read_inputs(task, stores)
    context = TaskContext(
        workdir=task.workdir,
        inputs=paths,
        input_refs=task.inputs,
        input_manifests=manifests,
        semantic_parameters=task.semantic_parameters,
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
    # The document can hold helper steps, such as the preparation of a dataset. Their files are
    # loaded here too, and the keys of those steps cover them.
    counted = {
        (task.base_dir / file.path).resolve()
        for item in spec.steps.values()
        if (trace := registry.require(item.operation).trace) is not None
        for file in trace.files
    }
    return StepReport(untraced_files=_untraced_files(task.base_dir, counted))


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
