"""Python callables and adapter methods compiled into the existing artifact engine."""

from __future__ import annotations

import copy
import inspect
import re
import sys
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from functools import partial
from itertools import count, takewhile
from pathlib import Path
from typing import Any, Literal, get_args, get_origin

from pydantic import BaseModel, Field, JsonValue, TypeAdapter, ValidationError
from pydantic_core import PydanticSerializationError

from mivern_forge.adapters.base import (
    Adapter,
    CallBinding,
    ModelExport,
    TrainingAdapter,
    task_context,
)
from mivern_forge.adapters.files import FilesAdapter
from mivern_forge.compute.images import LockedImage
from mivern_forge.compute.profile import ComputeProfile
from mivern_forge.compute.records import Compute
from mivern_forge.datasets.table import DatasetInput, table_limits
from mivern_forge.evaluation import Evaluation
from mivern_forge.pipeline import values
from mivern_forge.pipeline.artifacts import (
    ArtifactDraft,
    ArtifactRef,
    ContractRegistry,
    Record,
    digest,
    ordered_bytes,
)
from mivern_forge.pipeline.carry import (
    CarriedGroup,
    CarriedStep,
    CarryNotConfirmed,
    CarryPreview,
    CarryRequest,
    preview_carry,
)
from mivern_forge.pipeline.dataset_operations import DatasetChecks
from mivern_forge.pipeline.diagnostics import RunDiagnostics, StepFailure
from mivern_forge.pipeline.entry_order import with_order
from mivern_forge.pipeline.evaluation import INPUT_CHECKS, dump_evaluation
from mivern_forge.pipeline.files import ArtifactLimits, DirectoryExport, FileExport
from mivern_forge.pipeline.identity_callable import callable_state
from mivern_forge.pipeline.identity_code import (
    CodeTrace,
    python_function,
    trace_code,
)
from mivern_forge.pipeline.identity_environment import SourceInventory
from mivern_forge.pipeline.input_types import refuse_input_type
from mivern_forge.pipeline.json_values import dump_json, not_json_message
from mivern_forge.pipeline.operations import (
    BoundParameters,
    Operation,
    OperationRegistry,
    Port,
    TaskContext,
    entry_port,
)
from mivern_forge.pipeline.parts import MAX_PARTS
from mivern_forge.pipeline.planning import (
    CompiledPlan,
    ComputeSource,
    PipelineSpec,
    StepSpec,
    compile_pipeline_spec,
    untracked_file_warnings,
)
from mivern_forge.pipeline.provenance import collect_provenance, read_provenance
from mivern_forge.pipeline.provenance_comparison import compare_provenance, provenance_lines
from mivern_forge.pipeline.runner import LocalRunner, StepRetry, validate_concurrency
from mivern_forge.pipeline.sibling_imports import SiblingImports, sibling_imports
from mivern_forge.pipeline.state import IDENTITY_VERSION, Location, StateStore
from mivern_forge.pipeline.storage import FileArtifactStore
from mivern_forge.pipeline.type_hints import function_hints, function_signature, needed_hints
from mivern_forge.pipeline.values import (
    LIMITED_KINDS,
    PORTS,
    ValueKind,
    dump_value,
    held_artifact,
    json_value,
    load_value,
    output_kind,
    value_kind,
)
from mivern_forge.pipeline.verification import StepCompletion


@dataclass(frozen=True)
class StepOutput:
    step: Step
    port: str = "result"


@dataclass(eq=False)
class Step:
    name: str
    operation: Callable[..., object] | Operation
    inputs: Mapping[str, object] = field(default_factory=dict)
    needs: Sequence[Step] = ()
    params: Mapping[str, JsonValue] = field(default_factory=dict)
    cache: Literal["reuse", "never"] | None = None
    code_dependencies: Sequence[Path] = ()
    packages: Sequence[str] = ()
    replay_safe: bool = False
    limits: ArtifactLimits | None = None
    compute: Compute | None = None
    # One parameter and its list. The step runs once for each value, and its output is the list of
    # results. A step that reads that output takes a list, or has it in ``each`` too. Each of its
    # parts then takes one of the results.
    each: Mapping[str, object] = field(default_factory=dict)
    # How many different failed parts stop this step. Unset uses MAX_FAILED_PARTS (10).
    max_failed_parts: int | None = None
    # The user's own function, if Forge wrapped it.
    _traced: Callable[..., object] | None = field(init=False, repr=False, default=None)
    # The folder of the Python file that a YAML document names for the function.
    _source_folder: Path | None = field(init=False, repr=False, default=None)
    _dataset_checks: dict[str, str] = field(init=False, repr=False, default_factory=dict)
    # The number of entries of each input that is a list of step outputs. ``inputs`` then has one
    # port for each entry, and none for the list.
    _input_lists: dict[str, int] = field(init=False, repr=False, default_factory=dict)

    def __post_init__(self) -> None:
        # A relative path starts at the folder that is current now, not at planning.
        self.code_dependencies = tuple(path.resolve() for path in self.code_dependencies)
        if self.compute is not None and not isinstance(self.compute, Compute):
            raise ValueError("compute must be a Compute value")
        limit = self.max_failed_parts
        if limit is not None and (type(limit) is not int or not 1 <= limit <= MAX_PARTS):
            raise ValueError(f"max_failed_parts must be an integer between 1 and {MAX_PARTS}")

    @property
    def outputs(self) -> dict[str, StepOutput]:
        ports = (
            self.operation.outputs if isinstance(self.operation, Operation) else {"result": None}
        )
        return {name: StepOutput(self, name) for name in ports}

    @property
    def output(self) -> StepOutput:
        outputs = self.outputs
        if len(outputs) != 1:
            raise ValueError("Select a named output for a multi-output operation")
        return next(iter(outputs.values()))


_LOADING_STEP: ContextVar[str | None] = ContextVar("forge_loading_step", default=None)


@contextmanager
def loading_step(name: str) -> Iterator[None]:
    """Stop a script that would run its own pipeline again when a step process loads it."""
    token = _LOADING_STEP.set(name)
    try:
        yield
    finally:
        _LOADING_STEP.reset(token)


# The annotations that take a list of step outputs.
_LIST_TYPES = (list, Sequence, Collection, Iterable)


class _Arguments(Record):
    arguments: dict[str, JsonValue] = Field(default_factory=dict)


def _typed_argument(value: object, annotation: Any) -> object:
    if annotation is DatasetInput and not isinstance(value, DatasetInput):
        return _dataset_input(value)
    if isinstance(value, DatasetInput) and value_kind(annotation) == "dataframe":
        return value.to_pandas()
    if annotation is Path and isinstance(value, (FileExport, DirectoryExport, ModelExport)):
        return value.path
    if _is_empty_list(value, annotation):
        return []
    if annotation in (inspect.Signature.empty, Any, object):
        return value
    if value_kind(annotation) != "json":
        if not isinstance(annotation, type) or not isinstance(value, annotation):
            raise ValueError("An artifact value does not match its function annotation")
        return value
    return TypeAdapter(annotation).validate_python(value)


def _is_empty_list(value: object, annotation: Any) -> bool:
    """Find a list without entries, which needs no schema of the entry type.

    Pydantic has none for some types that a step output can have, such as a DataFrame.
    """
    if not isinstance(value, (list, tuple)) or value:
        return False
    unknown = annotation in (inspect.Signature.empty, Any, object)
    return unknown or (get_origin(annotation) or annotation) in _LIST_TYPES


def _dataset_input(value: object) -> DatasetInput:
    if isinstance(value, DatasetInput):
        return value
    import pandas as pd

    if not isinstance(value, pd.DataFrame):
        raise ValueError("Dataset bindings require a table or DataFrame artifact")
    return DatasetInput.from_dataframe(value)


def _json_argument(value: object, annotation: Any, label: str = "") -> JsonValue:
    typed = _typed_argument(value, annotation)
    if _is_empty_list(typed, annotation):
        return []
    if annotation not in (inspect.Signature.empty, Any, object):
        typed = dump_json(typed, annotation)
    return json_value(typed, label)


def _refuse_artifact(label: str, value: object, *at: int) -> None:
    """Refuse a JSON result that holds an artifact. ``at`` leads from the result to ``value``."""
    if (held := held_artifact(value, at)) is not None:
        place, name = held
        raise ValueError(
            f"{label} has a {name} at {place}, and JSON would keep only its path. Return the "
            f"{name} from a step of its own, with {name} as its return annotation"
            if place
            else f"{label} is a {name}, and its function does not say so. Annotate the function "
            f"with {name} as its return type"
        )


def _json_result(step: Step, value: object, annotation: Any) -> JsonValue:
    """Write the result of a step, or say which part of it JSON cannot hold.

    A generator runs its code here, so this belongs inside the context of the step.
    """
    label = f"The result of step {step.name}"
    _refuse_artifact(label, value)
    typed = _typed_argument(value, annotation)
    if _is_empty_list(typed, annotation):
        return []
    annotated = annotation not in (inspect.Signature.empty, Any, object)
    given: list[object] = []

    def items(values: Iterator[object]) -> Iterator[object]:
        for position, item in enumerate(values):
            _refuse_artifact(label, item, position)
            given.append(item)
            yield item

    if annotated and isinstance(typed, Iterator):
        typed = items(typed)
    elif typed is not value:
        _refuse_artifact(label, typed)
    try:
        encoded = dump_json(typed, annotation) if annotated else typed
    except PydanticSerializationError as error:
        problem = not_json_message(given or typed, annotated=True)
        raise ValueError(f"{label} cannot be saved. {problem}") from error
    try:
        return json_value(encoded)
    except ValidationError as error:
        problem = not_json_message(encoded, annotated=False)
        raise ValueError(f"{label} cannot be saved. {problem}") from error
    except ValueError as error:
        raise ValueError(f"{label} cannot be saved. {error}") from error


def _refuse_async(step: Step, function: Callable[..., object]) -> None:
    """Refuse a function whose call returns before its code has run."""
    if inspect.iscoroutinefunction(function) or inspect.isasyncgenfunction(function):
        raise ValueError(
            f"Step {step.name} is an async function, and Forge does not await it. Use a plain "
            "function that calls asyncio.run"
        )


def _entry_annotation(label: str, annotation: Any) -> Any:
    """Return the annotation of one entry of a list of step outputs."""
    if annotation in (inspect.Signature.empty, Any, object):
        return object
    if (get_origin(annotation) or annotation) not in _LIST_TYPES:
        raise ValueError(
            f"{label} is a list of step outputs, so its parameter needs a list annotation such as "
            "list[Path], without None or another type. It has "
            f"{inspect.formatannotation(annotation)}"
        )
    return next(iter(get_args(annotation)), object)


def _each_values(step: Step, annotation: Any, values: object) -> list[JsonValue]:
    """Check the list of ``each`` against the parameter that takes one of its values."""
    (name,) = step.each
    label = f"each of step {step.name}"
    if not isinstance(values, (list, tuple)):
        raise ValueError(f"{label} needs a list for {name}, and it got a {type(values).__name__}")
    if len(values) > MAX_PARTS:
        raise ValueError(
            f"{label} has {len(values)} values, and a step can have at most {MAX_PARTS} parts. Put "
            "more work into each value"
        )
    unknown = annotation in (inspect.Signature.empty, Any, object)
    try:
        checked = _json_argument(list(values), object if unknown else list[annotation])
    except ValueError as error:
        raise ValueError(f"{label} has a value that does not fit {name}. {error}") from error
    assert isinstance(checked, list)
    return checked


def _check_list_output(step: Step, value: StepOutput, producer: Operation) -> None:
    if value.port not in producer.outputs:
        raise ValueError(f"Unknown output port: {value.port}")
    if producer.outputs[value.port] != PORTS["json"]:
        raise ValueError(
            f"each of step {step.name} needs a list that step {value.step.name} returns as JSON, "
            "such as list[str]. That step returns another type"
        )


def _reads_parts(value: object) -> bool:
    """Say whether an input is the output of a step with ``each``, which is a list of results."""
    return isinstance(value, StepOutput) and bool(value.step.each)


def _return_annotation(value: object) -> Any:
    """Return what the function that makes an input says about it, if Forge knows the function."""
    if not isinstance(value, StepOutput) or isinstance(value.step.operation, Operation):
        return inspect.Signature.empty
    return function_hints(value.step.operation).found.get("return", inspect.Signature.empty)


def _call_operation(
    step: Step,
    input_kinds: Mapping[str, ValueKind],
    base_dir: Path,
    inventory: SourceInventory,
    *,
    in_image: bool = False,
    diagnostics: RunDiagnostics | None = None,
) -> Operation:
    function = step.operation
    if isinstance(function, Operation):
        raise ValueError("Expected a callable")
    if step.params:
        raise ValueError("Callable steps take arguments through inputs, not params")
    python_function(function)
    _refuse_async(step, step._traced or function)
    signature = function_signature(function)
    if any(
        parameter.kind
        in (parameter.POSITIONAL_ONLY, parameter.VAR_POSITIONAL, parameter.VAR_KEYWORD)
        for parameter in signature.parameters.values()
    ):
        raise ValueError(
            "Step functions require explicit keyword-compatible parameters. "
            "Any decorator must use functools.wraps, so that Forge sees those parameters."
        )
    hints = needed_hints(
        function, step.name, {"return", *step.inputs, *step.each, *step._input_lists}
    )
    result_kind = output_kind(hints.get("return", inspect.Signature.empty))
    limits = step.limits
    if limits is not None and not isinstance(limits, ArtifactLimits):
        raise ValueError("limits must be an ArtifactLimits value")
    if limits is not None and result_kind not in LIMITED_KINDS:
        raise ValueError(
            f"Step {step.name} sets limits. Use limits with file, directory, model or table outputs"
        )
    auxiliary = set(step._dataset_checks.values())
    lists = {
        name: [entry_port(name, index) for index in range(length)]
        for name, length in step._input_lists.items()
    }
    hidden = auxiliary.union(*lists.values())
    # The number of entries of these lists is known only in the run.
    part_lists = [name for name, value in step.inputs.items() if _reads_parts(value)]
    each = next(iter(step.each), None)
    # A part gets its value as an artifact if another step with each made it.
    linked = each is not None and _reads_parts(step.each[each])
    arguments = {
        name: value
        for name, value in (*step.inputs.items(), *step.each.items())
        if name not in hidden
    } | lists
    try:
        signature.bind(**arguments)
    except TypeError as error:
        if diagnostics is not None:
            diagnostics.fail(error, StepFailure(step.name))
        raise
    entry_annotations: dict[str, Any] = {}
    for name, ports in (lists | {name: [name] for name in part_lists}).items():
        label = f"Input {name} of step {step.name}"
        entry_annotations[name] = _entry_annotation(label, hints.get(name, object))
        if len(found := {input_kinds[port] for port in ports}) > 1:
            raise ValueError(
                f"{label} has results of different types ({', '.join(sorted(found))}). Use one "
                "list for each type"
            )
    # The run checks what Forge's own dataset steps get. A user does not know their names.
    own = isinstance(getattr(function, "__self__", None), DatasetChecks)
    for port, kind in input_kinds.items():
        if own or port in auxiliary:
            continue
        name = port if port in hints else port.partition(".")[0]
        refuse_input_type(
            step.name,
            name,
            kind,
            entry_annotations.get(name, hints.get(name, object)),
            made_with=_return_annotation({**step.inputs, **step.each}[port]),
            checked=port in step._dataset_checks,
        )
    traced = step._traced or function
    listed = tuple(step.code_dependencies)

    # The process that runs a step with a compute request loads the files again.
    execution: Literal["in-process", "new-process", "image"] = (
        "in-process" if step.compute is None else "image" if in_image else "new-process"
    )

    def trace() -> CodeTrace:
        return trace_code(
            traced,
            base_dir=base_dir,
            code_dependencies=listed,
            execution=execution,
            inventory=inventory,
            source_folder=step._source_folder,
        )

    planned = trace()
    state = callable_state(function, inventory)
    owner = getattr(function, "__self__", None)
    adapter = owner if isinstance(owner, Adapter) else None
    if adapter is not None and result_kind == "table":
        from mivern_forge.adapters.datasets.parquet import ParquetAdapter

        if isinstance(adapter, ParquetAdapter):
            limits = adapter._publication_limits(limits)
    default_cache = adapter.cache if adapter is not None else "never"
    replay_safe = step.replay_safe or (adapter.replay_safe if adapter is not None else False)
    if type(step.replay_safe) is not bool or type(replay_safe) is not bool:
        raise ValueError("replay_safe must be a boolean")
    if each is not None and not replay_safe:
        raise ValueError(
            f"Step {step.name} has each, so it needs replay_safe=True. Forge starts a part again "
            "after an interrupt"
        )
    if each is not None and not linked and value_kind(hints.get(each, object)) != "json":
        raise ValueError(
            f"each of step {step.name} gives {each} a JSON value, and the parameter has "
            f"{inspect.formatannotation(hints[each])}"
        )
    if each is not None and not linked:
        refuse_input_type(
            step.name,
            each,
            "json",
            hints.get(each, object),
            made_with=inspect.Signature.empty,
            checked=False,
        )
    packages = (*step.packages, *(adapter.packages if adapter is not None else ()))
    if result_kind == "dataframe" or "dataframe" in input_kinds.values():
        packages = (*packages, "pandas", "pyarrow")
    if result_kind == "table" or "table" in input_kinds.values():
        packages = (*packages, "pyarrow")
    if not in_image:
        inventory.require(("mivern-forge", *packages))

    def resolve_call(
        raw: BaseModel, base_dir: Path, planned_semantic: Mapping[str, object] | None = None
    ) -> CallBinding:
        arguments = _Arguments.model_validate(raw.model_dump()).arguments
        if ordered_bytes(callable_state(function, inventory)) != ordered_bytes(state):
            raise ValueError(
                "Callable defaults, held values or configuration changed after planning"
            )
        checked: dict[str, JsonValue] = {}
        for name, value in arguments.items():
            checked[name] = _json_argument(value, hints.get(name, object))
        if isinstance(adapter, FilesAdapter):
            if planned_semantic is not None:
                return adapter._bind_pinned(checked, base_dir, planned_semantic.get("binding"))
            try:
                return adapter.bind(function.__name__, checked, base_dir, limits=limits)
            except ValueError as error:
                raise ValueError(f"Step {step.name} cannot read its input. {error}") from error
        binding = (
            adapter.bind(function.__name__, checked, base_dir)
            if adapter is not None
            else CallBinding(checked, checked)
        )
        json_value(binding.semantic)
        return binding

    def semantic(binding: CallBinding) -> dict[str, JsonValue]:
        return with_order(
            {"identity": IDENTITY_VERSION, "binding": binding.semantic, "callable": state}
        )

    # One operation per named step avoids sharing closures bound to different adapter instances.
    name = "python." + digest(step.name)[:24] + "@1"
    declaring_base: list[Path] = []

    def bind_at_base(
        raw: BaseModel, base_dir: Path, planned_semantic: Mapping[str, object] | None = None
    ) -> BoundParameters:
        if not declaring_base:
            declaring_base.append(base_dir)
        elif declaring_base[0] != base_dir:
            raise ValueError("A compiled callable cannot change its declaring directory")
        binding = resolve_call(raw, base_dir, planned_semantic)
        warnings: tuple[str, ...] = ()
        if (step.cache or default_cache) == "reuse":
            literals = {
                name: value
                for name, value in binding.arguments.items()
                if name not in binding._tracked_file_inputs
            }
            warnings = untracked_file_warnings(
                {**literals, **step.each},
                cwd=base_dir if in_image else Path.cwd(),
                dependencies=listed,
            )
        supplied = _Arguments.model_validate(raw.model_dump())
        path = supplied.arguments.get("path") if "path" in binding._tracked_file_inputs else None
        return BoundParameters(
            supplied,
            semantic(binding),
            binding.placement,
            warnings,
            tracked_file_path=path if isinstance(path, str) else None,
        )

    def bind_each(raw: BaseModel, values: object) -> list[tuple[JsonValue, BoundParameters]]:
        assert each is not None
        given = _Arguments.model_validate(raw.model_dump()).arguments
        shared = resolve_call(raw, declaring_base[0]).arguments
        parts: list[tuple[JsonValue, BoundParameters]] = []
        for value in _each_values(step, hints.get(each, object), values):
            # Planning refuses an adapter with its own bind, so the arguments are the binding.
            arguments = {**shared, each: value}
            json_value(arguments)
            part = _Arguments(arguments={**given, each: value})
            bound = BoundParameters(part, semantic(CallBinding(arguments, arguments)))
            parts.append((value, bound))
        return parts

    def bind_empty(raw: BaseModel, names: Collection[str]) -> BoundParameters:
        given = _Arguments.model_validate(raw.model_dump()).arguments
        arguments = _Arguments(arguments={**given, **{name: [] for name in names}})
        return bind_at_base(arguments, declaring_base[0])

    def execute(context: TaskContext, raw: BaseModel) -> dict[str, ArtifactDraft]:
        if trace().code_sha256 != planned.code_sha256:
            raise ValueError(
                f"The code of step {step.name} changed after planning. Undo the change, or start a "
                "new run"
            )
        binding = resolve_call(raw, declaring_base[0], context.semantic_parameters)
        if semantic(binding) != context.semantic_parameters:
            raise ValueError("Callable resource bindings changed after planning")
        kwargs: dict[str, object] = {
            name: _typed_argument(value, hints.get(name, object))
            for name, value in binding.arguments.items()
        }
        evidence: dict[str, JsonValue] = {}

        def load(port: str, kind: ValueKind, annotation: Any) -> object:
            loaded = load_value(context.inputs[port], kind)
            if port in step._dataset_checks:
                report = load_value(context.inputs[step._dataset_checks[port]], "json")
                if not isinstance(report, dict) or not isinstance(report.get("fields"), dict):
                    raise ValueError("Dataset validation evidence is malformed")
                fields = report["fields"]
                if any(not isinstance(value, str) for value in fields.values()):
                    raise ValueError("Dataset validation mapping is malformed")
                dataset = _dataset_input(loaded)
                loaded = dataset.select({name: str(value) for name, value in fields.items()})
                evidence[port] = report
            if kind == "json" and annotation not in (object, Any, inspect.Signature.empty):
                return TypeAdapter(annotation).validate_json(ordered_bytes(loaded))
            return _typed_argument(loaded, annotation)

        def load_entry(name: str, port: str, kind: ValueKind) -> object:
            try:
                return load(port, kind, entry_annotations[name])
            except ValueError as error:
                raise ValueError(f"Input {port} of step {step.name}: {error}") from error

        for port, kind in input_kinds.items():
            if port not in hidden and port not in part_lists:
                kwargs[port] = load(port, kind, hints.get(port, object))
        for name, ports in lists.items():
            kwargs[name] = [load_entry(name, port, input_kinds[port]) for port in ports]
        for name in part_lists:
            if name not in kwargs:  # An empty list is an argument.
                found = takewhile(
                    context.inputs.__contains__, (entry_port(name, i) for i in count())
                )
                kwargs[name] = [load_entry(name, port, input_kinds[name]) for port in found]
        if result_kind == "table":
            context = replace(context, limits=table_limits(limits))
        elif limits is not None:
            context = replace(context, limits=limits)
        with sibling_imports(planned.siblings), task_context(context, binding):
            returned = function(**kwargs)
            if inspect.iscoroutine(returned):
                returned.close()
                raise ValueError(
                    f"Step {step.name} returned a coroutine, so its code did not run. Call the "
                    "async function with asyncio.run"
                )
            if context.node_rank:
                return {}
            annotation = hints.get("return", object)
            returned = (
                _json_result(step, returned, annotation)
                if result_kind == "json"
                else _typed_argument(returned, annotation)
            )
        destination = context.workdir / "result"
        if result_kind == "evaluation":
            assert isinstance(returned, Evaluation)
            draft = dump_evaluation(returned, destination, context)
        else:
            draft = dump_value(returned, result_kind, destination, context.workdir, limits)
        if evidence:
            draft = draft.model_copy(
                update={"provenance": {**draft.provenance, INPUT_CHECKS: evidence}}
            )
        return {"result": draft}

    return Operation(
        name=name,
        parameters=_Arguments,
        bind=bind_at_base,
        execute=execute,
        inputs={name: PORTS[kind] for name, kind in input_kinds.items()},
        outputs={"result": PORTS[result_kind]},
        code_sha256=planned.code_sha256,
        environment_sha256=inventory.environment.sha256,
        replay_safe=replay_safe,
        default_cache=default_cache,
        trace=planned,
        bind_each=None if each is None else bind_each,
        bind_empty=bind_empty if part_lists else None,
        _bind_for_worker=bind_at_base if isinstance(adapter, FilesAdapter) else None,
    )


@dataclass(frozen=True)
class ArtifactValue:
    """One output of a step.

    ``path`` verifies the artifact and returns its payload directory, downloading a
    remote output if no verified local copy exists. ``value`` requires a supported
    value contract (JSON, DataFrame, table, Evaluation, FileExport, DirectoryExport
    or ModelExport), verifies the files and decodes the payload. Both raise
    ``ValueError`` when files are missing or corrupt, and ``value`` raises
    ``ValueError`` for application-owned contracts without downloading.
    """

    ref: ArtifactRef
    store: FileArtifactStore
    # Copies a remote output into ``store``.
    fetch: Callable[[], ArtifactRef] | None = None

    @property
    def path(self) -> Path:
        return self.store.read(self.ref if self.fetch is None else self.fetch())[0]

    @property
    def value(self) -> object:
        for kind, port in PORTS.items():
            if (self.ref.kind, self.ref.contract) == (port.kind, port.contract):
                return load_value(self.path, kind)
        raise ValueError("Use path/ref for an application-owned artifact contract")


@dataclass(frozen=True)
class PartsValue(ArtifactValue):
    """The output of a step with ``each``.

    ``parts`` has the output of each part in the order of the list, and ``value`` the list of their
    values. ``path`` is the folder with the list of artifact IDs.
    """

    parts: tuple[ArtifactValue, ...] = ()

    @property
    def value(self) -> object:
        return [part.value for part in self.parts]


@dataclass(frozen=True)
class StepResult:
    outputs: Mapping[str, ArtifactValue]

    def _only(self) -> ArtifactValue:
        if len(self.outputs) != 1:
            raise ValueError("Select a named result for a multi-output operation")
        return next(iter(self.outputs.values()))

    @property
    def path(self) -> Path:
        return self._only().path

    @property
    def value(self) -> object:
        return self._only().value

    @property
    def ref(self) -> ArtifactRef:
        return self._only().ref


@dataclass(frozen=True)
class PipelineResult:
    run_id: str
    plan_key: str
    status: str
    outputs: Mapping[str, StepResult]

    def __getitem__(self, step: Step | str) -> StepResult:
        return self.outputs[step.name if isinstance(step, Step) else step]

    def as_dict(self) -> dict[str, JsonValue]:
        result = json_value(
            {
                "run_id": self.run_id,
                "plan_key": self.plan_key,
                "status": self.status,
                "outputs": {
                    name: {
                        port: value.ref.model_dump(mode="json")
                        for port, value in step.outputs.items()
                    }
                    for name, step in self.outputs.items()
                },
            }
        )
        if not isinstance(result, dict):
            raise ValueError("Invalid pipeline result")
        return result


def _say(message: str) -> None:
    """Tell a Python program what its result does not show, such as the state of a paid job."""
    print(f"forge: {message}", file=sys.stderr, flush=True)


class Pipeline:
    def __init__(
        self,
        name: str,
        steps: Sequence[Step],
        *,
        base_dir: str | Path | None = None,
        concurrency: int = 1,
        registry: OperationRegistry | None = None,
        document: Mapping[str, JsonValue] | None = None,
    ) -> None:
        self.name = name
        self.steps = tuple(steps)
        self.base_dir = Path(base_dir or Path.cwd()).resolve()
        self.concurrency = validate_concurrency(concurrency)
        self.registry = registry
        self.document = copy.deepcopy(dict(document)) if document is not None else None
        self._code_dependencies: tuple[Path, ...] = ()
        self._diagnostics: RunDiagnostics | None = None

    def _take_diagnostics(self) -> RunDiagnostics | None:
        diagnostics = self._diagnostics
        self._diagnostics = None
        return diagnostics

    def to_document(self) -> dict[str, JsonValue]:
        """Export explicit code references/configuration without compiling or reading data."""
        from mivern_forge.pipeline.declarations import export_pipeline

        return export_pipeline(self)

    def _compile(
        self,
        inventory: SourceInventory,
        *,
        profile: ComputeProfile | None = None,
        diagnostics: RunDiagnostics | None = None,
    ) -> tuple[PipelineSpec, OperationRegistry]:
        from mivern_forge.pipeline.declarations import step_source
        from mivern_forge.pipeline.lowering import lower_steps

        steps = lower_steps(self.steps, inventory, diagnostics)
        spec, registry = self._compile_steps(
            steps, inventory, profile=profile, diagnostics=diagnostics
        )
        lowered = {step.name: step for step in steps}
        spec._compute = {
            step.name: ComputeSource(
                step.compute.request(),
                step_source(self, step, lowered[step.name], spec.steps[step.name].params),
                isinstance(getattr(step.operation, "__self__", None), TrainingAdapter),
                locked_image=step.compute.image
                if isinstance(step.compute.image, LockedImage)
                else None,
            )
            for step in self.steps
            if step.compute is not None
        }
        spec._max_failed_parts = {
            step.name: step.max_failed_parts
            for step in self.steps
            if step.max_failed_parts is not None
        }
        return spec, registry

    def _compile_steps(
        self,
        steps: Sequence[Step],
        inventory: SourceInventory,
        *,
        profile: ComputeProfile | None = None,
        diagnostics: RunDiagnostics | None = None,
    ) -> tuple[PipelineSpec, OperationRegistry]:
        """Compile steps whose inputs are only artifacts, step outputs and plain values."""
        if not steps or len({step.name for step in steps}) != len(steps):
            raise ValueError("A pipeline requires uniquely named steps")
        if any(not re.fullmatch(r"[A-Za-z][A-Za-z0-9_.-]*", step.name) for step in steps):
            raise ValueError("Invalid pipeline step name")
        members = set(steps)
        registry = (
            self.registry.copy()
            if self.registry is not None
            else OperationRegistry(ContractRegistry())
        )
        values.register_value_contracts(registry.contracts)
        operations: dict[Step, Operation] = {}
        siblings: list[SiblingImports] = []
        pending = list(steps)
        while pending:
            progressed = False
            for step in tuple(pending):
                dependencies = set(step.needs)
                dependencies.update(
                    value.step
                    for value in (*step.inputs.values(), *step.each.values())
                    if isinstance(value, StepOutput)
                )
                if not dependencies <= members:
                    raise ValueError(f"Step {step.name} depends on a step outside the pipeline")
                if not dependencies <= operations.keys():
                    continue
                if isinstance(step.operation, Operation):
                    if step.limits is not None:
                        raise ValueError("Limits apply only to callable steps")
                    operation = step.operation
                    try:
                        registered = registry.require(operation.name)
                    except ValueError:
                        registry.register(operation)
                    else:
                        if registered.identity() != operation.identity():
                            raise ValueError("Conflicting registered operation identities")
                else:
                    kinds: dict[str, ValueKind] = {}
                    linked = {name: v for name, v in step.each.items() if _reads_parts(v)}
                    for name, value in (*step.inputs.items(), *linked.items()):
                        port: Port | ArtifactRef
                        if isinstance(value, StepOutput):
                            producer = operations[value.step]
                            if value.port not in producer.outputs:
                                raise ValueError(f"Unknown output port: {value.port}")
                            port = producer.outputs[value.port]
                        elif isinstance(value, ArtifactRef):
                            port = value
                        else:
                            continue
                        for kind, known in PORTS.items():
                            if (port.kind, port.contract) == (known.kind, known.contract):
                                kinds[name] = kind
                                break
                        else:
                            raise ValueError("Callable input requires a supported value codec")
                    for name, value in step.each.items():
                        if isinstance(value, StepOutput) and name not in linked:
                            _check_list_output(step, value, operations[value.step])
                    in_image = step.compute is not None and (
                        step.compute.image is not None or profile is not None
                    )
                    operation = _call_operation(
                        step,
                        kinds,
                        self.base_dir,
                        inventory,
                        in_image=in_image,
                        diagnostics=diagnostics,
                    )
                    if operation.trace is not None and (current := operation.trace.siblings):
                        for other in siblings:
                            current.check_other_step(other)
                        siblings.append(current)
                    registry.register(operation)
                operations[step] = operation
                pending.remove(step)
                progressed = True
            if not progressed:
                raise ValueError("Pipeline has a dependency cycle")
        specifications: dict[str, StepSpec] = {}
        for step in steps:
            references: dict[str, str | ArtifactRef] = {}
            literal: dict[str, JsonValue] = {}
            hints = (
                {}
                if isinstance(step.operation, Operation)
                else function_hints(step.operation).found
            )
            for name, value in step.inputs.items():
                if isinstance(value, StepOutput):
                    references[name] = f"step://{value.step.name}/{value.port}"
                elif isinstance(value, ArtifactRef):
                    references[name] = value
                else:
                    annotation = hints.get(name, object)
                    try:
                        literal[name] = _json_argument(value, annotation, name)
                    except Exception as error:
                        if diagnostics is not None:
                            diagnostics.fail(
                                error, StepFailure(step.name, input=name, annotation=annotation)
                            )
                        raise
            each: dict[str, str | list[JsonValue]] = {}
            for name, value in step.each.items():
                if isinstance(value, StepOutput):
                    each[name] = f"step://{value.step.name}/{value.port}"
                    continue
                try:
                    each[name] = _each_values(step, hints.get(name, object), value)
                except Exception as error:
                    if diagnostics is not None:
                        diagnostics.fail(error, StepFailure(step.name, input=name))
                    raise
            if isinstance(step.operation, Operation):
                if literal:
                    raise ValueError("Registered operations take literal values through params")
                parameters = copy.deepcopy(dict(step.params))
            else:
                parameters = {"arguments": literal}
            specifications[step.name] = StepSpec(
                operation=operations[step].name,
                params=parameters,
                inputs=references,
                needs=tuple(dependency.name for dependency in step.needs),
                cache=step.cache,
                each=each or None,
            )
        spec = PipelineSpec(
            apiVersion="mivern.pipeline/v1", kind="Pipeline", name=self.name, steps=specifications
        )
        return spec, registry

    def plan(
        self, workspace: str | Path = ".forge", *, profile: ComputeProfile | None = None
    ) -> CompiledPlan:
        """Plan locally or check a remote compute profile without starting any work."""
        plan, runner = self._compile_local_plan(workspace, profile=profile)
        if profile is not None:
            from mivern_forge.preview import preview_remote_paths

            plan, _ = preview_remote_paths(plan, runner)
        return plan

    def _compile_local_plan(
        self,
        workspace: str | Path,
        *,
        profile: ComputeProfile | None = None,
        inventory: SourceInventory | None = None,
    ) -> tuple[CompiledPlan, LocalRunner]:
        spec, registry = self._compile(
            inventory or SourceInventory(self.base_dir),
            profile=profile,
            diagnostics=self._take_diagnostics(),
        )
        runner = LocalRunner(workspace, registry)
        plan = compile_pipeline_spec(spec, self.base_dir, registry, runner.store, profile=profile)
        return plan, runner

    def preview_carry(
        self,
        carry: Mapping[str, str],
        *,
        workspace: str | Path = ".forge",
        profile: ComputeProfile | None = None,
    ) -> CarryPreview:
        """Preview carrying finished steps from the given runs in this workspace."""
        _, _, preview = self._plan_carry(workspace, carry, profile=profile)
        return preview

    def _plan_carry(
        self, workspace: str | Path, carry: Mapping[str, str], *, profile: ComputeProfile | None
    ) -> tuple[CompiledPlan, LocalRunner, CarryPreview]:
        inventory = SourceInventory(self.base_dir)
        plan, runner = self._compile_local_plan(workspace, profile=profile, inventory=inventory)
        if not runner.state.path.is_file():
            raise ValueError("No local pipeline state exists in this workspace")
        runner.state.read_snapshot(lambda db: db.execute("SELECT 1 FROM runs LIMIT 1").fetchone())
        preview = preview_carry(plan, runner.state, carry, open_store=runner.open_store)
        traces = {step.name: step.operation.trace for step in plan.steps}
        return plan, runner, self._describe_carry(preview, runner.state, inventory, traces)

    def _describe_carry(
        self,
        preview: CarryPreview,
        state: StateStore,
        inventory: SourceInventory,
        traces: Mapping[str, CodeTrace | None],
    ) -> CarryPreview:
        carried: list[tuple[str, str, CarriedStep | CarriedGroup]] = [
            (step.step, step.made_by_step, step) for step in preview.steps
        ]
        carried += [
            (item.step, item.step, group) for item in preview.parts for group in item.groups
        ]
        changed = [(step, item) for step, _, item in carried if item.changed]
        if not changed:
            return preview
        current = read_provenance(
            collect_provenance(
                {step: trace.files if (trace := traces[step]) else () for step, _ in changed},
                state.workspace,
                inventory,
                base_dir=self.base_dir,
                write_snapshot=False,
            )
        )
        origins = {
            run: read_provenance(state.run_details(run))
            for run in {item.run_id for _, item in changed}
        }

        def describe(
            step: str, before_step: str, item: CarriedStep | CarriedGroup
        ) -> dict[str, tuple[str, ...]]:
            if not item.changed:
                return {}
            changes = compare_provenance(
                origins[item.run_id],
                current,
                before_step=before_step,
                step=step,
                changed=item.changed,
                images=item.images,
            )
            details = {}
            for part in item.changed:
                lines, explained = provenance_lines(part, changes)
                details[part] = lines if explained else (*lines, *item.change_details[part])
            return details

        steps = tuple(
            step.model_copy(update={"change_details": describe(step.step, step.made_by_step, step)})
            for step in preview.steps
        )
        parts = tuple(
            item.model_copy(
                update={
                    "groups": tuple(
                        group.model_copy(
                            update={"change_details": describe(item.step, item.step, group)}
                        )
                        for group in item.groups
                    )
                }
            )
            for item in preview.parts
        )
        return CarryPreview(steps=steps, parts=parts)

    def run(
        self,
        workspace: str | Path = ".forge",
        *,
        concurrency: int | None = None,
        run_id: str | None = None,
        resume: bool = False,
        profile: ComputeProfile | None = None,
        carry: Mapping[str, str] | None = None,
        confirm: str | None = None,
        reason: str | None = None,
        prune_work: bool = False,
    ) -> PipelineResult:
        """Run the pipeline.

        With a ``profile``, each step with a compute request runs at its provider, which costs
        money. A stopped Forge process leaves such a step running, and ``resume`` follows it again.
        To carry finished steps into a new run, pass their source run IDs, the code from
        ``preview_carry`` and a reason. A missing or stale code raises ``CarryNotConfirmed``.
        Resume an existing run with its run ID and the choice saved in its plan.

        With ``prune_work``, Forge deletes the working copy of each step of the run once it has
        checked the saved result. A step that did not succeed keeps its working copy.
        """
        if carry is None and (confirm is not None or reason is not None):
            raise ValueError("Confirmation and reason require a carry")
        return self._run_local(
            workspace,
            concurrency=concurrency,
            run_id=run_id,
            resume=resume,
            profile=profile,
            carry=None if carry is None else CarryRequest(carry, confirm, reason),
            prune_work=prune_work,
        )

    def retry(
        self,
        step: Step | str,
        workspace: str | Path = ".forge",
        *,
        concurrency: int | None = None,
        run_id: str | None = None,
        confirmed: bool = False,
        profile: ComputeProfile | None = None,
        checkpoint: str | None = None,
        part: int | None = None,
        prune_work: bool = False,
    ) -> PipelineResult:
        """Approve one more attempt of a step in an existing run, and resume the run.

        The step can be one that is not replay-safe. Forge verifies held results before
        reusing them, rejects unusable ones and raises ``ReplayRefused`` if another step
        needs approval. ``UnsettledStep`` means an earlier attempt ended without usable
        files or Forge cannot find its provider job. Restore the files or pass
        ``confirmed=True`` to repeat the work. A run that started with a ``profile`` needs
        one here too. The step resumes from its newest good checkpoint, or from
        ``checkpoint`` in its file location, and raises ``ValueError`` if that checkpoint
        or the retry request is invalid.

        ``part`` approves only the part at that position in the list of a step with ``each``.
        That part runs first, and the run then goes on. ``prune_work`` works as in ``run``.
        """
        name = step.name if isinstance(step, Step) else step
        return self._run_local(
            workspace,
            concurrency=concurrency,
            run_id=run_id,
            resume=True,
            retry=StepRetry(name, confirmed, checkpoint, part),
            profile=profile,
            prune_work=prune_work,
        )

    def _run_local(
        self,
        workspace: str | Path,
        *,
        concurrency: int | None,
        run_id: str | None,
        resume: bool,
        retry: StepRetry | None = None,
        profile: ComputeProfile | None = None,
        carry: CarryRequest | None = None,
        prune_work: bool = False,
    ) -> PipelineResult:
        step = _LOADING_STEP.get()
        if step is not None:
            raise RuntimeError(
                f"The file of step {step} runs a pipeline while a new process loads it. Put that "
                'call under if __name__ == "__main__":'
            )
        concurrency = validate_concurrency(self.concurrency if concurrency is None else concurrency)
        inventory = SourceInventory(self.base_dir)
        diagnostics = self._take_diagnostics()
        spec, registry = self._compile(inventory, profile=profile, diagnostics=diagnostics)

        def describe(plan: CompiledPlan) -> dict[str, JsonValue]:
            source = (spec._source or {}).get("pipeline")
            traces = {step.name: step.operation.trace for step in plan.steps}
            return collect_provenance(
                {name: trace.files if trace else () for name, trace in traces.items()},
                runner.workspace,
                inventory,
                base_dir=self.base_dir,
                pipeline_file=None if source is None else Path(source),
            )

        say = _say if diagnostics is None else diagnostics.log or _say
        runner = LocalRunner(
            workspace,
            registry,
            concurrency=concurrency,
            describe=describe,
            diagnostics=diagnostics,
            prune_work=say if prune_work else None,
        )
        completed: list[StepCompletion] = []

        try:
            status = runner.run_spec(
                spec,
                base_dir=self.base_dir,
                run_id=run_id,
                resume=resume,
                on_step_completed=completed.append,
                retry=retry,
                profile=profile,
                log=None if profile is None else say,
                carry=carry,
            )
        except CarryNotConfirmed as error:
            traces = {
                name: registry.require(spec.steps[name].operation).trace
                for name in (
                    *(item.step for item in error.preview.steps),
                    *(item.step for item in error.preview.parts),
                )
            }
            preview = self._describe_carry(error.preview, runner.state, inventory, traces)
            raise CarryNotConfirmed(error.summary, preview) from None
        # A reused result can be in another store than the one this run writes to. The status comes
        # from before the run let go of the workspace, so it names the store of these outputs.
        tasks = {task["name"]: task for task in status["tasks"]}
        parts = status.get("parts", {})

        def value(task: Mapping[str, Any], ref: ArtifactRef) -> ArtifactValue:
            if task["location_kind"] in (None, "local"):
                return ArtifactValue(ref, runner.open_store(task["store"]))
            fetch = partial(
                runner.fetch_output,
                *(status["run_id"], task["name"], ref, task["result_id"]),
                Location(task["location_kind"], task["store"]),
            )
            return ArtifactValue(ref, runner.store, fetch)

        def output(step: str, port: str, ref: ArtifactRef) -> ArtifactValue:
            own = value(tasks[step], ref)
            if step not in parts:
                return own
            made = (value(t, ArtifactRef.model_validate(t["outputs"][port])) for t in parts[step])
            return PartsValue(own.ref, own.store, own.fetch, tuple(made))

        outputs = {
            step.step: StepResult(
                {port: output(step.step, port, ref) for port, ref in step.outputs.items()}
            )
            for step in completed
        }
        return PipelineResult(status["run_id"], status["plan_key"], status["status"], outputs)
