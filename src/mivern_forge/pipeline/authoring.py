"""Python callables and adapter methods compiled into the existing artifact engine."""

from __future__ import annotations

import copy
import inspect
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, get_type_hints

from pydantic import BaseModel, Field, JsonValue, TypeAdapter

from mivern_forge.adapters import base as adapter_code
from mivern_forge.adapters.base import Adapter, CallBinding, task_context
from mivern_forge.datasets import contracts as dataset_contracts
from mivern_forge.datasets import table as dataset_table
from mivern_forge.datasets.table import DatasetInput
from mivern_forge.pipeline import callables as callable_code
from mivern_forge.pipeline import files, values
from mivern_forge.pipeline.artifacts import (
    ArtifactDraft,
    ArtifactRef,
    ContractRegistry,
    Record,
    canonical_bytes,
    digest,
)
from mivern_forge.pipeline.callables import code_fingerprint, verify_loaded_sources
from mivern_forge.pipeline.files import ArtifactLimits, DirectoryExport, FileExport
from mivern_forge.pipeline.operations import (
    BoundParameters,
    Operation,
    OperationRegistry,
    Port,
    TaskContext,
    code_identity,
    environment_identity,
)
from mivern_forge.pipeline.planning import (
    CompiledPlan,
    PipelineSpec,
    StepSpec,
    compile_pipeline_spec,
)
from mivern_forge.pipeline.runner import LocalRunner
from mivern_forge.pipeline.storage import FileArtifactStore
from mivern_forge.pipeline.values import (
    LIMITED_KINDS,
    PORTS,
    ValueKind,
    dump_value,
    json_value,
    load_value,
    output_kind,
    value_kind,
)
from mivern_forge.pipeline.verification import StepCompletion

if TYPE_CHECKING:
    from mivern_forge.adapters.execution import ExecutionAdapter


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
    _loaded_paths: tuple[Path, ...] = field(init=False, repr=False, default=())
    _loaded_identity: str = field(init=False, repr=False, default="")
    _dataset_checks: dict[str, str] = field(init=False, repr=False, default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.operation, Operation):
            self._loaded_paths = _source_paths(self.operation, self.code_dependencies)
            self._loaded_identity = code_identity(*self._loaded_paths)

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


class _Arguments(Record):
    arguments: dict[str, JsonValue] = Field(default_factory=dict)


def _source_paths(
    function: Callable[..., object], dependencies: Sequence[Path]
) -> tuple[Path, ...]:
    source = inspect.getsourcefile(function)
    if source is None:
        raise ValueError("Step functions must have an inspectable Python source file")
    paths = [
        Path(__file__),
        Path(values.__file__),
        Path(files.__file__),
        Path(adapter_code.__file__),
        Path(callable_code.__file__),
        Path(dataset_contracts.__file__),
        Path(dataset_table.__file__),
        Path(__file__).with_name("bindings.py"),
        Path(__file__).with_name("lowering.py"),
        Path(__file__).with_name("dataset_operations.py"),
        Path(adapter_code.__file__).parent / "training" / "request.py",
        Path(source),
    ]
    owner = getattr(function, "__self__", None)
    if owner is not None:
        try:
            owner_source = inspect.getsourcefile(type(owner))
        except TypeError:
            owner_source = (
                inspect.getsourcefile(owner.configuration) if isinstance(owner, Adapter) else None
            )
        if owner_source is None:
            raise ValueError("Adapter classes must have an inspectable Python source file")
        paths.append(Path(owner_source))
        for parent in type(owner).__mro__[1:]:
            try:
                parent_source = inspect.getsourcefile(parent)
            except TypeError:
                continue
            if parent_source is not None:
                paths.append(Path(parent_source))
    paths.extend(dependencies)
    return tuple(dict.fromkeys(path.resolve() for path in paths))


def _call_state(function: Callable[..., object]) -> dict[str, JsonValue]:
    target = getattr(function, "__func__", function)
    if not inspect.isfunction(target):
        raise ValueError("Use a Python function or an adapter's bound method")
    closure = {
        name: {"class": value.__qualname__}
        if name == "__class__" and isinstance(value, type)
        else value
        for name, value in inspect.getclosurevars(target).nonlocals.items()
    }
    hints = get_type_hints(function)
    defaults: dict[str, JsonValue] = {}
    for name, parameter in inspect.signature(function).parameters.items():
        if parameter.default is inspect.Parameter.empty:
            continue
        serialized = TypeAdapter(hints.get(name, Any)).dump_python(
            parameter.default, mode="json", warnings="error"
        )
        defaults[name] = {
            "value": json_value(serialized),
            "type": type(parameter.default).__module__ + "." + type(parameter.default).__qualname__,
        }
    owner = getattr(function, "__self__", None)
    configuration: object = {}
    if isinstance(owner, Adapter):
        configuration = owner.configuration()
    elif owner is not None:
        configuration = vars(owner)
    result = json_value(
        {
            "function": target.__qualname__,
            "implementation": code_fingerprint(function),
            "defaults": defaults,
            "closure": closure,
            "configuration": configuration,
        }
    )
    if not isinstance(result, dict):
        raise ValueError("Invalid callable state")
    return result


def _typed_argument(value: object, annotation: object) -> object:
    if annotation is DatasetInput and not isinstance(value, DatasetInput):
        return _dataset_input(value)
    if isinstance(value, DatasetInput) and value_kind(annotation) == "dataframe":
        return value.to_pandas()
    if annotation is Path and isinstance(value, (FileExport, DirectoryExport)):
        return value.path
    if annotation in (inspect.Signature.empty, Any, object):
        return value
    if value_kind(annotation) != "json":
        if not isinstance(annotation, type) or not isinstance(value, annotation):
            raise ValueError("An artifact value does not match its function annotation")
        return value
    return TypeAdapter(annotation).validate_python(value)


def _dataset_input(value: object) -> DatasetInput:
    if isinstance(value, DatasetInput):
        return value
    import pandas as pd

    if not isinstance(value, pd.DataFrame):
        raise ValueError("Dataset bindings require a table or DataFrame artifact")
    return DatasetInput.from_dataframe(value)


def _json_argument(value: object, annotation: object) -> JsonValue:
    typed = _typed_argument(value, annotation)
    if annotation not in (inspect.Signature.empty, Any, object):
        serializer: TypeAdapter[object] = TypeAdapter(annotation)
        typed = serializer.dump_python(typed, mode="json", warnings="error")
    return json_value(typed)


def _call_operation(step: Step, input_kinds: Mapping[str, ValueKind]) -> Operation:
    function = step.operation
    if isinstance(function, Operation):
        raise ValueError("Expected a callable")
    if step.params:
        raise ValueError("Callable steps take arguments through inputs, not params")
    signature = inspect.signature(function)
    if any(
        parameter.kind
        in (parameter.POSITIONAL_ONLY, parameter.VAR_POSITIONAL, parameter.VAR_KEYWORD)
        for parameter in signature.parameters.values()
    ):
        raise ValueError("Step functions require explicit keyword-compatible parameters")
    hints = get_type_hints(function)
    result_kind = output_kind(hints.get("return", inspect.Signature.empty))
    limits = step.limits
    if limits is not None and not isinstance(limits, ArtifactLimits):
        raise ValueError("limits must be an ArtifactLimits value")
    if limits is not None and result_kind not in LIMITED_KINDS:
        raise ValueError(
            f"Step {step.name} sets limits, which apply only to file, directory and model outputs"
        )
    auxiliary = set(step._dataset_checks.values())
    signature.bind(**{name: value for name, value in step.inputs.items() if name not in auxiliary})
    paths = _source_paths(function, step.code_dependencies)
    if paths != step._loaded_paths or code_identity(*paths) != step._loaded_identity:
        raise ValueError("Python source changed since constructing the step; reload it")
    verify_loaded_sources(function, paths)
    code = code_identity(*paths)
    state = _call_state(function)
    owner = getattr(function, "__self__", None)
    adapter = owner if isinstance(owner, Adapter) else None
    replay_safe = step.replay_safe or (adapter.replay_safe if adapter is not None else False)
    if type(step.replay_safe) is not bool or type(replay_safe) is not bool:
        raise ValueError("replay_safe must be a boolean")
    policy: dict[str, JsonValue] = {"replay_safe": replay_safe}
    packages = (*step.packages, *(adapter.packages if adapter is not None else ()))
    if result_kind == "dataframe" or "dataframe" in input_kinds.values():
        packages = (*packages, "pandas", "pyarrow")
    if result_kind == "table" or "table" in input_kinds.values():
        packages = (*packages, "pyarrow")
    environment = environment_identity("mivern-forge", "pydantic", *packages)

    def resolve_call(raw: BaseModel, base_dir: Path) -> CallBinding:
        arguments = _Arguments.model_validate(raw.model_dump()).arguments
        if _call_state(function) != state or code_identity(*paths) != code:
            raise ValueError("Callable implementation/configuration changed after compilation")
        verify_loaded_sources(function, paths)
        checked: dict[str, JsonValue] = {}
        for name, value in arguments.items():
            checked[name] = _json_argument(value, hints.get(name, object))
        binding = (
            adapter.bind(function.__name__, checked, base_dir)
            if adapter is not None
            else CallBinding(checked, checked)
        )
        json_value(binding.semantic)
        return binding

    # One operation per named step avoids sharing closures bound to different adapter instances.
    name = "python." + digest(step.name)[:24] + "@1"
    declaring_base: list[Path] = []

    def bind_at_base(raw: BaseModel, base_dir: Path) -> BoundParameters:
        if not declaring_base:
            declaring_base.append(base_dir)
        elif declaring_base[0] != base_dir:
            raise ValueError("A compiled callable cannot change its declaring directory")
        binding = resolve_call(raw, base_dir)
        return BoundParameters(
            _Arguments.model_validate(raw.model_dump()),
            {"binding": binding.semantic, "callable": state, "policy": policy},
        )

    def execute(context: TaskContext, raw: BaseModel) -> dict[str, ArtifactDraft]:
        binding = resolve_call(raw, declaring_base[0])
        if {
            "binding": binding.semantic,
            "callable": state,
            "policy": policy,
        } != context.semantic_parameters:
            raise ValueError("Callable resource bindings changed after planning")
        kwargs: dict[str, object] = {
            name: _typed_argument(value, hints.get(name, object))
            for name, value in binding.arguments.items()
        }
        evidence: dict[str, JsonValue] = {}
        for port, kind in input_kinds.items():
            if port in auxiliary:
                continue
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
            annotation = hints.get(port, object)
            if kind == "json" and annotation not in (object, Any, inspect.Signature.empty):
                kwargs[port] = TypeAdapter(annotation).validate_json(canonical_bytes(loaded))
            else:
                kwargs[port] = _typed_argument(loaded, annotation)
        with task_context(context, binding):
            returned = function(**kwargs)
        annotation = hints.get("return", object)
        returned = (
            _json_argument(returned, annotation)
            if result_kind == "json"
            else _typed_argument(returned, annotation)
        )
        draft = dump_value(
            returned, result_kind, context.workdir / "result", context.workdir, limits
        )
        if evidence:
            draft = draft.model_copy(
                update={
                    "provenance": {**draft.provenance, "mivern.forge.input_checks/v1": evidence}
                }
            )
        return {"result": draft}

    return Operation(
        name=name,
        parameters=_Arguments,
        bind=bind_at_base,
        execute=execute,
        inputs={name: PORTS[kind] for name, kind in input_kinds.items()},
        outputs={"result": PORTS[result_kind]},
        code_sha256=code,
        environment_sha256=environment,
        replay_safe=replay_safe,
        default_cache=adapter.cache if adapter is not None else "never",
        source_paths=paths,
    )


@dataclass(frozen=True)
class ArtifactValue:
    ref: ArtifactRef
    store: FileArtifactStore

    @property
    def path(self) -> Path:
        return self.store.read(self.ref)[0]

    @property
    def value(self) -> object:
        for kind, port in PORTS.items():
            if (self.ref.kind, self.ref.contract) == (port.kind, port.contract):
                return load_value(self.path, kind)
        raise ValueError("Use path/ref for an application-owned artifact contract")


@dataclass(frozen=True)
class RemoteArtifactValue:
    """Remote verification yields a reference, never a laptop view of a mounted path."""

    ref: ArtifactRef

    @property
    def path(self) -> Path:
        raise ValueError("Remote artifacts require executor-side access or an explicit transfer")

    @property
    def value(self) -> object:
        raise ValueError("Remote artifacts require executor-side access or an explicit transfer")


@dataclass(frozen=True)
class StepResult:
    outputs: Mapping[str, ArtifactValue | RemoteArtifactValue]

    def _only(self) -> ArtifactValue | RemoteArtifactValue:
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


class Pipeline:
    def __init__(
        self,
        name: str,
        steps: Sequence[Step],
        *,
        base_dir: str | Path | None = None,
        executor: ExecutionAdapter | None = None,
        registry: OperationRegistry | None = None,
        document: Mapping[str, JsonValue] | None = None,
    ) -> None:
        self.name = name
        self.steps = tuple(steps)
        self.base_dir = Path(base_dir or Path.cwd()).resolve()
        self.executor = executor
        self.registry = registry
        self.document = copy.deepcopy(dict(document)) if document is not None else None
        self._execution_overridden = False

    def to_document(self) -> dict[str, JsonValue]:
        """Export explicit code references/configuration without compiling or reading data."""
        from mivern_forge.pipeline.declarations import export_pipeline

        return export_pipeline(self)

    def _compile(self) -> tuple[PipelineSpec, OperationRegistry]:
        from mivern_forge.pipeline.lowering import lower_steps

        steps = lower_steps(self.steps)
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
        pending = list(steps)
        while pending:
            progressed = False
            for step in tuple(pending):
                dependencies = set(step.needs)
                dependencies.update(
                    value.step for value in step.inputs.values() if isinstance(value, StepOutput)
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
                    for name, value in step.inputs.items():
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
                    operation = _call_operation(step, kinds)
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
            hints = {} if isinstance(step.operation, Operation) else get_type_hints(step.operation)
            for name, value in step.inputs.items():
                if isinstance(value, StepOutput):
                    references[name] = f"step://{value.step.name}/{value.port}"
                elif isinstance(value, ArtifactRef):
                    references[name] = value
                else:
                    literal[name] = _json_argument(value, hints.get(name, object))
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
            )
        return PipelineSpec(
            apiVersion="mivern.pipeline/v1", kind="Pipeline", name=self.name, steps=specifications
        ), registry

    def plan(self, workspace: str | Path = ".forge") -> CompiledPlan:
        if self.executor is not None:
            return self.executor.plan(self, workspace=workspace)
        return self._plan_local(workspace)

    def _plan_local(self, workspace: str | Path = ".forge") -> CompiledPlan:
        plan, _ = self._compile_local_plan(workspace)
        return plan

    def _compile_local_plan(self, workspace: str | Path) -> tuple[CompiledPlan, LocalRunner]:
        spec, registry = self._compile()
        runner = LocalRunner(workspace, registry)
        plan = compile_pipeline_spec(spec, self.base_dir, registry, runner.store)
        return plan, runner

    def run(
        self,
        workspace: str | Path = ".forge",
        *,
        executor: ExecutionAdapter | None = None,
        run_id: str | None = None,
        resume: bool = False,
    ) -> PipelineResult:
        from mivern_forge.adapters.execution import LocalExecutor

        selected = executor or self.executor or LocalExecutor()
        return selected.run(self, workspace=workspace, run_id=run_id, resume=resume)

    def _run_local(
        self, workspace: str | Path, *, concurrency: int, run_id: str | None, resume: bool
    ) -> PipelineResult:
        from mivern_forge.pipeline.provenance import collect_provenance

        spec, registry = self._compile()

        def describe(plan: CompiledPlan) -> dict[str, JsonValue]:
            source = (spec._source or {}).get("pipeline")
            return collect_provenance(
                {step.name: step.operation.source_paths for step in plan.steps},
                runner.workspace,
                base_dir=self.base_dir,
                pipeline_file=None if source is None else Path(source),
            )

        runner = LocalRunner(workspace, registry, concurrency=concurrency, describe=describe)
        completed: list[StepCompletion] = []

        status = runner.run_spec(
            spec,
            base_dir=self.base_dir,
            run_id=run_id,
            resume=resume,
            on_step_completed=completed.append,
        )
        # A reused result can be in another store than the one this run writes to. The status comes
        # from before the run let go of the workspace, so it names the store of these outputs.
        stores = {task["name"]: runner.open_store(task["store"]) for task in status["tasks"]}
        outputs = {}
        for step in completed:
            store = stores[step.step]
            outputs[step.step] = StepResult(
                {port: ArtifactValue(ref, store) for port, ref in step.outputs.items()}
            )
        return PipelineResult(status["run_id"], status["plan_key"], status["status"], outputs)
