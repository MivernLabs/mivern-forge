"""Explicit YAML authoring for standalone Forge pipelines.

Python references import trusted user code. Loading constructs adapters and the
graph; operation bodies run only through ``Pipeline.run``.
"""

from __future__ import annotations

import hashlib
import importlib
import importlib.abc
import importlib.machinery
import importlib.util
import json
import re
import sys
import threading
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from types import CodeType, ModuleType
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, JsonValue, field_validator, model_validator
from yaml.nodes import MappingNode

from mivern_forge.adapters.base import TrainingAdapter
from mivern_forge.adapters.execution import ExecutionAdapter, LocalExecutor
from mivern_forge.adapters.training.request import TrainingRequest
from mivern_forge.compute.records import Compute
from mivern_forge.datasets.contracts import DatasetRequirement
from mivern_forge.execution.modal_profile import ModalProfile
from mivern_forge.pipeline.artifacts import NAME, ArtifactRef
from mivern_forge.pipeline.authoring import Pipeline, Step
from mivern_forge.pipeline.bindings import DatasetBinding, DatasetMetadata, Preparation, Resolve
from mivern_forge.pipeline.files import ArtifactLimits
from mivern_forge.pipeline.identity_code import DECLARED_MODULES
from mivern_forge.pipeline.identity_environment import USER_MODULE, SourceInventory
from mivern_forge.pipeline.operations import Operation, OperationRegistry
from mivern_forge.pipeline.planning import PipelineSpec, step_reference

_IMPORT_LOCK = threading.RLock()


class _SourceLoader(importlib.machinery.SourceFileLoader):
    def __init__(
        self, name: str, path: Path, content: bytes, declared: dict[str, ModuleType]
    ) -> None:
        super().__init__(name, str(path))
        self.content = content
        self.declared = declared

    def get_code(self, fullname: str) -> CodeType:
        # Run the source as it is now, including same-size edits within one filesystem
        # timestamp tick. Never execute a cached .pyc here.
        return compile(self.content, self.path, "exec", dont_inherit=True)

    def exec_module(self, module: ModuleType) -> None:
        setattr(module, DECLARED_MODULES, self.declared)
        super().exec_module(module)


class _DeclaredSourceFinder(importlib.abc.MetaPathFinder):
    def __init__(
        self,
        sources: Mapping[str, Path],
        content: Mapping[Path, bytes],
        declared: dict[str, ModuleType],
    ) -> None:
        self.sources = sources
        self.content = content
        self.declared = declared

    def find_spec(
        self,
        fullname: str,
        path: Sequence[str] | None = None,
        target: ModuleType | None = None,
    ) -> importlib.machinery.ModuleSpec | None:
        source = self.sources.get(fullname)
        if source is None:
            return None
        return importlib.util.spec_from_file_location(
            fullname,
            source,
            loader=_SourceLoader(fullname, source, self.content[source], self.declared),
        )


def _declared_modules(
    dependencies: Sequence[Path], source_dir: Path, base_dir: Path
) -> dict[str, Path]:
    modules: dict[str, Path] = {}
    for dependency in dependencies:
        if dependency.suffix != ".py":
            continue
        for directory in dict.fromkeys((source_dir, base_dir)):
            try:
                relative = dependency.relative_to(directory).with_suffix("")
            except ValueError:
                continue
            parts = relative.parts
            if parts[-1] == "__init__":
                parts = parts[:-1]
            if not parts or any(not item.isidentifier() for item in parts):
                continue
            name = ".".join(parts)
            previous = modules.get(name)
            if previous is not None and previous != dependency:
                raise ValueError(f"Conflicting declared helper modules: {name}")
            modules[name] = dependency
    return modules


def _import_source(path: Path, base_dir: Path, dependencies: Sequence[Path]) -> ModuleType:
    content = {source: source.read_bytes() for source in dict.fromkeys((path, *dependencies))}
    declared: dict[str, ModuleType] = {}
    identity = hashlib.sha256(str(path).encode() + content[path]).hexdigest()
    module_name = USER_MODULE + identity
    loader = _SourceLoader(module_name, path, content[path], declared)
    spec = importlib.util.spec_from_file_location(module_name, path, loader=loader)
    if spec is None:
        raise ValueError(f"Cannot import Python source: {path}")
    module = importlib.util.module_from_spec(spec)
    sources = _declared_modules(dependencies, path.parent, base_dir)
    with _IMPORT_LOCK:
        original_path = sys.path.copy()
        original_finders = sys.meta_path.copy()
        previous_module = sys.modules.get(module_name)
        scoped_names: set[str] = set()
        for name in sources:
            parts = name.split(".")
            scoped_names.update(".".join(parts[:length]) for length in range(1, len(parts) + 1))
        # Parent packages must be isolated too: ``import package.helper`` keeps
        # the package object in user globals, and must retain its fresh helper.
        previous_helpers = {
            name: sys.modules.pop(name) for name in scoped_names if name in sys.modules
        }
        sys.modules[module_name] = module
        try:
            sys.path.insert(0, str(path.parent))
            sys.meta_path.insert(0, _DeclaredSourceFinder(sources, content, declared))
            loader.exec_module(module)
            for source, data in content.items():
                if source.read_bytes() != data:
                    raise ValueError(f"Declared code changed while importing; reload it: {source}")
        except BaseException:
            if previous_module is None:
                sys.modules.pop(module_name, None)
            else:
                sys.modules[module_name] = previous_module
            raise
        finally:
            for name in scoped_names & sys.modules.keys():
                declared[name] = sys.modules.pop(name)
            sys.modules.update(previous_helpers)
            sys.meta_path[:] = original_finders
            sys.path[:] = original_path
    return module


class _UniqueKeyLoader(yaml.SafeLoader):
    def construct_mapping(self, node: MappingNode, deep: bool = False) -> dict[object, object]:
        if not isinstance(node, MappingNode):
            raise ValueError("Expected a YAML mapping")
        self.flatten_mapping(node)
        result: dict[object, object] = {}
        for key_node, value_node in node.value:
            key = self.construct_object(key_node, deep=deep)
            try:
                if key in result:
                    raise ValueError(f"Duplicate YAML mapping key: {key!r}")
                result[key] = self.construct_object(value_node, deep=deep)
            except TypeError as error:
                raise ValueError("YAML mapping keys must be scalar values") from error
        return result


class _StrictSpec(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class _PythonSpec(_StrictSpec):
    python: str = Field(min_length=1)


class _AdapterSpec(_StrictSpec):
    type: Literal["pandas", "parquet", "sentence_transformers"] | None = None
    python: str | None = Field(default=None, min_length=1)
    config: dict[str, JsonValue] = Field(default_factory=dict)

    @model_validator(mode="after")
    def one_implementation(self) -> _AdapterSpec:
        if (self.type is None) == (self.python is None):
            raise ValueError("An adapter requires exactly one of type or python")
        return self


class _ExecutorSpec(_StrictSpec):
    type: Literal["local", "modal"] = "local"
    concurrency: int = Field(default=1, ge=1)
    python: str | None = Field(default=None, min_length=1)
    config: dict[str, JsonValue] = Field(default_factory=dict)
    profile: ModalProfile | None = None
    deadline: datetime | None = None

    @field_validator("profile", mode="before")
    @classmethod
    def profile_from_json(cls, value: object) -> object:
        if isinstance(value, dict):
            return ModalProfile.model_validate_json(json.dumps(value, allow_nan=False))
        return value

    @field_validator("deadline", mode="before")
    @classmethod
    def aware_deadline(cls, value: object) -> object:
        if isinstance(value, str):
            value = datetime.fromisoformat(value)
        if value is not None and (not isinstance(value, datetime) or value.utcoffset() is None):
            raise ValueError("Modal deadline requires an absolute timezone-aware timestamp")
        return value

    @model_validator(mode="after")
    def backend_configuration(self) -> _ExecutorSpec:
        if self.type == "local":
            if {"python", "config", "profile", "deadline"} & self.model_fields_set:
                raise ValueError("Local executor configuration supports only concurrency")
        elif "concurrency" in self.model_fields_set:
            raise ValueError("Modal executor does not accept local concurrency")
        elif self.profile is not None:
            if self.deadline is None or {"python", "config"} & self.model_fields_set:
                raise ValueError(
                    "Built-in Modal requires profile and deadline, without factory fields"
                )
        elif self.python is None or self.deadline is not None or "profile" in self.model_fields_set:
            raise ValueError(
                "Modal executor requires a profile and deadline or an explicit python factory"
            )
        return self

    def declaration(self) -> dict[str, JsonValue]:
        if self.type == "local":
            return {"type": "local", "concurrency": self.concurrency}
        if self.profile is None:
            return {"type": "modal", "python": self.python, "config": self.config}
        if self.deadline is None:
            raise ValueError("Built-in Modal requires an absolute deadline")
        return {
            "type": "modal",
            "profile": self.profile.model_dump(mode="json"),
            "deadline": self.deadline.isoformat(),
        }


class _CallSpec(_StrictSpec):
    operation: str | _PythonSpec
    inputs: dict[str, JsonValue] = Field(default_factory=dict)
    input_name: str = Field(default="dataset", min_length=1)
    cache: Literal["reuse", "never"] | None = None
    replay_safe: bool = False
    code_dependencies: list[str] = Field(default_factory=list)
    packages: list[str] = Field(default_factory=list)


class _ResolverSpec(_StrictSpec):
    python: str | None = Field(default=None, min_length=1)
    operation: str | _PythonSpec | None = None
    inputs: dict[str, JsonValue] = Field(default_factory=dict)
    input_name: str = Field(default="info", min_length=1)
    cache: Literal["reuse", "never"] | None = None
    replay_safe: bool = False
    code_dependencies: list[str] = Field(default_factory=list)
    packages: list[str] = Field(default_factory=list)

    @model_validator(mode="after")
    def one_implementation(self) -> _ResolverSpec:
        if (self.python is None) == (self.operation is None):
            raise ValueError("A field resolver requires exactly one of python or operation")
        return self


class _FieldsSpec(_StrictSpec):
    resolve: _ResolverSpec


class _DatasetSpec(_StrictSpec):
    source: JsonValue = Field(alias="from")
    fields: dict[str, str] | str | _FieldsSpec | None = None
    prepare: list[_CallSpec] = Field(default_factory=list)
    requirement: dict[str, JsonValue] | None = None


class _MetadataSpec(_StrictSpec):
    metadata_of: JsonValue


class _TrainingRequestSpec(_StrictSpec):
    dataset: JsonValue
    recipe: dict[str, JsonValue] = Field(default_factory=dict)


class _StepSpec(_StrictSpec):
    operation: str | _PythonSpec
    inputs: dict[str, JsonValue] = Field(default_factory=dict)
    needs: list[str] = Field(default_factory=list)
    params: dict[str, JsonValue] | None = None
    replay_safe: bool = False
    cache: Literal["reuse", "never"] | None = None
    code_dependencies: list[str] = Field(default_factory=list)
    packages: list[str] = Field(default_factory=list)
    # Omitted when unset, so documents without them keep their digest and Modal run ID.
    limits: ArtifactLimits | None = Field(default=None, exclude_if=lambda value: value is None)
    compute: Compute | None = Field(default=None, exclude_if=lambda value: value is None)


class _PipelineSpec(_StrictSpec):
    apiVersion: Literal["mivern.forge/v1"]
    kind: Literal["Pipeline"]
    name: str = Field(min_length=1)
    adapters: dict[str, _AdapterSpec] = Field(default_factory=dict)
    registry: str | None = None
    executor: _ExecutorSpec = Field(default_factory=_ExecutorSpec)
    steps: dict[str, _StepSpec] = Field(min_length=1)

    @field_validator("steps", "adapters")
    @classmethod
    def valid_names(cls, values: dict[str, object]) -> dict[str, object]:
        if any(re.fullmatch(NAME, name) is None for name in values):
            raise ValueError("Step and adapter names must be valid Forge names")
        return values


class _PythonReferences:
    def __init__(
        self,
        base_dir: Path,
        dependencies: Sequence[Path],
        *,
        admit_python: Callable[[str], None] | None = None,
        admit_dependency: Callable[[Path], None] | None = None,
    ) -> None:
        self.base_dir = base_dir
        self.dependencies = dependencies
        self.modules: dict[Path, ModuleType] = {}
        self.admit_python = admit_python
        if admit_dependency is not None:
            for dependency in dependencies:
                admit_dependency(dependency)

    def load(self, reference: str) -> object:
        if self.admit_python is not None:
            self.admit_python(reference)
        target, separator, attribute = reference.rpartition(":")
        if not separator or not target or not attribute:
            raise ValueError(f"Expected an explicit Python module:attribute reference: {reference}")
        attributes = attribute.split(".")
        if any(not item.isidentifier() or item.startswith("_") for item in attributes):
            raise ValueError(f"Python reference must select public attributes: {reference}")
        try:
            if target.endswith(".py"):
                path = (self.base_dir / target).resolve()
                if path not in self.modules:
                    self.modules[path] = _import_source(path, self.base_dir, self.dependencies)
                module = self.modules[path]
            else:
                if "/" in target or "\\" in target:
                    raise ValueError(f"Local Python references must name a .py file: {reference}")
                with _IMPORT_LOCK:
                    module = importlib.import_module(target)
            value: object = module
            for name in attributes:
                value = getattr(value, name)
            return value
        except (ImportError, AttributeError) as error:
            raise ValueError(f"Cannot resolve Python reference {reference}: {error}") from error


def _require_callable(value: object, description: str) -> Callable[..., object]:
    if not callable(value):
        raise ValueError(f"{description} must be callable")
    return value


def _load_adapters(
    specs: Mapping[str, _AdapterSpec], references: _PythonReferences
) -> dict[str, object]:
    builtin_references = {
        "pandas": "mivern_forge.adapters.datasets:PandasAdapter",
        "parquet": "mivern_forge.adapters.datasets.parquet:ParquetAdapter",
        "sentence_transformers": "mivern_forge.adapters.training:SentenceTransformersAdapter",
    }
    adapters: dict[str, object] = {}
    for name, spec in specs.items():
        reference = spec.python or builtin_references[spec.type or ""]
        factory = _require_callable(references.load(reference), f"Adapter {name}")
        try:
            adapters[name] = factory(**spec.config)
        except TypeError as error:
            raise ValueError(f"Invalid configuration for adapter {name}: {error}") from error
    return adapters


def _load_executor(spec: _ExecutorSpec, references: _PythonReferences) -> ExecutionAdapter:
    if spec.type == "local":
        return LocalExecutor(concurrency=spec.concurrency)
    if spec.profile is not None:
        from mivern_forge.adapters.execution.configured_modal import ConfiguredModalExecutor

        if spec.deadline is None:
            raise ValueError("Built-in Modal requires an absolute deadline")
        return ConfiguredModalExecutor(spec.profile, deadline=spec.deadline)
    from mivern_forge.adapters.execution.modal import ModalExecutor

    factory = _require_callable(references.load(spec.python or ""), "Modal executor factory")
    executor = factory(**spec.config)
    if not isinstance(executor, ModalExecutor):
        raise ValueError("A Modal executor factory must return a ModalExecutor")
    return executor


def _resolve_operation(
    spec: str | _PythonSpec,
    adapters: Mapping[str, object],
    registry: OperationRegistry | None,
    references: _PythonReferences,
) -> Callable[..., object] | Operation:
    if isinstance(spec, _PythonSpec):
        return _require_callable(references.load(spec.python), "Python operation")
    alias, separator, method = spec.rpartition(".")
    if separator and alias in adapters:
        if not method.isidentifier() or method.startswith("_"):
            raise ValueError(f"Adapter operation requires a public method: {spec}")
        try:
            operation = getattr(adapters[alias], method)
        except AttributeError as error:
            raise ValueError(f"Unknown adapter operation: {spec}") from error
        return _require_callable(operation, f"Adapter operation {spec}")
    if registry is not None:
        return registry.require(spec)
    raise ValueError(
        f"Unknown operation {spec!r}; declare an adapter, python reference or registry"
    )


@dataclass(frozen=True)
class _FinishedStep:
    """A step that is not in the document. Only its artifacts are known."""

    outputs: Mapping[str, ArtifactRef]


def _step_input(value: JsonValue, steps: Mapping[str, Step | _FinishedStep]) -> object:
    if not isinstance(value, str) or not value.startswith("step:"):
        return value
    name, output = step_reference(value)
    if name not in steps:
        raise ValueError(f"Unknown input step: {name}")
    try:
        return steps[name].outputs[output]
    except KeyError as error:
        raise ValueError(f"Unknown step output: {value}") from error


class _InputReferences:
    """Interpret explicit input declarations, leaving ordinary JSON objects alone."""

    def __init__(
        self,
        steps: Mapping[str, Step | _FinishedStep],
        adapters: Mapping[str, object],
        registry: OperationRegistry | None,
        references: _PythonReferences,
    ) -> None:
        self.steps = steps
        self.adapters = adapters
        self.registry = registry
        self.references = references

    def resolve(self, value: JsonValue, *, dataset: bool = False) -> object:
        if isinstance(value, dict):
            if set(value) == {"artifact"}:
                return ArtifactRef.model_validate(value["artifact"])
            if set(value) == {"metadata_of"}:
                spec = _MetadataSpec.model_validate(value)
                return DatasetMetadata(self.resolve(spec.metadata_of, dataset=True))
            is_binding = "from" in value and (
                dataset or bool({"fields", "prepare", "requirement"} & value.keys())
            )
            if is_binding:
                return self.dataset(_DatasetSpec.model_validate(value))
            if (
                dataset
                and {"artifact_id", "manifest_sha256", "kind", "contract", "path"} <= value.keys()
            ):
                return ArtifactRef.model_validate(value)
        return _step_input(value, self.steps)

    def _callable(self, spec: str | _PythonSpec) -> Callable[..., object]:
        operation = _resolve_operation(spec, self.adapters, self.registry, self.references)
        if isinstance(operation, Operation):
            raise ValueError("Dataset preparation and resolvers require callable operations")
        return operation

    def _inputs(self, inputs: Mapping[str, JsonValue]) -> dict[str, object]:
        return {name: self.resolve(value) for name, value in inputs.items()}

    def _paths(self, paths: Sequence[str]) -> tuple[Path, ...]:
        return tuple((self.references.base_dir / item).resolve() for item in paths)

    def dataset(self, spec: _DatasetSpec) -> DatasetBinding:
        fields: object = spec.fields
        if isinstance(spec.fields, _FieldsSpec):
            resolver = spec.fields.resolve
            operation = resolver.operation or _PythonSpec(python=resolver.python or "")
            fields = Resolve(
                self._callable(operation),
                inputs=self._inputs(resolver.inputs),
                input_name=resolver.input_name,
                code_dependencies=self._paths(resolver.code_dependencies),
                packages=tuple(resolver.packages),
                cache=resolver.cache,
                replay_safe=resolver.replay_safe,
            )
        elif isinstance(spec.fields, str):
            if not spec.fields.startswith("step:"):
                raise ValueError("Dataset fields must be a mapping, resolver or step reference")
            fields = _step_input(spec.fields, self.steps)
        requirement = (
            DatasetRequirement.model_validate_json(json.dumps(spec.requirement), strict=True)
            if spec.requirement is not None
            else None
        )
        preparation = tuple(
            Preparation(
                self._callable(item.operation),
                inputs=self._inputs(item.inputs),
                input_name=item.input_name,
                code_dependencies=self._paths(item.code_dependencies),
                packages=tuple(item.packages),
                cache=item.cache,
                replay_safe=item.replay_safe,
            )
            for item in spec.prepare
        )
        return DatasetBinding(
            source=self.resolve(spec.source, dataset=True),
            fields=fields,
            prepare=preparation,
            requirement=requirement,
        )

    def training(self, value: JsonValue) -> TrainingRequest:
        spec = _TrainingRequestSpec.model_validate(value)
        return TrainingRequest(dataset=self.resolve(spec.dataset, dataset=True), recipe=spec.recipe)


def _nested_code_dependencies(value: JsonValue, *, training_request: bool = False) -> list[str]:
    """Find dependencies only in reserved dataset-binding declarations."""
    if not isinstance(value, dict):
        return []
    if set(value) == {"metadata_of"}:
        return _nested_code_dependencies(value["metadata_of"])
    if training_request and "dataset" in value and set(value) <= {"dataset", "recipe"}:
        return _nested_code_dependencies(value["dataset"])
    if "from" not in value or not ({"fields", "prepare", "requirement"} & value.keys()):
        return []
    spec = _DatasetSpec.model_validate(value)
    dependencies: list[str] = []
    for preparation in spec.prepare:
        dependencies.extend(preparation.code_dependencies)
        for nested in preparation.inputs.values():
            dependencies.extend(_nested_code_dependencies(nested))
    if isinstance(spec.fields, _FieldsSpec):
        resolver = spec.fields.resolve
        dependencies.extend(resolver.code_dependencies)
        for nested in resolver.inputs.values():
            dependencies.extend(_nested_code_dependencies(nested))
    return dependencies


class _DocumentPipeline(Pipeline):
    _source: Mapping[str, str] | None = None

    def _compile(self, inventory: SourceInventory) -> tuple[PipelineSpec, OperationRegistry]:
        spec, registry = super()._compile(inventory)
        spec._source = self._source
        return spec, registry


def load_pipeline(path: str | Path) -> Pipeline:
    """Load ``mivern.forge/v1`` YAML, resolving explicit Python code beside it.

    This schema is separate from legacy ``mivern.pipeline/v1`` specifications.
    Installed modules are imported only when explicitly named; no discovery or
    dependency installation occurs. Local modules should import sibling helpers
    at module scope. Declared Python ``code_dependencies`` imported there use
    fresh source bytes; undeclared imports retain normal Python caching.
    """
    path = Path(path).resolve()
    try:
        raw: object = yaml.load(path.read_text(encoding="utf-8"), Loader=_UniqueKeyLoader)
    except yaml.YAMLError as error:
        raise ValueError(f"Invalid Forge pipeline YAML: {error}") from error
    return load_pipeline_document(raw, base_dir=path.parent, _source={"pipeline": str(path)})


def load_pipeline_document(
    raw: object,
    *,
    base_dir: str | Path,
    execution_override: ExecutionAdapter | None = None,
    admit_python: Callable[[str], None] | None = None,
    admit_dependency: Callable[[Path], None] | None = None,
    _source: Mapping[str, str] | None = None,
    _finished: Mapping[str, Mapping[str, ArtifactRef]] | None = None,
) -> Pipeline:
    """Construct the same pipeline as YAML from an already parsed document.

    Local Python references and declared dependencies resolve against ``base_dir``.
    This does not read a YAML file or execute operations. Explicit references still
    import trusted application code and may construct declared adapters.
    """
    spec = _PipelineSpec.model_validate(raw)
    base_dir = Path(base_dir).resolve()
    document = {
        **spec.model_dump(mode="json"),
        "executor": spec.executor.declaration(),
    }
    if spec.executor.type == "modal" and execution_override is None:
        # Only the local submission/admission factory is imported here. Operation
        # code, helpers and data may exist exclusively in the reviewed worker image.
        executor = _load_executor(spec.executor, _PythonReferences(base_dir, ()))
        return Pipeline(spec.name, (), base_dir=base_dir, executor=executor, document=document)
    dependencies = tuple(
        dict.fromkeys(
            (base_dir / item).resolve()
            for step in spec.steps.values()
            for item in (
                *step.code_dependencies,
                *(
                    dependency
                    for port, value in step.inputs.items()
                    for dependency in _nested_code_dependencies(
                        value,
                        training_request=(
                            port == "request"
                            and isinstance(step.operation, str)
                            and step.operation.rpartition(".")[0] in spec.adapters
                            and step.operation.rpartition(".")[2] == "train"
                        ),
                    )
                ),
            )
        )
    )
    references = _PythonReferences(
        base_dir, dependencies, admit_python=admit_python, admit_dependency=admit_dependency
    )
    adapters = _load_adapters(spec.adapters, references)
    registry: OperationRegistry | None = None
    if spec.registry is not None:
        factory = _require_callable(references.load(spec.registry), "Registry factory")
        loaded_registry = factory()
        if not isinstance(loaded_registry, OperationRegistry):
            raise ValueError("Registry factory must return an OperationRegistry")
        registry = loaded_registry
    steps: dict[str, Step] = {}
    for name, step in spec.steps.items():
        operation = _resolve_operation(step.operation, adapters, registry, references)
        if step.params is not None and not isinstance(operation, Operation):
            raise ValueError(f"params is supported only for registered operations: {name}")
        steps[name] = Step(
            name,
            operation,
            params=step.params or {},
            cache=step.cache,
            replay_safe=step.replay_safe,
            code_dependencies=tuple((base_dir / item).resolve() for item in step.code_dependencies),
            packages=tuple(step.packages),
            limits=step.limits,
            compute=step.compute,
        )
    finished = {name: _FinishedStep(outputs) for name, outputs in (_finished or {}).items()}
    inputs = _InputReferences({**finished, **steps}, adapters, registry, references)
    for name, step in spec.steps.items():
        unknown = set(step.needs) - steps.keys()
        if unknown:
            raise ValueError(f"Unknown ordering dependencies for {name}: {sorted(unknown)}")
        operation = steps[name].operation
        owner = getattr(operation, "__self__", None)
        is_training = (
            isinstance(owner, TrainingAdapter) and getattr(operation, "__name__", None) == "train"
        )
        steps[name].inputs = {
            port: inputs.training(value)
            if is_training and port == "request"
            else inputs.resolve(value)
            for port, value in step.inputs.items()
        }
        steps[name].needs = tuple(steps[dependency] for dependency in step.needs)
    pipeline = _DocumentPipeline(
        spec.name,
        tuple(steps.values()),
        base_dir=base_dir,
        executor=execution_override or _load_executor(spec.executor, references),
        registry=registry,
        document=document,
    )
    pipeline._source = _source
    pipeline._execution_overridden = execution_override is not None
    return pipeline
