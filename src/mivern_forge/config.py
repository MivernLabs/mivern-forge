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
from collections.abc import Callable, Collection, Mapping, Sequence
from pathlib import Path
from types import CodeType, ModuleType
from typing import Any, Literal

import yaml
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    ValidationError,
    field_serializer,
    field_validator,
    model_validator,
)
from yaml.nodes import MappingNode, Node

from mivern_forge.adapters.base import TrainingAdapter
from mivern_forge.adapters.training.request import TrainingRequest
from mivern_forge.compute.profile import ComputeProfile
from mivern_forge.compute.records import Compute
from mivern_forge.datasets.contracts import DatasetRequirement
from mivern_forge.pipeline.artifacts import NAME, ArtifactRef
from mivern_forge.pipeline.authoring import Pipeline, Step
from mivern_forge.pipeline.bindings import DatasetBinding, DatasetMetadata, Preparation, Resolve
from mivern_forge.pipeline.diagnostics import RunDiagnostics
from mivern_forge.pipeline.files import ArtifactLimits
from mivern_forge.pipeline.identity_code import DECLARED_MODULES
from mivern_forge.pipeline.identity_environment import USER_MODULE, SourceInventory
from mivern_forge.pipeline.operations import Operation, OperationRegistry
from mivern_forge.pipeline.parts import MAX_PARTS
from mivern_forge.pipeline.planning import PipelineSpec, step_reference
from mivern_forge.pipeline.sibling_imports import (
    add_step_folder,
    hidden_file,
    sibling_conflict,
    sibling_imports,
)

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
    def construct_object(self, node: Node, deep: bool = False) -> object:
        if node.tag == "tag:yaml.org,2002:timestamp":
            mark = node.start_mark
            raise ValueError(
                f"{mark.name}:{mark.line + 1}:{mark.column + 1} has a YAML date or timestamp. "
                "Quote the value to pass it as text"
            )
        return super().construct_object(node, deep=deep)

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
    type: Literal["files", "hub", "pandas", "parquet", "sentence_transformers"] | None = None
    python: str | None = Field(default=None, min_length=1)
    config: dict[str, JsonValue] = Field(default_factory=dict)

    @model_validator(mode="after")
    def one_implementation(self) -> _AdapterSpec:
        if (self.type is None) == (self.python is None):
            raise ValueError("An adapter requires exactly one of type or python")
        return self


class _ExecutorSpec(_StrictSpec):
    type: Literal["local"] = "local"
    concurrency: int = Field(default=1, ge=1)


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
    model: JsonValue = None


class _StepSpec(_StrictSpec):
    operation: str | _PythonSpec
    inputs: dict[str, JsonValue] = Field(default_factory=dict)
    needs: list[str] = Field(default_factory=list)
    params: dict[str, JsonValue] | None = None
    replay_safe: bool = False
    cache: Literal["reuse", "never"] | None = None
    code_dependencies: list[str] = Field(default_factory=list)
    packages: list[str] = Field(default_factory=list)
    # Omitted when unset, so documents without them keep their exported form.
    limits: ArtifactLimits | None = Field(default=None, exclude_if=lambda value: value is None)
    compute: Compute | None = Field(default=None, exclude_if=lambda value: value is None)
    each: dict[str, JsonValue] | None = Field(default=None, exclude_if=lambda value: value is None)
    max_failed_parts: int | None = Field(
        default=None, ge=1, le=MAX_PARTS, exclude_if=lambda value: value is None
    )

    @field_serializer("limits")
    def export_limits(self, limits: ArtifactLimits | None) -> dict[str, int] | None:
        # The return kind supplies defaults when a new process rebuilds the step.
        return None if limits is None else dict(limits.model_dump(exclude_unset=True))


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


def pipeline_key_errors(error: ValidationError) -> list[tuple[str, tuple[str, ...]]]:
    """Find the allowed keys at the locations of unknown keys in a pipeline document."""
    models = (_PipelineSpec, _DatasetSpec, _MetadataSpec, _TrainingRequestSpec)
    model = next((spec for spec in models if spec.__name__ == error.title), None)
    if model is None:
        return []
    schema = model.model_json_schema()
    definitions: dict[str, dict[str, Any]] = schema.get("$defs", {})

    def resolve(node: dict[str, Any]) -> dict[str, Any]:
        if reference := node.get("$ref"):
            return definitions.get(reference.rsplit("/", 1)[-1], {})
        # An optional value has no location of its own in a validation error.
        values = [item for item in node.get("anyOf", ()) if item.get("type") != "null"]
        return resolve(values[0]) if len(values) == 1 else node

    found = []
    for detail in error.errors(include_url=False, include_input=False):
        *parents, key = detail["loc"] or ("",)
        if detail["type"] != "extra_forbidden" or not isinstance(key, str):
            continue
        node = schema
        for part in parents:
            node = resolve(node)
            if "anyOf" in node:
                node = next(
                    (
                        resolve(branch)
                        for branch in node["anyOf"]
                        if resolve(branch).get("title") == part
                    ),
                    {},
                )
            elif isinstance(part, int):
                node = node.get("items", {})
            elif part in node.get("properties", {}):
                node = node["properties"][part]
            else:
                child = node.get("additionalProperties")
                node = child if isinstance(child, dict) else {}
        keys = tuple(resolve(node).get("properties", {}))
        if keys:
            found.append((key, keys))
    return found


class _PythonReferences:
    def __init__(self, base_dir: Path, dependencies: Sequence[Path]) -> None:
        self.base_dir = base_dir
        self.dependencies = dependencies
        self.modules: dict[Path, ModuleType] = {}
        self.adapter_folders: dict[str, Path | None] = {}

    def folder(self, reference: str) -> Path | None:
        """Return the folder of the file that a reference names. A module name has none."""
        target = reference.rpartition(":")[0]
        return (self.base_dir / target).resolve().parent if target.endswith(".py") else None

    def operation_folder(self, spec: str | _PythonSpec) -> Path | None:
        if isinstance(spec, _PythonSpec):
            return self.folder(spec.python)
        return self.adapter_folders.get(spec.rpartition(".")[0])

    def _check_helper(self, value: object, path: Path) -> None:
        """Refuse a function that the file imported from a file of another step's folder."""
        name = getattr(value, "__module__", None)
        if not isinstance(name, str) or name.startswith(USER_MODULE):
            return
        modules = {**sys.modules, **vars(self.modules[path]).get(DECLARED_MODULES, {})}
        found = hidden_file(name, path.parent, modules)
        if found is not None:
            sibling, other = found
            advice = ", or list each one in the code_dependencies of its step"
            raise sibling_conflict(sibling.name, other, sibling.path, advice)

    def load(self, reference: str) -> object:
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
                    add_step_folder(path.parent)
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
            if target.endswith(".py"):
                self._check_helper(value, path)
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
        "files": "mivern_forge.adapters.files:FilesAdapter",
        "hub": "mivern_forge.adapters.hub:HubAdapter",
        "pandas": "mivern_forge.adapters.datasets:PandasAdapter",
        "parquet": "mivern_forge.adapters.datasets.parquet:ParquetAdapter",
        "sentence_transformers": "mivern_forge.adapters.training:SentenceTransformersAdapter",
    }
    adapters: dict[str, object] = {}
    for name, spec in specs.items():
        reference = spec.python or builtin_references[spec.type or ""]
        references.adapter_folders[name] = references.folder(reference)
        factory = _require_callable(references.load(reference), f"Adapter {name}")
        try:
            adapters[name] = factory(**spec.config)
        except TypeError as error:
            raise ValueError(f"Invalid configuration for adapter {name}: {error}") from error
    return adapters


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


def _step_input(value: JsonValue, steps: Mapping[str, Step]) -> object:
    if not isinstance(value, str) or not value.startswith("step:"):
        return value
    name, output = step_reference(value)
    if name not in steps:
        raise ValueError(f"Unknown input step: {name}")
    try:
        return steps[name].outputs[output]
    except KeyError as error:
        raise ValueError(f"Unknown step output: {value}") from error


def _step_list(value: list[JsonValue], steps: Mapping[str, Step]) -> list[object]:
    """Resolve the references in a list. Other text that starts with ``step:`` stays a value."""
    return [
        _step_list(item, steps)
        if isinstance(item, list)
        else _step_input(item, steps)
        if isinstance(item, str) and item.startswith("step://")
        else item
        for item in value
    ]


class _InputReferences:
    """Interpret explicit input declarations, leaving ordinary JSON objects alone."""

    def __init__(
        self,
        steps: Mapping[str, Step],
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
        if isinstance(value, list):
            return _step_list(value, self.steps)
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
                _source_folder=self.references.operation_folder(operation),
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
                _source_folder=self.references.operation_folder(item.operation),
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
        return TrainingRequest(
            dataset=self.resolve(spec.dataset, dataset=True),
            recipe=spec.recipe,
            model=self.resolve(spec.model),
        )


def _nested_code_dependencies(value: JsonValue, *, training_request: bool = False) -> list[str]:
    """Find dependencies only in reserved dataset-binding declarations."""
    if not isinstance(value, dict):
        return []
    if set(value) == {"metadata_of"}:
        return _nested_code_dependencies(value["metadata_of"])
    if (
        training_request
        and "dataset" in value
        and set(value) <= _TrainingRequestSpec.model_fields.keys()
    ):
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

    def _compile(
        self,
        inventory: SourceInventory,
        *,
        profile: ComputeProfile | None = None,
        diagnostics: RunDiagnostics | None = None,
    ) -> tuple[PipelineSpec, OperationRegistry]:
        spec, registry = super()._compile(inventory, profile=profile, diagnostics=diagnostics)
        spec._source = self._source
        return spec, registry


def _read_pipeline_yaml(path: Path) -> object:
    try:
        with path.open(encoding="utf-8") as stream:
            raw: object = yaml.load(stream, Loader=_UniqueKeyLoader)
    except yaml.YAMLError as error:
        raise ValueError(f"Invalid Forge pipeline YAML: {error}") from error
    if raw is None:
        raise ValueError(f"{path} has an empty pipeline document. Add a pipeline mapping")
    return raw


def load_pipeline(path: str | Path) -> Pipeline:
    """Load ``mivern.forge/v1`` YAML, resolving explicit Python code beside it.

    This schema is separate from legacy ``mivern.pipeline/v1`` specifications.
    Installed modules are imported only when explicitly named; no discovery or
    dependency installation occurs. A step function can import the Python files beside
    its own file. Declared Python ``code_dependencies`` imported at module scope use
    fresh source bytes; undeclared imports retain normal Python caching.
    """
    path = Path(path).resolve()
    raw = _read_pipeline_yaml(path)
    return load_pipeline_document(raw, base_dir=path.parent, _source={"pipeline": str(path)})


@sibling_imports(None)
def load_pipeline_document(
    raw: object,
    *,
    base_dir: str | Path,
    _source: Mapping[str, str] | None = None,
    _code_dependencies: Sequence[Path] = (),
    _overridden: Collection[tuple[str, str]] = (),
) -> Pipeline:
    """Construct the same pipeline as YAML from an already parsed document.

    Local Python references and declared dependencies resolve against ``base_dir``.
    This does not read a YAML file or execute operations. Explicit references still
    import trusted application code and may construct declared adapters.
    """
    if isinstance(raw, Mapping):
        executor = raw.get("executor")
        if isinstance(executor, Mapping) and executor.get("type") == "modal":
            raise ValueError(
                "The serial Modal executor was removed. Remove the executor block, add compute to "
                "the steps that run on Modal, and run forge with --profile FILE --allow-modal"
            )
    spec = _PipelineSpec.model_validate(raw)
    base_dir = Path(base_dir).resolve()
    document = spec.model_dump(mode="json")
    declared = tuple(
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
    # They decide which helper an import finds, in the file of each step.
    dependencies = tuple(dict.fromkeys((*declared, *_code_dependencies)))
    references = _PythonReferences(base_dir, dependencies)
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
            max_failed_parts=step.max_failed_parts,
        )
        steps[name]._source_folder = references.operation_folder(step.operation)
    inputs = _InputReferences(steps, adapters, registry, references)
    for name, step in spec.steps.items():
        unknown = set(step.needs) - steps.keys()
        if unknown:
            raise ValueError(f"Unknown ordering dependencies for {name}: {sorted(unknown)}")
        operation = steps[name].operation
        owner = getattr(operation, "__self__", None)
        is_training = (
            isinstance(owner, TrainingAdapter) and getattr(operation, "__name__", None) == "train"
        )
        if is_training and (name, "request") in _overridden:
            raise ValueError(
                f"Input request of step {name} is a training request, not a literal value. "
                "--set replaces only literal inputs"
            )
        steps[name].inputs = {
            port: inputs.training(value)
            if is_training and port == "request"
            else inputs.resolve(value)
            for port, value in step.inputs.items()
        }
        steps[name].each = {
            port: inputs.resolve(value) for port, value in (step.each or {}).items()
        }
        steps[name].needs = tuple(steps[dependency] for dependency in step.needs)
    pipeline = _DocumentPipeline(
        spec.name,
        tuple(steps.values()),
        base_dir=base_dir,
        concurrency=spec.executor.concurrency,
        registry=registry,
        document=document,
    )
    pipeline._source = _source
    pipeline._code_dependencies = dependencies
    return pipeline
