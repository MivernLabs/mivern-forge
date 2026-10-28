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
import re
import sys
import threading
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from types import CodeType, ModuleType
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, JsonValue, field_validator, model_validator
from yaml.nodes import MappingNode

from mivern_forge.adapters.execution import LocalExecutor
from mivern_forge.pipeline.artifacts import NAME
from mivern_forge.pipeline.authoring import Pipeline, Step
from mivern_forge.pipeline.operations import Operation, OperationRegistry
from mivern_forge.pipeline.planning import step_reference

_IMPORT_LOCK = threading.RLock()
_SOURCE_PINS = "__mivern_forge_source_pins__"


class _SourceLoader(importlib.machinery.SourceFileLoader):
    def __init__(self, name: str, path: Path, content: bytes, pins: Mapping[str, str]) -> None:
        super().__init__(name, str(path))
        self.content = content
        self.pins = dict(pins)

    def get_code(self, fullname: str) -> CodeType:
        # Declared code pins use current source bytes, including same-size edits
        # within one filesystem timestamp tick. Never execute a cached .pyc here.
        return compile(self.content, self.path, "exec", dont_inherit=True)

    def exec_module(self, module: ModuleType) -> None:
        super().exec_module(module)
        setattr(module, _SOURCE_PINS, self.pins.copy())


class _DeclaredSourceFinder(importlib.abc.MetaPathFinder):
    def __init__(
        self,
        sources: Mapping[str, Path],
        content: Mapping[Path, bytes],
        pins: Mapping[str, str],
    ) -> None:
        self.sources = sources
        self.content = content
        self.pins = pins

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
            loader=_SourceLoader(fullname, source, self.content[source], self.pins),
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
    pins = {str(source): hashlib.sha256(data).hexdigest() for source, data in content.items()}
    identity = hashlib.sha256(str(path).encode() + content[path]).hexdigest()
    module_name = f"_mivern_forge_user_{identity}"
    loader = _SourceLoader(module_name, path, content[path], pins)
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
            sys.meta_path.insert(0, _DeclaredSourceFinder(sources, content, pins))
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
            for name in scoped_names:
                sys.modules.pop(name, None)
            sys.modules.update(previous_helpers)
            sys.meta_path[:] = original_finders
            sys.path[:] = original_path
    return module


# PyYAML has no installed type stubs; this subclass is its duplicate-key boundary.
class _UniqueKeyLoader(yaml.SafeLoader):  # type: ignore[misc]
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
    type: Literal["pandas", "sentence_transformers"] | None = None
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


class _StepSpec(_StrictSpec):
    operation: str | _PythonSpec
    inputs: dict[str, JsonValue] = Field(default_factory=dict)
    needs: list[str] = Field(default_factory=list)
    params: dict[str, JsonValue] | None = None
    cache: Literal["reuse", "never"] | None = None
    code_dependencies: list[str] = Field(default_factory=list)
    packages: list[str] = Field(default_factory=list)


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
    def __init__(self, base_dir: Path, dependencies: Sequence[Path]) -> None:
        self.base_dir = base_dir
        self.dependencies = dependencies
        self.modules: dict[Path, ModuleType] = {}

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


def _resolve_input(value: JsonValue, steps: Mapping[str, Step]) -> object:
    if not isinstance(value, str) or not value.startswith("step:"):
        return value
    name, output = step_reference(value)
    if name not in steps:
        raise ValueError(f"Unknown input step: {name}")
    try:
        return steps[name].outputs[output]
    except KeyError as error:
        raise ValueError(f"Unknown step output: {value}") from error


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
    spec = _PipelineSpec.model_validate(raw)
    base_dir = path.parent
    dependencies = tuple(
        dict.fromkeys(
            (base_dir / item).resolve()
            for step in spec.steps.values()
            for item in step.code_dependencies
        )
    )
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
            code_dependencies=tuple((base_dir / item).resolve() for item in step.code_dependencies),
            packages=tuple(step.packages),
        )
    for name, step in spec.steps.items():
        unknown = set(step.needs) - steps.keys()
        if unknown:
            raise ValueError(f"Unknown ordering dependencies for {name}: {sorted(unknown)}")
        steps[name].inputs = {
            port: _resolve_input(value, steps) for port, value in step.inputs.items()
        }
        steps[name].needs = tuple(steps[dependency] for dependency in step.needs)
    return Pipeline(
        spec.name,
        tuple(steps.values()),
        base_dir=base_dir,
        executor=LocalExecutor(concurrency=spec.executor.concurrency),
        registry=registry,
    )
