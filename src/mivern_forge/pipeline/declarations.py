"""Export reproducible Python authoring as the public frontend document.

Declarations transport code references and JSON configuration, never Python
closures, live executors, readers or data bodies. This does not authorize those
references: the receiving application still admits and pins its packaged code.
"""

from __future__ import annotations

import ast
import copy
import inspect
import math
import sys
import textwrap
from collections.abc import Callable, Mapping
from dataclasses import replace
from enum import Enum
from pathlib import Path
from typing import TYPE_CHECKING

from pydantic import BaseModel, JsonValue, TypeAdapter

from mivern_forge.adapters.base import Adapter
from mivern_forge.adapters.training.request import TrainingRequest
from mivern_forge.compute.records import StepSource
from mivern_forge.datasets.contracts import DatasetRequirement
from mivern_forge.pipeline.artifacts import ArtifactRef, canonical_bytes, ordered_bytes
from mivern_forge.pipeline.authoring import Pipeline, Step, StepOutput
from mivern_forge.pipeline.bindings import (
    DatasetBinding,
    DatasetMetadata,
    Preparation,
    Resolve,
)
from mivern_forge.pipeline.files import ArtifactLimits
from mivern_forge.pipeline.identity_code import defining_function, plain_step, trace_code
from mivern_forge.pipeline.identity_environment import SourceInventory
from mivern_forge.pipeline.lowering import TrainingCall, holds_reference
from mivern_forge.pipeline.operations import Operation
from mivern_forge.pipeline.type_hints import function_signature

if TYPE_CHECKING:
    from mivern_forge.config import _AdapterSpec

_JSON: TypeAdapter[JsonValue] = TypeAdapter(JsonValue)
# The defaults of SentenceTransformersAdapter. Its module needs packages that an export does not.
_SENTENCE_TRANSFORMERS: dict[str, JsonValue] = {
    "model": None,
    "revision": None,
    "device": "cpu",
    "max_model_bytes": 256 * 1024**2,
    "max_model_files": 64,
}


def _literal(value: object) -> JsonValue:
    if isinstance(value, Enum):
        return _literal(value.value)
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("Declarations require finite JSON numbers")
        return value
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, BaseModel):
        encoded = _literal(value.model_dump(mode="python", warnings="error"))
        checked = type(value).model_validate_json(ordered_bytes(encoded), strict=True)
        return _JSON.validate_python(checked.model_dump(mode="json"), strict=True)
    if isinstance(value, Mapping):
        if any(not isinstance(name, str) for name in value):
            raise ValueError("Declaration mappings require string keys")
        return {str(name): _literal(item) for name, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_literal(item) for item in value]
    raise ValueError(
        f"Cannot declare {type(value).__name__}; use JSON inputs and explicit references"
    )


def _has_reference_text(value: object) -> bool:
    """Say whether a loaded document would take a string of this list for a reference."""
    if isinstance(value, (list, tuple)):
        return any(map(_has_reference_text, value))
    return isinstance(value, str) and value.startswith("step://")


def _object(value: object) -> dict[str, JsonValue]:
    encoded = _literal(value)
    if not isinstance(encoded, dict):
        raise ValueError("Declaration configuration must be a JSON object")
    return encoded


def _attributes(value: object, names: tuple[str, ...]) -> dict[str, JsonValue]:
    return {name: _literal(getattr(value, name)) for name in names}


def _validate_defaults(function: Callable[..., object]) -> None:
    """Reject defaults a code reference cannot faithfully reconstruct without executing it."""
    target = getattr(function, "__func__", function)
    if not inspect.isfunction(target):
        return
    tree = ast.parse(textwrap.dedent(inspect.getsource(target)))
    definition = next(
        item for item in tree.body if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef))
    )
    arguments = definition.args
    positional = [*arguments.posonlyargs, *arguments.args]
    declared = {
        argument.arg: default
        for argument, default in zip(
            positional[len(positional) - len(arguments.defaults) :], arguments.defaults, strict=True
        )
    }
    declared.update(
        (argument.arg, default)
        for argument, default in zip(arguments.kwonlyargs, arguments.kw_defaults, strict=True)
        if default is not None
    )
    actual = {
        name: parameter.default
        for name, parameter in function_signature(target).parameters.items()
        if parameter.default is not inspect.Parameter.empty
    }
    if actual.keys() != declared.keys():
        raise ValueError("Callable defaults changed; use a reproducible module-level declaration")
    for name, node in declared.items():
        try:
            expected: object = ast.literal_eval(node)
        except (ValueError, TypeError) as error:
            raise ValueError(
                "Remote declarations require literal callable defaults; pass computed values as inputs"
            ) from error
        if type(actual[name]) is not type(expected) or _literal(actual[name]) != _literal(expected):
            raise ValueError("Callable defaults changed from their declared source")


def _reference(function: Callable[..., object], base: Path) -> str:
    target = getattr(function, "__func__", function)
    if not inspect.isfunction(target):
        raise ValueError("Remote declarations require a module-level Python callable")
    name = target.__qualname__
    if "<locals>" in name or any(
        not part.isidentifier() or part.startswith("_") for part in name.split(".")
    ):
        raise ValueError(
            "Remote declarations require a public module-level callable, not a local function"
        )
    if target.__closure__:
        raise ValueError(
            "Remote declarations cannot transport closures; use a module-level callable and explicit inputs"
        )
    source_name = inspect.getsourcefile(target)
    if source_name is None:
        raise ValueError("Remote declarations require inspectable module-level source code")
    source = Path(source_name).resolve()
    if source.is_relative_to(base):
        location = "./" + source.relative_to(base).as_posix()
    elif target.__module__ == "__main__" or target.__module__.startswith(
        ("_forge_", "__mivern", "_mivern_forge_user_")
    ):
        location = source.as_posix()
    else:
        location = target.__module__
        if any(not part.isidentifier() for part in location.split(".")):
            raise ValueError(
                "Callable requires an importable module or an explicit local Python source"
            )
    return f"{location}:{name}"


class _Exporter:
    def __init__(self, pipeline: Pipeline, *, registry_reference: str | None) -> None:
        self.pipeline = pipeline
        self.base = pipeline.base_dir
        self.registry_reference = registry_reference
        self.adapters: dict[str, JsonValue] = {}
        self.aliases: dict[int, str] = {}
        self.members = set(pipeline.steps)
        self.inventory = SourceInventory(self.base)

    def _path(self, path: Path) -> str:
        source = (self.base / path).resolve()
        return (
            "./" + source.relative_to(self.base).as_posix()
            if source.is_relative_to(self.base)
            else str(source)
        )

    def _adapter(self, owner: Adapter) -> str:
        identity = id(owner)
        if identity in self.aliases:
            return self.aliases[identity]
        implementation = (type(owner).__module__, type(owner).__name__)
        if implementation == ("mivern_forge.adapters.hub", "HubAdapter"):
            declaration: dict[str, JsonValue] = {"type": "hub"}
        elif implementation == ("mivern_forge.adapters.files", "FilesAdapter"):
            declaration = {"type": "files"}
        elif implementation == ("mivern_forge.adapters.datasets.pandas", "PandasAdapter"):
            declaration = {
                "type": "pandas",
                "config": _attributes(owner, ("max_source_bytes",)),
            }
        elif implementation == ("mivern_forge.adapters.datasets.parquet", "ParquetAdapter"):
            declaration = {
                "type": "parquet",
                "config": _attributes(owner, ("max_source_bytes", "max_shards")),
            }
        elif implementation == (
            "mivern_forge.adapters.training.sentence_transformers",
            "SentenceTransformersAdapter",
        ):
            config = _attributes(owner, tuple(_SENTENCE_TRANSFORMERS))
            for name in ("max_model_bytes", "max_model_files"):
                if config[name] == _SENTENCE_TRANSFORMERS[name]:
                    del config[name]  # Documents without a limit keep their exported form.
            declaration = {"type": "sentence_transformers", "config": dict(config)}
        else:
            hook = getattr(owner, "declaration", None)
            if not callable(hook):
                raise ValueError(
                    "Custom adapters need declaration() returning explicit python and config fields"
                )
            declaration = _object(hook())
            if (
                set(declaration) != {"python", "config"}
                or not isinstance(declaration["python"], str)
                or not isinstance(declaration["config"], dict)
            ):
                raise ValueError(
                    "Custom adapter declaration() requires exactly python and config fields"
                )
        alias = f"adapter{len(self.adapters)}"
        self.aliases[identity] = alias
        self.adapters[alias] = declaration
        return alias

    def _operation(self, operation: Callable[..., object] | Operation) -> JsonValue:
        if isinstance(operation, Operation):
            if self.registry_reference is None:
                raise ValueError(
                    "Registered operations require a stored document with an explicit registry factory"
                )
            if (
                self.pipeline.registry is None
                or self.pipeline.registry.require(operation.name) is not operation
            ):
                raise ValueError(
                    "Registered operation changed after loading its registry declaration"
                )
            return operation.name
        target = getattr(operation, "__func__", operation)
        if inspect.isfunction(target) and "__wrapped__" in vars(target):
            raise ValueError(
                f"Remote declarations cannot carry the decorated function {target.__qualname__}. "
                f"{plain_step(target.__qualname__)}"
            )
        if inspect.isfunction(target) and target.__qualname__ != target.__code__.co_qualname:
            raise ValueError("Callable code no longer matches its declared public name")
        # A reference names the file, so a loaded function that is not in it cannot be declared.
        trace_code(operation, base_dir=self.base, inventory=self.inventory)
        _validate_defaults(operation)
        owner = getattr(operation, "__self__", None)
        if owner is not None:
            if not isinstance(owner, Adapter):
                raise ValueError("Bound methods require an adapter with an explicit declaration()")
            method = getattr(operation, "__name__", "")
            if not method.isidentifier() or method.startswith("_"):
                raise ValueError("Adapter declarations require a public method")
            return f"{self._adapter(owner)}.{method}"
        return {"python": _reference(operation, self.base)}

    def _call(self, stage: Preparation | Resolve) -> dict[str, JsonValue]:
        return {
            "operation": self._operation(stage.operation),
            "inputs": {name: self._value(value) for name, value in stage.inputs.items()},
            "input_name": stage.input_name,
            "code_dependencies": [self._path(path) for path in stage.code_dependencies],
            "packages": list(stage.packages),
            "cache": stage.cache,
            "replay_safe": stage.replay_safe,
        }

    def _value(self, value: object) -> JsonValue:
        if isinstance(value, StepOutput):
            if value.step not in self.members:
                raise ValueError("An exported reference points outside the pipeline")
            return f"step://{value.step.name}/{value.port}"
        if isinstance(value, DatasetBinding):
            fields: JsonValue = (
                {"resolve": self._call(value.fields)}
                if isinstance(value.fields, Resolve)
                else self._value(value.fields)
            )
            return {
                "from": self._value(value.source),
                "fields": fields,
                "prepare": [self._call(stage) for stage in value.prepare],
                "requirement": _literal(value.requirement),
            }
        if isinstance(value, DatasetMetadata):
            return {"metadata_of": self._value(value.source)}
        if isinstance(value, TrainingRequest):
            request = {"dataset": self._value(value.dataset), "recipe": _object(value.recipe)}
            if value.model is not None:
                request["model"] = self._value(value.model)
            return dict(request)
        if isinstance(value, ArtifactRef):
            return {"artifact": value.model_dump(mode="json")}
        if isinstance(value, Mapping):
            if (
                set(value) in ({"metadata_of"}, {"artifact"})
                or "from" in value
                and bool({"fields", "prepare", "requirement"} & value.keys())
            ):
                raise ValueError("Literal mapping conflicts with reserved dataset declaration keys")
            if any(holds_reference(item) for item in value.values()):
                raise ValueError(
                    "Nested references require an explicit DatasetBinding or TrainingRequest"
                )
        elif isinstance(value, (list, tuple)):
            if value and all(isinstance(item, StepOutput) for item in value):
                return [self._value(item) for item in value]
            if any(holds_reference(item) for item in value):
                raise ValueError(
                    "Nested references require a list with only step outputs, or an explicit "
                    "DatasetBinding or TrainingRequest"
                )
            if _has_reference_text(value):
                raise ValueError(
                    "Literal step:// strings in a list are ambiguous; use explicit Step.output "
                    "references"
                )
        if isinstance(value, str) and value.startswith("step:"):
            raise ValueError(
                "Literal step: strings are ambiguous; use an explicit Step.output reference"
            )
        return _literal(value)

    def step(self, step: Step) -> dict[str, JsonValue]:
        if any(dependency not in self.members for dependency in step.needs):
            raise ValueError("An ordering dependency points outside the pipeline")
        entry: dict[str, JsonValue] = {
            "operation": self._operation(step.operation),
            "inputs": {name: self._value(value) for name, value in step.inputs.items()},
            "needs": [dependency.name for dependency in step.needs],
            "cache": step.cache,
            "replay_safe": step.replay_safe,
            "code_dependencies": [self._path(path) for path in step.code_dependencies],
            "packages": list(step.packages),
        }
        if step.each:
            entry["each"] = {name: self._value(value) for name, value in step.each.items()}
        if step.max_failed_parts is not None:
            entry["max_failed_parts"] = step.max_failed_parts
        if step.params:
            entry["params"] = _object(step.params)
        if step.limits is not None:
            if not isinstance(step.limits, ArtifactLimits):
                raise ValueError("limits must be an ArtifactLimits value")
            entry["limits"] = step.limits.model_dump(mode="json", exclude_unset=True)
        if step.compute is not None:
            entry["compute"] = step.compute.model_dump(
                mode="json",
                exclude_none=True,
                exclude={"nodes"} if step.compute.nodes == 1 else None,
            )
        return entry

    def export(self) -> dict[str, JsonValue]:
        steps: dict[str, JsonValue] = {}
        for step in self.pipeline.steps:
            if step.name in steps:
                raise ValueError("An exported pipeline requires unique step names")
            steps[step.name] = self.step(step)
        result: dict[str, JsonValue] = {
            "apiVersion": "mivern.forge/v1",
            "kind": "Pipeline",
            "name": self.pipeline.name,
            "adapters": self.adapters,
            "steps": steps,
        }
        if self.registry_reference is not None:
            result["registry"] = self.registry_reference
        if self.pipeline.concurrency != 1:
            result["executor"] = {"type": "local", "concurrency": self.pipeline.concurrency}
        return result


def _public_name(operation: Callable[..., object], scope: Mapping[str, object]) -> str | None:
    """Return the name under which another process finds a function or method in its module."""
    owner = getattr(operation, "__self__", None)
    if isinstance(owner, type):
        name = f"{owner.__qualname__}.{operation.__name__}"
    else:
        name = defining_function(operation).__qualname__
    aliases = (alias for alias, value in scope.items() if value is operation)
    for candidate in (name, *aliases):
        first, *members = candidate.split(".")
        found: object = scope.get(first)
        for member in members:
            found = getattr(found, member, None)
        if found == operation and not any(part.startswith("_") for part in (first, *members)):
            return candidate
    return None


class _StepExporter(_Exporter):
    """Describe a step for a new process on this machine, with the same import path.

    The process compares the step that it builds with the plan. This class therefore accepts
    decorated functions and computed default values.
    """

    def _operation(self, operation: Callable[..., object] | Operation) -> JsonValue:
        if isinstance(operation, Operation):
            raise ValueError(
                f"Registered operation {operation.name} has a compute request, so a new process "
                "has to load it. Declare the pipeline in YAML with a registry."
            )
        owner = getattr(operation, "__self__", None)
        if isinstance(owner, Adapter):
            if operation.__name__.startswith("_"):
                raise ValueError("Adapter declarations require a public method")
            return f"{self._adapter(owner)}.{operation.__name__}"
        scope: Mapping[str, object] = (
            vars(sys.modules[owner.__module__])
            if isinstance(owner, type)
            else defining_function(operation).__globals__
        )
        name, module = _public_name(operation, scope), scope["__name__"]
        if module in ("__main__", "__mp_main__"):
            # ``python -m`` runs an importable module. Another script is only a file.
            file = scope.get("__file__")
            script = str(Path(file).resolve()) if isinstance(file, str) else None
            module = getattr(scope.get("__spec__"), "name", None) or script
        if name is None or module is None:
            shown = getattr(operation, "__qualname__", repr(operation))
            raise ValueError(
                f"Step function {shown} has a compute request, so a new Python process loads it "
                "from its file by name. Define it at the top level of a .py file, under a public "
                "name that nothing else replaces."
            )
        return {"python": f"{module}:{name}"}


def step_source(
    pipeline: Pipeline, step: Step, lowered: Step, params: Mapping[str, JsonValue]
) -> StepSource:
    """Say how a new process on this machine builds a step that has a compute request.

    ``lowered`` is the same step with artifacts and plain values as its inputs, and ``params`` has
    what the plan knows about those values.
    """
    registered = isinstance(step.operation, Operation)
    document: dict[str, JsonValue]
    if pipeline.document is not None:
        declared = _object(pipeline.document)
        steps = _object(declared["steps"])
        if step.name not in steps:
            raise ValueError("Pipeline graph changed after loading its document")
        entry, adapters = _object(steps[step.name]), _object(declared["adapters"])
        document = {name: declared[name] for name in ("apiVersion", "kind", "name")}
        if registered:
            document["registry"] = declared["registry"]
    else:
        exporter = _StepExporter(pipeline, registry_reference=None)
        entry, adapters = (
            exporter.step(replace(step, inputs={}, needs=(), each={}, max_failed_parts=None)),
            exporter.adapters,
        )
        document = {"apiVersion": "mivern.forge/v1", "kind": "Pipeline", "name": pipeline.name}
    # A part gets its value of ``each`` as an argument.
    entry = {name: value for name, value in entry.items() if name not in ("compute", "each")}
    operation = entry["operation"]
    alias = operation.rpartition(".")[0] if isinstance(operation, str) else None
    document["adapters"] = {name: value for name, value in adapters.items() if name == alias}
    document["steps"] = {step.name: {**entry, "inputs": {}, "needs": []}}
    return StepSource(
        document=document,
        code_dependencies=pipeline._code_dependencies,
        arguments={} if registered else _object(params["arguments"]),
        dataset_checks=lowered._dataset_checks,
        input_lists=lowered._input_lists,
        training=isinstance(getattr(lowered.operation, "__self__", None), TrainingCall),
    )


def _normalized(data: dict[str, JsonValue], base: Path) -> dict[str, JsonValue]:
    # Schema-only normalization never loads references or constructs adapters.
    from mivern_forge.config import (
        _CallSpec,
        _DatasetSpec,
        _FieldsSpec,
        _PipelineSpec,
        _ResolverSpec,
    )

    spec = _PipelineSpec.model_validate(data)

    def reference(value: str) -> str:
        location, separator, name = value.partition(":")
        if separator and location.endswith(".py"):
            location = str((base / location).resolve())
        elif separator and location in sys.modules:
            target: object = sys.modules[location]
            try:
                for component in name.split("."):
                    target = inspect.getattr_static(target, component)
                if isinstance(target, (staticmethod, classmethod)):
                    target = target.__func__
                if inspect.isfunction(target) or inspect.isclass(target):
                    source = inspect.getsourcefile(target)
                    if source is not None:
                        location = str(Path(source).resolve())
            except (AttributeError, TypeError):
                pass
        return f"{location}:{name}" if separator else value

    def adapter(spec: _AdapterSpec) -> dict[str, JsonValue]:
        config: dict[str, JsonValue] = {}
        if spec.type == "pandas":
            config = {"max_source_bytes": 1024 * 1024}
        elif spec.type == "parquet":
            config = {"max_source_bytes": 8 * 1024**3, "max_shards": 4095}
        elif spec.type == "sentence_transformers":
            config = dict(_SENTENCE_TRANSFORMERS)
        return {
            "type": spec.type,
            "python": reference(spec.python) if spec.python else None,
            "config": {**config, **spec.config},
        }

    def operation(raw: JsonValue) -> JsonValue:
        if isinstance(raw, dict) and isinstance(raw.get("python"), str):
            return {"python": reference(str(raw["python"]))}
        if isinstance(raw, str):
            alias, separator, method = raw.rpartition(".")
            if separator and alias in spec.adapters:
                return {"adapter": adapter(spec.adapters[alias]), "method": method}
        return raw

    def call(raw: object, *, resolver: bool = False) -> dict[str, JsonValue]:
        parsed = _ResolverSpec.model_validate(raw) if resolver else _CallSpec.model_validate(raw)
        payload = parsed.model_dump(mode="json")
        if resolver and payload.get("python"):
            payload["operation"] = {"python": payload.pop("python")}
        else:
            payload.pop("python", None)
        payload["operation"] = operation(payload["operation"])
        payload["inputs"] = {name: value(item) for name, item in parsed.inputs.items()}
        payload["code_dependencies"] = [
            str((base / path).resolve()) for path in parsed.code_dependencies
        ]
        return _object(payload)

    def value(raw: JsonValue, *, dataset: bool = False, training: bool = False) -> JsonValue:
        if not isinstance(raw, dict):
            return raw
        if training:
            return {
                "dataset": value(raw["dataset"], dataset=True),
                "recipe": raw.get("recipe", {}),
                "model": raw.get("model"),
            }
        if dataset and {"artifact_id", "manifest_sha256", "kind", "contract", "path"} <= raw.keys():
            return {"artifact": ArtifactRef.model_validate(raw).model_dump(mode="json")}
        if set(raw) == {"metadata_of"}:
            return {"metadata_of": value(raw["metadata_of"], dataset=True)}
        if "from" in raw and (dataset or bool({"fields", "prepare", "requirement"} & raw.keys())):
            parsed = _DatasetSpec.model_validate(raw)
            fields = parsed.fields
            encoded_fields: JsonValue = (
                {"resolve": call(fields.resolve, resolver=True)}
                if isinstance(fields, _FieldsSpec)
                else _literal(fields)
            )
            return {
                "from": value(parsed.source, dataset=True),
                "fields": encoded_fields,
                "prepare": [call(item) for item in parsed.prepare],
                "requirement": (
                    DatasetRequirement.model_validate_json(
                        canonical_bytes(parsed.requirement), strict=True
                    ).model_dump(mode="json")
                    if parsed.requirement is not None
                    else None
                ),
            }
        return raw

    steps: dict[str, JsonValue] = {}
    for name, step in spec.steps.items():
        payload = step.model_dump(mode="json")
        payload["operation"] = operation(payload["operation"])
        is_training = (
            isinstance(step.operation, str)
            and step.operation.rpartition(".")[0] in spec.adapters
            and step.operation.rpartition(".")[2] == "train"
        )
        payload["inputs"] = {
            port: value(item, training=is_training and port == "request")
            for port, item in step.inputs.items()
        }
        payload["code_dependencies"] = [
            str((base / path).resolve()) for path in step.code_dependencies
        ]
        steps[name] = _object(payload)
    normalized: dict[str, JsonValue] = {
        "name": spec.name,
        "registry": reference(spec.registry) if spec.registry else None,
        "steps": steps,
        "executor": spec.executor.model_dump(mode="json"),
    }
    return normalized


def export_pipeline(pipeline: Pipeline) -> dict[str, JsonValue]:
    """Export declarative graph inputs without planning, reading datasets or serializing live code.

    Stored documents are preserved only while their live graph still matches.
    Custom adapters supply a pure ``declaration()`` with an explicit factory and
    constructor config; arbitrary instance attributes are never inferred.
    """
    if not isinstance(pipeline, Pipeline):
        raise ValueError("export_pipeline requires a Pipeline")
    original = _object(pipeline.document) if pipeline.document is not None else None
    reference = original.get("registry") if original is not None else None
    if reference is not None and not isinstance(reference, str):
        raise ValueError("A registry declaration requires an explicit Python factory reference")
    exported = _Exporter(pipeline, registry_reference=reference).export()
    if not pipeline.steps:
        raise ValueError("An exported pipeline requires at least one step")
    if original is not None:
        if _normalized(exported, pipeline.base_dir) != _normalized(original, pipeline.base_dir):
            raise ValueError(
                "Pipeline graph changed after loading its document; rebuild or reload the declaration"
            )
        return copy.deepcopy(original)
    canonical_bytes(exported)
    return exported
