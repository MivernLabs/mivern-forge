"""Pinned learning resources; local input verification does not verify source declarations."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Generic, Literal, TypeVar

import yaml
from pydantic import BaseModel, ConfigDict, Field, JsonValue, TypeAdapter, model_validator
from yaml.nodes import MappingNode, Node, ScalarNode, SequenceNode
from yaml.tokens import AliasToken

from mivern_forge.resources.dataset import LocalInput, ResolvedInput

API_VERSION = "mivern.forge.learning/v1"
DEFAULT_MAX_DEFINITION_BYTES = 64 * 1024
SHA256 = r"^[0-9a-f]{64}\z"
CONTRACT = r"^[a-z][a-z0-9_.-]*/v[1-9][0-9]*\z"
ADAPTER = r"^[a-z][a-z0-9_.-]*@[1-9][0-9]*\z"
_JSON_OBJECT = TypeAdapter(dict[str, JsonValue])
_Category = Annotated[str, Field(min_length=1, max_length=128)]


def _canonical_json(value: object) -> str:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    )


def _positive_bound(value: int) -> None:
    if type(value) is not int or value <= 0:
        raise ValueError("Byte limits must be positive integers")


class _Record(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True, populate_by_name=True)


class ContentPin(_Record):
    """Declared source identity/content pin, not proof of acquisition or source verification."""

    id: str = Field(min_length=1, max_length=1024)
    sha256: str = Field(pattern=SHA256)


class MetricDefinition(_Record):
    id: _Category
    definition: str = Field(pattern=CONTRACT, max_length=256)
    unit: str = Field(min_length=1, max_length=128)
    direction: Literal["minimize", "maximize"]
    aggregation: str = Field(min_length=1, max_length=256)


class _Resource(_Record):
    api_version: Literal["mivern.forge.learning/v1"] = Field(alias="apiVersion")
    name: str = Field(min_length=1, max_length=256)
    adapter: str = Field(pattern=ADAPTER, max_length=256)
    config: dict[str, JsonValue]

    @model_validator(mode="after")
    def finite_configuration(self) -> _Resource:
        _canonical_json(self.config)
        return self


class ModelResource(_Resource):
    kind: Literal["Model"]
    source: ContentPin
    capability: str = Field(pattern=CONTRACT, max_length=256)
    inputs: dict[_Category, LocalInput] = Field(min_length=1, max_length=64)


class TrainingRecipe(_Resource):
    kind: Literal["TrainingRecipe"]
    dataset_contract: str = Field(pattern=CONTRACT, max_length=256)
    model_capability: str = Field(pattern=CONTRACT, max_length=256)


class EvaluationProtocol(_Resource):
    kind: Literal["EvaluationProtocol"]
    benchmark_contract: str = Field(pattern=CONTRACT, max_length=256)
    model_capability: str = Field(pattern=CONTRACT, max_length=256)
    metrics: tuple[MetricDefinition, ...] = Field(min_length=1, max_length=64)
    required_scopes: tuple[_Category, ...] = Field(min_length=1, max_length=64)

    @model_validator(mode="after")
    def distinct_definitions(self) -> EvaluationProtocol:
        if len({item.id for item in self.metrics}) != len(self.metrics):
            raise ValueError("Duplicate metric ID")
        if len(set(self.required_scopes)) != len(self.required_scopes):
            raise ValueError("Duplicate required scope")
        return self


ResourceT = TypeVar("ResourceT", ModelResource, TrainingRecipe, EvaluationProtocol)


def _validated_copy(spec: ResourceT) -> ResourceT:
    # Python mode preserves invalid keys/types so strict validation can reject
    # them before JSON mode has an opportunity to normalize their representation.
    return type(spec).model_validate(
        spec.model_dump(mode="python", by_alias=True, warnings="error"), strict=True
    )


@dataclass(frozen=True, init=False)
class BoundResource(Generic[ResourceT]):
    """Captured semantic content and verified local bytes, independent of placement.

    Model source pins remain declarations. Only named local input bytes have been
    checked against their input digests. New resource categories are bounded for
    local fixtures; these limits do not describe arbitrary upstream model formats.
    """

    _spec: ResourceT
    semantic_json: str
    inputs: tuple[ResolvedInput, ...] = ()

    def __init__(
        self, spec: ResourceT, semantic_json: str, inputs: tuple[ResolvedInput, ...] = ()
    ) -> None:
        object.__setattr__(self, "_spec", _validated_copy(spec))
        object.__setattr__(self, "semantic_json", semantic_json)
        object.__setattr__(self, "inputs", inputs)

    @property
    def spec(self) -> ResourceT:
        """Return a defensive copy so nested containers cannot change the bound resource."""
        return self._spec.model_copy(deep=True)

    @property
    def key(self) -> str:
        prefix = {"Model": "model-", "TrainingRecipe": "recipe-", "EvaluationProtocol": "protocol-"}
        return (
            prefix[self._spec.kind] + hashlib.sha256(self.semantic_json.encode("utf-8")).hexdigest()
        )

    def snapshot(self) -> dict[str, JsonValue]:
        return _JSON_OBJECT.validate_json(self.semantic_json, strict=True)

    def input(self, name: str) -> ResolvedInput:
        for item in self.inputs:
            if item.name == name:
                return item
        raise ValueError(f"Missing local input: {name}")


def _validate_yaml_keys(node: Node) -> None:
    if isinstance(node, MappingNode):
        seen: set[str] = set()
        for key, value in node.value:
            if not isinstance(key, ScalarNode) or key.tag != "tag:yaml.org,2002:str":
                raise ValueError("Resource YAML mapping keys must be strings")
            if key.value in seen:
                raise ValueError("Duplicate YAML mapping key")
            seen.add(key.value)
            _validate_yaml_keys(value)
        return
    if isinstance(node, SequenceNode):
        for item in node.value:
            _validate_yaml_keys(item)


def _load(path: str | Path, max_definition_bytes: int, schema: type[ResourceT]) -> ResourceT:
    _positive_bound(max_definition_bytes)
    with Path(path).open("rb") as stream:
        payload = stream.read(max_definition_bytes + 1)
    if len(payload) > max_definition_bytes:
        raise ValueError(f"Resource definition exceeds {max_definition_bytes} bytes")
    try:
        # Aliases can expand a tiny definition into an unbounded object graph.
        if any(isinstance(token, AliasToken) for token in yaml.scan(payload)):
            raise ValueError("Resource definitions do not support YAML aliases")
        node = yaml.compose(payload, Loader=yaml.SafeLoader)
        if node is None:
            raise ValueError("Resource definition must be a mapping")
        # Check the syntax tree before safe construction can overwrite duplicate
        # keys. Non-string and merge keys cannot represent JSON object fields.
        _validate_yaml_keys(node)
        value = _JSON_OBJECT.validate_python(yaml.safe_load(payload), strict=True)
    except yaml.YAMLError as error:
        raise ValueError(f"Invalid learning resource YAML: {error}") from error
    # JSON mode accepts authored YAML sequences as immutable tuple fields while
    # retaining strict scalar validation and rejecting nonfinite configuration.
    return schema.model_validate_json(_canonical_json(value), strict=True)


def load_model_resource(
    path: str | Path, *, max_definition_bytes: int = DEFAULT_MAX_DEFINITION_BYTES
) -> ModelResource:
    """Load a bounded definition without opening its model inputs or contacting its source."""
    return _load(path, max_definition_bytes, ModelResource)


def load_training_recipe(
    path: str | Path, *, max_definition_bytes: int = DEFAULT_MAX_DEFINITION_BYTES
) -> TrainingRecipe:
    return _load(path, max_definition_bytes, TrainingRecipe)


def load_evaluation_protocol(
    path: str | Path, *, max_definition_bytes: int = DEFAULT_MAX_DEFINITION_BYTES
) -> EvaluationProtocol:
    return _load(path, max_definition_bytes, EvaluationProtocol)


def _bind(spec: ResourceT) -> BoundResource[ResourceT]:
    # Revalidate nested containers: frozen Pydantic records do not freeze dicts.
    validated = _validated_copy(spec)
    snapshot = validated.model_dump(mode="json", by_alias=True, exclude={"name"})
    if isinstance(validated, ModelResource):
        snapshot["inputs"] = {name: item.sha256 for name, item in sorted(validated.inputs.items())}
    return BoundResource(validated, _canonical_json(snapshot))


def resolve_model(
    spec: ModelResource, resource_dir: Path, *, max_input_bytes: int
) -> BoundResource[ModelResource]:
    """Verify at most 64 local inputs, each bounded by max_input_bytes.

    Source declarations are retained as provenance, without verifying external
    source content or any relationship between that source and the local files.
    """
    _positive_bound(max_input_bytes)
    bound = _bind(spec)
    resolved: list[ResolvedInput] = []
    for name, item in sorted(bound.spec.inputs.items()):
        path = (resource_dir / Path(item.path).expanduser()).resolve()
        with path.open("rb") as stream:
            payload = stream.read(max_input_bytes + 1)
        if len(payload) > max_input_bytes:
            raise ValueError(f"Local input exceeds {max_input_bytes} bytes: {name}")
        if hashlib.sha256(payload).hexdigest() != item.sha256:
            raise ValueError(f"Local input digest mismatch: {name}")
        resolved.append(ResolvedInput(name, path, item.sha256, payload))
    return BoundResource(bound.spec, bound.semantic_json, tuple(resolved))


def bind_recipe(spec: TrainingRecipe) -> BoundResource[TrainingRecipe]:
    return _bind(spec)


def bind_protocol(spec: EvaluationProtocol) -> BoundResource[EvaluationProtocol]:
    return _bind(spec)
