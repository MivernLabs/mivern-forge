from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal
from urllib.parse import urlsplit

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator


class PinnedSource(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    id: str = Field(min_length=1)
    revision: str = Field(pattern=r"^[0-9a-f]{40}$")
    subset: str | None = None


class LocalInput(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    path: str = Field(min_length=1)
    sha256: str = Field(pattern=r"^[0-9a-f]{64}$")

    @field_validator("path")
    @classmethod
    def local_path_only(cls, value: str) -> str:
        if urlsplit(value).scheme:
            raise ValueError("Local inputs require filesystem paths, not URLs")
        return value


class DatasetResource(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, populate_by_name=True)

    api_version: Literal["mivern.resources/v1"] = Field(alias="apiVersion")
    kind: Literal["Dataset"]
    name: str = Field(min_length=1)
    adapter: str = Field(pattern=r"^[a-z][a-z0-9_.-]*@[1-9][0-9]*$")
    source: PinnedSource
    inputs: dict[str, LocalInput] = Field(min_length=1)
    config: dict[str, Any]

    def semantic_snapshot(self) -> dict[str, Any]:
        """Placement/name changes do not change the resolved dataset's identity."""
        return {
            "apiVersion": self.api_version,
            "kind": self.kind,
            "adapter": self.adapter,
            "source": self.source.model_dump(mode="json"),
            "inputs": {name: item.sha256 for name, item in sorted(self.inputs.items())},
            "config": self.config,
        }


def canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def load_dataset_resource(path: str | Path) -> DatasetResource:
    """Read a resource without accessing its inputs or resolving network references."""
    try:
        raw = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    except yaml.YAMLError as error:
        raise ValueError(f"Invalid dataset resource YAML: {error}") from error
    return DatasetResource.model_validate(raw)


@dataclass(frozen=True)
class ResolvedInput:
    name: str
    path: Path
    sha256: str
    payload: bytes


@dataclass(frozen=True)
class ResolvedLocalDataset:
    semantic_json: str
    inputs: tuple[ResolvedInput, ...]

    @property
    def key(self) -> str:
        return "dataset-" + hashlib.sha256(self.semantic_json.encode("utf-8")).hexdigest()

    def snapshot(self) -> dict[str, Any]:
        snapshot: dict[str, Any] = json.loads(self.semantic_json)
        return snapshot

    def input(self, name: str) -> ResolvedInput:
        for item in self.inputs:
            if item.name == name:
                return item
        raise ValueError(f"Missing local input: {name}")


def resolve_local_inputs(
    spec: DatasetResource,
    resource_dir: Path,
    *,
    max_input_bytes: int,
) -> ResolvedLocalDataset:
    """Verify bounded local inputs; no downloads, output writes or provider imports."""
    resolved: list[ResolvedInput] = []
    for name, item in sorted(spec.inputs.items()):
        path = (resource_dir / Path(item.path).expanduser()).resolve()
        with path.open("rb") as stream:
            payload = stream.read(max_input_bytes + 1)
        if len(payload) > max_input_bytes:
            raise ValueError(f"Local input exceeds {max_input_bytes} bytes: {name}")
        if hashlib.sha256(payload).hexdigest() != item.sha256:
            raise ValueError(f"Local input digest mismatch: {name}")
        resolved.append(ResolvedInput(name, path, item.sha256, payload))
    return ResolvedLocalDataset(canonical_json(spec.semantic_snapshot()), tuple(resolved))
