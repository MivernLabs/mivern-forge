from __future__ import annotations

import hashlib
import json
from collections.abc import Callable
from pathlib import Path, PurePosixPath
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

SHA256 = r"^[0-9a-f]{64}$"
CONTRACT = r"^[a-z][a-z0-9_.-]*/v[1-9][0-9]*$"
NAME = r"^[A-Za-z][A-Za-z0-9_.-]*$"


def canonical_bytes(value: Any) -> bytes:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    ).encode("utf-8")


def ordered_bytes(value: Any) -> bytes:
    """Encode a value of the user. A step can depend on the order of the entries of a dictionary."""
    text = json.dumps(value, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    return text.encode("utf-8")


def digest(value: Any) -> str:
    return hashlib.sha256(canonical_bytes(value)).hexdigest()


def file_digest(path: Path, check: Callable[[], None] | None = None) -> tuple[str, int]:
    """Return the SHA-256 and the size of a file. An exception from ``check`` stops the work."""
    checksum, size = hashlib.sha256(), 0
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            if check is not None:
                check()
            checksum.update(chunk)
            size += len(chunk)
    return checksum.hexdigest(), size


def relative_path(value: str) -> str:
    path = PurePosixPath(value)
    if (
        not value
        or path.is_absolute()
        or "\\" in value
        or any(part in {"", ".", ".."} for part in value.split("/"))
    ):
        raise ValueError("Artifact paths must be normalized relative POSIX paths")
    return value


class Record(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class Producer(Record):
    operation: str = Field(pattern=r"^[a-z][a-z0-9_.-]*@[1-9][0-9]*$")
    code_sha256: str = Field(pattern=SHA256)
    environment_sha256: str = Field(pattern=SHA256)
    task_key: str = Field(pattern=SHA256)


class ArtifactIdentity(Record):
    artifact_id: str = Field(pattern=SHA256)
    kind: str = Field(min_length=1)
    contract: str = Field(pattern=CONTRACT)


class ArtifactRef(ArtifactIdentity):
    manifest_sha256: str = Field(pattern=SHA256)
    path: str

    _path = field_validator("path")(relative_path)

    @model_validator(mode="after")
    def immutable_identity(self) -> ArtifactRef:
        if self.artifact_id != self.manifest_sha256:
            raise ValueError("Artifact identity must match its immutable manifest digest")
        return self

    def identity(self) -> ArtifactIdentity:
        return ArtifactIdentity(
            artifact_id=self.artifact_id, kind=self.kind, contract=self.contract
        )


class Payload(Record):
    path: str
    sha256: str = Field(pattern=SHA256)
    size_bytes: int = Field(ge=0)
    media_type: str = Field(min_length=1)

    _path = field_validator("path")(relative_path)


class Licence(Record):
    expression: str = Field(min_length=1)
    scope: str = Field(min_length=1)
    evidence: tuple[str, ...] = ()
    attribution: tuple[str, ...] = ()


class Split(Record):
    name: str = Field(pattern=NAME)
    rows: int = Field(ge=0)
    grouping: tuple[str, ...] = ()


class ArtifactManifest(Record):
    api_version: Literal["mivern.artifact/v1"] = "mivern.artifact/v1"
    kind: str = Field(min_length=1)
    contract: str = Field(pattern=CONTRACT)
    producer: Producer
    payloads: tuple[Payload, ...] = Field(min_length=1)
    lineage: tuple[ArtifactIdentity, ...] = ()
    licences: tuple[Licence, ...] = ()
    provenance: dict[str, Any] = Field(default_factory=dict)
    splits: tuple[Split, ...] = ()
    metadata: dict[str, Any] = Field(default_factory=dict)

    @model_validator(mode="after")
    def unique_descriptors(self) -> ArtifactManifest:
        if len({item.path for item in self.payloads}) != len(self.payloads):
            raise ValueError("Duplicate artifact payload path")
        if len({item.name for item in self.splits}) != len(self.splits):
            raise ValueError("Duplicate artifact split")
        return self

    def encode(self) -> bytes:
        return canonical_bytes(self.model_dump(mode="json"))


class ArtifactDraft(Record):
    kind: str = Field(min_length=1)
    contract: str = Field(pattern=CONTRACT)
    # Paths point into the operation's private output directory, not into a store.
    files: dict[str, str] = Field(min_length=1)
    licences: tuple[Licence, ...] = ()
    provenance: dict[str, Any] = Field(default_factory=dict)
    splits: tuple[Split, ...] = ()
    metadata: dict[str, Any] = Field(default_factory=dict)

    @field_validator("files")
    @classmethod
    def safe_payload_paths(cls, value: dict[str, str]) -> dict[str, str]:
        for path, media_type in value.items():
            relative_path(path)
            if not media_type:
                raise ValueError("Payload media type is required")
        return value


class ContractRegistry:
    def __init__(self) -> None:
        self._validators: dict[str, Callable[[Path, ArtifactManifest], None]] = {}

    def register(self, contract: str, validator: Callable[[Path, ArtifactManifest], None]) -> None:
        if contract in self._validators:
            raise ValueError(f"Duplicate contract registration: {contract}")
        self._validators[contract] = validator

    def copy(self) -> ContractRegistry:
        result = ContractRegistry()
        result._validators = self._validators.copy()
        return result

    def ensure(self, contract: str, validator: Callable[[Path, ArtifactManifest], None]) -> None:
        """Register a shared contract once, rejecting a different validator under its name."""
        if contract not in self._validators:
            self.register(contract, validator)
        elif self._validators[contract] is not validator:
            raise ValueError(f"Conflicting contract registration: {contract}")

    def require(self, contract: str) -> None:
        if contract not in self._validators:
            raise ValueError(f"Unsupported artifact contract: {contract}")

    def validate(self, root: Path, manifest: ArtifactManifest) -> None:
        self.require(manifest.contract)
        self._validators[manifest.contract](root, manifest)
