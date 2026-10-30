"""Declarative placement for the fixed, existing-image Modal pipeline host.

Profiles select configuration, not network authority. The CLI's trusted application
composition separately authorizes launch and scopes access to recorded ownership.
Application code already present in the digest-pinned image is trusted, not sandboxed.
"""

from __future__ import annotations

import stat
from collections.abc import Mapping
from datetime import datetime
from pathlib import Path, PurePosixPath
from typing import Literal, Self

from pydantic import ConfigDict, Field, JsonValue, field_validator, model_validator

from mivern_forge.execution._modal_contracts import (
    MAX_CONTROL_BYTES,
    ModalBinding,
    ModalLimits,
    MountedWorkspace,
)
from mivern_forge.execution.authored import AuthoredDocument, authored_worker_key
from mivern_forge.execution.mounted_paths import MountedNamespace, modal_volume_root
from mivern_forge.pipeline.artifacts import Record, canonical_bytes, digest
from mivern_forge.pipeline.authoring import Pipeline
from mivern_forge.pipeline.checkpoint_publication import CheckpointLimits
from mivern_forge.pipeline.operations import code_identity

MAX_PROFILE_BYTES = 32 * 1024
MAX_IMAGE_CODE_BYTES = 1024 * 1024
_BUILTIN_REFERENCES = {
    "mivern_forge.adapters.datasets:PandasAdapter": "pandas",
    "mivern_forge.adapters.datasets.parquet:ParquetAdapter": "parquet",
    "mivern_forge.adapters.training:SentenceTransformersAdapter": "sentence_transformers",
}


class _ProfileRecord(Record):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)


def _absolute(value: str) -> PurePosixPath:
    path = PurePosixPath(value)
    if (
        not path.is_absolute()
        or path.as_posix() != value
        or ".." in path.parts
        or "\\" in value
        or "\x00" in value
        or value.startswith("//")
    ):
        raise ValueError("Profile paths must be canonical absolute POSIX paths")
    return path


def _python_target(reference: str) -> str:
    target, separator, attribute = reference.rpartition(":")
    if not separator or not target or not attribute:
        raise ValueError("Python references require an explicit module:attribute")
    if any(not name.isidentifier() or name.startswith("_") for name in attribute.split(".")):
        raise ValueError("Python references must select public attributes")
    if target.endswith(".py"):
        _absolute(target)
    elif any(not name.isidentifier() for name in target.split(".")):
        raise ValueError("Python references require an installed module or absolute image .py file")
    return target


class ExistingModalVolume(_ProfileRecord):
    name: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
    id: str = Field(pattern=r"^vo-[A-Za-z0-9_-]+$")
    environment: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
    version: Literal[1] = 1
    mount_path: str

    @field_validator("version", mode="before")
    @classmethod
    def explicit_version_one(cls, value: object) -> int:
        if type(value) is not int or value != 1:
            raise ValueError("Only explicit Volume version 1 is supported")
        return value

    @model_validator(mode="after")
    def valid_volume(self) -> Self:
        _absolute(self.mount_path)
        return self


class ModalPaths(_ProfileRecord):
    resources: str
    artifacts: str
    receipts: str
    base_dir: str

    @model_validator(mode="after")
    def valid_paths(self) -> Self:
        for value in (self.resources, self.artifacts, self.receipts, self.base_dir):
            _absolute(value)
        if not PurePosixPath(self.base_dir).is_relative_to(self.resources):
            raise ValueError("Pipeline base_dir must lie within the resource root")
        return self


class ModalProfile(_ProfileRecord):
    image: str = Field(pattern=r"^\S+@sha256:[0-9a-f]{64}$", max_length=512)
    registry_secret: str | None = Field(default=None, pattern=r"^[A-Za-z0-9_.-]{1,64}$")
    volume: ExistingModalVolume
    paths: ModalPaths
    resources: ModalLimits
    checkpoints: CheckpointLimits | None = None
    python_references: tuple[str, ...] = Field(default=(), max_length=256)
    code_dependencies: tuple[str, ...] = Field(default=(), max_length=256)

    @field_validator("registry_secret")
    @classmethod
    def named_registry_secret(cls, value: str | None) -> str | None:
        if value is not None and value.startswith("ap-") and len(value) == 25:
            if value[3:].isalnum():
                raise ValueError("Registry secret names cannot conflict with Modal App IDs")
        return value

    @model_validator(mode="after")
    def valid_profile(self) -> Self:
        _ = self.workspace
        if self.resources.max_control_bytes != MAX_CONTROL_BYTES:
            raise ValueError("The pipeline profile requires the full 1 MiB control allocation")
        if len(set(self.python_references)) != len(self.python_references) or len(
            set(self.code_dependencies)
        ) != len(self.code_dependencies):
            raise ValueError("Image code references and dependencies must be unique")
        mount = PurePosixPath(self.volume.mount_path)
        for reference in self.python_references:
            target = _python_target(reference)
            if target.endswith(".py") and PurePosixPath(target).is_relative_to(mount):
                raise ValueError("Python file references must name image code outside the mount")
        for dependency in self.code_dependencies:
            if _absolute(dependency).is_relative_to(mount):
                raise ValueError("Code dependencies must name image files outside the mount")
        if len(canonical_bytes(self.model_dump(mode="json", warnings="error"))) > MAX_PROFILE_BYTES:
            raise ValueError("Canonical Modal profile exceeds its 32 KiB bound")
        return self

    @property
    def workspace(self) -> MountedWorkspace:
        return MountedWorkspace(
            volume_name=self.volume.name,
            environment_name=self.volume.environment,
            version=self.volume.version,
            mount_path=self.volume.mount_path,
            resource_root=self.paths.resources,
            artifact_root=self.paths.artifacts,
            receipt_root=self.paths.receipts,
        )

    @property
    def key(self) -> str:
        return digest(self.model_dump(mode="json", warnings="error"))

    @property
    def code_sha256(self) -> str:
        package = Path(__file__).parents[1]
        return digest(
            {
                "image": self.image,
                "implementation_sha256": code_identity(
                    package / "execution/modal_profile.py",
                    package / "execution/modal_entrypoint.py",
                    package / "execution/modal_application.py",
                    package / "adapters/execution/configured_modal.py",
                    package / "execution/_modal_sdk.py",
                    package / "execution/_modal_contracts.py",
                    package / "execution/modal.py",
                    package / "execution/mounted_paths.py",
                    package / "cli.py",
                ),
            }
        )

    @property
    def binding(self) -> ModalBinding:
        return ModalBinding(
            workspace=self.workspace,
            limits=self.resources,
            entrypoint_identity=digest({"code": self.code_sha256, "entrypoint": "profiled/v1"}),
            image_identity=digest({"image": self.image, "profile": self.key}),
            worker_key=authored_worker_key(
                profile_key=self.key,
                code_sha256=self.code_sha256,
                checkpoint_limits=self.checkpoints,
            ),
        )

    def admit_python(self, reference: str) -> None:
        """Reject undeclared imports before the YAML loader accesses their code."""
        target = _python_target(reference)
        if reference not in _BUILTIN_REFERENCES and reference not in self.python_references:
            raise ValueError(f"Python reference is outside the Modal image allowlist: {reference}")
        if target.endswith(".py"):
            self._image_file(Path(target))

    def _image_file(self, path: Path) -> None:
        if (
            path.resolve() != path
            or path.is_relative_to(self.volume.mount_path)
            or path.is_relative_to(modal_volume_root(self.volume.id))
        ):
            raise ValueError("Python source must be unredirected image code outside the mount")
        metadata = path.lstat()
        if not stat.S_ISREG(metadata.st_mode) or metadata.st_size > MAX_IMAGE_CODE_BYTES:
            raise ValueError("Image source must be an ordinary file bounded to 1 MiB")

    def admit_dependency(self, path: Path) -> None:
        """Permit only explicitly named image helper files, never mounted source."""
        value = str(path)
        _absolute(value)
        if value not in self.code_dependencies or path.is_relative_to(self.volume.mount_path):
            raise ValueError(f"Code dependency is outside the Modal image allowlist: {value}")
        self._image_file(path)

    def _resource(self, value: object, base: Path, *, expanduser: bool = False) -> Path:
        if not isinstance(value, str) or not value or value.startswith("step:"):
            raise ValueError("Builtin Modal sources require an explicit resource path")
        if value.startswith("~"):
            raise ValueError("Builtin Modal paths must not depend on a worker home directory")
        candidate = Path(value).expanduser() if expanduser else Path(value)
        selected = (base / candidate).resolve()
        if not selected.is_relative_to(Path(self.paths.resources).resolve()):
            raise ValueError("Builtin input escapes the mounted resource namespace")
        return selected

    def _dependencies(self, values: object) -> None:
        if not isinstance(values, list) or any(not isinstance(item, str) for item in values):
            raise ValueError("Code dependencies must be an explicit list of image paths")
        for value in values:
            if not isinstance(value, str):
                raise TypeError("Code dependency must be text")
            self.admit_dependency(Path(value))

    def _call(
        self,
        operation: object,
        inputs: object,
        adapters: Mapping[str, str | None],
        base: Path,
        *,
        depth: int = 0,
    ) -> None:
        if isinstance(operation, dict):
            reference = operation.get("python")
            if not isinstance(reference, str):
                raise ValueError("Invalid explicit Python operation")
            self.admit_python(reference)
        elif isinstance(operation, str):
            alias, _, method = operation.rpartition(".")
            adapter = adapters.get(alias)
            if adapter == "pandas" and method in {"read_csv", "read_parquet"}:
                if not isinstance(inputs, dict):
                    raise ValueError("Dataset source inputs must be named")
                self._resource(inputs.get("path"), base)
            elif adapter == "parquet" and method == "read_shards":
                if not isinstance(inputs, dict) or not isinstance(inputs.get("files"), list):
                    raise ValueError("Parquet source inputs require explicit pinned files")
                for shard in inputs["files"]:
                    if not isinstance(shard, dict):
                        raise ValueError("Parquet source pins must be named records")
                    self._resource(shard.get("path"), base, expanduser=True)
        if not isinstance(inputs, dict):
            raise ValueError("Operation inputs must be named")
        training = (
            isinstance(operation, str)
            and operation.rpartition(".")[2] == "train"
            and adapters.get(operation.rpartition(".")[0]) == "sentence_transformers"
        )
        for name, value in inputs.items():
            if training and name == "request" and isinstance(value, dict):
                self._input(value.get("dataset"), adapters, base, dataset=True, depth=depth + 1)
            else:
                self._input(value, adapters, base, depth=depth + 1)

    def _input(
        self,
        value: object,
        adapters: Mapping[str, str | None],
        base: Path,
        *,
        dataset: bool = False,
        depth: int = 0,
    ) -> None:
        if depth > 32:
            raise ValueError("Dataset declarations exceed the nesting limit")
        if not isinstance(value, dict):
            return
        if set(value) == {"metadata_of"}:
            self._input(value["metadata_of"], adapters, base, dataset=True, depth=depth + 1)
            return
        if "from" not in value or not (
            dataset or {"fields", "prepare", "requirement"} & value.keys()
        ):
            return
        self._input(value["from"], adapters, base, dataset=True, depth=depth + 1)
        calls = value.get("prepare", [])
        if not isinstance(calls, list):
            raise ValueError("Dataset preparation must be a list")
        fields = value.get("fields")
        if isinstance(fields, dict) and set(fields) == {"resolve"}:
            resolver = fields["resolve"]
            if not isinstance(resolver, dict):
                raise ValueError("Invalid dataset field resolver")
            calls = [*calls, resolver]
        for call in calls:
            if not isinstance(call, dict):
                raise ValueError("Invalid dataset preparation call")
            operation = call.get("operation")
            if "python" in call:
                operation = {"python": call["python"]}
            self._dependencies(call.get("code_dependencies", []))
            self._call(operation, call.get("inputs", {}), adapters, base, depth=depth + 1)

    def admit_configuration(self, data: Mapping[str, JsonValue]) -> datetime:
        """Check embedded executor selection without importing code or inspecting resources."""
        from mivern_forge.config import _PipelineSpec

        spec = _PipelineSpec.model_validate_json(canonical_bytes(dict(data)))
        if spec.executor.type != "modal" or spec.executor.profile != self:
            raise ValueError("Document executor differs from the fixed Modal profile")
        deadline = spec.executor.deadline
        if deadline is None or deadline.utcoffset() is None:
            raise ValueError("Builtin Modal pipelines require an aware absolute deadline")
        return deadline

    def admit_document(
        self, document: AuthoredDocument, *, namespace: MountedNamespace | None = None
    ) -> None:
        """Admit known resource placement and declared code before loading the graph.

        These checks do not infer the meaning of arbitrary custom function parameters.
        User code from the selected pinned image is trusted execution, not a sandbox.
        """
        from mivern_forge.config import _PipelineSpec

        self.admit_configuration(document.data)
        if document.base_dir != self.paths.base_dir:
            raise ValueError("Authored pipeline base_dir differs from the fixed Modal profile")
        base = Path(document.base_dir)
        roots = (self.paths.resources, self.paths.artifacts, self.paths.receipts)
        if namespace is not None:
            namespace.validate_workspace(self.workspace)
            base = namespace.resolve(base)
        elif base.resolve() != base or any(Path(root).resolve() != Path(root) for root in roots):
            raise ValueError("Mounted resource and output paths must not redirect through symlinks")
        spec = _PipelineSpec.model_validate_json(canonical_bytes(document.data))
        adapters: dict[str, str | None] = {}
        if spec.registry is not None:
            self.admit_python(spec.registry)
        for name, adapter in spec.adapters.items():
            if adapter.python is not None:
                self.admit_python(adapter.python)
            kind = adapter.type or _BUILTIN_REFERENCES.get(adapter.python or "")
            adapters[name] = kind
            if kind == "sentence_transformers":
                if adapter.config.get("device", "cpu") != "cpu":
                    raise ValueError("The builtin Modal profile supports CPU model execution only")
                self._resource(adapter.config.get("model"), base)
        for step in spec.steps.values():
            self._dependencies(step.code_dependencies)
            operation: object = (
                step.operation.model_dump(mode="python")
                if not isinstance(step.operation, str)
                else step.operation
            )
            self._call(operation, step.inputs, adapters, base)

    def load_pipeline(self, data: dict[str, JsonValue], base: Path) -> Pipeline:
        """Compile packaged code in the worker without recursively creating Modal clients."""
        from mivern_forge.adapters.execution.local import LocalExecutor
        from mivern_forge.config import load_pipeline_document

        return load_pipeline_document(
            data,
            base_dir=base,
            execution_override=LocalExecutor(),
            admit_python=self.admit_python,
            admit_dependency=self.admit_dependency,
        )
