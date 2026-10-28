"""SDK-free contracts for one owned Modal invocation on an existing Volume v1."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime
from pathlib import PurePosixPath
from typing import Annotated, Generic, Literal, Protocol, Self

from pydantic import ConfigDict, Field, field_validator, model_validator

from mivern_forge.execution.invocations import (
    InvocationIntent,
    InvocationRecord,
    ProviderHandle,
    RequestT,
    ResultT,
)
from mivern_forge.pipeline.artifacts import SHA256, Record, digest

MAX_CONTROL_BYTES = 1024 * 1024
STOPPED = 5


class _StrictRecord(Record):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)


def _absolute_path(value: str) -> PurePosixPath:
    path = PurePosixPath(value)
    if (
        not path.is_absolute()
        or str(path) != value
        or ".." in path.parts
        or "\\" in value
        or "\x00" in value
        or value.startswith("//")
    ):
        raise ValueError("Mounted paths must be normalized absolute POSIX paths")
    return path


class MountedWorkspace(_StrictRecord):
    volume_name: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
    environment_name: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
    version: Literal[1] = 1
    mount_path: str
    resource_root: str
    artifact_root: str
    receipt_root: str

    @field_validator("version", mode="before")
    @classmethod
    def explicit_version_one(cls, value: object) -> int:
        if type(value) is not int or value != 1:
            raise ValueError("Only explicit Volume version 1 is supported")
        return value

    @model_validator(mode="after")
    def valid_paths(self) -> Self:
        mount = _absolute_path(self.mount_path)
        if mount in {PurePosixPath("/"), PurePosixPath("/root"), PurePosixPath("/tmp")}:
            raise ValueError("Unsupported Modal mount path")
        roots = [
            _absolute_path(value)
            for value in (self.resource_root, self.artifact_root, self.receipt_root)
        ]
        if any(root == mount or not root.is_relative_to(mount) for root in roots):
            raise ValueError("Workspace roots must be strictly beneath the mount")
        for index, root in enumerate(roots):
            if any(
                root.is_relative_to(other) or other.is_relative_to(root)
                for other in roots[index + 1 :]
            ):
                raise ValueError("Resource, artifact and receipt roots must be disjoint")
        return self


class ModalLimits(_StrictRecord):
    cpu: float = Field(gt=0, allow_inf_nan=False)
    memory_mb: int = Field(gt=0)
    timeout_seconds: int = Field(gt=0)
    startup_timeout_seconds: int = Field(gt=0)
    rpc_timeout_seconds: float = Field(gt=0, allow_inf_nan=False)
    max_control_bytes: int = Field(default=MAX_CONTROL_BYTES, ge=1, le=MAX_CONTROL_BYTES)
    max_log_entries: int = Field(default=1000, ge=1, le=1000)


class ModalBinding(_StrictRecord):
    workspace: MountedWorkspace
    limits: ModalLimits
    entrypoint_identity: str = Field(pattern=SHA256)
    image_identity: str = Field(pattern=SHA256)
    worker_key: str = Field(min_length=1, max_length=256)

    @property
    def key(self) -> str:
        return digest(self.model_dump(mode="json"))


def intent_digest(intent: InvocationIntent[RequestT]) -> str:
    return digest(intent.model_dump(mode="json"))


def stable_handle(
    intent: InvocationIntent[RequestT], binding: ModalBinding, *, provider_id: str
) -> ProviderHandle:
    return ProviderHandle(
        job_id=intent.job_id,
        invocation_id=intent.invocation_id,
        provider_id=provider_id,
        token=digest(
            {
                "intent": intent.model_dump(mode="json"),
                "binding_sha256": binding.key,
                "provider_id": provider_id,
            }
        ),
    )


class WorkerEnvelope(_StrictRecord, Generic[RequestT]):
    intent: InvocationIntent[RequestT]
    handle: ProviderHandle
    binding: ModalBinding

    @model_validator(mode="after")
    def owned(self) -> Self:
        if self.intent.worker_key != self.binding.worker_key:
            raise ValueError("Envelope worker identity mismatch")
        expected = stable_handle(self.intent, self.binding, provider_id=self.handle.provider_id)
        if self.handle != expected:
            raise ValueError("Envelope handle does not own this intent and binding")
        return self


class WorkerSucceeded(_StrictRecord, Generic[ResultT]):
    state: Literal["succeeded"] = "succeeded"
    result: ResultT


class WorkerStopped(_StrictRecord):
    state: Literal["failed", "cancelled"]
    detail: str = Field(max_length=4096)


class WorkerReceipt(InvocationRecord, Generic[ResultT]):
    handle: ProviderHandle
    intent_sha256: str = Field(pattern=SHA256)
    binding_sha256: str = Field(pattern=SHA256)
    worker_key: str = Field(min_length=1, max_length=256)
    ended_at: datetime
    outcome: Annotated[WorkerSucceeded[ResultT] | WorkerStopped, Field(discriminator="state")]

    @model_validator(mode="after")
    def valid_terminal(self) -> Self:
        if (self.handle.job_id, self.handle.invocation_id) != (self.job_id, self.invocation_id):
            raise ValueError("Worker receipt handle identity mismatch")
        if self.ended_at.tzinfo is None:
            raise ValueError("Worker end time requires a timezone")
        if isinstance(self.outcome, WorkerSucceeded):
            result = self.outcome.result
            if (result.job_id, result.invocation_id) != (self.job_id, self.invocation_id):
                raise ValueError("Worker result identity mismatch")
        return self

    def validate_envelope(self, envelope: WorkerEnvelope[RequestT]) -> None:
        intent = envelope.intent
        if (
            (self.job_id, self.invocation_id) != (intent.job_id, intent.invocation_id)
            or self.handle != envelope.handle
            or self.intent_sha256 != intent_digest(intent)
            or self.binding_sha256 != envelope.binding.key
            or self.worker_key != intent.worker_key
        ):
            raise ValueError("Worker receipt does not own the accepted envelope")
        if self.ended_at < intent.created_at:
            raise ValueError("Worker receipt precedes invocation creation")
        if isinstance(self.outcome, WorkerSucceeded) and self.ended_at > intent.deadline:
            raise ValueError("Worker success exceeds the original deadline")


def validate_receipt(receipt: WorkerReceipt[ResultT], envelope: WorkerEnvelope[RequestT]) -> None:
    receipt.validate_envelope(envelope)


class AppIdentity(_StrictRecord):
    app_id: str = Field(pattern=r"^ap-[A-Za-z0-9_-]+$")
    volume_id: str = Field(pattern=r"^vo-[A-Za-z0-9_-]+$")


class ModalInvocationOwnership(_StrictRecord, Generic[RequestT]):
    """Validated journal evidence, without permission to dispatch or perform I/O."""

    envelope: WorkerEnvelope[RequestT]
    launch_claimed: bool
    app: AppIdentity | None
    call_id: str | None = Field(pattern=r"^fc-[A-Za-z0-9_-]+$")

    @model_validator(mode="after")
    def ordered_evidence(self) -> Self:
        if self.app is not None and not self.launch_claimed:
            raise ValueError("App evidence requires a permanent launch claim")
        if self.call_id is not None and self.app is None:
            raise ValueError("Call evidence requires the owned app and Volume")
        return self


class SubmitAccess(_StrictRecord):
    kind: Literal["submit"] = "submit"
    envelope_json: str


class AppAccess(_StrictRecord):
    kind: Literal["app"] = "app"
    action: Literal["observe", "stop"]
    app_id: str = Field(pattern=r"^ap-[A-Za-z0-9_-]+$")


class CancelAccess(_StrictRecord):
    kind: Literal["cancel"] = "cancel"
    call_id: str = Field(pattern=r"^fc-[A-Za-z0-9_-]+$")


class ControlReadAccess(_StrictRecord):
    kind: Literal["control_read"] = "control_read"
    volume_id: str = Field(pattern=r"^vo-[A-Za-z0-9_-]+$")
    path: str
    max_bytes: int = Field(ge=0, le=MAX_CONTROL_BYTES)

    @field_validator("path")
    @classmethod
    def relative_control_path(cls, value: str) -> str:
        path = PurePosixPath(value)
        if (
            not value
            or value == "."
            or path.is_absolute()
            or str(path) != value
            or ".." in path.parts
            or "\\" in value
            or "\x00" in value
        ):
            raise ValueError("Control paths must be normalized relative POSIX paths")
        return value


ModalNetworkAction = Annotated[
    SubmitAccess | AppAccess | CancelAccess | ControlReadAccess, Field(discriminator="kind")
]
# Admission callbacks are trusted application code, not authority inferred from a record.
ModalNetworkAdmission = Callable[[ModalNetworkAction], datetime]


class MountedVolumeAccess(_StrictRecord):
    kind: Literal["mounted_volume"] = "mounted_volume"
    action: Literal["commit", "reload"]
    volume_id: str = Field(pattern=r"^vo-[A-Za-z0-9_-]+$")


ModalMountedVolumeAdmission = Callable[[MountedVolumeAccess], datetime]


class AppEvidence(_StrictRecord):
    app_id: str = Field(pattern=r"^ap-[A-Za-z0-9_-]+$")
    present: bool
    lifecycle_state: int | None
    task_count: int = Field(ge=0)

    @property
    def quiet(self) -> bool:
        return self.present and self.lifecycle_state == STOPPED and self.task_count == 0


def control_relative_path(
    workspace: MountedWorkspace,
    handle: ProviderHandle,
    name: Literal["started.json", "terminal.json"],
) -> str:
    if name not in {"started.json", "terminal.json"}:
        raise ValueError("Unknown control record name")
    if len(handle.token) != 64 or any(
        character not in "0123456789abcdef" for character in handle.token
    ):
        raise ValueError("Control namespace requires a stable SHA-256 handle token")
    root = PurePosixPath(workspace.receipt_root).relative_to(workspace.mount_path)
    return str(
        root / "jobs" / handle.job_id / "invocations" / handle.invocation_id / handle.token / name
    )


def log_relative_path(workspace: MountedWorkspace, handle: ProviderHandle, sequence: int) -> str:
    if type(sequence) is not int or sequence < 1:
        raise ValueError("Log sequence must be a positive integer")
    terminal = PurePosixPath(control_relative_path(workspace, handle, "terminal.json"))
    return str(terminal.parent / "logs" / f"{sequence:04d}.json")


class ModalTransport(Protocol):
    @property
    def binding(self) -> ModalBinding: ...

    def submit(
        self,
        envelope_json: str,
        *,
        app_started: Callable[[AppIdentity], None],
        call_submitted: Callable[[str], None],
    ) -> None: ...

    def observe_app(self, app_id: str) -> AppEvidence: ...

    def cancel_call(self, call_id: str) -> None: ...

    def stop_app(self, app_id: str) -> None: ...

    def read_control(self, volume_id: str, path: str, *, max_bytes: int) -> bytes | None: ...
