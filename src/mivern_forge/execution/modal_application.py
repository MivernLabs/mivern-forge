"""Built-in exact-invocation admission for declaratively configured Modal pipelines."""

from __future__ import annotations

import copy
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Self

from pydantic import ConfigDict, Field, JsonValue, model_validator

from mivern_forge.adapters.execution.modal import ModalExecutor, ModalPipelineClient
from mivern_forge.execution._modal_contracts import (
    AppAccess,
    CancelAccess,
    ModalNetworkAction,
    SubmitAccess,
    WorkerEnvelope,
    control_relative_path,
    log_relative_path,
)
from mivern_forge.execution._modal_sdk import ModalLiveExecutionDisabled, ModalSdkTransport
from mivern_forge.execution._persistence import DurableFiles
from mivern_forge.execution.authored import AuthoredInvocation, AuthoredResult
from mivern_forge.execution.invocations import InvocationController
from mivern_forge.execution.modal import ModalInvocationProvider
from mivern_forge.execution.modal_entrypoint import MODAL_PROFILE_ENV, run_profiled_pipeline
from mivern_forge.execution.modal_profile import ModalProfile
from mivern_forge.pipeline.artifacts import SHA256, Record, canonical_bytes, digest


class _RunSelection(Record):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    document_sha256: str = Field(pattern=SHA256)
    profile_key: str = Field(pattern=SHA256)
    job_id: str = Field(pattern=r"^[0-9a-f]{32}$")
    run_id: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
    deadline: datetime

    @model_validator(mode="after")
    def aware_deadline(self) -> Self:
        if self.deadline.utcoffset() is None:
            raise ValueError("Modal selection deadline requires a timezone")
        return self


def _image(profile: ModalProfile) -> object:
    # SDK import/composition happens only after exact submission admission.
    from modal import Image

    if profile.registry_secret is not None:
        from modal import Secret

        secret = Secret.from_name(
            profile.registry_secret, environment_name=profile.volume.environment
        )
        return Image.from_registry(profile.image, secret=secret)
    return Image.from_registry(profile.image)


def _now(clock: Callable[[], datetime]) -> datetime:
    value = clock()
    if value.utcoffset() is None:
        raise ValueError("Modal application clock requires a timezone")
    return value


class _ProfileApplication:
    def __init__(
        self,
        profile: ModalProfile,
        document: dict[str, JsonValue],
        selection: _RunSelection,
        root: Path,
        *,
        allow_launch: bool,
        clock: Callable[[], datetime],
    ) -> None:
        self.profile = profile
        self.document = copy.deepcopy(document)
        self.selection = selection
        self.root = root
        self.allow_launch = allow_launch
        self.clock = clock
        self.controllers: dict[str, InvocationController[AuthoredInvocation, AuthoredResult]] = {}

    def controller(
        self, request: AuthoredInvocation
    ) -> InvocationController[AuthoredInvocation, AuthoredResult]:
        request = AuthoredInvocation.model_validate_json(request.model_dump_json(warnings="error"))
        document = request.action.document
        if (
            request.job_id != self.selection.job_id
            or document.data != self.document
            or document.base_dir != self.profile.paths.base_dir
            or document.run_id != self.selection.run_id
        ):
            raise ValueError("Modal phase differs from the exact selected pipeline")
        if request.invocation_id in self.controllers:
            return self.controllers[request.invocation_id]
        request_json = request.model_dump_json(warnings="error")
        binding = self.profile.binding
        provider: ModalInvocationProvider[AuthoredInvocation, AuthoredResult]

        def admit(action: ModalNetworkAction) -> datetime:
            owned = provider.owned_invocation(
                job_id=request.job_id, invocation_id=request.invocation_id
            )
            if owned is None:
                raise ValueError("Modal access requires the exact durable invocation")
            envelope = owned.envelope
            if (
                envelope.intent.request.model_dump_json(warnings="error") != request_json
                or envelope.binding != binding
                or envelope.intent.deadline != self.selection.deadline
            ):
                raise ValueError("Modal access differs from the selected request or binding")
            if isinstance(action, SubmitAccess):
                submitted = WorkerEnvelope[AuthoredInvocation].model_validate_json(
                    action.envelope_json
                )
                if submitted != envelope or not owned.launch_claimed:
                    raise ValueError("Modal submission differs from its permanent claim")
                if not self.allow_launch or _now(self.clock) >= self.selection.deadline:
                    raise ModalLiveExecutionDisabled("Modal launch authority is absent or expired")
                if owned.app is not None and owned.app.volume_id != self.profile.volume.id:
                    raise ValueError("Modal submission resolved a different existing Volume")
                return self.selection.deadline
            if isinstance(action, AppAccess):
                if owned.app is None or action.app_id != owned.app.app_id:
                    raise ValueError("Modal app access requires the exact owned app")
            elif isinstance(action, CancelAccess):
                if owned.call_id is None or action.call_id != owned.call_id:
                    raise ValueError("Modal cancellation requires the exact owned call")
            else:
                if (
                    owned.app is None
                    or owned.app.volume_id != self.profile.volume.id
                    or action.volume_id != owned.app.volume_id
                ):
                    raise ValueError("Modal collection requires the exact owned Volume")
                paths = {
                    control_relative_path(binding.workspace, envelope.handle, "started.json"),
                    control_relative_path(binding.workspace, envelope.handle, "terminal.json"),
                }
                paths.update(
                    log_relative_path(binding.workspace, envelope.handle, sequence)
                    for sequence in range(1, binding.limits.max_log_entries + 1)
                )
                if action.path not in paths or action.max_bytes > binding.limits.max_control_bytes:
                    raise ValueError("Modal collection exceeds this invocation's control namespace")
            # Cleanup and collection control only already owned work; expiry never
            # converts them into permission for a new phase or replacement app.
            return _now(self.clock) + timedelta(seconds=binding.limits.rpc_timeout_seconds)

        transport = ModalSdkTransport(
            binding,
            image_factory=lambda: _image(self.profile),
            entrypoint=run_profiled_pipeline,
            function_environment={
                MODAL_PROFILE_ENV: canonical_bytes(self.profile.model_dump(mode="json")).decode(
                    "utf-8"
                )
            },
            expected_volume_id=self.profile.volume.id,
            admit_network=admit,
            clock=self.clock,
        )
        phase_root = self.root / "phases" / request.invocation_id
        provider = ModalInvocationProvider(
            phase_root / "provider",
            request_model=AuthoredInvocation,
            result_model=AuthoredResult,
            worker_key=binding.worker_key,
            transport=transport,
        )
        controller = InvocationController(
            phase_root / "controller",
            provider,
            AuthoredInvocation,
            AuthoredResult,
            worker_key=binding.worker_key,
            clock=self.clock,
        )
        if controller.status(request.invocation_id) is None:
            if not self.allow_launch or _now(self.clock) >= self.selection.deadline:
                raise ModalLiveExecutionDisabled(
                    "Modal planning and execution launch remote workers. Pass --allow-modal "
                    "to authorize this exact YAML profile and absolute deadline."
                )
        self.controllers[request.invocation_id] = controller
        return controller


def open_profiled_executor(
    profile: ModalProfile,
    *,
    document: Mapping[str, JsonValue],
    deadline: datetime,
    workspace: Path,
    allow_launch: bool = False,
    run_id: str | None = None,
    clock: Callable[[], datetime] | None = None,
) -> ModalExecutor:
    """Bind one exact YAML run; records configure it, while the caller authorizes launches.

    Construction performs no SDK access or remote resource binding. Missing launch
    authority is rejected before creating a selection or a permanent dispatch claim.
    Existing selections can reattach after expiry, subject to exact owned evidence.
    """
    profile = ModalProfile.model_validate_json(profile.model_dump_json(warnings="error"))
    data = copy.deepcopy(dict(document))
    canonical_bytes(data)
    if profile.admit_configuration(data) != deadline:
        raise ValueError("Modal executor selection differs from its document deadline")
    if deadline.utcoffset() is None:
        raise ValueError("Modal deadline requires a timezone")
    workspace = workspace.resolve()
    if workspace.is_relative_to(profile.volume.mount_path):
        raise ValueError("Modal controller workspace must be local POSIX storage outside the mount")
    clock = clock or (lambda: datetime.now(UTC))
    identity = copy.deepcopy(data)
    executor = identity.get("executor")
    if isinstance(executor, dict):
        executor.pop("deadline", None)
    selected = (
        run_id or "run-" + digest({"data": identity, "base_dir": profile.paths.base_dir})[:24]
    )
    selection = _RunSelection(
        document_sha256=digest(data),
        profile_key=profile.key,
        job_id=digest({"data": identity, "run_id": selected})[:32],
        run_id=selected,
        deadline=deadline,
    )
    root = workspace / "modal" / selection.job_id
    files = DurableFiles(root)
    payload = files.read("selection.json")
    if payload is None:
        if not allow_launch or _now(clock) >= deadline:
            raise ModalLiveExecutionDisabled(
                "Modal planning and execution launch remote workers. Pass --allow-modal "
                "to authorize this exact YAML profile and absolute deadline."
            )
        with files.lock("selection.lock"):
            payload = files.read("selection.json")
            if payload is None:
                files.write("selection.json", selection.model_dump_json().encode(), exclusive=True)
                payload = files.read("selection.json")
    if payload is None or _RunSelection.model_validate_json(payload) != selection:
        raise ValueError("Modal run selection changed; retain its original document and deadline")
    application = _ProfileApplication(
        profile, data, selection, root, allow_launch=allow_launch, clock=clock
    )
    return ModalExecutor(
        ModalPipelineClient(
            application.controller, job_id=selection.job_id, deadline=deadline, clock=clock
        ),
        base_dir=profile.paths.base_dir,
        run_id=selected,
    )
