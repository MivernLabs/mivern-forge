"""Fixed image entrypoint for the declarative Modal executor.

The environment profile scopes worker configuration. It never grants submission
authority to a laptop process, even when that process can import this function.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

from mivern_forge.execution._modal_contracts import MountedVolumeAccess, WorkerEnvelope
from mivern_forge.execution._modal_sdk import ModalMountedVolumeIO
from mivern_forge.execution.authored import AuthoredInvocation
from mivern_forge.execution.modal_profile import MAX_PROFILE_BYTES, ModalProfile
from mivern_forge.execution.modal_worker import run_mounted_authored_pipeline
from mivern_forge.execution.mounted_paths import MountedNamespace, modal_volume_root
from mivern_forge.pipeline.artifacts import canonical_bytes

MODAL_PROFILE_ENV = "MIVERN_FORGE_MODAL_PROFILE"


def run_profiled_pipeline(envelope_json: str) -> str:
    """Run only in a Modal function with the exact fixed image profile and binding."""
    profile_json = os.environ.get(MODAL_PROFILE_ENV)
    if profile_json is None or len(profile_json.encode("utf-8")) > MAX_PROFILE_BYTES:
        raise ValueError("A bounded fixed Modal image profile is required")
    profile = ModalProfile.model_validate_json(profile_json)
    if canonical_bytes(profile.model_dump(mode="json")).decode("utf-8") != profile_json:
        raise ValueError("Fixed Modal image profile must use canonical JSON")
    if len(envelope_json.encode("utf-8")) > profile.resources.max_control_bytes:
        raise ValueError("Modal worker envelope exceeds its control allocation")
    envelope = WorkerEnvelope[AuthoredInvocation].model_validate_json(envelope_json)
    binding = profile.binding
    if envelope.binding != binding:
        raise ValueError("Worker envelope differs from the fixed image profile binding")
    if envelope.intent.request.action.document.base_dir != profile.paths.base_dir:
        raise ValueError("Worker document base_dir differs from the fixed image profile")
    if (
        profile.admit_configuration(envelope.intent.request.action.document.data)
        != envelope.intent.deadline
    ):
        raise ValueError("Document deadline differs from the immutable invocation deadline")

    # These public SDK context APIs do not perform network I/O. Profile JSON alone
    # must not turn this importable entrypoint into an authorized local Volume client.
    from modal import Volume, current_function_call_id, is_local

    if is_local() or not current_function_call_id():
        raise RuntimeError("The profiled entrypoint requires an active Modal function call")
    volume = Volume.from_id(profile.volume.id)

    def admit_mounted(access: MountedVolumeAccess) -> datetime:
        if access.volume_id != profile.volume.id:
            raise ValueError("Mounted I/O requires the exact configured existing Volume")
        if is_local() or not current_function_call_id():
            raise RuntimeError("Mounted I/O requires the active Modal function context")
        return datetime.now(UTC) + timedelta(seconds=profile.resources.rpc_timeout_seconds)

    io = ModalMountedVolumeIO(
        volume,
        timeout=profile.resources.rpc_timeout_seconds,
        expected_volume_id=profile.volume.id,
        admit_network=admit_mounted,
    )
    mount = Path(profile.volume.mount_path)
    # SDK 1.5.5 exposes a named mount as an alias to this exact Volume's
    # physical root. The worker checks the mapping again after every reload.
    namespace = MountedNamespace(
        str(mount),
        canonical_root=modal_volume_root(profile.volume.id) if mount.is_symlink() else None,
    )
    return run_mounted_authored_pipeline(
        envelope_json,
        binding=binding,
        profile_key=profile.key,
        code_sha256=profile.code_sha256,
        load_pipeline=profile.load_pipeline,
        admit_document=lambda document: profile.admit_document(document, namespace=namespace),
        volume=io,
        checkpoint_limits=profile.checkpoints,
        namespace=namespace,
    )
