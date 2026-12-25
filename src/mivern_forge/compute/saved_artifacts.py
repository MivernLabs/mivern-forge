"""Read remote artifacts from accepted workspace results."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from typing import TYPE_CHECKING

from pydantic import JsonValue

from mivern_forge.compute.copies import answered, check_files, check_manifest, fetch_copy
from mivern_forge.compute.profile import ModalProfile
from mivern_forge.compute.records import Receipt, ReceiptOutput
from mivern_forge.compute.remote_follow import same_storage
from mivern_forge.compute.targets import RemoteTarget, Targets
from mivern_forge.pipeline.artifacts import ArtifactRef
from mivern_forge.pipeline.state import Location
from mivern_forge.pipeline.storage import FileArtifactStore

if TYPE_CHECKING:
    from mivern_forge.workspace import ResultRecord


def saved_receipt_output(
    result: ResultRecord, receipt: Receipt, output: str, *, label: str
) -> ReceiptOutput:
    ref, saved = result.outputs[output], receipt.outputs.get(output)
    if (
        saved is None
        or saved.ref != ref
        or receipt.result_key != result.task_key
        or hashlib.sha256(saved.manifest.encode()).hexdigest() != ref.manifest_sha256
    ):
        raise ValueError(f"The {label} does not match its saved receipt")
    return saved


def _no_check() -> None:
    pass


class SavedVolumeMissing(ValueError):
    """The saved Volume no longer exists with its original identity."""


def copy_saved_output(
    store: FileArtifactStore,
    result: ResultRecord,
    receipt: Receipt,
    output: str,
    *,
    label: str,
    profile: ModalProfile | None,
    targets: Targets,
    profile_advice: str = "",
) -> ArtifactRef:
    """Copy a remote accepted output and verify it against its saved receipt."""
    assert result.location is not None
    location = saved_modal_location(
        result.location, label=label, profile=profile, profile_advice=profile_advice
    )
    saved = saved_receipt_output(result, receipt, output, label=label)
    ref = saved.ref
    assert profile is not None  # A saved Modal location requires a matching profile.
    target = open_saved_volume(targets.open(profile), location, label=label)
    check_files(target.files, ref, saved.manifest, _no_check)
    check_manifest(target.files, ref, saved.manifest, _no_check)
    return fetch_copy(target.files, store.root, ref, saved.manifest, _no_check)


def saved_modal_location(
    saved: Mapping[str, JsonValue],
    *,
    label: str,
    profile: ModalProfile | None,
    profile_advice: str = "",
) -> Location:
    """Check the profile against saved storage before making a provider request."""
    if profile is None:
        raise ValueError(
            f"The {label} is on Modal. Reading it needs a profile and allow_modal. "
            "On the command line, add --profile FILE --allow-modal"
        )
    kind = saved.get("kind")
    fields = {name: value for name, value in saved.items() if name != "kind"}
    if not isinstance(kind, str) or (fields.get("volume"), fields.get("environment")) != (
        profile.volume,
        profile.environment,
    ):
        raise ValueError(
            f"The {label} is on the Volume {fields.get('volume')!r} in "
            f"{_environment(fields.get('environment'))}, and the profile names the Volume "
            f"{profile.volume!r} in {_environment(profile.environment)}{profile_advice}"
        )
    return Location(kind, json.dumps(fields, sort_keys=True))


def open_saved_volume(target: RemoteTarget, location: Location, *, label: str) -> RemoteTarget:
    """Check that the named Volume still has its saved identity."""
    if not answered(lambda: same_storage(target, location), _no_check):
        raise SavedVolumeMissing(
            f"The Volume {location.fields.get('volume')!r} with the {label} was deleted or created again"
        )
    return target


def _environment(name: object) -> str:
    return "the default environment" if name is None else f"the environment {name!r}"
