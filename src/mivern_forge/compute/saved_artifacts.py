"""Read remote artifacts from accepted workspace results."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from typing import TYPE_CHECKING

from pydantic import JsonValue

from mivern_forge.compute.copies import answered, check_files, check_manifest, fetch_copy
from mivern_forge.compute.profile import ComputeProfile
from mivern_forge.compute.provider_rules import named_storage, require_location_rules
from mivern_forge.compute.records import Receipt, ReceiptOutput
from mivern_forge.compute.remote import RemoteTarget
from mivern_forge.compute.remote_follow import same_storage
from mivern_forge.compute.targets import Targets
from mivern_forge.pipeline.artifacts import ArtifactRef
from mivern_forge.pipeline.state import Location, StateStore
from mivern_forge.pipeline.storage import FileArtifactStore

if TYPE_CHECKING:
    from mivern_forge.workspace import ResultRecord


def saved_receipt(state: StateStore, result: ResultRecord, *, label: str) -> Receipt:
    if result.result_id is None:
        raise ValueError(f"Missing remote result ID for {label}")
    return Receipt.model_validate_json(state.receipt(result.result_id))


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


class SavedStorageMissing(ValueError):
    """The saved storage no longer exists with its original identity."""


def copy_saved_output(
    store: FileArtifactStore,
    result: ResultRecord,
    receipt: Receipt,
    output: str,
    *,
    label: str,
    profile: ComputeProfile | None,
    targets: Targets,
    profile_advice: str = "",
) -> ArtifactRef:
    """Copy a remote accepted output and verify it against its saved receipt."""
    assert result.location is not None
    location = saved_location(
        result.location, label=label, profile=profile, profile_advice=profile_advice
    )
    saved = saved_receipt_output(result, receipt, output, label=label)
    ref = saved.ref
    assert profile is not None  # A remote read requires a matching profile.
    target = open_saved_storage(targets.open(profile), location, label=label)
    check_files(target.files, ref, saved.manifest, _no_check)
    check_manifest(target.files, ref, saved.manifest, _no_check)
    return fetch_copy(target.files, store.root, ref, saved.manifest, _no_check)


def saved_location(
    saved: Mapping[str, JsonValue],
    *,
    label: str,
    profile: ComputeProfile | None,
    profile_advice: str = "",
) -> Location:
    """Check the profile against saved storage before making a provider request."""
    kind = saved.get("kind")
    rules = require_location_rules(kind)
    assert isinstance(kind, str)
    provider = rules.provider
    if profile is None:
        raise ValueError(
            f"The {label} is on {provider.label}. "
            f"Reading it needs a profile and {provider.approval_parameter}. "
            f"On the command line, add --profile FILE {provider.approval_flag}"
        )
    storage = named_storage(profile)
    if problem := rules.provider_mismatch(storage):
        raise ValueError(f"The {label} is on {provider.label}, {problem}{profile_advice}")
    fields = {name: value for name, value in saved.items() if name != "kind"}
    if not rules.matches(fields, storage):
        raise ValueError(
            f"The {label} is on {rules.profile_mismatch(fields, storage.fields)}{profile_advice}"
        )
    return Location(kind, json.dumps(fields, sort_keys=True))


def open_saved_storage(target: RemoteTarget, location: Location, *, label: str) -> RemoteTarget:
    """Check that the named storage still has its saved identity."""
    if not answered(lambda: same_storage(target, location), _no_check):
        rules = require_location_rules(location.kind)
        raise SavedStorageMissing(rules.missing_storage(location.fields, label))
    return target
