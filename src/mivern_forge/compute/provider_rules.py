"""Dispatch to the compute providers and saved locations supported by this Forge."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from functools import partial
from typing import Any, Generic, Protocol, TypeVar

from pydantic import JsonValue

from mivern_forge.compute.inventory import RequestCheck
from mivern_forge.compute.modal import CALL_KIND, ModalVolume, _open_modal
from mivern_forge.compute.modal_limits import check_modal_request
from mivern_forge.compute.modal_logs import LogView, read_modal_output
from mivern_forge.compute.profile import ComputeProfile, ModalProfile, VastProfile
from mivern_forge.compute.r2 import R2Location, bucket_label
from mivern_forge.compute.r2_credentials import ParentKey
from mivern_forge.compute.r2_objects import R2Bucket
from mivern_forge.compute.records import ComputeRequest
from mivern_forge.compute.remote import RemoteTarget
from mivern_forge.compute.vast import FINISH_MARGIN_SECONDS, INSTANCE_KIND, VastProvider
from mivern_forge.compute.vast_cleanup import end_old_machines
from mivern_forge.compute.vast_client import VastClient, VastKey
from mivern_forge.compute.vast_limits import (
    FIELD_ADVICE,
    check_vast_request,
    rental_terms,
    transfer_cost,
    vast_costs,
)
from mivern_forge.compute.vast_logs import read_vast_output
from mivern_forge.compute.vast_offers import RentalTerms
from mivern_forge.pipeline.state import MAX_INFRASTRUCTURE_RETRIES

_Fields = Mapping[str, JsonValue]
ProfileT = TypeVar("ProfileT", bound=ComputeProfile)
ProfileT_contra = TypeVar("ProfileT_contra", bound=ComputeProfile, contravariant=True)


class StepCosts(Protocol[ProfileT_contra]):
    def __call__(
        self,
        step: str,
        request: ComputeRequest,
        profile: ProfileT_contra,
        *,
        tries: int,
        values: int | None,
    ) -> tuple[str, ...]:
        """Say the most that a step can cost.

        ``tries`` is how often Forge starts it by itself. ``values`` is None if nobody knows the
        list yet.
        """


@dataclass(frozen=True)
class Costs(Generic[ProfileT]):
    """What Forge says about money before it asks for the permission to spend it."""

    step: StepCosts[ProfileT]
    # What counts for every step of the profile.
    profile: Callable[[ProfileT], str]


@dataclass(frozen=True)
class ProviderRules(Generic[ProfileT]):
    profile_type: type[ProfileT]
    label: str
    approval_flag: str
    job_kind: str
    storage_name: str
    check_request: Callable[[ComputeRequest, ProfileT], RequestCheck]
    placement_label: Callable[[ProfileT, str], str]
    plan_notes: Callable[[ComputeRequest, bool], tuple[str, ...]]
    open_target: Callable[[ProfileT], RemoteTarget]
    # How often one run starts a replay-safe step again by itself after an infrastructure failure.
    infrastructure_retries: int = MAX_INFRASTRUCTURE_RETRIES
    # None if Forge knows no price.
    costs: Costs[ProfileT] | None = None
    # What to write into a field of the profile that is missing or has a wrong value.
    field_advice: Mapping[str, str] = field(default_factory=dict)

    @property
    def approval_parameter(self) -> str:
        return self.approval_flag.removeprefix("--").replace("-", "_")


class ReadRemoteLog(Protocol):
    def __call__(
        self,
        view: LogView,
        target: RemoteTarget,
        write: Callable[[bytes], None],
        note: Callable[[str], None],
        *,
        follow: bool,
    ) -> list[str]: ...


@dataclass(frozen=True)
class LocationRules(Generic[ProfileT]):
    provider: ProviderRules[ProfileT]
    open_saved: Callable[[_Fields], RemoteTarget]
    matches_profile: Callable[[_Fields, ProfileT], bool]
    storage_label: Callable[[_Fields], str]
    profile_mismatch: Callable[[_Fields, ProfileT], str]
    missing_storage: Callable[[_Fields, str], str]
    display_label: Callable[[_Fields], str | None]
    read_log: ReadRemoteLog

    def check_provider(self, profile: ComputeProfile) -> None:
        provider = require_provider_rules(profile.provider)
        if provider is not self.provider:
            raise ValueError(
                f"The saved location is on {self.provider.label}, and the profile is for "
                f"{provider.label}. Use a {self.provider.label} profile"
            )


class UnknownLocationKind(RuntimeError):
    def __init__(self, kind: object) -> None:
        super().__init__(
            f"This Forge cannot open saved location kind {kind!r}. "
            "Use the Forge version that wrote it"
        )


def _modal_placement(profile: ModalProfile, devices: str) -> str:
    environment = f" of environment {profile.environment}" if profile.environment else ""
    return f"on Modal, with its files in Volume {profile.volume}{environment} ({devices})"


def _modal_notes(request: ComputeRequest, replay_safe: bool) -> tuple[str, ...]:
    if request.preemptible and not replay_safe:
        return ("A Modal preemption may end this step with replay-refused.",)
    return ()


def _open_saved_volume(fields: _Fields) -> RemoteTarget:
    profile = ModalProfile.model_validate(
        {"provider": "modal", "volume": fields["volume"], "environment": fields.get("environment")}
    )
    return _open_modal(profile)


def _matches_modal_profile(fields: _Fields, profile: ModalProfile) -> bool:
    return (fields.get("volume"), fields.get("environment")) == (
        profile.volume,
        profile.environment,
    )


def _volume_label(fields: _Fields) -> str:
    environment = fields.get("environment")
    place = f" in the environment {environment}" if environment else ""
    return f"the Volume {fields.get('volume')}{place}"


def _environment(name: object) -> str:
    return "the default environment" if name is None else f"the environment {name!r}"


def _modal_profile_mismatch(fields: _Fields, profile: ModalProfile) -> str:
    return (
        f"the Volume {fields.get('volume')!r} in {_environment(fields.get('environment'))}, "
        f"and the profile names the Volume {profile.volume!r} in {_environment(profile.environment)}"
    )


def _missing_volume(fields: _Fields, label: str) -> str:
    return f"The Volume {fields.get('volume')!r} with the {label} was deleted or created again"


def _display_volume(fields: _Fields) -> str | None:
    if not (volume := fields.get("volume")):
        return None
    environment = fields.get("environment")
    return f"Modal Volume {volume}" + (f" in {environment}" if environment else "")


MODAL_RULES = ProviderRules(
    profile_type=ModalProfile,
    label="Modal",
    approval_flag="--allow-modal",
    job_kind=CALL_KIND,
    storage_name="Volume",
    check_request=check_modal_request,
    placement_label=_modal_placement,
    plan_notes=_modal_notes,
    open_target=_open_modal,
)


def _vast_placement(profile: VastProfile, devices: str) -> str:
    place = bucket_label(profile.storage.location.model_dump())
    return f"on Vast.ai, with its files in {place} ({devices})"


def _open_vast(bucket: R2Bucket, terms: RentalTerms | None) -> RemoteTarget:
    client = VastClient(VastKey.find())
    files = R2Location(bucket, ParentKey.from_environment())
    return RemoteTarget(
        VastProvider(client, files, terms),
        files,
        FINISH_MARGIN_SECONDS,
        provider_ends_jobs=False,
        clean_up=partial(end_old_machines, client),
    )


def _open_vast_profile(profile: VastProfile) -> RemoteTarget:
    return _open_vast(profile.storage.location, rental_terms(profile))


def _open_saved_bucket(fields: _Fields) -> RemoteTarget:
    return _open_vast(R2Bucket.model_validate(dict(fields)), None)


def _matches_vast_profile(fields: _Fields, profile: VastProfile) -> bool:
    return R2Bucket.model_validate(dict(fields)) == profile.storage.location


def _bucket(fields: _Fields) -> str:
    return f"the {bucket_label(fields)}"


def _vast_profile_mismatch(fields: _Fields, profile: VastProfile) -> str:
    named = profile.storage.location.model_dump()
    other = [name for name, value in named.items() if fields.get(name) != value]
    return (
        f"{_bucket(fields)}, and the profile names {_bucket(named)}, "
        f"with another {' and '.join(other)}"
    )


def _missing_bucket(fields: _Fields, label: str) -> str:
    return f"The {bucket_label(fields)} with the {label} does not exist any more"


VAST_RULES = ProviderRules(
    profile_type=VastProfile,
    label="Vast.ai",
    approval_flag="--allow-vast",
    job_kind=INSTANCE_KIND,
    storage_name="bucket",
    check_request=check_vast_request,
    placement_label=_vast_placement,
    plan_notes=lambda request, replay_safe: (),
    open_target=_open_vast_profile,
    infrastructure_retries=1,  # Each new machine costs money before the step can start.
    costs=Costs(vast_costs, transfer_cost),
    field_advice=FIELD_ADVICE,
)
# The rules of a provider take only its own profiles, which this table cannot say.
_PROVIDERS: dict[str, ProviderRules[Any]] = {"modal": MODAL_RULES, "vast": VAST_RULES}
PROVIDER_NAMES = tuple(_PROVIDERS)
_LOCATIONS: dict[str, LocationRules[Any]] = {
    ModalVolume.kind: LocationRules(
        provider=MODAL_RULES,
        open_saved=_open_saved_volume,
        matches_profile=_matches_modal_profile,
        storage_label=_volume_label,
        profile_mismatch=_modal_profile_mismatch,
        missing_storage=_missing_volume,
        display_label=_display_volume,
        read_log=read_modal_output,
    ),
    R2Location.kind: LocationRules(
        provider=VAST_RULES,
        open_saved=_open_saved_bucket,
        matches_profile=_matches_vast_profile,
        storage_label=_bucket,
        profile_mismatch=_vast_profile_mismatch,
        missing_storage=_missing_bucket,
        display_label=bucket_label,
        read_log=read_vast_output,
    ),
}


def provider_rules(kind: str) -> ProviderRules[Any] | None:
    return _PROVIDERS.get(kind)


def require_provider_rules(kind: str) -> ProviderRules[Any]:
    rules = provider_rules(kind)
    if rules is None:
        raise ValueError(f"Unsupported compute provider {kind!r}")
    return rules


def find_location_rules(kind: object) -> LocationRules[Any] | None:
    return _LOCATIONS.get(kind) if isinstance(kind, str) else None


def require_location_rules(kind: object) -> LocationRules[Any]:
    rules = find_location_rules(kind)
    if rules is None:
        raise UnknownLocationKind(kind)
    return rules


def check_command_reads(rules: ProviderRules[Any], command: str) -> None:
    """Refuse a command that cannot work with files of this provider."""
    if rules is VAST_RULES:
        raise ValueError(f"forge {command} cannot use files of Vast.ai steps, which are in R2")
