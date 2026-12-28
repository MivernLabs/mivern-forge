"""Dispatch to the compute providers and saved locations supported by this Forge."""

from __future__ import annotations

from collections.abc import Callable, Collection, Mapping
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
from mivern_forge.compute.vast_logs import read_vast_output, temporary_files
from mivern_forge.compute.vast_offers import RentalTerms
from mivern_forge.pipeline.artifacts import Record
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
        carries: bool = False,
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


class NamedStorage(Record):
    """The storage that a profile names, with the fields of its saved locations."""

    provider: str
    fields: dict[str, JsonValue]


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
    # The fields of a profile that name its storage, as a saved location has them.
    storage_fields: Callable[[ProfileT], dict[str, JsonValue]]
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
    storage_label: Callable[[_Fields], str]
    # The saved fields, and then those that a profile names.
    profile_mismatch: Callable[[_Fields, _Fields], str]
    missing_storage: Callable[[_Fields, str], str]
    display_label: Callable[[_Fields], str | None]
    read_log: ReadRemoteLog
    # The files and folders that an attempt, whose files are given, needs only until its end. A
    # folder ends with a slash. The value says whether one can be all that is left to show why the
    # attempt failed.
    temporary_files: Callable[[str, Collection[str]], Mapping[str, bool]] = lambda key, files: {}

    def provider_mismatch(self, storage: NamedStorage) -> str | None:
        """Return the end of a sentence about files here if a profile is for another provider."""
        provider = require_provider_rules(storage.provider)
        if provider is self.provider:
            return None
        return f"and the profile is for {provider.label}. Use a {self.provider.label} profile"

    def matches(self, fields: _Fields, storage: NamedStorage) -> bool:
        """Say whether a profile for this provider names the storage of a saved location."""
        return all(fields.get(name) == value for name, value in storage.fields.items())


class UnknownLocationKind(RuntimeError):
    def __init__(self, kind: object) -> None:
        super().__init__(
            f"This Forge cannot open saved location kind {kind!r}. "
            "Use the Forge version that wrote it"
        )


def _modal_placement(profile: ModalProfile, devices: str) -> str:
    environment = f" of environment {profile.environment}" if profile.environment else ""
    secrets = ""
    if profile.secrets:
        noun = "Secret" if len(profile.secrets) == 1 else "Secrets"
        secrets = f" and with the Modal {noun} {', '.join(profile.secrets)}"
    return f"on Modal, with its files in Volume {profile.volume}{environment}{secrets} ({devices})"


def _modal_notes(request: ComputeRequest, replay_safe: bool) -> tuple[str, ...]:
    if request.preemptible and not replay_safe:
        return ("A Modal preemption may end this step with replay-refused.",)
    return ()


def _open_saved_volume(fields: _Fields) -> RemoteTarget:
    profile = ModalProfile.model_validate(
        {"provider": "modal", "volume": fields["volume"], "environment": fields.get("environment")}
    )
    return _open_modal(profile)


def _volume_fields(profile: ModalProfile) -> dict[str, JsonValue]:
    return {"volume": profile.volume, "environment": profile.environment}


def _volume_label(fields: _Fields) -> str:
    environment = fields.get("environment")
    place = f" in the environment {environment}" if environment else ""
    return f"the Volume {fields.get('volume')}{place}"


def _environment(name: object) -> str:
    return "the default environment" if name is None else f"the environment {name!r}"


def _modal_profile_mismatch(fields: _Fields, named: _Fields) -> str:
    return (
        f"the Volume {fields.get('volume')!r} in {_environment(fields.get('environment'))}, "
        f"and the profile names the Volume {named['volume']!r} in "
        f"{_environment(named['environment'])}"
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
    storage_fields=_volume_fields,
    field_advice={
        "secrets": "Write a list of Modal Secret names, each once, such as [wandb, huggingface]"
    },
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


def _bucket_fields(profile: VastProfile) -> dict[str, JsonValue]:
    return profile.storage.location.model_dump()


def _bucket(fields: _Fields) -> str:
    return f"the {bucket_label(fields)}"


def _vast_profile_mismatch(fields: _Fields, named: _Fields) -> str:
    other = [name for name, value in named.items() if fields.get(name) != value]
    return (
        f"{_bucket(fields)}, but the profile names {_bucket(named)}, "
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
    storage_fields=_bucket_fields,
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
        storage_label=_volume_label,
        profile_mismatch=_modal_profile_mismatch,
        missing_storage=_missing_volume,
        display_label=_display_volume,
        read_log=read_modal_output,
    ),
    R2Location.kind: LocationRules(
        provider=VAST_RULES,
        open_saved=_open_saved_bucket,
        storage_label=_bucket,
        profile_mismatch=_vast_profile_mismatch,
        missing_storage=_missing_bucket,
        display_label=bucket_label,
        read_log=read_vast_output,
        temporary_files=temporary_files,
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


def named_storage(profile: ComputeProfile) -> NamedStorage:
    fields = require_provider_rules(profile.provider).storage_fields(profile)
    return NamedStorage(provider=profile.provider, fields=fields)
