"""Dispatch to the compute providers and saved locations supported by this Forge."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Protocol

from pydantic import JsonValue

from mivern_forge.compute.inventory import RequestCheck
from mivern_forge.compute.modal import CALL_KIND, ModalVolume, _open_modal
from mivern_forge.compute.modal_limits import check_modal_request
from mivern_forge.compute.modal_logs import LogView, read_modal_output
from mivern_forge.compute.profile import ModalProfile
from mivern_forge.compute.records import ComputeRequest
from mivern_forge.compute.remote import RemoteTarget

_Fields = Mapping[str, JsonValue]


@dataclass(frozen=True)
class ProviderRules:
    profile_type: type[ModalProfile]
    label: str
    approval_flag: str
    job_kind: str
    check_request: Callable[[ComputeRequest, ModalProfile], RequestCheck]
    placement_label: Callable[[ModalProfile, str], str]
    plan_notes: Callable[[ComputeRequest, bool], tuple[str, ...]]
    open_target: Callable[[ModalProfile], RemoteTarget]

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
class LocationRules:
    provider: ProviderRules
    storage_name: str
    open_saved: Callable[[_Fields], RemoteTarget]
    matches_profile: Callable[[_Fields, ModalProfile], bool]
    storage_label: Callable[[_Fields], str]
    profile_mismatch: Callable[[_Fields, ModalProfile], str]
    missing_storage: Callable[[_Fields, str], str]
    display_label: Callable[[_Fields], str | None]
    read_log: ReadRemoteLog

    def check_provider(self, profile: ModalProfile) -> None:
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
    check_request=check_modal_request,
    placement_label=_modal_placement,
    plan_notes=_modal_notes,
    open_target=_open_modal,
)
_PROVIDERS = {"modal": MODAL_RULES}
_LOCATIONS = {
    ModalVolume.kind: LocationRules(
        provider=MODAL_RULES,
        storage_name="Volume",
        open_saved=_open_saved_volume,
        matches_profile=_matches_modal_profile,
        storage_label=_volume_label,
        profile_mismatch=_modal_profile_mismatch,
        missing_storage=_missing_volume,
        display_label=_display_volume,
        read_log=read_modal_output,
    )
}


def provider_rules(kind: str) -> ProviderRules | None:
    return _PROVIDERS.get(kind)


def require_provider_rules(kind: str) -> ProviderRules:
    rules = provider_rules(kind)
    if rules is None:
        raise ValueError(f"Unsupported compute provider {kind!r}")
    return rules


def find_location_rules(kind: object) -> LocationRules | None:
    return _LOCATIONS.get(kind) if isinstance(kind, str) else None


def require_location_rules(kind: object) -> LocationRules:
    rules = find_location_rules(kind)
    if rules is None:
        raise UnknownLocationKind(kind)
    return rules
