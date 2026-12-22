"""Open the provider and the file location that remote steps use."""

from __future__ import annotations

import json
from dataclasses import dataclass
from functools import cached_property
from threading import Lock

from mivern_forge.compute.profile import ModalProfile
from mivern_forge.compute.remote import ComputeProvider, FileLocation
from mivern_forge.pipeline.state import Location


@dataclass(frozen=True)
class RemoteTarget:
    provider: ComputeProvider
    files: FileLocation

    @cached_property
    def location(self) -> Location:
        """What a later Forge process needs to find the files again. This can ask the provider."""
        return Location(self.files.kind, json.dumps(dict(self.files.identity), sort_keys=True))


def open_profile(profile: ModalProfile) -> RemoteTarget:
    """Return the provider and the file location of a profile, or raise RuntimeError."""
    try:
        import modal  # noqa: F401 - the adapter imports it late, and a run must fail before it starts
    except ModuleNotFoundError as error:
        raise RuntimeError(
            "Steps on Modal need the modal package. Install mivern-forge[modal]"
        ) from error
    from mivern_forge.compute.modal import ModalProvider

    provider = ModalProvider(profile)
    return RemoteTarget(provider, provider.files)


class Targets:
    """The remote targets of one runner. Each is opened once."""

    def __init__(self) -> None:
        self._opened: dict[str, RemoteTarget] = {}
        self._lock = Lock()

    def open(self, profile: ModalProfile) -> RemoteTarget:
        with self._lock:
            key = profile.model_dump_json()  # A submit reads every field.
            if key not in self._opened:
                self._opened[key] = open_profile(profile)
            return self._opened[key]

    def saved(self, location: Location) -> RemoteTarget:
        """Open the target of a saved attempt or result.

        Its location differs from the saved one if the storage was deleted and created again. The
        provider can still follow or cancel a job then, but the files are other ones.
        """
        fields = location.fields
        return self.open(
            ModalProfile.model_validate(
                {
                    "provider": "modal",
                    "volume": fields["volume"],
                    "environment": fields.get("environment"),
                }
            )
        )
