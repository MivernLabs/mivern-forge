"""Open the provider and the file location that remote steps use."""

from __future__ import annotations

from threading import Lock

from mivern_forge.compute.profile import ComputeProfile
from mivern_forge.compute.provider_rules import require_location_rules, require_provider_rules
from mivern_forge.compute.remote import RemoteTarget
from mivern_forge.pipeline.state import Location


def open_profile(profile: ComputeProfile) -> RemoteTarget:
    """Return the provider and the file location of a profile, or raise RuntimeError."""
    rules = require_provider_rules(profile.provider)
    return rules.open_target(profile)


class Targets:
    """The remote targets of one runner. Each is opened once."""

    def __init__(self) -> None:
        self._opened: dict[str | Location, RemoteTarget] = {}
        self._lock = Lock()

    def open(self, profile: ComputeProfile) -> RemoteTarget:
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
        with self._lock:
            if location not in self._opened:
                rules = require_location_rules(location.kind)
                self._opened[location] = rules.open_saved(location.fields)
            return self._opened[location]
