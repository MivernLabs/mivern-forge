"""Run the forge command with the fake provider, for tests that need a real process.

``FORGE_PROVIDERS`` is the folder of the fake providers. ``FORGE_DIE`` ends the process with SIGKILL
at the start of a submit, or after Forge saved the ID of this kind.
"""

from __future__ import annotations

import os
import signal
import sys
from pathlib import Path

from remote_fakes import FakeProvider

from mivern_forge.cli import main
from mivern_forge.compute import remote_follow, targets
from mivern_forge.compute.profile import ModalProfile
from mivern_forge.compute.remote import RemoteJob, SaveId
from mivern_forge.compute.targets import RemoteTarget


class _MortalProvider(FakeProvider):
    def submit(self, job: RemoteJob, save_id: SaveId) -> None:
        def save(kind: str, value: str) -> None:
            save_id(kind, value)
            _die(kind)

        _die("submit")
        super().submit(job, save)


def _die(point: str) -> None:
    if os.environ.get("FORGE_DIE") == point:
        os.kill(os.getpid(), signal.SIGKILL)


def _open(profile: ModalProfile) -> RemoteTarget:
    provider = _MortalProvider(Path(os.environ["FORGE_PROVIDERS"], profile.volume))
    return RemoteTarget(provider, provider.files)


if __name__ == "__main__":
    targets.open_profile = _open
    remote_follow.LOOKUP_SECONDS = 1
    raise SystemExit(main(sys.argv[1:]))
