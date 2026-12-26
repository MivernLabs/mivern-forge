"""Run the forge command with the fake provider, for tests that need a real process.

``FORGE_PROVIDERS`` is the folder of the fake providers. ``FORGE_DIE`` ends the process with SIGKILL
at the start of a submit, or after Forge saved the ID of this kind.
"""

from __future__ import annotations

import os
import signal
import sys
from pathlib import Path

from pytest import MonkeyPatch
from remote_fakes import FakeProvider, install_fake_location

from mivern_forge.cli import main
from mivern_forge.compute import remote_follow, targets
from mivern_forge.compute.modal_limits import FINISH_MARGIN_SECONDS
from mivern_forge.compute.profile import ModalProfile
from mivern_forge.compute.remote import Note, RemoteJob, RemoteTarget, SaveId


class _MortalProvider(FakeProvider):
    def submit(self, job: RemoteJob, save_id: SaveId, note: Note) -> None:
        def save(kind: str, value: str) -> None:
            save_id(kind, value)
            _die(kind)

        _die("submit")
        super().submit(job, save, note)


def _die(point: str) -> None:
    if os.environ.get("FORGE_DIE") == point:
        os.kill(os.getpid(), signal.SIGKILL)


def _open(profile: ModalProfile) -> RemoteTarget:
    provider = _MortalProvider(Path(os.environ["FORGE_PROVIDERS"], profile.volume))
    return RemoteTarget(provider, provider.files, FINISH_MARGIN_SECONDS)


if __name__ == "__main__":
    with MonkeyPatch.context() as patch:
        install_fake_location(patch)
        patch.setattr(targets, "open_profile", _open)
        patch.setattr(remote_follow, "LOOKUP_SECONDS", 1)
        raise SystemExit(main(sys.argv[1:]))
