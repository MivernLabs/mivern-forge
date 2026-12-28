"""Run the normal Forge CLI with an offline image builder and the existing fake provider."""

from __future__ import annotations

import os
import subprocess
import sys
from collections.abc import Mapping
from pathlib import Path
from threading import Event, Lock

from pydantic import JsonValue
from pytest import MonkeyPatch
from remote_fakes import FakeFiles, FakeProvider, install_fake_location

from mivern_forge.cli import main
from mivern_forge.compute import remote_follow, targets
from mivern_forge.compute.copies import Check
from mivern_forge.compute.locked_image import LockedBuild
from mivern_forge.compute.modal_limits import FINISH_MARGIN_SECONDS
from mivern_forge.compute.profile import ModalProfile
from mivern_forge.compute.remote import ProviderRefused, RemoteTarget
from mivern_forge.pipeline.state import StateStore


class AcceptanceFiles(FakeFiles):
    def __init__(self, root: Path, environment: str | None) -> None:
        super().__init__(root)
        self._environment = environment

    @property
    def identity(self) -> Mapping[str, JsonValue]:
        return {**super().identity, "environment": self._environment}


def run(arguments: list[str]) -> int:
    waiting = Event()
    count = 0
    lock = Lock()
    original_event = StateStore.event

    def event(
        state: StateStore,
        run_id: str,
        step: str | None,
        kind: str,
        detail: str = "",
        *,
        attempt_id: str | None = None,
    ) -> None:
        nonlocal count
        original_event(state, run_id, step, kind, detail, attempt_id=attempt_id)
        if kind == "image-waiting":
            with lock:
                count += 1
                if count == 2:
                    waiting.set()

    def build(image: LockedBuild, log: Path, check: Check) -> str:
        check()
        log.parent.mkdir(parents=True, exist_ok=True)
        if any(wheel.sha256 == "0" * 64 for wheel in image.identity.wheels):
            log.write_text("Hash mismatch for the wheel\n")
            raise ProviderRefused(
                f"Modal could not build the locked image. Hash mismatch. See {log}"
            )
        if "cpu-parts" in arguments:
            assert waiting.wait(10), "The other two parts did not wait for the shared build"
        if "gpu" in arguments and "--resume" not in arguments:
            # The real controller's image build also has a worker in its own session.
            with subprocess.Popen(
                [sys.executable, "-c", "import time; time.sleep(60)"],
                start_new_session=True,
            ) as child:
                try:
                    log.with_suffix(".standin-pid").write_text(str(child.pid))
                    log.write_text("Building image in the offline stand-in\n")
                    waiting.wait(30)
                    raise RuntimeError(
                        "The controller did not interrupt the build within 30 seconds"
                    )
                finally:
                    child.terminate()
        return "im-" + image.identity.key.removeprefix("locked:")[:20]

    def open_profile(profile: ModalProfile) -> RemoteTarget:
        provider = FakeProvider(Path(os.environ["FORGE_TEST_PROVIDERS"], profile.volume))
        provider.files = AcceptanceFiles(provider.root, profile.environment)
        return RemoteTarget(provider, provider.files, FINISH_MARGIN_SECONDS, build_image=build)

    with MonkeyPatch.context() as patch:
        install_fake_location(patch)
        patch.setattr(targets, "open_profile", open_profile)
        patch.setattr(remote_follow, "LOOKUP_SECONDS", 1)
        patch.setattr(StateStore, "event", event)
        return main(arguments)


if __name__ == "__main__":
    raise SystemExit(run(sys.argv[1:]))
