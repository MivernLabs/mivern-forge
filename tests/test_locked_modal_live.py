"""Exercise both acceptance tries and their billing filter with a local stand-in."""

from __future__ import annotations

import csv
import json
import os
import shlex
import subprocess
import sys
from pathlib import Path

import pytest
from remote_fakes import FakeProvider

from examples.standalone import locked_modal_live as live
from mivern_forge import LockedImage
from mivern_forge.compute.locked_image import resolve_locked_image
from mivern_forge.compute.profile import ModalProfile

SCRIPT = Path(live.__file__).resolve()
STANDIN = Path(__file__).with_name("locked_modal_standin.py").resolve()


def test_live_acceptance_twice_offline(tmp_path: Path) -> None:
    tools = tmp_path / "bin"
    tools.mkdir()
    shim = tools / "forge"
    shim.write_text(f'#!/bin/sh\nexec {shlex.join([sys.executable, str(STANDIN)])} "$@"\n')
    shim.chmod(0o755)
    gpu = tmp_path / "gpu-modules"
    gpu.mkdir()
    (gpu / "torch.py").write_text(
        "class cuda:\n"
        "    @staticmethod\n    def is_available(): return True\n"
        "    @staticmethod\n    def get_device_name(): return 'NVIDIA T4'\n"
    )
    providers = tmp_path / "provider"
    provider = FakeProvider(providers / "files")
    provider.gpus("T4")
    provider.change(
        environment={
            "PATH": os.pathsep.join((str(provider.root / "bin"), os.environ["PATH"])),
            "PYTHONPATH": str(gpu),
        }
    )
    profile = tmp_path / "modal.yaml"
    profile.write_text(
        "provider: modal\nvolume: replaced\nenvironment: acceptance\nmax_queue_time: 30m\n"
    )
    environment = {
        **os.environ,
        "PATH": os.pathsep.join((str(tools), os.environ["PATH"])),
        "FORGE_TEST_PROVIDERS": str(providers),
        "MODAL_CONFIG_PATH": "/dev/null",
    }
    workspace = tmp_path / "workspace"
    base = [sys.executable, str(SCRIPT), str(workspace), str(profile), "files"]
    acceptance = workspace.with_name("workspace-acceptance")

    def call(label: str, *flags: str) -> str:
        result = subprocess.run(
            [*base, "--try", label, *flags],
            env=environment,
            check=False,
            capture_output=True,
            text=True,
            timeout=120,
        )
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout

    try:
        preview = call("first")
        assert (
            "5 build requests" in preview and "Volume files" in preview and not workspace.exists()
        )
        image_keys = set()
        for label in ("first", "second"):
            output = call(label, "--allow-modal")
            print(output, end="")
            assert "Passed execution points: 1, 2, 3, 4, 5, 6." in output
            assert "One requested the image and two waited for it." in output
            assert output.index("6. A wrong wheel hash") < output.index("4. SIGKILL")
            assert "7. Build cost is unverified" in output
            processes = (workspace / label / "images").glob("*.standin-pid")
            (pid_file,) = processes
            pid = int(pid_file.read_text())
            assert live._wait_for_exit({pid}) == set()
            folder = acceptance / label
            gpu_project = folder / "gpu"
            image = resolve_locked_image(
                LockedImage(project=".", python="3.11"), gpu_project, repository=None
            )
            image_keys.add(image.identity.key)
            timing = json.loads((folder / "run-window.json").read_text())
            assert timing["environment"] == "acceptance"
            report = folder / "billing.csv"
            with report.open("w", newline="") as stream:
                writer = csv.writer(stream)
                writer.writerows(
                    [
                        ("app_name", "environment", "timestamp", "charge"),
                        ("forge-image-build", "acceptance", timing["start"], "0.05"),
                        ("forge-image-build", "other", timing["start"], "9.01"),
                        ("forge-image-build", "acceptance", "2000-01-01T00:00:00Z", "9.02"),
                        ("another-app", "acceptance", timing["start"], "9.03"),
                    ]
                )
            billing = call(label, "--allow-modal", "--billing-report", str(report))
            print(billing, end="")
            assert "app_name,environment,timestamp,charge" in billing and "0.05" in billing
            assert "9.0" not in billing
        assert len(image_keys) == 2
    finally:
        provider.close()


@pytest.mark.parametrize("setting", ["secrets: [private]", "registry_secret: private"])
def test_live_acceptance_refuses_secrets(tmp_path: Path, setting: str) -> None:
    profile = tmp_path / "modal.yaml"
    profile.write_text(f"provider: modal\nvolume: files\n{setting}\n")
    process = subprocess.run(
        [
            sys.executable,
            str(SCRIPT),
            str(tmp_path / "workspace"),
            str(profile),
            "files",
            "--try",
            "first",
        ],
        check=False,
        text=True,
        capture_output=True,
        timeout=10,
    )
    assert process.returncode == 2
    assert "without secrets or registry_secret" in process.stderr


def test_live_acceptance_continues_only_independent_points(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def fail(case: live.Acceptance) -> str:
        raise RuntimeError("Test failure")

    for name in ("cpu", "interrupted"):
        monkeypatch.setattr(live.Acceptance, name, fail)
    for name in ("parts", "bad_hash"):
        monkeypatch.setattr(live.Acceptance, name, lambda case: "Test passed")
    root = tmp_path / "acceptance"
    case = live.Acceptance(
        root, tmp_path / "workspace", ModalProfile(provider="modal", volume="files"), "first"
    )
    assert live._accept(case, root / "run-window.json") == {3, 6}
    output = capsys.readouterr().out
    assert "2. Skipped because point 1 did not pass." in output
    assert "5. Skipped because point 4 did not pass." in output
    assert "Passed so far: 3, 6." in output
