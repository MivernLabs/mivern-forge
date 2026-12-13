from __future__ import annotations

import hashlib
import importlib.util
import io
import json
import sys
import time
import urllib.request
from pathlib import Path
from types import ModuleType

import pytest

SAMPLE = Path(__file__).resolve().parents[1] / "examples/learning/minilm-smoke"


@pytest.fixture
def preparation(monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    spec = importlib.util.spec_from_file_location(
        "minilm_sample_preparation", SAMPLE / "prepare_model.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, module)
    spec.loader.exec_module(module)
    return module


def test_public_initialization_lock_is_small_and_exact(preparation: ModuleType) -> None:
    pins = preparation.read_pins(SAMPLE / "model.lock.json")
    assert len(pins) == 11
    assert sum(pin.size for pin in pins) == 91_578_415
    assert {pin.path for pin in pins} >= {"model.safetensors", "modules.json", "README.md"}
    assert not any(pin.path.endswith((".bin", ".pt", ".py")) for pin in pins)


@pytest.mark.parametrize("path", ["../outside", "/outside", "dir/../outside", "a\\b", "./model"])
def test_lock_rejects_redirected_paths(preparation: ModuleType, tmp_path: Path, path: str) -> None:
    record = json.loads((SAMPLE / "model.lock.json").read_text())
    record["files"][0]["path"] = path
    lock = tmp_path / "lock.json"
    lock.write_text(json.dumps(record))
    with pytest.raises(ValueError, match="Invalid file pin"):
        preparation.read_pins(lock)


def test_no_download_without_explicit_flag(
    preparation: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def unexpected_network(*args: object, **kwargs: object) -> None:
        pytest.fail("Verification must not access the network")

    monkeypatch.setattr(urllib.request, "urlopen", unexpected_network)
    destination = tmp_path / "model"
    with pytest.raises(SystemExit) as error:
        preparation.main(["--destination", str(destination)])
    assert error.value.code == 2
    assert not destination.exists()


@pytest.mark.parametrize("damage", ["changed", "extra", "symlink"])
def test_verification_rejects_changed_or_extra_files(
    preparation: ModuleType, tmp_path: Path, damage: str
) -> None:
    root = tmp_path / "model"
    root.mkdir()
    (root / "weights").write_bytes(b"abc")
    pins = [preparation.FilePin("weights", 3, hashlib.sha256(b"abc").hexdigest())]
    preparation.verify_model(root, pins)
    if damage == "changed":
        (root / "weights").write_bytes(b"xyz")
    elif damage == "extra":
        (root / "extra").write_bytes(b"extra")
    else:
        (root / "weights").unlink()
        (root / "weights").symlink_to(SAMPLE / "model.lock.json")
    with pytest.raises(ValueError):
        preparation.verify_model(root, pins)


@pytest.mark.parametrize("response", [b"abc", b"abcd", b"ab", b"xyz"])
def test_download_is_exactly_pinned_and_never_overwrites(
    preparation: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, response: bytes
) -> None:
    def open_url(request: urllib.request.Request, *, timeout: float) -> io.BytesIO:
        assert request.full_url == (
            "https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2/resolve/"
            "1110a243fdf4706b3f48f1d95db1a4f5529b4d41/weights"
        )
        assert 0 < timeout <= 20
        return io.BytesIO(response)

    monkeypatch.setattr(urllib.request, "urlopen", open_url)
    pin = preparation.FilePin("weights", 3, hashlib.sha256(b"abc").hexdigest())
    if response != b"abc":
        with pytest.raises(ValueError):
            preparation.download_file(tmp_path, pin, deadline=time.monotonic() + 10)
        assert (tmp_path / "weights").stat().st_size <= 3
        return
    preparation.download_file(tmp_path, pin, deadline=time.monotonic() + 10)
    preparation.verify_model(tmp_path, [pin])
    with pytest.raises(FileExistsError):
        preparation.download_file(tmp_path, pin, deadline=time.monotonic() + 10)
    assert (tmp_path / "weights").read_bytes() == b"abc"


def test_elapsed_deadline_blocks_download_before_network(
    preparation: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def unexpected_network(*args: object, **kwargs: object) -> None:
        pytest.fail("Expired preparation must not access the network")

    monkeypatch.setattr(urllib.request, "urlopen", unexpected_network)
    pin = preparation.FilePin("weights", 3, hashlib.sha256(b"abc").hexdigest())
    with pytest.raises(TimeoutError):
        preparation.download_file(tmp_path, pin, deadline=time.monotonic() - 1)
    assert list(tmp_path.iterdir()) == []
