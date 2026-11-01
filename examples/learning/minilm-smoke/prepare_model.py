"""Fetch only this sample's pinned public initialization; training stays offline."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import stat
import time
import urllib.request
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

REPOSITORY = "sentence-transformers/all-MiniLM-L6-v2"
REVISION = "1110a243fdf4706b3f48f1d95db1a4f5529b4d41"
MAX_BYTES = 100 * 1024 * 1024


@dataclass(frozen=True)
class FilePin:
    path: str
    size: int
    sha256: str


def read_pins(lock: Path) -> tuple[FilePin, ...]:
    with lock.open("rb") as stream:
        payload = stream.read(16385)
    if len(payload) > 16384:
        raise ValueError("Model lock exceeds 16 KiB")
    record = json.loads(payload)
    if not isinstance(record, dict) or (
        record.get("repository"),
        record.get("revision"),
        record.get("licence"),
    ) != (REPOSITORY, REVISION, "Apache-2.0"):
        raise ValueError("Expected the sample's exact public MiniLM revision")
    files = record.get("files")
    if not isinstance(files, list) or not 1 <= len(files) <= 64:
        raise ValueError("Model lock requires 1 to 64 files")
    pins: list[FilePin] = []
    for item in files:
        if not isinstance(item, dict):
            raise ValueError("Invalid file pin")
        name, size, checksum = item.get("path"), item.get("bytes"), item.get("sha256")
        if (
            not isinstance(name, str)
            or re.fullmatch(r"[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)*", name) is None
            or any(part in {".", ".."} for part in name.split("/"))
            or type(size) is not int
            or size <= 0
            or not isinstance(checksum, str)
            or re.fullmatch(r"[0-9a-f]{64}", checksum) is None
        ):
            raise ValueError("Invalid file pin")
        pins.append(FilePin(name, size, checksum))
    if len({pin.path for pin in pins}) != len(pins) or sum(p.size for p in pins) > MAX_BYTES:
        raise ValueError("Duplicate files or model exceeds 100 MiB")
    return tuple(pins)


def verify_model(root: Path, pins: Sequence[FilePin]) -> None:
    """Check exact ordinary-file contents without importing a model runtime."""
    if root.is_symlink() or not root.is_dir():
        raise ValueError("Expected an ordinary prepared model directory")
    expected = {pin.path for pin in pins}
    pending = [root]
    actual: set[str] = set()
    entries = 0
    while pending:
        # The tiny pinned tree has one subdirectory; bound unexpected trees too.
        with os.scandir(pending.pop()) as children:
            for child in children:
                entries += 1
                if entries > 128:
                    raise ValueError("Prepared model has too many entries")
                details = child.stat(follow_symlinks=False)
                if stat.S_ISDIR(details.st_mode):
                    pending.append(Path(child.path))
                elif stat.S_ISREG(details.st_mode):
                    actual.add(Path(child.path).relative_to(root).as_posix())
                else:
                    raise ValueError("Prepared model requires ordinary files without symlinks")
    if actual != expected:
        raise ValueError("Prepared model file inventory differs from its lock")
    for pin in pins:
        path = root / pin.path
        if path.stat().st_size != pin.size:
            raise ValueError(f"Size mismatch: {pin.path}")
        with path.open("rb") as stream:
            checksum = hashlib.file_digest(stream, "sha256").hexdigest()
        if checksum != pin.sha256:
            raise ValueError(f"SHA-256 mismatch: {pin.path}")


def download_file(root: Path, pin: FilePin, *, deadline: float) -> None:
    """One attempt, exact byte cap and digest; no whole-repository acquisition."""
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("Model preparation exceeded 120 seconds")
    target = root / pin.path
    target.parent.mkdir(parents=True, exist_ok=True)
    url = f"https://huggingface.co/{REPOSITORY}/resolve/{REVISION}/{pin.path}"
    request = urllib.request.Request(url, headers={"User-Agent": "mivern-forge-minilm-smoke"})
    checksum = hashlib.sha256()
    received = 0
    with urllib.request.urlopen(request, timeout=min(20.0, remaining)) as response:
        with target.open("xb") as writer:
            while True:
                if time.monotonic() >= deadline:
                    raise TimeoutError("Model preparation exceeded 120 seconds")
                chunk = response.read(min(65536, pin.size - received + 1))
                if not chunk:
                    break
                received += len(chunk)
                if received > pin.size:
                    raise ValueError(f"Download exceeds pinned size: {pin.path}")
                writer.write(chunk)
                checksum.update(chunk)
    if received != pin.size or checksum.hexdigest() != pin.sha256:
        raise ValueError(f"Downloaded contents differ from pin: {pin.path}")


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--destination", type=Path, default=Path(__file__).parent / "model")
    parser.add_argument("--download", action="store_true", help="Allow the bounded public download")
    arguments = parser.parse_args(argv)
    pins = read_pins(Path(__file__).with_name("model.lock.json"))
    destination = arguments.destination.absolute()
    if destination.exists() or destination.is_symlink():
        verify_model(destination, pins)
    elif arguments.download:
        if shutil.disk_usage(destination.parent).free < 512 * 1024 * 1024:
            raise ValueError("Keep at least 512 MiB free before model preparation")
        destination.mkdir()
        deadline = time.monotonic() + 120
        for pin in pins:
            download_file(destination, pin, deadline=deadline)
        verify_model(destination, pins)
    else:
        parser.error("Model absent; use --download for the explicit 91,578,415-byte preparation")
    print(
        json.dumps(
            {"model": str(destination), "revision": REVISION, "bytes": sum(p.size for p in pins)}
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
