"""The process that uploads a checkpoint to a Modal Volume. Nothing here reaches Modal."""

from __future__ import annotations

import os
import signal
from pathlib import Path
from textwrap import indent

import pytest
from test_remote_steps import until

from mivern_forge.compute import modal_upload
from mivern_forge.compute.modal_upload import upload_in_process
from mivern_forge.compute.remote import Content, ProviderRefused, ProviderUnavailable

pytest.importorskip("modal")

# Python runs this file at its start, so the process uploads with the body of the test.
_UPLOAD = """
import os, signal, time
from pathlib import Path
import mivern_forge.compute.modal
from mivern_forge.compute.remote import ProviderRefused, ProviderUnavailable

def upload_files(volume, files, *, overwrite=False):
    assert "'vo-1'" in repr(volume) and not overwrite
    folder = Path({folder!r})
{body}

mivern_forge.compute.modal.upload_files = upload_files
"""


class Upload:
    def __init__(self, folder: Path) -> None:
        self.folder = folder

    def does(self, body: str) -> None:
        text = _UPLOAD.format(folder=str(self.folder), body=indent(body, "    "))
        (self.folder / "sitecustomize.py").write_text(text)


@pytest.fixture
def upload(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Upload:
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))
    monkeypatch.setenv("MODAL_CONFIG_PATH", str(tmp_path / "no-config.toml"))
    return Upload(tmp_path)


def _nothing() -> None:
    pass


def test_process_uploads_files_and_bytes(upload: Upload) -> None:
    upload.does(
        "for name, content in files.items():\n"
        "    data = content if isinstance(content, bytes) else content.read_bytes()\n"
        "    (folder / name).write_bytes(data)"
    )
    (upload.folder / "model").write_bytes(b"\x00\xff")
    files: dict[str, Content] = {"copy": upload.folder / "model", "record": b"\xfe\n"}
    upload_in_process("vo-1", files, _nothing)
    assert (upload.folder / "copy").read_bytes() == b"\x00\xff"
    assert (upload.folder / "record").read_bytes() == b"\xfe\n"


@pytest.mark.parametrize(
    "error", [FileExistsError, ProviderUnavailable, ProviderRefused, ValueError, OSError]
)
def test_caller_gets_the_error_of_the_upload(upload: Upload, error: type[Exception]) -> None:
    upload.does(
        "import atexit, sys\n"
        "atexit.register(print, 'a late warning', file=sys.stderr)\n"
        f"print('a warning')\nraise {error.__name__}('line one\\nline two')"
    )
    with pytest.raises(error) as raised:
        upload_in_process("vo-1", {"a": b"1"}, _nothing)
    assert type(raised.value) is error
    assert str(raised.value) == "line one\nline two"


@pytest.mark.parametrize(
    ("body", "message"),
    [
        ("raise RuntimeError('a new error')", "ended with status 1. RuntimeError: a new error"),
        ("os.kill(os.getpid(), signal.SIGKILL)", "ended with status -9"),
        ("print('[]', flush=True)\nos._exit(3)", "ended with status 3"),
    ],
)
def test_upload_that_breaks_can_be_tried_again(upload: Upload, body: str, message: str) -> None:
    upload.does(body)
    with pytest.raises(ProviderUnavailable, match=message):
        upload_in_process("vo-1", {"a": b"1"}, _nothing)


class _Stop(Exception):
    pass


@pytest.mark.parametrize("reason", ["check", "time limit"])
def test_stuck_upload_ends_with_its_process(
    upload: Upload, monkeypatch: pytest.MonkeyPatch, reason: str
) -> None:
    # The process ignores the polite signals, as an SDK that waits for a connection can.
    upload.does(
        "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
        "(folder / 'new').write_text(str(os.getpid()))\n"
        "(folder / 'new').rename(folder / 'pid')\n"
        "time.sleep(60)"
    )
    pid = upload.folder / "pid"

    def check() -> None:
        until(pid.exists)
        if reason == "check":
            raise _Stop

    if reason == "time limit":
        monkeypatch.setattr(modal_upload, "_TIMEOUT", 0.0)
    with pytest.raises(_Stop if reason == "check" else ProviderUnavailable):
        upload_in_process("vo-1", {"a": b"1"}, check)
    with pytest.raises(ProcessLookupError):
        os.kill(int(pid.read_text()), signal.SIGCONT)
