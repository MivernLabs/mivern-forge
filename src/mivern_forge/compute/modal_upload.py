"""Upload files to a Modal Volume in a process of its own, so that Forge can end the upload.

The SDK cannot stop an upload that has started. All uploads of a process also share 100 connections
without a time limit, so a large or stuck checkpoint would hold up the receipt of its step.
"""

from __future__ import annotations

import base64
import json
import os
import subprocess
import sys
import time
from collections.abc import Callable, Mapping
from pathlib import Path
from tempfile import TemporaryFile

import mivern_forge
from mivern_forge.compute.remote import Content, ProviderRefused, ProviderUnavailable

# How long one upload may take. After that, Forge starts it again with the newest checkpoint.
_TIMEOUT = 3600.0
_POLL_SECONDS = 0.1
_ERRORS: dict[str, type[Exception]] = {
    error.__name__: error
    for error in (FileExistsError, ProviderUnavailable, ProviderRefused, OSError, ValueError)
}


def upload_in_process(
    volume_id: str, files: Mapping[str, Content], check: Callable[[], None]
) -> None:
    """Upload files, and raise what the upload raises. An exception from ``check`` ends it."""
    contents = {
        path: {"content": base64.b64encode(source).decode()}
        if isinstance(source, bytes)
        else {"file": str(source)}
        for path, source in files.items()
    }
    # The process needs the credentials of the container, which are variables of this process.
    search = (str(Path(mivern_forge.__file__).resolve().parents[1]), os.environ.get("PYTHONPATH"))
    environment = {**os.environ, "PYTHONPATH": os.pathsep.join(filter(None, search))}
    end = time.monotonic() + _TIMEOUT
    with TemporaryFile() as request, TemporaryFile() as answer, TemporaryFile() as log:
        request.write(json.dumps({"volume": volume_id, "files": contents}).encode())
        request.seek(0)
        process = subprocess.Popen(
            (sys.executable, "-P", "-m", __name__),
            stdin=request,
            stdout=answer,
            stderr=log,
            env=environment,
            start_new_session=True,  # A signal to stop the wrapper leaves it time for this upload.
        )
        try:
            while process.poll() is None:
                check()
                if time.monotonic() >= end:
                    raise ProviderUnavailable("The upload to Modal took more than an hour")
                time.sleep(_POLL_SECONDS)
        finally:
            process.kill()
            process.wait()
        if process.returncode == 0:
            return
        answer.seek(0)
        log.seek(0)
        if content := answer.read():
            failure = json.loads(content)
            raise _ERRORS[failure["error"]](failure["message"])
        last = log.read().decode(errors="replace").strip().rpartition("\n")[2]
    message = f"The upload to Modal ended with status {process.returncode}. {last}"
    raise ProviderUnavailable(message.rstrip())


def _main() -> int:
    # Only the answer goes to the output. The SDK and other code can print at any time.
    answer = os.dup(sys.stdout.fileno())
    os.dup2(sys.stderr.fileno(), sys.stdout.fileno())
    import modal

    from mivern_forge.compute.modal import upload_files

    request = json.load(sys.stdin)
    files: dict[str, Content] = {
        path: Path(source["file"]) if "file" in source else base64.b64decode(source["content"])
        for path, source in request["files"].items()
    }
    try:
        upload_files(modal.Volume.from_id(request["volume"]), files)
    except tuple(_ERRORS.values()) as error:
        kind = next(name for name, known in _ERRORS.items() if isinstance(error, known))
        with os.fdopen(answer, "w", encoding="utf-8") as output:
            json.dump({"error": kind, "message": str(error)}, output)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(_main())
