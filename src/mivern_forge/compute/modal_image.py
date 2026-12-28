"""Build one locked image before submitting its first Modal job."""

from __future__ import annotations

import json
import os
import re
import signal
import subprocess
import sys
import time
from collections import deque
from collections.abc import Callable
from concurrent.futures import Future, wait
from pathlib import Path
from tempfile import TemporaryDirectory, TemporaryFile
from threading import Lock

import mivern_forge
from mivern_forge.compute.copies import Check, answered
from mivern_forge.compute.locked_image import UV_IMAGE, LockedBuild
from mivern_forge.compute.records import write_atomic
from mivern_forge.compute.remote import ProviderRefused, ProviderUnavailable

IMAGE_KIND = "modal-image"
_IMAGE_ID = r"im-[a-zA-Z0-9]+"
# Modal 1.7.0 has no type for a build that ended because the app of its first caller stopped.
_SHUT_DOWN = "terminated due to external shut-down"
_TIMEOUT = 3600
_POLL_SECONDS = 0.25
BuildImage = Callable[[LockedBuild, Path, Check], str]


class ModalImageBuilds:
    """Share the result or failure of a build between the steps of this invocation."""

    def __init__(self) -> None:
        self._lock = Lock()
        self._builds: dict[str, Future[str]] = {}

    def get(
        self,
        build: LockedBuild,
        build_image: BuildImage,
        log: Path,
        check: Check,
        *,
        observe: Callable[[bool], None],
    ) -> str:
        check()
        with self._lock:
            key = build.identity.key
            future = self._builds.get(key)
            if future is None:
                future = Future()
                self._builds[key] = future
                start = True
            else:
                start = False
        if start:
            try:
                observe(True)
                future.set_result(build_image(build, log, check))
            except BaseException as error:
                future.set_exception(error)
                raise
        elif not future.done():
            observe(False)
        while not wait([future], timeout=_POLL_SECONDS).done:
            check()
        check()
        return future.result()


def _process(request: bytes, log_path: Path, deadline: float, check: Check) -> dict[str, str]:
    search = (str(Path(mivern_forge.__file__).resolve().parents[1]), os.environ.get("PYTHONPATH"))
    environment = {**os.environ, "PYTHONPATH": os.pathsep.join(filter(None, search))}
    with TemporaryFile() as input_file, TemporaryFile() as output, log_path.open("ab") as log:
        input_file.write(request)
        input_file.seek(0)
        with subprocess.Popen(
            (sys.executable, "-P", "-m", "mivern_forge.compute.modal_image"),
            stdin=input_file,
            stdout=output,
            stderr=log,
            env=environment,
            start_new_session=True,
        ) as process:
            try:
                while process.poll() is None:
                    check()
                    if time.monotonic() >= deadline:
                        raise ProviderRefused(
                            f"The Modal image took more than an hour. See {log_path}"
                        )
                    time.sleep(_POLL_SECONDS)
            finally:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=2)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()
            output.seek(0)
            try:
                result: dict[str, str] = json.load(output)
            except (ValueError, UnicodeError):
                raise ProviderRefused(_failure(log_path)) from None
    return result


def _failure(log: Path, image_id: str = "") -> str:
    lines: deque[str] = deque(maxlen=15)
    unauthorized = mismatch = False
    with log.open(encoding="utf-8", errors="replace") as stream:
        for line in stream:
            # Modal can print a line of the build twice.
            if (line := line.strip()) and line not in lines:
                unauthorized |= bool(
                    re.search(r"\b401\s+(?:Client Error:\s*)?Unauthorized\b", line, re.IGNORECASE)
                )
                mismatch |= "hash mismatch" in line.lower()
                lines.append(line)
    message = f"Modal could not build the locked image. See {log}"
    if re.fullmatch(_IMAGE_ID, image_id):
        message += f" or run modal image logs {image_id}"
    if unauthorized:
        message += ". Locked images use public indexes. Use a digest-pinned registry image for private packages"
    elif mismatch:
        message += ". A wheel does not match its hash in uv.lock. Run uv lock in the project"
    return "\n".join((message, *lines))


def build_in_process(
    build: LockedBuild, log: Path, check: Check, *, environment: str | None
) -> str:
    """Build inside the profile's Modal environment and leave the full log in the workspace."""
    deadline = time.monotonic() + _TIMEOUT
    log.parent.mkdir(parents=True, exist_ok=True)
    write_atomic(log, b"")
    request = json.dumps(
        {"base": build.base, "pylock": build.pylock, "environment": environment}
    ).encode()

    def ask() -> str:
        check()
        if time.monotonic() >= deadline:
            raise ProviderRefused(f"The Modal image took more than an hour. See {log}")
        result = _process(request, log, deadline, check)
        if result.get("state") == "unavailable":
            raise ProviderUnavailable(f"Modal did not confirm the image build. See {log}")
        if result.get("state") == "refused":
            raise ProviderRefused(f"{result['message']}. See {log}")
        image_id = result.get("image", "")
        if result.get("state") == "built" and re.fullmatch(_IMAGE_ID, image_id):
            return image_id
        raise ProviderRefused(_failure(log, image_id))

    return answered(ask, check)


def _build(base: str, pylock: str, environment: str | None) -> str:
    import modal

    from mivern_forge.compute.modal import _provider_call

    with TemporaryDirectory(prefix="forge-modal-image-") as scratch:
        folder = Path(scratch)
        (folder / "pylock.toml").write_text(pylock, encoding="utf-8")
        (folder / "Dockerfile").write_text(
            f"FROM {base}\n"
            "COPY pylock.toml /opt/forge/pylock.toml\n"
            f"COPY --from={UV_IMAGE} /uv /usr/local/bin/uv\n"
            "RUN uv pip install --system --reinstall --no-deps --only-binary :all: "
            "--compile-bytecode -r /opt/forge/pylock.toml\n",
            encoding="utf-8",
        )
        image = modal.Image.from_dockerfile(
            folder / "Dockerfile", context_dir=folder, ignore=[], platform="linux/amd64"
        )
        app = modal.App("forge-image-build", include_source=False)
        with _provider_call(), modal.enable_output(), app.run(environment_name=environment):
            return image.build(app).object_id


def _stop(signum: int, frame: object) -> None:
    raise SystemExit(128 + signum)


def _main() -> None:
    # Keep SDK output separate from the reply even if the SDK writes to standard output.
    answer = os.dup(sys.stdout.fileno())
    os.dup2(sys.stderr.fileno(), sys.stdout.fileno())
    signal.signal(signal.SIGALRM, _stop)
    signal.signal(signal.SIGTERM, _stop)
    signal.alarm(_TIMEOUT)
    from modal.exception import ImageBuildError, InvalidError, NotFoundError

    request = json.load(sys.stdin)
    try:
        image = _build(request["base"], request["pylock"], request["environment"])
        result = {"state": "built", "image": image}
    except ProviderUnavailable:
        result = {"state": "unavailable"}
    except (InvalidError, NotFoundError) as error:
        environment = request["environment"]
        place = "the default environment" if environment is None else f"environment {environment!r}"
        result = {
            "state": "refused",
            "message": f"Modal refused to build in {place}. {str(error).rstrip('.')}. Check the Modal profile and environment",
        }
    except ProviderRefused as error:
        cause = error.__cause__
        if isinstance(cause, ImageBuildError) and _SHUT_DOWN in str(cause):
            print(error, file=sys.stderr)
            result = {"state": "unavailable"}
        elif isinstance(cause, ImageBuildError):
            print(error, file=sys.stderr)
            result = {"state": "failed", "image": cause.image_id or ""}
        else:
            result = {"state": "refused", "message": str(error)}
    with os.fdopen(answer, "w", encoding="utf-8") as reply:
        json.dump(result, reply)


if __name__ == "__main__":
    _main()
