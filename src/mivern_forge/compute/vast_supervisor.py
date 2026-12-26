"""Run one job on a rented machine, and destroy the machine when the job has ended.

Vast.ai gets this file as text in the arguments of the container, because no file of Forge is there
at the start. It is the first process of the container. It uses only the standard library, and an
older Python 3 has to get far enough to refuse itself and destroy the machine.

Nothing that it prints or saves holds a key, the job or an address with a signature. An error of
Python can repeat an address, so only its type is shown.
"""

import base64
import hashlib
import json
import os
import re
import select
import shutil
import signal
import subprocess
import sys
import time
from http.client import HTTPException
from pathlib import Path
from typing import Any
from urllib.error import HTTPError
from urllib.request import Request, urlopen

KEY = "CONTAINER_API_KEY"
JOB = "FORGE_JOB"
API = "FORGE_VAST_URL"
# What vast_worker returns when a record in the file location says how the attempt ended.
RECORDED = (0, 3)
# Docker gives a container 10 seconds between SIGTERM and SIGKILL. Whether Vast.ai changes that is
# not documented. The worker gets most of them, and the call that destroys the machine the rest.
SIGNAL_SECONDS = 6
REPORT_BYTES = 4096
STOPPED = "Something else stopped the container"
WORKER = (
    "import sys; sys.path.insert(0, sys.argv.pop(1)); "
    "from mivern_forge.compute.vast_worker import main; main()"
)


class Problem(Exception):
    """An error whose text is safe to show."""


class Stopped(BaseException):
    """A signal asked this process to end."""


class State:
    # How many signals asked for the end, and whether one may interrupt what runs now.
    signals = 0
    armed = False


def on_signal(number: int, _: object) -> None:
    alarm = number == signal.SIGALRM
    State.signals += not alarm
    if State.armed:
        # The HTTP library can take the first alarm for a failed address and go on.
        State.armed = alarm
        raise TimeoutError if alarm else Stopped(STOPPED)


def pause(seconds: float) -> None:
    """Sleep until the time is over or a signal raises Stopped."""
    State.armed = True
    time.sleep(max(0, seconds))
    State.armed = False


def request(method: str, url: str, seconds: float, body: Any = None, key: str = "") -> bytes:
    """Send a request that ends after ``seconds``, whatever the server or the network does."""
    headers = {"User-Agent": "mivern-forge", "Content-Type": "application/json"}
    if key:
        headers["Authorization"] = "Bearer " + key
    data = body and json.dumps(body).encode()
    State.armed = True
    try:
        signal.setitimer(signal.ITIMER_REAL, max(0.1, seconds), 1)
        with urlopen(Request(url, data, headers, method=method), timeout=seconds) as answer:
            return answer.read()  # type: ignore[no-any-return]  # Shorter than a variable.
    finally:
        State.armed = False
        signal.setitimer(signal.ITIMER_REAL, 0)


def say(text: str) -> None:
    """Print a line, unless nobody reads the output. A full pipe must not hold up the end."""
    try:
        if select.select((), (1,), (), 1)[1]:
            os.write(1, f"forge: {text}\n".encode()[:512])
    except (OSError, ValueError):
        pass


def reason(error: BaseException) -> str:
    if isinstance(error, (Problem, Stopped)):
        return str(error)
    if isinstance(error, HTTPError):
        return f"HTTP {error.code}"
    cause = getattr(error, "reason", None)
    if isinstance(cause, BaseException):
        error = cause
    if type(error) is OSError and error.errno:  # Such as a full disk.
        return os.strerror(error.errno)
    return type(error).__name__


def read_job() -> Any:
    try:
        return json.loads(base64.b64decode(os.environ[JOB]))
    except (KeyError, ValueError):
        raise Problem("FORGE_JOB is missing or damaged") from None


def fetch(job: Any, path: Path) -> None:
    """Get the bundle of the job, unless an earlier start of this container left it."""
    end = time.monotonic() + min(job["fetch_seconds"], job["start_by"] - time.time())
    problem = "max_queue_time is over by the clock of this machine"
    content = path.read_bytes() if path.exists() else b""
    wait = 0
    while hashlib.sha256(content).hexdigest() != job["bundle_sha256"]:
        pause(min(wait, end - time.monotonic()))
        if State.signals:  # One that came while nothing could be interrupted.
            raise Stopped(STOPPED)
        left = end - time.monotonic()
        if left <= 0:
            raise Problem(f"It did not get the job. {problem}")
        wait = job["retry_seconds"]
        try:
            content = request("GET", job["bundle_url"], min(60, left))
            problem = "Its content is damaged"
        except (OSError, HTTPException) as error:
            problem = reason(error)
            if getattr(error, "code", 0) in (400, 401, 403, 404):
                raise Problem(f"R2 refused to send the job. {problem}") from error
    if wait:  # A disk that is full now must not cost the bundle of the first start.
        path.write_bytes(content)


def time_left(job: Any, saved: Path) -> float:
    """Return how long the worker may take, counted from its first start in this container.

    The clock of the machine counts only for the time before this start. The caller measures the
    time after it, so that a jump of the clock ends no job.
    """
    now = time.time()
    try:
        first = min(now, float(saved.read_text()))
    except (OSError, ValueError):
        first = now
        saved.write_text(str(now))
    # A worker without time still has to look for a result of the first start.
    left = max(0, min(job["deadline"], first + job["max_duration"]) - now)
    return float(left + job["grace_seconds"])


def start(folder: Path) -> Any:
    """Unpack the bundle and start the worker."""
    scratch = folder / "tmp"
    shutil.rmtree(scratch, ignore_errors=True)  # An earlier start can have filled the disk.
    scratch.mkdir(exist_ok=True)
    shutil.unpack_archive(folder / "job.zip", folder)
    (folder / "access.json").chmod(0o600)
    environment = {name: text for name, text in os.environ.items() if name not in (KEY, JOB, API)}
    environment["TMPDIR"] = str(scratch)
    forge = str(folder / "job" / "forge")
    with open(folder / "worker.txt", "wb") as errors:
        return subprocess.Popen(
            (
                sys.executable,
                "-P",
                "-c",
                WORKER,
                forge,
                str(folder),
                os.environ.get("CONTAINER_ID", ""),
            ),
            env=environment,
            stdin=subprocess.DEVNULL,
            stderr=errors,
            start_new_session=True,
        )


def follow(job: Any, worker: Any, seconds: float) -> str:
    """Wait for the worker, and stop it when its time is over. Return what went wrong, if anything.

    Processes that the worker leaves behind do not count. They end with the machine. ``worker`` is
    the object, because without it Python can collect the exit status before this does.
    """
    end = time.monotonic() + seconds
    kill = give_up = float("inf")
    problem = ""
    while time.monotonic() < give_up:
        ended, status = os.waitpid(-1, os.WNOHANG)
        if ended == worker.pid:
            code = os.waitstatus_to_exitcode(status)
            if problem or code in RECORDED:
                return problem
            return f"The worker ended with status {code}"
        now = time.monotonic()
        if not problem and (State.signals or now >= end):
            problem = "The worker did not end in time, so the supervisor stopped it"
            kill = now + job["stop_seconds"]
            os.kill(worker.pid, signal.SIGTERM)
        if State.signals:
            problem = STOPPED
            kill = min(kill, now + SIGNAL_SECONDS)
        if now >= kill:
            os.kill(worker.pid, signal.SIGKILL)
            # A process that waits for a broken driver does not end.
            give_up = min(give_up, now + 2)
        if not ended:
            time.sleep(0.1)
    return problem


def run(job: Any, folder: Path) -> str:
    # The image chooses this Python, so the oldest one of Forge does not hold here.
    if sys.version_info < (3, 11):  # noqa: UP036
        version = ".".join(map(str, sys.version_info[:3]))
        raise Problem(f"Forge needs Python 3.11 or later, and python3 of the image is {version}")
    folder.mkdir(0o700, exist_ok=True)
    fetch(job, folder / "job.zip")
    seconds = time_left(job, folder / "started")
    return follow(job, start(folder), seconds)


def output(folder: Path) -> str:
    """Return the last errors that the worker printed, without its keys and without addresses."""
    try:
        access = (folder / "access.json").read_text()
        text = (folder / "worker.txt").read_bytes()[-(2**20) :].decode("utf-8", "replace")
    except OSError:
        return ""
    # Every long text in the file with the keys counts as one.
    for secret in (os.environ.get(KEY), os.environ[JOB], *re.findall(r'"([^"]{20,})"', access)):
        text = text.replace(secret or KEY, "[removed]")
    return re.sub(r"https?:\S+", "[removed]", text)[-REPORT_BYTES:]


def report(job: Any, problem: str, folder: Path) -> None:
    """Save why there is no record of the attempt. The machine and its output are gone soon."""
    say(problem)
    body = {
        "instance": os.environ.get("CONTAINER_ID", ""),
        "message": problem,
        "output": output(folder),
    }
    for more in (2, 1, 0):
        try:
            request("PUT", job["error_url"], 2 if State.signals else 10, body)
            return
        except (OSError, HTTPException) as error:
            say(f"The error file was not saved. {reason(error)}")
        if State.signals or not more:
            return
        pause(job["retry_seconds"])


def destroy() -> None:
    """Destroy this machine. Ask until this process dies with it.

    This uses nothing of the job, which can be damaged. Return only if Vast.ai gave the container
    no key or no ID.
    """
    key, number = os.environ.get(KEY, "").strip(), os.environ.get("CONTAINER_ID")
    if not key or not number:
        say(f"The container has no {KEY} or CONTAINER_ID, so it cannot destroy itself")
        return
    base = os.environ.get(API) or "https://console.vast.ai"
    url = f"{base}/api/v0/instances/{number}/"
    wait = 5
    while True:
        try:
            answer = "HTTP 200"
            try:
                request("DELETE", url, 30, key=key)
            except HTTPError as error:
                answer = reason(error)
                if error.code in (401, 403):  # A stopped machine costs only its disk.
                    request("PUT", url, 30, {"state": "stopped"}, key)
            say(f"Asked Vast.ai to destroy instance {number}. It answered {answer}")
            pause(wait)
            wait = min(60, wait * 2)
        except Stopped:
            pass  # The container ends soon, so ask at once.
        except BaseException as error:  # noqa: BLE001 - nothing may end this loop
            say(f"Vast.ai did not answer. {reason(error)}")
            time.sleep(5)


def main() -> None:
    for number in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP, signal.SIGALRM):
        signal.signal(number, on_signal)
    job: Any = {}
    folder = Path(os.environ.get("TMPDIR") or "/tmp", "forge-job")
    try:
        job = read_job()
        problem = run(job, folder)
    except BaseException as error:  # noqa: BLE001 - every way leads to the end of the machine
        problem = f"The worker did not start. {reason(error)}"
    try:
        if problem:
            report(job, problem, folder)
    except BaseException as error:  # noqa: BLE001 - every way leads to the end of the machine
        say(f"The error file was not saved. {reason(error)}")
    destroy()
    sys.exit(1)


if __name__ == "__main__":
    main()
