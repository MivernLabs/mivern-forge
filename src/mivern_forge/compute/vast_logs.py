"""Read what a step on a rented machine printed, while it runs and after its end."""

from __future__ import annotations

import re
import time
from collections.abc import Callable, Collection, Mapping
from typing import TYPE_CHECKING

from mivern_forge.compute.modal_logs import MISSING_LOG, LogView, _volume_logs
from mivern_forge.compute.r2 import bucket_label
from mivern_forge.compute.remote import FileLocation, ProviderRefused, ProviderUnavailable
from mivern_forge.compute.vast_job import WorkerError, bundle_path, error_path

if TYPE_CHECKING:
    from mivern_forge.compute.remote import RemoteTarget

_POLL_SECONDS = 5.0
# A list request costs more than a read. It only finds a new start of the machine, which is rare.
_LOOKS_BETWEEN_LISTS = 12
_STATUS: Mapping[object, str] = {
    "queued": "Vast.ai is loading the image",
    "running": "The job is running",
    "cancelling": "Vast.ai is destroying the machine",
}


def read_vast_output(
    view: LogView,
    target: RemoteTarget,
    write: Callable[[bytes], None],
    note: Callable[[str], None],
    *,
    follow: bool,
) -> list[str]:
    """Write the output of a job. Return what the user must know about the saved log.

    The status comes from the Forge process that follows the job. A question to the provider could
    end the machine.
    """
    key, files = view.attempt.attempt_id, target.files
    if not view.open:
        paths, _ = _volume_logs(target, view)
        if len(paths) == 1 and (content := files.read(paths[0])) is not None:
            write(content)
            return []

    pieces = _Pieces(files, key)
    if not follow:
        return _read_rest(view, target, pieces, write, follow=False)
    _follow(view, pieces, write, note)
    try:
        return _read_rest(view, target, pieces, write, follow=True)
    except (ProviderUnavailable, ProviderRefused) as error:
        return [f"Forge could not read the rest of the output. {error}"]


def temporary_files(execution_key: str, files: Collection[str]) -> dict[str, bool]:
    """Return what an attempt needs only until its end. A folder ends with a slash.

    The value says whether it can be all that is left to show why the attempt failed. ``files`` are
    the paths that the attempt has. The live pieces count as that unless every start of the machine
    saved a complete log.
    """
    from mivern_forge.compute.vast_worker import live_folder

    live = f"{live_folder(execution_key)}/"
    log = re.compile(rf"attempts/{re.escape(execution_key)}/gen-[^/]+/log\.txt")
    starts = {path.split("/")[3] for path in files if path.startswith(live)}
    logs = sum(log.fullmatch(path) is not None for path in files)
    return {
        bundle_path(execution_key): False,
        live: logs < len(starts),
        error_path(execution_key): True,
    }


def _read_rest(
    view: LogView,
    target: RemoteTarget,
    pieces: _Pieces,
    write: Callable[[bytes], None],
    *,
    follow: bool,
) -> list[str]:
    """Write what is new, and say where the complete log is or why there is none."""
    key, files = view.attempt.attempt_id, target.files
    found = pieces.write_new(write, last=True)
    if view.open:
        # Without a Forge process that follows the job, nobody else says why its machine failed.
        report = [] if view.live else _reported_error(files, key, write)
        return report or ([] if found or follow else ["The step has not saved any output yet"])
    paths, _ = _volume_logs(target, view)  # A step at Vast.ai has one node.
    if paths:
        place = bucket_label(view.attempt.location or {})
        return [f"The complete log is in the {place} at {' or '.join(paths)}"]
    report = _reported_error(files, key, write)
    if not (follow or found or report):
        raise ValueError(MISSING_LOG)
    return [MISSING_LOG, *report]


def _follow(
    view: LogView,
    pieces: _Pieces,
    write: Callable[[bytes], None],
    note: Callable[[str], None],
) -> None:
    """Write new pieces until the attempt ends or no Forge process follows it any more."""
    told: str | None = None
    silent = False
    while view.live:
        status = _STATUS.get((view.attempt.observed or {}).get("status"))
        if status is not None and status != told:
            told = status
            note(status)
        try:
            pieces.write_new(write)
            silent = False
        except (ProviderUnavailable, ProviderRefused) as error:
            if not silent:
                note(f"Forge cannot read the output now and tries again. {error}")
            silent = True
        time.sleep(_POLL_SECONDS)
        view.refresh()


class _Pieces:
    """The numbered pieces of each start of a machine, in the order in which it printed them."""

    def __init__(self, files: FileLocation, execution_key: str) -> None:
        # The module of the worker needs the plan, which needs the table that names this module.
        from mivern_forge.compute.vast_worker import live_folder

        self._files = files
        self._folder = live_folder(execution_key)
        # The folder of a start is its time, so the names are in order.
        self._start = ""
        self._later: list[str] = []
        self._number = 1
        self._looks = 0

    def write_new(self, write: Callable[[bytes], None], *, last: bool = False) -> bool:
        """Write every piece after the last one. Return whether there was one."""
        found = False
        while True:
            while self._start and (content := self._read()) is not None:
                write(content)
                self._number += 1
                found = True
            if not self._next_start(last):
                return found

    def _read(self) -> bytes | None:
        return self._files.read(f"{self._folder}/{self._start}/{self._number:06}.txt")

    def _next_start(self, last: bool) -> bool:
        if last or not self._later:
            self._looks += 1
            if self._start and not last and self._looks % _LOOKS_BETWEEN_LISTS:
                return False
            starts = {path.split("/")[-2] for path in self._files.list(self._folder)}
            self._later = [start for start in sorted(starts) if start > self._start]
        if not self._later:
            return False
        self._start, self._number = self._later.pop(0), 1
        return True


def _reported_error(files: FileLocation, key: str, write: Callable[[bytes], None]) -> list[str]:
    """Write the last lines of a worker that failed, and return what its supervisor said."""
    content = files.read(error_path(key))
    if content is None:
        return []
    try:
        report = WorkerError.model_validate_json(content)
    except ValueError:
        return []
    write(report.output.encode())
    return [report.message]
