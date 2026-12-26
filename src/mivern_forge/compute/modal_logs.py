"""Read a Modal attempt's live call log and its saved log file."""

from __future__ import annotations

import re
import shlex
import time
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Protocol

from pydantic import JsonValue

from mivern_forge.compute.cluster import name_nodes
from mivern_forge.compute.modal import APP_KIND, CALL_KIND, read_call_log
from mivern_forge.compute.records import AttemptIdentity
from mivern_forge.compute.remote import ProviderRefused, ProviderUnavailable

if TYPE_CHECKING:
    from mivern_forge.compute.remote import RemoteTarget
    from mivern_forge.workspace import AttemptRecord

MISSING_LOG = "The saved log.txt is gone or was never saved for this attempt"
_POLL_SECONDS = 1.0


class LogView(Protocol):
    @property
    def attempt(self) -> AttemptRecord: ...

    @property
    def receipt(self) -> Mapping[str, JsonValue] | None: ...

    @property
    def open(self) -> bool: ...

    @property
    def live(self) -> bool: ...

    def refresh(self) -> None: ...

    def provider_id(self, kind: str) -> str | None: ...


def read_modal_output(
    view: LogView,
    target: RemoteTarget,
    write: Callable[[bytes], None],
    note: Callable[[str], None],
    *,
    follow: bool,
) -> list[str]:
    """Write the output of a job. Return what the user must know about the saved log."""
    while (call := view.provider_id(CALL_KIND)) is None and view.open:
        if not follow:
            raise ValueError("Forge has not saved a Modal call for this attempt")
        if not view.live:
            return []
        time.sleep(_POLL_SECONDS)
        view.refresh()

    if view.open and call is not None:

        def watching() -> bool:
            if follow:
                view.refresh()
            return follow and view.live

        read_call_log(call, write, watching=watching, note=note)
        if view.open:
            return []
        try:
            paths, others = _volume_logs(target, view)
        except (ProviderUnavailable, ProviderRefused) as error:
            return [f"Forge could not look for the complete log. {error}"]
        if paths:
            which = "log of node 0" if others else "complete log"
            complete = f"The {which} is in the Modal Volume at {' or '.join(paths)}"
            return [complete, *_other_nodes(others)]
        return [_missing_remote_log(view), *_other_nodes(others)]

    paths, others = _volume_logs(target, view)
    if len(paths) > 1:
        problem = f"Forge did not record which of these logs is the right one: {', '.join(paths)}"
    else:
        data = target.files.read(paths[0]) if paths else None
        if data is not None:
            write(data)
            return _other_nodes(others)
        problem = _missing_remote_log(view)
    problem = ". ".join((problem, *_other_nodes(others)))
    if follow:
        return [problem]
    raise ValueError(problem)


def _missing_remote_log(view: LogView) -> str:
    """Name Modal's own log, which can hold the output of a worker that was killed."""
    app, call = view.provider_id(APP_KIND), view.provider_id(CALL_KIND)
    if app is None or call is None:
        return MISSING_LOG
    command = shlex.join(["modal", "app", "logs", app, "--function-call", call])
    return f"{MISSING_LOG}. Modal can still have the output: {command}"


def _other_nodes(paths: list[str]) -> list[str]:
    """Name the logs of the nodes other than 0. A step on one node has none."""
    nodes: dict[str, list[int]] = {}
    for path in paths:
        folder, node, _ = path.rsplit("/", 2)
        nodes.setdefault(folder, []).append(int(node))
    notes = []
    for folder, ranks in nodes.items():
        logs, node = ("log", str(ranks[0])) if len(ranks) == 1 else ("logs", "<node>")
        notes.append(
            f"The {logs} of {name_nodes(ranks)} {'is' if len(ranks) == 1 else 'are'} in the Modal "
            f"Volume at {folder}/{node}/log.txt"
        )
    return notes


def _volume_logs(target: RemoteTarget, view: LogView) -> tuple[list[str], list[str]]:
    """Find the saved logs of node 0 and those of the other nodes.

    A receipt or an outcome says which generation Forge accepted.
    """
    attempt = view.attempt
    root = f"attempts/{attempt.attempt_id}"
    files = sorted(target.files.list(root))
    main = re.compile(rf"{re.escape(root)}/gen-[^/]+/log\.txt")
    other = re.compile(rf"{re.escape(root)}/gen-[^/]+/nodes/[0-9]+/log\.txt")
    paths = [path for path in files if main.fullmatch(path)]
    others = [path for path in files if other.fullmatch(path)]
    for record in (view.receipt, attempt.outcome):
        if record is not None and record.get("execution_key") == attempt.attempt_id:
            fields = {key: record[key] for key in AttemptIdentity.model_fields}
            folder = f"{AttemptIdentity.model_validate(fields).directory}/"
            return (
                [path for path in paths if path.startswith(folder)],
                [path for path in others if path.startswith(folder)],
            )
    return paths, others
