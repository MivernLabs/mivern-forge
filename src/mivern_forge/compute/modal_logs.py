"""Read a Modal attempt's live call log and its saved log file."""

from __future__ import annotations

import shlex
import time
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Protocol

from pydantic import JsonValue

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
            paths = _volume_logs(target, view)
        except (ProviderUnavailable, ProviderRefused) as error:
            return [f"Forge could not look for the complete log. {error}"]
        if paths:
            return [f"The complete log is in the Modal Volume at {' or '.join(paths)}"]
        return [_missing_remote_log(view)]

    paths = _volume_logs(target, view)
    if len(paths) > 1:
        problem = f"Forge did not record which of these logs is the right one: {', '.join(paths)}"
    else:
        data = target.files.read(paths[0]) if paths else None
        if data is not None:
            write(data)
            return []
        problem = _missing_remote_log(view)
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


def _volume_logs(target: RemoteTarget, view: LogView) -> list[str]:
    """Find the saved logs. A receipt or an outcome says which generation Forge accepted."""
    attempt = view.attempt
    root = f"attempts/{attempt.attempt_id}"
    paths = sorted(
        path
        for path in target.files.list(root)
        if path.startswith(f"{root}/gen-") and path.count("/") == 3 and path.endswith("/log.txt")
    )
    for record in (view.receipt, attempt.outcome):
        if record is not None and record.get("execution_key") == attempt.attempt_id:
            fields = {key: record[key] for key in AttemptIdentity.model_fields}
            accepted = f"{AttemptIdentity.model_validate(fields).directory}/log.txt"
            return [accepted] if accepted in paths else []
    return paths
