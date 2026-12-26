"""Read and follow saved events and individual step logs."""

from __future__ import annotations

import argparse
import codecs
import json
import shlex
import sqlite3
import time
import unicodedata
from collections.abc import Sequence
from contextlib import ExitStack, suppress
from pathlib import Path

from mivern_forge.compute.modal import APP_KIND, CALL_KIND, read_call_log
from mivern_forge.compute.profile import load_profile
from mivern_forge.compute.records import AttemptIdentity
from mivern_forge.compute.remote import ProviderRefused, ProviderUnavailable
from mivern_forge.compute.saved_artifacts import open_saved_volume, saved_modal_location
from mivern_forge.compute.targets import RemoteTarget, Targets
from mivern_forge.pipeline.parts import (
    equal_part_note,
    is_part,
    owning_step,
    part_position,
    refuse_part_name,
)
from mivern_forge.pipeline.state import IN_PROCESS
from mivern_forge.terminal import CYAN, Terminal
from mivern_forge.text import clean_text
from mivern_forge.workspace import AttemptRecord, LogRecord, RunRecord, Workspace

_POLL_SECONDS = 1.0
_ACTIVE_RUN = {"running", "cancelling"}
_OPEN_ATTEMPT = {"running", "unknown", "unresolved"}
_BLOCK_SIZE = 64 * 1024
_NO_CONTROLLER = "forge: No Forge process follows this run."
_MISSING_LOG = "The saved log.txt is gone or was never saved for this attempt"


def log_command(
    run: str, step: str, workspace: str, *, follow: bool = False, profile: str | None = None
) -> str:
    """Write the command for the output of a step, or of a part by its hidden name."""
    words = ["forge", "logs", run, "--step", owning_step(step)]
    if is_part(step):
        words.extend(["--part", str(part_position(step))])
    words.append("--output")
    if follow:
        words.append("--follow")
    if workspace != ".forge":
        words.extend(["--workspace", workspace])
    if profile is not None:
        words.extend(["--profile", profile, "--allow-modal"])
    return shlex.join(words)


def write_log_commands(terminal: Terminal, run: RunRecord, workspace: str) -> None:
    """Name the commands for the output of steps that are open or ended without a result.

    One part of a step stands for the others, which ``forge show`` names.
    """
    shown = [
        part
        for step in run.steps_in_plan_order()
        for part in (step, *(step.parts.unfinished()[:1] if step.parts is not None else ()))
    ]
    for step in shown:
        attempt = step.attempts[-1] if step.attempts else None
        if step.result and (step.result.origin_id is not None or attempt is None):
            remote = step.result.location is not None
        elif attempt and attempt.adapter not in (None, IN_PROCESS):
            remote = attempt.location is not None
            if remote and not any(
                entry["kind"] == CALL_KIND for entry in attempt.provider_ids or ()
            ):
                continue
        else:
            continue
        is_open = attempt is not None and _attempt_open(attempt)
        if not is_open and step.status not in {"failed", "cancelled"}:
            continue
        follow = is_open and run.status in _ACTIVE_RUN
        profile = (run.source or {}).get("profile", "FILE") if remote else None
        command = log_command(run.run_id, step.name, workspace, follow=follow, profile=profile)
        hint = terminal.mark(clean_text(command), CYAN)
        terminal.write(terminal.paint(hint.text, CYAN))


def inspect_logs(args: argparse.Namespace, output: Terminal, errors: Terminal) -> int:
    workspace = Workspace(args.workspace)
    step = args.step
    if args.part is not None:
        step = workspace.run(args.run).part(args.step, args.part).name
        if note := equal_part_note(args.part, step):
            errors.write(f"forge: {note}.")
    elif step is not None:
        refuse_part_name(step)
    if args.output:
        return _step_output(workspace, args, step, output, errors)
    after = 0 if args.after is None else args.after
    limit = None if args.follow else 100 if args.limit is None else args.limit
    run, events = workspace._log_page(args.run, step, after, limit)
    if args.follow:
        while True:
            _write_events(output, events)
            output.stream.flush()
            if run.status not in _ACTIVE_RUN:
                if run.status == "interrupted":
                    errors.write(_NO_CONTROLLER)
                return 0
            after = events[-1].sequence if events else after
            time.sleep(_POLL_SECONDS)
            run, events = workspace._log_page(args.run, step, after, None)
    if args.json:
        output.write(
            json.dumps([e.model_dump(mode="json") for e in events], sort_keys=True, allow_nan=False)
        )
    else:
        _write_events(output, events)
    return 0


def _write_events(output: Terminal, events: Sequence[LogRecord]) -> None:
    for event in events:
        detail = clean_text(event.detail) if output.interactive else event.detail
        output.write(
            f"{event.sequence}\t{event.created_at}\t{event.step or '-'}\t{event.event}\t{detail}"
        )


class _StepWriter:
    """Write saved bytes to a pipe, and text without terminal controls to a terminal."""

    def __init__(self, output: Terminal) -> None:
        self.output = output
        self.decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
        self.state = ""
        self.last = "\n"

    def write(self, data: bytes) -> None:
        stream = self.output.stream
        if self.output.interactive:
            self._write_text(self.decoder.decode(data))
        else:
            stream.buffer.write(data)
            stream.buffer.flush()

    def finish(self) -> None:
        """End the last line at a terminal, so that a note of Forge starts on its own line."""
        if self.output.interactive:
            self._write_text(self.decoder.decode(b"", final=True))
            if self.last != "\n":
                self._write_text("\n")

    def _write_text(self, text: str) -> None:
        # A sequence can go on in the next read, so its state stays. A line break always ends
        # it, because an unfinished one must not hide the lines after it.
        visible: list[str] = []
        for char in text:
            if char in "\n\r\t":
                self.state = ""
                visible.append(char)
            elif char == "\x1b":
                self.state = "escape"
            elif self.state == "escape":
                if char == "[":
                    self.state = "csi"
                elif char in "]PX^_":
                    self.state = "string"
                elif not " " <= char <= "/":
                    self.state = ""
            elif self.state == "csi":
                if not " " <= char <= "?":
                    self.state = ""
            elif self.state == "string":
                if char in "\x07\x18\x1a":
                    self.state = ""
            elif unicodedata.category(char) != "Cc":
                visible.append(char)
        if not visible:
            return
        self.last = visible[-1]
        text = "".join(visible)
        stream = self.output.stream
        if not self.output.utf8 and stream.encoding is not None:
            text = text.encode(stream.encoding, errors="replace").decode(stream.encoding)
        stream.write(text)
        stream.flush()


def _attempt_open(attempt: AttemptRecord) -> bool:
    return attempt.ended_at is None and attempt.status in _OPEN_ATTEMPT


class _View:
    """One saved attempt, read again while the view is open."""

    def __init__(self, workspace: Workspace, run: str, step: str) -> None:
        self._workspace = workspace
        self._names = (run, step)
        self.run, self.attempt, self.receipt = workspace._step_output(run, step)

    def newer_attempt(self) -> bool:
        """Say whether the step has started another attempt since this view began."""
        _, newest, _ = self._workspace._step_output(*self._names)
        return newest.attempt_id != self.attempt.attempt_id

    def refresh(self) -> None:
        self.run, self.attempt, self.receipt = self._workspace._step_output(
            *self._names, attempt_id=self.attempt.attempt_id
        )

    @property
    def open(self) -> bool:
        return _attempt_open(self.attempt)

    @property
    def live(self) -> bool:
        return self.open and self.run.status in _ACTIVE_RUN

    def provider_id(self, kind: str) -> str | None:
        for entry in self.attempt.provider_ids or ():
            if entry["kind"] == kind and isinstance(entry["id"], str):
                return entry["id"]
        return None


def _step_output(
    workspace: Workspace, args: argparse.Namespace, step: str, output: Terminal, errors: Terminal
) -> int:
    view = _View(workspace, args.run, step)
    attempt = view.attempt
    if (attempt.run_id, attempt.step) != (args.run, step):
        errors.write(
            clean_text(
                f"forge: This output came from step {attempt.step!r} in run {attempt.run_id!r}."
            )
        )
    if attempt.adapter == IN_PROCESS:
        raise ValueError(
            "The step printed to the terminal of the run. Forge did not save its output"
        )
    writer = _StepWriter(output)
    try:
        if attempt.location is None:
            notes = _local_output(view, writer, follow=args.follow)
        else:
            profile = load_profile(args.profile) if args.profile is not None else None
            label = f"output of step {attempt.step!r} in run {attempt.run_id!r}"
            location = saved_modal_location(attempt.location, label=label, profile=profile)
            assert profile is not None  # A saved Modal location requires a matching profile.
            target = open_saved_volume(Targets().open(profile), location, label=label)
            notes = _remote_output(view, target, writer, errors, follow=args.follow)
        writer.finish()
        if args.follow:
            if view.open:
                errors.write(_NO_CONTROLLER)
            else:
                notes.insert(0, f"This attempt of step {attempt.step} ended: {view.attempt.status}")
                if view.newer_attempt():
                    notes.append("The step started a new attempt. Run the command again to see it")
        for note in notes:
            errors.write(clean_text(f"forge: {note}."))
    except KeyboardInterrupt:
        writer.finish()
        with suppress(OSError, ValueError, sqlite3.Error):
            view.refresh()
        if not view.open:
            errors.write("forge: Interrupted")
            return 130
        # Only the run that owns the attempt can stop the job.
        options = [] if args.workspace == ".forge" else ["--workspace", args.workspace]
        command = clean_text(shlex.join(["forge", "cancel", attempt.run_id, *options]))
        hint = errors.mark(f"{command} stops it", CYAN)
        errors.write(f"forge: The step goes on. {errors.paint(hint.text, CYAN)}")
        return 130
    return 0


def _local_output(view: _View, writer: _StepWriter, *, follow: bool) -> list[str]:
    log = None
    with ExitStack() as files:
        while True:
            # The state comes before the file, so that the last read finds the last lines.
            live = follow and view.live
            path = view.attempt.log_path
            if log is None and path is not None:
                with suppress(FileNotFoundError):
                    log = files.enter_context(Path(path).open("rb"))
            if log is not None:
                while chunk := log.read1(_BLOCK_SIZE):
                    writer.write(chunk)
            if not live:
                break
            time.sleep(_POLL_SECONDS)
            view.refresh()
    if log is None:
        if not follow:
            raise ValueError(_MISSING_LOG)
        return [_MISSING_LOG]
    return []


def _remote_output(
    view: _View, target: RemoteTarget, writer: _StepWriter, errors: Terminal, *, follow: bool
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

        def note(message: str) -> None:
            writer.finish()
            errors.write(f"forge: {message}.")

        read_call_log(call, writer.write, watching=watching, note=note)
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
            writer.write(data)
            return []
        problem = _missing_remote_log(view)
    if follow:
        return [problem]
    raise ValueError(problem)


def _missing_remote_log(view: _View) -> str:
    """Name Modal's own log, which can hold the output of a worker that was killed."""
    app, call = view.provider_id(APP_KIND), view.provider_id(CALL_KIND)
    if app is None or call is None:
        return _MISSING_LOG
    command = shlex.join(["modal", "app", "logs", app, "--function-call", call])
    return f"{_MISSING_LOG}. Modal can still have the output: {command}"


def _volume_logs(target: RemoteTarget, view: _View) -> list[str]:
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
