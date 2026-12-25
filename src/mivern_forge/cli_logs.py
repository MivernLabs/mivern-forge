"""Read and follow saved events and individual step logs."""

from __future__ import annotations

import argparse
import codecs
import json
import shlex
import sqlite3
import time
import unicodedata
from collections.abc import Mapping, Sequence
from contextlib import ExitStack, suppress
from pathlib import Path

from mivern_forge.compute.modal import CALL_KIND
from mivern_forge.compute.profile import load_profile
from mivern_forge.compute.records import AttemptIdentity
from mivern_forge.compute.saved_artifacts import open_saved_volume, saved_modal_location
from mivern_forge.compute.targets import RemoteTarget, Targets
from mivern_forge.pipeline.state import IN_PROCESS
from mivern_forge.suggestions import UnknownStep
from mivern_forge.terminal import CYAN, Terminal, clean_text
from mivern_forge.workspace import AttemptRecord, LogRecord, RunRecord, RunSummary, Workspace

_POLL_SECONDS = 1.0
_ACTIVE_RUN = {"running", "cancelling"}
_OPEN_ATTEMPT = {"running", "unknown", "unresolved"}
_BLOCK_SIZE = 64 * 1024
_NO_CONTROLLER = "forge: No Forge process follows this run."


def log_command(
    run: str, step: str, workspace: str, *, follow: bool = False, profile: str | None = None
) -> str:
    words = ["forge", "logs", run, "--step", step, "--output"]
    if follow:
        words.append("--follow")
    if workspace != ".forge":
        words.extend(["--workspace", workspace])
    if profile is not None:
        words.extend(["--profile", profile, "--allow-modal"])
    return shlex.join(words)


def saved_log_commands(run: RunRecord, workspace: str) -> list[str]:
    """Return the commands for the output of steps that run now or ended without a result."""
    commands = []
    for step in run.steps_in_plan_order():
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
        follow = attempt is not None and _attempt_open(attempt) and run.status in _ACTIVE_RUN
        if not follow and step.status not in {"failed", "cancelled"}:
            continue
        profile = (run.source or {}).get("profile", "FILE") if remote else None
        commands.append(
            log_command(run.run_id, step.name, workspace, follow=follow, profile=profile)
        )
    return commands


def inspect_logs(args: argparse.Namespace, output: Terminal, errors: Terminal) -> int:
    workspace = Workspace(args.workspace)
    if (args.profile is not None) != args.allow_modal:
        raise ValueError(
            "Reading step output on Modal needs both a profile and allow_modal. "
            "On the command line, add --profile FILE --allow-modal"
        )
    if args.output:
        return _step_output(workspace, args, output, errors)
    after = 0 if args.after is None else args.after
    limit = 100 if args.limit is None else args.limit
    if args.follow:
        while True:
            run, events = workspace._follow_events(args.run, args.step, after)
            after = events[-1].sequence if events else after
            _write_events(output, events)
            output.stream.flush()
            if run.status not in _ACTIVE_RUN:
                if run.status == "interrupted":
                    errors.write(_NO_CONTROLLER)
                return 0
            time.sleep(_POLL_SECONDS)
    if args.step is not None:
        steps = workspace.run(args.run).steps
        if args.step not in steps:
            raise UnknownStep(
                f"Unknown pipeline step: {args.step} in run {args.run}. "
                f"Valid steps: {', '.join(steps) or 'none'}",
                args.step,
                steps,
            )
    events = workspace.logs(args.run, step=args.step, after=after, limit=limit)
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
    def __init__(self, output: Terminal) -> None:
        self.output = output
        self.decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
        self.state = ""

    def write(self, data: bytes, *, final: bool = False) -> None:
        stream = self.output.stream
        if not self.output.interactive:
            stream.buffer.write(data)
            stream.buffer.flush()
            return

        # CSI ends at its final byte. OSC, DCS, SOS, PM and APC end at ST (OSC also at BEL).
        # Keep the parser state across reads without buffering the contents of a sequence.
        visible: list[str] = []
        for char in self.decoder.decode(data, final=final):
            if self.state in {"string", "osc", "string-escape"}:
                if char == "\x9c" or (self.state == "osc" and char == "\x07"):
                    self.state = ""
                elif self.state == "string-escape" and char == "\\":
                    self.state = ""
                elif char == "\x1b":
                    self.state = "string-escape"
                elif self.state == "string-escape":
                    self.state = "string"
            elif char == "\x1b":
                self.state = "escape"
            elif self.state == "escape":
                self.state = {
                    "[": "csi",
                    "]": "osc",
                    "P": "string",
                    "X": "string",
                    "^": "string",
                    "_": "string",
                }.get(char, "intermediate" if " " <= char <= "/" else "")
            elif self.state:
                final_byte = "@" if self.state == "csi" else "0"
                if final_byte <= char <= "~" or char in "\x18\x1a":
                    self.state = ""
                elif char in "\n\r\t":
                    visible.append(char)
            elif char == "\x9b":
                self.state = "csi"
            elif char == "\x9d":
                self.state = "osc"
            elif char in "\x90\x98\x9e\x9f":
                self.state = "string"
            elif char in "\n\r\t" or unicodedata.category(char) != "Cc":
                visible.append(char)
        text = "".join(visible)
        if not self.output.utf8 and stream.encoding is not None:
            text = text.encode(stream.encoding, errors="replace").decode(stream.encoding)
        stream.write(text)
        stream.flush()


def _attempt_open(attempt: AttemptRecord) -> bool:
    return attempt.ended_at is None and attempt.status in _OPEN_ATTEMPT


def _step_output(
    workspace: Workspace, args: argparse.Namespace, output: Terminal, errors: Terminal
) -> int:
    run, attempt, receipt = workspace._step_output(args.run, args.step)
    started = attempt is not None or workspace.run(args.run).steps[args.step].status != "pending"
    if attempt is None:
        if not started:
            raise ValueError(f"Step {args.step!r} has not started in run {args.run!r}")
        raise ValueError(
            f"Forge did not record the attempt that printed output for step {args.step!r}"
        )
    if (attempt.run_id, attempt.step) != (args.run, args.step):
        errors.write(
            clean_text(
                f"forge: This output came from step {attempt.step!r} in run {attempt.run_id!r}."
            )
        )
    if attempt.adapter == IN_PROCESS:
        raise ValueError(
            "The step printed to the terminal of the run. Forge did not save its output"
        )

    attempt_id = attempt.attempt_id

    def refresh() -> None:
        nonlocal run, attempt, receipt
        run, attempt, receipt = workspace._step_output(args.run, args.step, attempt_id=attempt_id)
        if attempt is None:
            raise ValueError("Forge can no longer find the saved attempt")

    writer = _StepWriter(output)
    try:
        if attempt.location is not None:
            profile = load_profile(args.profile) if args.profile is not None else None
            label = f"output of step {attempt.step!r} in run {attempt.run_id!r}"
            location = saved_modal_location(attempt.location, label=label, profile=profile)
            assert profile is not None
            target = open_saved_volume(Targets().open(profile), location, label=label)
            _remote_output(
                target,
                attempt,
                receipt,
                follow=args.follow,
                workspace=workspace,
                writer=writer,
                errors=errors,
            )
        else:
            with ExitStack() as files:
                log = None
                watched = False
                while True:
                    assert attempt is not None
                    watching = args.follow and _attempt_open(attempt) and run.status in _ACTIVE_RUN
                    watched = watched or watching
                    if log is None and attempt.log_path is not None:
                        try:
                            log = files.enter_context(Path(attempt.log_path).open("rb"))
                        except FileNotFoundError:
                            pass
                    if log is not None:
                        while chunk := log.read1(_BLOCK_SIZE):
                            writer.write(chunk)
                    if not watching:
                        if args.follow and run.status == "interrupted" and _attempt_open(attempt):
                            errors.write(_NO_CONTROLLER)
                        elif log is None:
                            if not watched:
                                raise _missing_log()
                            errors.write(f"forge: {_missing_log()}.")
                        break
                    time.sleep(_POLL_SECONDS)
                    refresh()
        writer.write(b"", final=True)
    except KeyboardInterrupt:
        with suppress(OSError, ValueError, sqlite3.Error):
            refresh()
        # The attempt owner is the run whose cancellation can stop the job.
        if attempt is not None and _attempt_open(attempt):
            options = [] if args.workspace == ".forge" else ["--workspace", args.workspace]
            command = clean_text(shlex.join(["forge", "cancel", attempt.run_id, *options]))
            hint = errors.mark(f"{command} stops it", CYAN)
            errors.write(f"forge: The step goes on. {errors.paint(hint.text, CYAN)}")
        else:
            errors.write("forge: Interrupted")
        return 130
    return 0


def _missing_log() -> ValueError:
    return ValueError("The saved log.txt is gone or was never saved for this attempt")


def _volume_log(
    target: RemoteTarget, attempt: AttemptRecord, receipt: Mapping[str, object] | None
) -> str | None:
    # A receipt or outcome identifies the generation that the controller accepted.
    for record in (receipt, attempt.outcome):
        if record is not None and record.get("execution_key") == attempt.attempt_id:
            fields = {key: record[key] for key in AttemptIdentity.model_fields}
            return f"{AttemptIdentity.model_validate(fields).directory}/log.txt"
    root = f"attempts/{attempt.attempt_id}"
    paths = [
        path
        for path in target.files.list(root)
        if (parts := path.split("/"))[:2] == root.split("/")
        and len(parts) == 4
        and parts[2].startswith("gen-")
        and parts[3] == "log.txt"
    ]
    if len(paths) > 1:
        raise ValueError("Forge did not record which generation of the attempt printed the output")
    return paths[0] if paths else None


def _remote_output(
    target: RemoteTarget,
    attempt: AttemptRecord,
    receipt: Mapping[str, object] | None,
    *,
    follow: bool,
    workspace: Workspace,
    writer: _StepWriter,
    errors: Terminal,
) -> None:
    from mivern_forge.compute.modal import read_call_log

    def read_state() -> tuple[RunSummary, AttemptRecord, Mapping[str, object] | None]:
        run, current, saved = workspace._step_output(
            attempt.run_id, attempt.step, attempt_id=attempt.attempt_id
        )
        if current is None:
            raise ValueError("Forge can no longer find the saved attempt")
        return run, current, saved

    started_open = _attempt_open(attempt)
    if started_open:
        while _attempt_open(attempt):
            call = next(
                (entry["id"] for entry in attempt.provider_ids or () if entry["kind"] == CALL_KIND),
                None,
            )
            if isinstance(call, str):
                break
            if not follow:
                raise ValueError("Forge has not saved a Modal call for this attempt")
            run, attempt, receipt = read_state()
            if run.status not in _ACTIVE_RUN and _attempt_open(attempt):
                errors.write(_NO_CONTROLLER)
                return
            if _attempt_open(attempt):
                time.sleep(_POLL_SECONDS)

        if _attempt_open(attempt) and isinstance(call, str):

            def keep_watching() -> bool:
                nonlocal attempt, receipt
                run, attempt, receipt = read_state()
                return _attempt_open(attempt) and run.status in _ACTIVE_RUN

            read_call_log(call, writer.write, watching=keep_watching if follow else None)
            if follow:
                if _attempt_open(attempt):
                    errors.write(_NO_CONTROLLER)
                elif path := _volume_log(target, attempt, receipt):
                    errors.write(
                        clean_text(f"forge: The complete log is in the Modal Volume at {path}.")
                    )
                else:
                    errors.write(f"forge: {_missing_log()}.")
            return

    path = _volume_log(target, attempt, receipt)
    data = target.files.read(path) if path is not None else None
    if data is None:
        if not (follow and started_open):
            raise _missing_log()
        errors.write(f"forge: {_missing_log()}.")
        return
    writer.write(data)
