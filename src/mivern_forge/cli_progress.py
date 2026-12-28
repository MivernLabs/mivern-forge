"""Live output for the CLI's local controller."""

from __future__ import annotations

import os
import shlex
from collections import Counter
from collections.abc import Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path
from threading import Lock

from mivern_forge.cli_help import discard_closed_pipe
from mivern_forge.cli_logs import log_command
from mivern_forge.cli_output import gpu_label, store_label
from mivern_forge.compute.modal import APP_KIND
from mivern_forge.compute.provider_rules import MODAL_RULES, PROVIDER_NAMES, provider_rules
from mivern_forge.compute.steps import ADAPTER as LOCAL_PROCESS
from mivern_forge.pipeline.authoring import PipelineResult
from mivern_forge.pipeline.parts import is_part, owning_step, part_position, step_names
from mivern_forge.pipeline.state import IN_PROCESS, RunEvent
from mivern_forge.terminal import CYAN, DIM, Terminal, duration, width
from mivern_forge.text import clean_text
from mivern_forge.workspace import Workspace

# How long the end of a command waits for a step's line that a full pipe holds up.
_CLOSE_SECONDS = 1.0
_ENDS = {"failed", "cancelled", "unknown", "unresolved"}
# How many lines the parts of a step get at most while they run.
_PART_LINES = 10
# What a part has its own line for. Everything else counts for the line of its step.
_PART_EVENTS = {"failed", "retrying", "unknown", "unresolved"}


@dataclass
class _Parts:
    """The parts of a step in this invocation. Equal values share one part."""

    values: Counter[int]
    started_at: str
    total: int = field(init=False)
    seen: set[int] = field(default_factory=set)
    done: int = 0
    shown: int = 0

    def __post_init__(self) -> None:
        self.total = self.values.total()

    @property
    def count(self) -> str:
        return "1 part" if self.total == 1 else f"{self.total} parts"

    def finish(self, position: int) -> str:
        """Count a part with a result. Return text for a line at each tenth of the values."""
        if position not in self.seen:
            self.seen.add(position)
            self.done += self.values[position]
        share = self.done * _PART_LINES // self.total
        if share <= self.shown or self.done == self.total:
            return ""
        self.shown = share
        return f"{self.done} of {self.total} parts done"


class RunProgress:
    def __init__(self, terminal: Terminal) -> None:
        self._terminal = terminal
        self.workspace = ".forge"
        self.profile: str | None = None
        self._descriptor: int | None = None
        with suppress(OSError):
            self._descriptor = terminal.stream.fileno()
        self._lock = Lock()
        self._closed = False
        self._started_at = ""
        self._step_width = 0
        self._end: RunEvent | None = None
        # A step of an earlier process has no start here, so its time says little.
        self._started: set[str] = set()
        self._done: set[str] = set()
        self._reused: set[str] = set()
        self._carried: set[str] = set()
        self._parts: dict[str, _Parts] = {}
        # The steps with a part that ran in this invocation, also as a job of an earlier process.
        self._ran_parts: set[str] = set()
        self._image_waits: set[str] = set()

    def close(self) -> None:
        """Print the end of the run, and no line after it."""
        if self._closed:
            return
        # A thread that waits for the reader of a full pipe can keep the lock for ever.
        free = self._lock.acquire(timeout=_CLOSE_SECONDS)
        self._closed = True
        if not free:
            return
        try:
            if self._end is not None:
                with suppress(OSError, ValueError):
                    self._run_end(self._end)
        finally:
            self._lock.release()

    def message(self, message: str) -> None:
        self.step_log(clean_text(message))

    def step_log(self, message: str) -> None:
        with self._lock, suppress(OSError, ValueError):
            if not self._closed:
                self._write(f"forge: {message}")

    def waiting(self, steps: tuple[str, ...]) -> None:
        names = step_names(steps)
        subject = "step" if len(names) == 1 else "steps"
        self.message(
            f"Waiting for {subject} {', '.join(names)} to end. Press Ctrl-C again to stop now"
        )

    def event(self, event: RunEvent) -> None:
        with self._lock, suppress(OSError, ValueError):
            if self._closed:
                return
            if event.step is None:
                self._run_line(event)
            else:
                self._step_line(event)

    def _write(self, line: str) -> None:
        stream = self._terminal.stream
        if self._descriptor is None:
            self._terminal.write(line)
            stream.flush()
            return
        # A broken pipe can leave TextIOWrapper with bytes to flush again at shutdown.
        data = memoryview(
            (line + "\n").encode(stream.encoding or "utf-8", stream.errors or "strict")
        )
        try:
            while data:
                data = data[os.write(self._descriptor, data) :]
        except BrokenPipeError:
            # Step code and its child processes can still write to the same descriptor.
            discard_closed_pipe(stream)

    def _prefix(self, event: RunEvent) -> str:
        time = self._terminal.paint(self._terminal.clock(event.time), DIM)
        return f"forge: {time} "

    def _run_line(self, event: RunEvent) -> None:
        name = clean_text(event.run_id)
        if event.event == "run-started":
            self._end = None
            self._image_waits.clear()
            self._started_at = event.time
            self._step_width = max((width(clean_text(step)) for step in event.steps), default=0)
            count = len(event.steps)
            steps = "step" if count == 1 else "steps"
            self._write(
                f"{self._prefix(event)}Run {name} of pipeline {clean_text(event.pipeline)}, {count} {steps}"
            )
        elif event.event in {"succeeded", "failed", "cancelled"}:
            # Forge can finish an earlier attempt at the run before this invocation starts it.
            self._end = event

    def _run_end(self, event: RunEvent) -> None:
        state = self._terminal.state(event.event)
        symbol, word = state.text.split(" ", 1)
        symbol = self._terminal.paint(symbol, state.style)
        word = self._terminal.paint(word, state.style)
        line = f"{self._prefix(event)}{symbol} Run {clean_text(event.run_id)} {word}"
        if not self._started_at:
            self._write(line)
            return
        elapsed = duration(self._started_at, event.time)
        when = f" in {elapsed}" if elapsed else ""
        groups = (("carried", self._carried), ("reused", self._reused), ("done", self._done))
        counts = [(len(steps), word) for word, steps in groups if steps] or [(0, "done")]
        count, word = counts[0]
        parts = [f"{count} {'step' if count == 1 else 'steps'} {word}"]
        parts += [f"{count} {word}" for count, word in counts[1:]]
        *others, last = parts
        text = f"{', '.join(others)} and {last}" if others else last
        self._write(f"{line}{when}, {text}")

    def _count_part(self, event: RunEvent) -> None:
        assert event.step is not None
        step = owning_step(event.step)
        if event.event in {"started", "succeeded"}:
            self._ran_parts.add(step)
        if event.event == "started":
            self._started.add(event.step)
        elif event.event in {"succeeded", "reused"} and step in self._parts:
            if text := self._parts[step].finish(part_position(event.step)):
                self._write_step(event, step, "running", text)

    def _step_line(self, event: RunEvent) -> None:
        assert event.step is not None
        if event.event in {"image-building", "image-waiting"}:
            step = owning_step(event.step)
            if step not in self._image_waits:
                self._image_waits.add(step)
                self._write_step(event, step, "running", "waiting for its Modal image")
            return
        if is_part(event.step) and event.event not in _PART_EVENTS:
            self._count_part(event)
            return
        if event.event == "parts":
            self._parts[event.step] = _Parts(Counter(event.parts), event.time)
            self._write_step(event, event.step, "running", event.detail)
            return
        parts = self._parts.get(event.step)
        collected = {"succeeded", "reused"} if event.step in self._ran_parts else {"succeeded"}
        if parts is not None and event.event in {"started", *collected}:
            # This attempt only collects the results of the parts. An earlier one can have the same.
            if event.event != "started" and event.step not in self._carried:
                self._done.add(event.step)
                elapsed = duration(parts.started_at, event.time)
                text = f"{parts.count} in {elapsed}" if elapsed else parts.count
                self._write_step(event, event.step, "done", text)
            return

        state = event.event
        text = event.detail
        if state == "started":
            self._started.add(event.step)
            text = _started(event)
        elif state in {"sent", "following", "queued", "running"}:
            rules = provider_rules(event.adapter)
            provider = rules.label if rules is not None else event.adapter
            text = f"on {provider}"
            if state == "following":
                text = f"an earlier job on {provider}"
        elif state == "reused":
            # Forge just took this result from the step's job.
            if event.step in self._done | self._carried:
                return
            self._reused.add(event.step)
            text = (
                f"from run {event.origin}"
                if event.origin != event.run_id and event.origin
                else "verified result of this run"
            )
        elif state == "carried":
            if parts is not None:
                for position in event.parts:
                    parts.finish(position)
            if parts is None or parts.done == parts.total:
                self._carried.add(event.step)
            text = event.detail if parts is not None else f"from run {event.origin}"
        elif state in {"succeeded", "failed", "cancelled"}:
            started = event.step in self._started
            elapsed = duration(event.started_at, event.time) if started else ""
            if state == "succeeded":
                self._done.add(event.step)
                state, text = "done", f"in {elapsed}" if elapsed else ""
            elif elapsed:
                text = f"after {elapsed}"
            else:
                text = text.partition("\n")[0]  # The end of the command shows all of it.
        elif state == "not-started":
            state = "skipped"
        elif state not in {"retrying", "unknown", "unresolved"}:
            return
        self._write_step(event, event.step, state, text)

    def _write_step(self, event: RunEvent, step: str, state: str, text: str) -> None:
        terminal = self._terminal
        cell = terminal.state(state)
        symbol, word = cell.text.split(" ", 1)
        symbol = terminal.paint(symbol, cell.style)
        label = terminal.paint(word, cell.style)
        name = clean_text(step)
        padded = name + " " * max(0, self._step_width - width(name))
        line = f"{self._prefix(event)}{symbol} {padded}  {label}"
        if text:
            line += f"{' ' * max(2, 10 - len(word))}{clean_text(text)}"
        self._write("\n".join([line, *self._log_hint(event)]))

    def _log_hint(self, event: RunEvent) -> list[str]:
        assert event.step is not None
        ids = event.provider_ids or {}
        options = ""
        rules = provider_rules(event.adapter)
        if rules is not None and rules.job_kind in ids and event.event in {"sent", "following"}:
            base = log_command(event.run_id, event.step, self.workspace, follow=True)
            options = shlex.join(["--profile", self.profile or "FILE", rules.approval_flag])
        elif (
            rules is MODAL_RULES
            and APP_KIND in ids
            and rules.job_kind not in ids
            and event.event in _ENDS | {"following"}
        ):
            # A failed start may have saved only the app.
            base = shlex.join(["modal", "app", "logs", ids[APP_KIND], "-f"])
        else:
            return []

        terminal = self._terminal
        indent = " " * 18
        command = clean_text(f"{base} {options}" if options else base)
        if options and terminal.interactive and width(indent + command) > terminal.columns:
            return [
                indent + terminal.paint(clean_text(base) + " \\", DIM),
                indent + "  " + terminal.paint(clean_text(options), DIM),
            ]
        return [indent + terminal.paint(command, DIM)]


def _started(event: RunEvent) -> str:
    if event.adapter == IN_PROCESS:
        return "in this process"
    if event.adapter == LOCAL_PROCESS:
        where = "on this machine in its own process"
    else:
        rules = provider_rules(event.adapter)
        provider = rules.label if rules is not None else event.adapter
        where = f"on {provider}"
    request = event.request or {}
    count = request.get("gpus_per_node")
    if isinstance(count, int) and count:
        where += f", {gpu_label(request.get('nodes'), count, request.get('device_type'))}"
    limit = request.get("max_duration")
    if isinstance(limit, (int, float)):
        minutes, seconds = divmod(limit, 60)
        limit = f"{minutes:g}m" if minutes and not seconds else f"{limit:g}s"
    if limit:
        where += f", at most {limit}"
    if event.adapter in PROVIDER_NAMES:
        where += ". A new image can take minutes"
    return where


def show_run_result(
    terminal: Terminal, result: PipelineResult, *, last_steps: Sequence[str], workspace: str
) -> None:
    rows = [
        (name, port, value)
        for name in last_steps
        if name in result.outputs
        for port, value in result.outputs[name].outputs.items()
    ]
    if rows:
        cwd = Path.cwd()
        name_width = max(width(clean_text(name)) for name, _, _ in rows)
        port_width = max(width(clean_text(port)) for _, port, _ in rows)
        terminal.write()
        terminal.write("Results of the last steps")
        steps = Workspace(workspace).run(result.run_id).steps
        for name, port, value in rows:
            path = value.ref.path
            saved = steps[name].result
            if saved is not None and saved.location is not None:
                location = f"{store_label(saved.location)}, {path}"
            else:
                path_on_disk = value.store.root / path
                location = str(
                    path_on_disk.relative_to(cwd)
                    if path_on_disk.is_relative_to(cwd)
                    else path_on_disk
                )
            name, port = clean_text(name), clean_text(port)
            name += " " * (name_width - width(name))
            port += " " * (port_width - width(port))
            terminal.write(f"  {name}  {port}  {clean_text(location)}")
    options = [] if workspace == ".forge" else ["--workspace", workspace]
    command = shlex.join(["forge", "show", result.run_id, *options])
    hint = terminal.mark(clean_text(command), CYAN)
    terminal.write(terminal.paint(hint.text, hint.style))
