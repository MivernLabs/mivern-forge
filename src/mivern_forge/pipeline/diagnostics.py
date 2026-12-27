"""In-memory details for callers that report pipeline failures."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from threading import Lock
from typing import TYPE_CHECKING

from mivern_forge.pipeline.state import RunEvent

if TYPE_CHECKING:
    from mivern_forge.pipeline.planning import CompiledPlan


@dataclass(frozen=True)
class StepFailure:
    """A step that failed. It has no run ID if it failed before Forge saved the run."""

    step: str
    run_id: str | None = None
    worker: bool = False
    input: str | None = None
    annotation: object = None


@dataclass(frozen=True)
class LocalRunInterruption:
    workspace: Path
    run_id: str
    non_replay_safe_steps: tuple[str, ...] | None
    # The steps whose jobs go on at a provider without this process.
    remote_steps: tuple[str, ...] = ()


@dataclass
class RunDiagnostics:
    """Collect reports for a single CLI invocation, including reports from worker threads."""

    waiting: Callable[[tuple[str, ...]], None]
    on_event: Callable[[RunEvent], None] | None = None
    log: Callable[[str], None] | None = None
    step_log: Callable[[str], None] | None = None
    # Gets the plan before a run opens a provider. An error from it stops the run.
    on_plan: Callable[[CompiledPlan], None] | None = None
    interruption: LocalRunInterruption | None = None
    force_exit: bool = False
    last_steps: tuple[str, ...] = ()
    _failures: list[tuple[BaseException, StepFailure]] = field(default_factory=list, init=False)
    _notes: set[str] = field(default_factory=set, init=False)
    _lock: Lock = field(default_factory=Lock, init=False)

    def fail(self, error: BaseException, failure: StepFailure) -> None:
        with self._lock:
            self._failures.append((error, failure))

    def note(self, message: str) -> None:
        """Log a note once, although a retry checks everything again after a confirmation."""
        if self.log is not None and message not in self._notes:
            self._notes.add(message)
            self.log(message)

    def failures(self) -> tuple[tuple[BaseException, StepFailure], ...]:
        with self._lock:
            return tuple(self._failures)


def exception_message(error: BaseException) -> str:
    message = str(error)
    if type(error) is RuntimeError:
        return message or "No error message"
    name = type(error).__name__
    return f"{name}: {message}" if message else name
