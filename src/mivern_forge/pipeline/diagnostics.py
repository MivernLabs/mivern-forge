"""In-memory details for callers that report pipeline failures."""

from __future__ import annotations

from collections.abc import Callable
from contextvars import ContextVar
from dataclasses import dataclass


@dataclass(frozen=True)
class StepFailure:
    """A step that failed. It has no run ID if it failed before Forge saved the run."""

    step: str
    run_id: str | None = None
    worker: bool = False
    input: str | None = None


interrupt_wait: ContextVar[Callable[[tuple[str, ...]], None] | None] = ContextVar(
    "interrupt_wait", default=None
)


def exception_message(error: BaseException) -> str:
    message = str(error)
    if type(error) is RuntimeError:
        return message or "No error message"
    name = type(error).__name__
    return f"{name}: {message}" if message else name


def mark_step_failure(error: BaseException, failure: StepFailure) -> None:
    # Keep the exception and its traceback intact for Python callers.
    vars(error)["forge_step_failure"] = failure


def step_failure(error: BaseException) -> StepFailure | None:
    failure = getattr(error, "forge_step_failure", None)
    return failure if isinstance(failure, StepFailure) else None
