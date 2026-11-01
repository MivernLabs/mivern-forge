"""Small non-ML operations for the explicitly interrupted Modal validation job."""

from __future__ import annotations

import time

from mivern_forge.adapters.base import current_task_context


def emit(value: int) -> int:
    """Publish a small input whose exact reference can be selected for recovery."""
    if type(value) is not int or not 0 <= value <= 1000:
        raise ValueError("Recovery fixture value must be an integer between 0 and 1000")
    current_task_context().check_cancelled()
    return value


def wait(value: int, *, seconds: int = 90) -> int:
    """Commit an entry log, then wait cooperatively for at most two minutes."""
    if type(seconds) is not int or not 1 <= seconds <= 120:
        raise ValueError("Recovery fixture wait must be between 1 and 120 seconds")
    value = emit(value)
    context = current_task_context()
    # The mounted host commits each log before returning. The controller can
    # therefore select a kill point after input publication and task entry.
    context.log(f"recovery_wait_entered {value}")
    end = time.monotonic() + seconds
    while True:
        context.check_cancelled()
        remaining = end - time.monotonic()
        if remaining <= 0:
            return value
        time.sleep(min(0.05, remaining))


def finish(value: int) -> int:
    """Consume the explicitly selected artifact in a separate recovery run."""
    value = emit(value)
    current_task_context().log(f"recovery_finish {value}")
    return value + 1
