"""Match loaded Python functions to the source without hashing runtime bytecode."""

from __future__ import annotations

import ctypes
import os
import struct
import sys
import time
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from types import CodeType, FunctionType

from mivern_forge.pipeline.callables import _encoded

# A child that inherits imported modules also inherits this PID.
_IMPORT_PID = os.getpid()


@dataclass(frozen=True)
class _Process:
    parent: int
    started_ns: int
    command: bytes


def _process(pid: int) -> _Process:
    if sys.platform.startswith("linux"):
        root = Path("/proc")
        process = root / str(pid)
        fields = (process / "stat").read_text().rsplit(")", 1)[1].split()
        # The boot time in /proc/stat has whole seconds only.
        boot = time.time_ns() - time.clock_gettime_ns(time.CLOCK_BOOTTIME)
        # Linux rounds the start down to a clock tick, often 10 ms. Take the end of the tick, so
        # that a file saved just before the start is not newer. Python needs longer than a tick to
        # start, so it cannot have loaded a file that changed within it.
        started = boot + (int(fields[19]) + 1) * 10**9 // os.sysconf("SC_CLK_TCK")
        return _Process(int(fields[1]), started, (process / "cmdline").read_bytes())
    if sys.platform == "darwin":
        # ps prints whole seconds only, so read struct proc_bsdinfo from sys/proc_info.h.
        library = ctypes.CDLL(None)
        info = ctypes.create_string_buffer(136)
        if library.proc_pidinfo(pid, 3, ctypes.c_uint64(0), info, len(info)) != len(info):
            raise OSError("macOS did not describe the process.")
        seconds, micros = struct.unpack_from("QQ", info, 120)
        # KERN_PROCARGS2 holds the arguments and the environment.
        name = (ctypes.c_int * 3)(1, 49, pid)
        command = ctypes.create_string_buffer(os.sysconf("SC_ARG_MAX"))
        size = ctypes.c_size_t(len(command))
        if library.sysctl(name, 3, command, ctypes.byref(size), None, ctypes.c_size_t(0)):
            raise OSError("macOS did not return the command of the process.")
        started = (seconds * 10**6 + micros) * 1000
        return _Process(struct.unpack_from("I", info, 16)[0], started, command.raw[: size.value])
    raise OSError("Process start time is unavailable on this platform.")


@lru_cache(maxsize=1)
def process_started_ns() -> int | None:
    """Return the start time of the original Python process."""
    try:
        process = _process(_IMPORT_PID)
    except (OSError, ValueError, IndexError):
        return None
    # If the tracer was first imported after a fork, the child retains the
    # parent's command line. An exec of that same command may also rerun a step.
    while process.parent > 1:
        try:
            parent = _process(process.parent)
        except (OSError, ValueError, IndexError):
            break
        if parent.command != process.command or parent.started_ns > process.started_ns:
            break
        process = parent
    return process.started_ns


def _without_positions(code: CodeType) -> CodeType:
    return code.replace(
        co_firstlineno=0,
        co_linetable=b"",
        co_consts=tuple(
            _without_positions(item) if isinstance(item, CodeType) else item
            for item in code.co_consts
        ),
    )


def _column(code: CodeType) -> int:
    # RESUME has no useful column. Lambda instructions that evaluate the body do.
    return min(
        (col for _, _, col, end in code.co_positions() if col is not None and end != col),
        default=-1,
    )


def matching_definition(
    function: FunctionType, compiled: tuple[CodeType, ...], *, in_process: bool
) -> tuple[int | None, bool]:
    """Return the source-order index and whether a position-free code match exists."""
    loaded = function.__code__
    candidates = sorted(
        (code for code in compiled if code.co_qualname == loaded.co_qualname),
        key=lambda code: (code.co_firstlineno, _column(code)),
    )
    if not in_process and len(candidates) == 1:
        return 0, True
    loaded_code = _encoded(_without_positions(loaded))
    matches = [
        index
        for index, code in enumerate(candidates)
        if _encoded(_without_positions(code)) == loaded_code
    ]
    position = (loaded.co_firstlineno, _column(loaded) if loaded.co_name == "<lambda>" else -1)
    at_position = [
        index
        for index, code in enumerate(candidates)
        if (code.co_firstlineno, _column(code) if code.co_name == "<lambda>" else -1) == position
    ]
    if len(matches) == 1:
        # A single matching body can survive a line insert, but a replacement of an
        # earlier same-named definition must not identify a later definition.
        if len(candidates) == 1 or matches[0] in at_position:
            return matches[0], True
    if len(at_position) == 1 and at_position[0] in matches:
        return at_position[0], True
    return None, bool(matches)
