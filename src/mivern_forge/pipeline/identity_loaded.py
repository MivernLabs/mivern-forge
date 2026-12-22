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


def _field(tag: bytes, payload: bytes) -> bytes:
    return tag + len(payload).to_bytes(8, "big") + payload


def _encoded(value: object) -> bytes:
    """Encode a code constant, so that two of them can be compared.

    Equality is not enough. ``0.0 == -0.0`` and ``1 == True`` hold, and NaN never equals itself.
    marshal records whether a string is interned, which can change while a program runs.
    """
    if value is None:
        return _field(b"N", b"")
    if value is Ellipsis:
        return _field(b"E", b"")
    if isinstance(value, bool):
        return _field(b"T" if value else b"F", b"")
    if isinstance(value, int):
        # Hexadecimal has no conversion length limit, unlike str() on long literals.
        return _field(b"I", format(value, "x").encode())
    if isinstance(value, float):
        # The raw bits keep the sign and payload of NaN, which float.hex() drops.
        return _field(b"D", struct.pack(">d", value))
    if isinstance(value, complex):
        return _field(b"C", _encoded(value.real) + _encoded(value.imag))
    if isinstance(value, str):
        return _field(b"S", value.encode("utf-8", "surrogatepass"))
    if isinstance(value, bytes):
        return _field(b"B", value)
    if isinstance(value, tuple):
        return _field(b"(", b"".join(_encoded(item) for item in value))
    if isinstance(value, frozenset):
        return _field(b"{", b"".join(sorted(_encoded(item) for item in value)))
    if isinstance(value, slice):
        # Python 3.14 folds constant slices such as values[:2] into code constants.
        return _field(b":", _encoded(value.start) + _encoded(value.stop) + _encoded(value.step))
    if isinstance(value, CodeType):
        return _field(b"K", _encoded_code(value))
    raise ValueError(f"Unsupported code constant type: {type(value).__name__}")


def _encoded_code(code: CodeType) -> bytes:
    """Encode the fields that define behavior, without the file name and the line numbers."""
    fields: tuple[object, ...] = (
        code.co_argcount,
        code.co_posonlyargcount,
        code.co_kwonlyargcount,
        code.co_stacksize,
        code.co_flags,
        code.co_code,
        code.co_consts,
        code.co_names,
        code.co_varnames,
        code.co_freevars,
        code.co_cellvars,
        code.co_name,
        code.co_qualname,
        code.co_exceptiontable,
    )
    return b"".join(_encoded(field) for field in fields)


def _column(code: CodeType) -> int:
    # RESUME has no useful column. Lambda instructions that evaluate the body do.
    return min(
        (col for _, _, col, end in code.co_positions() if col is not None and end != col),
        default=-1,
    )


@dataclass(frozen=True)
class Definition:
    """Where a loaded function is in its file.

    ``index`` counts the definitions with its name, in the order of the file. It is empty if Forge
    cannot tell which of them the function is. ``current`` says that the file still has its code.
    """

    named: bool
    index: int | None
    current: bool


def matching_definition(
    function: FunctionType, compiled: tuple[CodeType, ...], *, in_process: bool
) -> Definition:
    loaded = function.__code__
    candidates = sorted(
        (code for code in compiled if code.co_qualname == loaded.co_qualname),
        key=lambda code: (code.co_firstlineno, _column(code)),
    )
    if not in_process and len(candidates) == 1:
        return Definition(named=True, index=0, current=True)
    loaded_code = _encoded_code(loaded)
    matches = [index for index, code in enumerate(candidates) if _encoded_code(code) == loaded_code]
    position = (loaded.co_firstlineno, _column(loaded) if loaded.co_name == "<lambda>" else -1)
    at_position = [
        index
        for index, code in enumerate(candidates)
        if (code.co_firstlineno, _column(code) if code.co_name == "<lambda>" else -1) == position
    ]
    # A moved body must not identify a later definition with the same name. The position alone is not
    # enough either, because Python 3.12.3 gives some lambdas on one line the same one.
    found = [index for index in at_position if index in matches]
    index = None
    if len(candidates) == 1:
        index = 0
    elif len(found) == 1:
        index = found[0]
    return Definition(named=bool(candidates), index=index, current=bool(matches))
