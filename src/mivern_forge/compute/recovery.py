"""Recover group members using process identity, never a saved group ID alone."""

from __future__ import annotations

import ctypes
import errno
import os
import signal
import struct
import subprocess
import sys
import time
from collections.abc import Callable
from contextlib import ExitStack, suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

EXECUTION_KEY_ENV = "FORGE_EXECUTION_KEY"
# The wrapper holds a lock on this file in its generation directory until it exits.
WRAPPER_LOCK = "wrapper.lock"
_ZOMBIES = {"Z", "X"}


@dataclass(frozen=True)
class Recovery:
    state: Literal["ended", "unknown"]
    pids: tuple[int, ...] = ()
    reason: str | None = None


def _proc_group(stat: bytes) -> int | None:
    # The command name may contain spaces and parentheses.
    state, _, group, *_ = stat.rsplit(b")", 1)[1].split()
    return None if state.decode("ascii") in _ZOMBIES else int(group)


def live_group(group: int) -> tuple[int, ...]:
    if sys.platform == "linux":
        members = []
        for path in Path("/proc").iterdir():
            if not path.name.isdecimal():
                continue
            with suppress(FileNotFoundError, ProcessLookupError):
                if _proc_group((path / "stat").read_bytes()) == group:
                    members.append(int(path.name))
        return tuple(sorted(members))
    result = subprocess.check_output(
        ("/bin/ps", "-ax", "-o", "pid=,pgid=,stat="),
        timeout=3,
        text=True,
    )
    return tuple(
        int(pid)
        for pid, pgid, state in (line.split() for line in result.splitlines())
        if int(pgid) == group and state[0] not in _ZOMBIES
    )


def _own_processes() -> tuple[int, ...]:
    """Return the processes of this user that the system shows."""
    user = os.geteuid()
    if sys.platform == "linux":
        found = []
        for path in Path("/proc").iterdir():
            if path.name.isdecimal():
                with suppress(FileNotFoundError, PermissionError, ProcessLookupError):
                    if path.stat().st_uid == user:
                        found.append(int(path.name))
    else:
        result = subprocess.check_output(
            ("/bin/ps", "-ax", "-o", "pid=,uid="), timeout=3, text=True
        )
        rows = (line.split() for line in result.splitlines())
        found = [int(pid) for pid, uid in rows if int(uid) == user]
    return tuple(found)


def _proc_read(directory: int, name: str) -> bytes:
    fd = os.open(name, os.O_RDONLY, dir_fd=directory)
    with os.fdopen(fd, "rb") as stream:
        return stream.read()


def _linux_member(
    pid: int, group: int | None, expected: bytes, handles: ExitStack
) -> Callable[[], None] | None:
    # Linux accepts an open /proc/PID directory for pidfd_send_signal. All reads
    # and the signal use the same kernel reference, even if the PID is reused.
    directory = os.open(f"/proc/{pid}", os.O_RDONLY | os.O_DIRECTORY)
    handles.callback(os.close, directory)
    if group is not None and _proc_group(_proc_read(directory, "stat")) != group:
        return None
    if expected not in _proc_read(directory, "environ").split(b"\0"):
        return None
    if sys.platform != "linux":
        raise OSError(errno.ENOSYS, "Linux process descriptors are unavailable")
    if group is not None:
        signal.pidfd_send_signal(directory, 0)  # Find out before the first kill of the group.

    def kill() -> None:
        signal.pidfd_send_signal(directory, signal.SIGKILL)

    return kill


class _DarwinProcesses:
    def __init__(self) -> None:
        self._lib = ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True)
        self._system = ctypes.CDLL(None, use_errno=True)

    def _pid_version(self, pid: int) -> int:
        # PROC_PIDUNIQIDENTIFIERINFO from XNU's proc_info.h.
        layout = struct.Struct("=16sQQiIQQ")
        record = ctypes.create_string_buffer(layout.size)
        size = self._lib.proc_pidinfo(pid, 17, ctypes.c_uint64(0), record, layout.size)
        if size != layout.size:
            error = ctypes.get_errno() if size <= 0 else errno.EIO
            raise OSError(error, "Cannot read the macOS process identity")
        return int(layout.unpack(record.raw)[3])

    def _environment(self, pid: int) -> list[bytes]:
        # CTL_KERN, KERN_PROCARGS2, PID. Skip the executable and each argv entry.
        mib = (ctypes.c_int * 3)(1, 49, pid)
        capacity = ctypes.c_size_t(os.sysconf("SC_ARG_MAX"))
        record = ctypes.create_string_buffer(capacity.value)
        result = self._system.sysctl(mib, 3, record, ctypes.byref(capacity), None, 0)
        if result != 0:
            raise OSError(ctypes.get_errno(), "Cannot read the macOS process environment")
        data = record.raw[: capacity.value]
        argc_size = struct.calcsize("=i")
        if len(data) < argc_size:
            raise OSError(errno.EIO, "Incomplete macOS process environment")
        argc = struct.unpack_from("=i", data)[0]
        path, separator, _ = data[argc_size:].partition(b"\0")
        # Zeros pad the path to a pointer boundary. An empty argv[0] is also a zero.
        pointer = ctypes.sizeof(ctypes.c_void_p)
        padded = (len(path) + pointer) // pointer * pointer
        fields = data[argc_size + padded :].split(b"\0")
        if not separator or argc < 1 or len(fields) <= argc:
            raise OSError(errno.EIO, "Incomplete macOS process environment")
        return fields[argc:]

    def member(self, pid: int, group: int | None, expected: bytes) -> Callable[[], None] | None:
        version = self._pid_version(pid)
        if group is not None and os.getpgid(pid) != group:
            return None
        environment = self._environment(pid)
        if self._pid_version(pid) != version:
            raise OSError(errno.EAGAIN, "The macOS process identity changed during inspection")
        if expected not in environment:
            return None

        # XNU validates the PID and PID version together when delivering the signal.
        token = (ctypes.c_uint32 * 8)(0, 0, 0, 0, 0, pid, 0, version)

        def kill() -> None:
            self._send(token, signal.SIGKILL)

        return kill

    def _send(self, token: ctypes.Array[ctypes.c_uint32], signum: int) -> None:
        error = self._lib.proc_signal_with_audittoken(token, signum)
        if error:
            raise OSError(error, "Cannot signal the macOS process identity")


def stop_detached(execution_key: str, *, timeout: float = 5) -> Recovery:
    """Kill the processes of an attempt that left its process group.

    Call this after the group has ended. A training process of torchrun has a session of its own,
    but it still carries the execution key. Forge cannot find a process that cleared its
    environment or whose environment it cannot read. A failed signal to a process of the attempt
    gives ``unknown``.
    """
    expected = _expected(execution_key)
    deadline = time.monotonic() + timeout
    darwin = None
    while True:
        try:
            pids = _own_processes()
            if sys.platform != "linux":
                darwin = darwin or _DarwinProcesses()
        except (OSError, ValueError, subprocess.SubprocessError):
            return Recovery("unknown", reason="Cannot list the processes of this user")
        found, failed = [], []
        for pid in pids:
            with ExitStack() as handles:
                try:
                    if darwin is None:
                        kill = _linux_member(pid, None, expected, handles)
                    else:
                        kill = darwin.member(pid, None, expected)
                except (OSError, ValueError):
                    continue
                if kill is None:
                    continue
                found.append(pid)
                try:
                    kill()
                except ProcessLookupError:
                    continue
                except (AttributeError, OSError):  # An old system can lack the call.
                    failed.append(pid)
        if failed:
            return Recovery("unknown", tuple(failed), "Could not kill the matching processes")
        if not found:
            return Recovery("ended")
        if time.monotonic() >= deadline:
            return Recovery("unknown", tuple(found), "Matching processes may still be alive")
        time.sleep(0.01)


def _expected(execution_key: str) -> bytes:
    if not execution_key or "\0" in execution_key:
        raise ValueError("Expected the execution key of an attempt")
    return os.fsencode(f"{EXECUTION_KEY_ENV}={execution_key}")


def recover_group(group: int, execution_key: str, *, timeout: float = 5) -> Recovery:
    """End what an attempt left. Call after the wrapper has died.

    Keep the GPU reservation on unknown.
    """
    if group <= 1 or group == os.getpgrp():
        raise ValueError("Expected a saved attempt group")
    expected = _expected(execution_key)
    deadline = time.monotonic() + timeout
    darwin = None
    while True:
        try:
            members = live_group(group)
        except (OSError, ValueError, subprocess.SubprocessError):
            return Recovery("unknown", reason="Cannot list the saved process group")
        if not members:
            return stop_detached(execution_key)
        with ExitStack() as handles:
            kills: dict[int, Callable[[], None]] = {}
            unreadable = []
            for pid in members:
                try:
                    if sys.platform == "linux":
                        kill = _linux_member(pid, group, expected, handles)
                    else:
                        darwin = darwin or _DarwinProcesses()
                        kill = darwin.member(pid, group, expected)
                except (FileNotFoundError, ProcessLookupError):
                    continue
                except (AttributeError, OSError, ValueError):
                    unreadable.append(pid)
                    continue
                if kill is not None:
                    kills[pid] = kill
            if unreadable:
                try:
                    remaining = live_group(group)
                except (OSError, ValueError, subprocess.SubprocessError):
                    remaining = members
                uncertain = tuple(pid for pid in unreadable if pid in remaining)
                if uncertain:
                    return Recovery(
                        "unknown", uncertain, "Cannot verify process identity or environment"
                    )
                if time.monotonic() < deadline:
                    continue
                return Recovery(
                    "unknown", remaining, "The saved process group changed during inspection"
                )
            if not kills:
                try:
                    if live_group(group) == members:
                        return stop_detached(execution_key)
                except (OSError, ValueError, subprocess.SubprocessError):
                    return Recovery("unknown", reason="Cannot confirm the saved process group")
            failed = []
            for pid, kill in kills.items():
                try:
                    kill()
                except ProcessLookupError:
                    continue
                except (AttributeError, OSError):
                    failed.append(pid)
            if failed:
                return Recovery("unknown", tuple(failed), "Could not kill the matching processes")
        if time.monotonic() >= deadline:
            return Recovery("unknown", tuple(kills), "Matching processes may still be alive")
        time.sleep(0.01)
