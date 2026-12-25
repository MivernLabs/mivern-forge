"""Run the real Forge program with a pseudo-terminal as stdout or stderr."""

from __future__ import annotations

import errno
import fcntl
import os
import pty
import struct
import subprocess
import sys
import termios
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Literal


@dataclass(frozen=True)
class Result:
    code: int
    out: bytes
    err: bytes


def _drain(master: int) -> bytes:
    chunks = []
    while True:
        try:
            chunk = os.read(master, 8192)
        except OSError as error:
            if error.errno == errno.EIO:  # Linux ends a PTY with EIO.
                break
            raise
        if not chunk:
            break
        chunks.append(chunk)
    return b"".join(chunks)


def forge(
    workspace: Path,
    *arguments: str,
    columns: int = 80,
    tty: Literal["stdout", "stderr"] | None = None,
    environment: dict[str, str] | None = None,
) -> Result:
    env = os.environ.copy()
    for name in ("NO_COLOR", "FORCE_COLOR", "FORGE_DEBUG", "HF_TOKEN", "HUGGING_FACE_HUB_TOKEN"):
        env.pop(name, None)
    env.update(
        TERM="xterm",
        TZ="EST5",
        PYTHONIOENCODING="utf-8:backslashreplace",
        MODAL_CONFIG_PATH=os.devnull,
        HF_HUB_DISABLE_IMPLICIT_TOKEN="1",
    )
    env.update(environment or {})
    env.pop("PYTHONPATH", None)
    command = [sys.executable, "-m", "mivern_forge", *arguments, "--workspace", str(workspace)]
    if tty is None:
        result = subprocess.run(command, env=env, capture_output=True, timeout=30)
        return Result(result.returncode, result.stdout, result.stderr)

    master, slave = pty.openpty()
    try:
        fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", 24, columns, 0, 0))
        settings = termios.tcgetattr(slave)
        settings[1] &= ~termios.OPOST
        termios.tcsetattr(slave, termios.TCSANOW, settings)
        with subprocess.Popen(
            command,
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=slave if tty == "stdout" else subprocess.PIPE,
            stderr=slave if tty == "stderr" else subprocess.PIPE,
        ) as process:
            os.close(slave)
            slave = -1
            with ThreadPoolExecutor(max_workers=1) as reader:
                output = reader.submit(_drain, master)
                try:
                    stdout, stderr = process.communicate(timeout=30)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.communicate(timeout=5)
                    raise
                captured = output.result(timeout=5)
            return Result(
                process.returncode,
                captured if tty == "stdout" else stdout,
                captured if tty == "stderr" else stderr,
            )
    finally:
        if slave >= 0:
            os.close(slave)
        os.close(master)
