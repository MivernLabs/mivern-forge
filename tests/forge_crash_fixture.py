"""Do one job many times, and kill the process each time at a later point.

Usage: python forge_crash_fixture.py {convert,copy,accept,publish,carry} FOLDER

Copy number N works in FOLDER/N and dies right before the Nth C call that the watched function
makes, such as one SQL statement or one file operation. ``copy`` dies after N pages of the backup.
The last folder is the one of the first process that finished.
"""

from __future__ import annotations

import os
import shutil
import sqlite3
import sys
from collections.abc import Callable
from itertools import count
from pathlib import Path
from types import FrameType

from forge_carry_fixture import Training
from forge_state_fixture import Numbers, after, number, numbers, run_numbers, version_1_workspace

from mivern_forge.pipeline.runner import LocalRunner
from mivern_forge.pipeline.state_schema import prepare_state

WATCHED = {
    "convert": ("state_schema.py", "prepare_state"),
    "accept": ("state.py", "accept_attempt"),
    "publish": ("storage.py", "publish"),
    "carry": ("state.py", "accept_carried"),
}
CHAIN = numbers(a=number(1, cache="never"), b=after("a", 2))


def _die_at_call(target: int, file: str, function: str) -> None:
    calls = 0

    def profile(frame: FrameType, event: str, _: object) -> None:
        nonlocal calls
        if event != "c_call" or not frame.f_code.co_filename.endswith(f"/{file}"):
            return
        caller: FrameType | None = frame
        while caller is not None and caller.f_code.co_name != function:
            caller = caller.f_back
        if caller is not None:
            calls += 1
            if calls == target:
                os._exit(9)

    sys.setprofile(profile)


def _die_in_backup(target: int) -> None:
    class SlowConnection(sqlite3.Connection):
        def backup(self, copy: sqlite3.Connection, **_: object) -> None:  # type: ignore[override]  # The caller passes only the copy.
            def progress(_: int, remaining: int, total: int) -> None:
                if total - remaining == target:
                    os._exit(9)

            super().backup(copy, pages=1, progress=progress)

    connect: Callable[..., sqlite3.Connection] = sqlite3.connect
    sqlite3.connect = lambda path, **options: connect(path, factory=SlowConnection, **options)  # type: ignore[assignment]  # Only prepare_state calls it here.


def main(job: str, folder: Path) -> None:
    finished = folder.with_name(f"{folder.name}-finished")
    if job == "carry":
        Training(finished).run_first()
    for target in count(1):
        path = folder / str(target)
        if job in {"convert", "copy"}:
            version_1_workspace(path)
        if job == "carry":
            shutil.copytree(finished, path)
        child = os.fork()
        if child:
            _, status = os.waitpid(child, 0)
            if status == 0:
                return
            assert os.waitstatus_to_exitcode(status) == 9
            continue
        if job == "copy":
            _die_in_backup(target)
        else:
            _die_at_call(target, *WATCHED[job])
        if job in {"convert", "copy"}:
            prepare_state(path / "control.sqlite")
        elif job == "carry":
            Training(path, code="b").carry("second")
        else:
            run_numbers(LocalRunner(path, Numbers().registry), CHAIN, "run")
        os._exit(0)


if __name__ == "__main__":
    main(sys.argv[1], Path(sys.argv[2]))
