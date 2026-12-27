"""Steps that the tests of ``each`` run, and whose results they reuse.

pytest rewrites the asserts of a test module and saves that code by its content. In a copy of this
folder, a function from a test module can then still name the file of the original, and Forge
refuses to reuse its result. Python loads this module itself, so its functions name this file.
"""

from __future__ import annotations

from pathlib import Path

from mivern_forge import FileExport
from mivern_forge.adapters.base import current_task_context


def listed(names: list[str]) -> list[str]:
    return names


def clean(file: str, language: str = "en") -> FileExport:
    path = current_task_context().workdir / "clean.txt"
    path.write_text(f"{file} {language}")
    return FileExport(path)


def report(cleaned: list[Path]) -> list[str]:
    return [path.read_text() for path in cleaned]


def length(file: str) -> int:
    return len(file)


def saved_list(file: str) -> list[str]:
    return Path(file).read_text().split()


def count_words(path: Path) -> int:
    return len(path.read_text().split())


def lower(path: Path) -> str:
    return path.read_text().lower()
