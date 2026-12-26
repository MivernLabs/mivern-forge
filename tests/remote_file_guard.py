"""Check local file access in the fake wrapper and the step it starts."""

from __future__ import annotations

import glob
import json
import os
import runpy
import sys
from collections.abc import Callable, Iterable
from functools import wraps
from pathlib import Path
from typing import ParamSpec, TypeVar

_P = ParamSpec("_P")
_T = TypeVar("_T")
_PATH_TYPES = (str, bytes, os.PathLike)


class FileGuard:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.requested = root.with_name(f"{root.name}-requested.json")
        self.violation = root.with_name(f"{root.name}-unfetched.txt")
        self.copying = False
        self._paths: set[Path] = {root}

    def permit(self, names: Iterable[str]) -> None:
        for name in names:
            path = self.root / name
            self._paths.add(path)
            self._paths.update(
                parent for parent in path.parents if parent.is_relative_to(self.root)
            )

    def install(self) -> None:
        sys.addaudithook(self._audit)
        for name in ("stat", "lstat", "access"):
            setattr(os, name, self._check_metadata(getattr(os, name), name))

    def _check_metadata(self, operation: Callable[_P, _T], name: str) -> Callable[_P, _T]:
        @wraps(operation)
        def call(*args: _P.args, **kwargs: _P.kwargs) -> _T:
            self._check(args[0] if args else kwargs.get("path"), f"os.{name}")
            return operation(*args, **kwargs)

        return call

    def _audit(self, event: str, arguments: tuple[object, ...]) -> None:
        if event == "open":
            path, _, flags = arguments
            if not isinstance(flags, int) or flags & os.O_ACCMODE != os.O_WRONLY:
                self._check(path, event)
        elif event in ("os.listdir", "os.scandir"):
            self._check(arguments[0], event)
        elif event == "pathlib.Path.glob":
            base, pattern = arguments
            if isinstance(base, Path) and isinstance(pattern, str) and not glob.has_magic(pattern):
                self._check(base / pattern, event)
        elif event == "glob.glob/2":
            pattern, _, root_dir, _ = arguments
            if isinstance(pattern, str) and not glob.has_magic(pattern):
                base = (
                    Path(os.fsdecode(root_dir)) if isinstance(root_dir, _PATH_TYPES) else Path.cwd()
                )
                self._check(base / pattern, event)

    def _check(self, target: object, operation: str) -> None:
        if self.copying or not isinstance(target, _PATH_TYPES):
            return
        path = Path(os.path.abspath(os.fsdecode(target)))
        if path.is_relative_to(self.root) and path not in self._paths:
            message = f"The worker accessed {path} without fetching it ({operation})"
            self.violation.write_text(message)
            raise AssertionError(message)


def main() -> None:
    root, module, *arguments = sys.argv[1:]
    guard = FileGuard(Path(root))
    guard.permit(json.loads(guard.requested.read_text()))
    guard.install()
    sys.argv = [module, *arguments]
    runpy.run_module(module, run_name="__main__", alter_sys=True)


if __name__ == "__main__":
    main()
