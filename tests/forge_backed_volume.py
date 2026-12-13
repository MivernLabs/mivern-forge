"""A mounted Volume test double backed by explicitly committed files."""

from __future__ import annotations

import shutil
from pathlib import Path


class BackedVolume:
    """Only explicitly committed mounted bytes survive a fresh reload."""

    def __init__(self, mount: Path, backing: Path) -> None:
        self.mount = mount
        self.backing = backing
        self.fail_after_commit = False
        self.commits = 0
        self.commit()

    def commit(self) -> None:
        if self.backing.exists():
            shutil.rmtree(self.backing)
        shutil.copytree(self.mount, self.backing)
        self.commits += 1
        if self.fail_after_commit:
            self.fail_after_commit = False
            raise OSError("uncertain fixture Volume commit")

    def reload(self) -> None:
        shutil.rmtree(self.mount)
        shutil.copytree(self.backing, self.mount)
