"""Delete the files that a preview from `pruning` names.

Forge deletes nothing without a saved event, so the event of each attempt comes first. It says that
the deletion started, because the deletion can stop at any point after it. For checkpoints, the
record of each one goes next, because no start uses a checkpoint without its record. The files go
last. After a stop the next preview lists what is still there.
"""

from __future__ import annotations

import json
import os
import shutil
import sqlite3
from collections.abc import Callable, Sequence
from contextlib import closing
from itertools import groupby
from pathlib import Path

from mivern_forge.compute.checkpoints import MANIFEST
from mivern_forge.compute.copies import answered
from mivern_forge.compute.provider_rules import NamedStorage
from mivern_forge.compute.targets import Targets
from mivern_forge.pipeline.artifacts import Record
from mivern_forge.pipeline.state import Location, StateStore, controller_lock, now, state_version
from mivern_forge.pruning import (
    CHECKPOINTS_PRUNE,
    TEMPORARY_PRUNE,
    WORK_PRUNE,
    PruneItem,
    PrunePreview,
    folder_below,
    plan_finished_work,
    plan_prune,
)

_ERRORS = (OSError, ValueError, RuntimeError, sqlite3.Error)
_NOT_REACHED = "Forge stopped before it was done with these files"
_NOT_KNOWN = "Forge stopped while it deleted these files, so all or a part of them can be gone"

_Remove = Callable[[str, bool], None]


class PruneFailure(Record):
    item: PruneItem
    reason: str


class _StateLost(Exception):
    """Forge cannot save an event, so it must not delete more."""


class PruneReport(Record):
    """What a `forge prune` deleted, and what of its list can still be there."""

    deleted: tuple[PruneItem, ...]
    failed: tuple[PruneFailure, ...]

    @property
    def size_bytes(self) -> int:
        return sum(item.size_bytes for item in self.deleted)


class PreviewChanged(ValueError):
    """The files that Forge can delete are not those of the preview."""


class PruneInterrupted(KeyboardInterrupt):
    """Ctrl-C stopped the deletion. ``report`` says how far it came."""

    def __init__(self, report: PruneReport) -> None:
        super().__init__("Interrupted")
        self.report = report


def preview_prune(
    state: StateStore, runs: Sequence[str], storage: NamedStorage | None
) -> PrunePreview:
    """List what can go, while no other Forge process works in the workspace."""
    with controller_lock(state.workspace):
        return plan_prune(state, runs, storage, Targets())


def prune(
    state: StateStore, runs: Sequence[str], storage: NamedStorage | None, *, confirm: str
) -> PruneReport:
    """Delete the list with the code ``confirm``. Raise PreviewChanged if it is another list."""
    targets = Targets()
    with controller_lock(state.workspace):
        # The check of each result runs again here, right before its fallback goes.
        preview = plan_prune(state, runs, storage, targets)
        if not preview.items or preview.code != confirm:
            raise PreviewChanged(
                "The files that Forge can delete are not those of that preview, so Forge deleted "
                "nothing"
            )
        return _Deletion(state, targets).run(preview.items)


def prune_finished_work(state: StateStore, run_id: str, step: str) -> str | None:
    """Delete the working copy of a finished step, and return why if a part of it can be left.

    The caller holds the workspace lock, and has checked the result of the step.
    """
    try:
        preview = plan_finished_work(state, run_id, step)
        here = (
            Path.cwd().resolve()
        )  # Step code can have moved this process, or the user started it here.
        if any(here.is_relative_to(state.workspace / item.path) for item in preview.items):
            return "The Forge process works in that folder"
        report = _Deletion(state, Targets()).run(preview.items)
    except _ERRORS as error:
        return str(error)
    left = [kept.reason for kept in preview.kept] + [failure.reason for failure in report.failed]
    return left[0] if left else None


class _Deletion:
    def __init__(self, state: StateStore, targets: Targets) -> None:
        self._state, self._targets = state, targets
        self._deleted: list[PruneItem] = []
        self._failed: list[PruneFailure] = []
        # Why the provider is of no use for the rest of this command.
        self._away: str | None = None
        # The folder or file that goes right now.
        self._current: PruneItem | None = None

    def run(self, items: Sequence[PruneItem]) -> PruneReport:
        try:
            # An attempt has its checkpoints in one place, and the plan lists them in a row.
            for _, group in groupby(items, key=lambda item: (item.attempt_id, item.kind)):
                self._delete(list(group))
        except _StateLost as error:
            self._fail(items, f"{_NOT_REACHED}, because it cannot write to the state. {error}")
        except KeyboardInterrupt:
            self._settle_current()
            self._fail(items, _NOT_REACHED)
            raise PruneInterrupted(self._report()) from None
        return self._report()

    def _report(self) -> PruneReport:
        return PruneReport(deleted=tuple(self._deleted), failed=tuple(self._failed))

    def _fail(self, items: Sequence[PruneItem], reason: str) -> None:
        """Save a reason for each of the items that has no outcome yet."""
        done = [*self._deleted, *(failure.item for failure in self._failed)]
        left = [item for item in items if item not in done]
        self._failed += [PruneFailure(item=item, reason=reason) for item in left]

    def _settle_current(self) -> None:
        """Save what became of the current item. Ctrl-C can come right after its removal."""
        item = self._current
        if item is None or item in self._deleted:
            return
        if item.root is not None and not os.path.lexists(Path(item.root, item.path)):
            self._deleted.append(item)
        else:  # A provider gets no request after Ctrl-C.
            self._fail([item], _NOT_KNOWN)

    def _delete(self, items: list[PruneItem]) -> None:
        """Delete the files of one kind that one attempt has."""
        first = items[0]
        if first.root is None and self._away is not None:
            self._fail(items, self._away)
            return
        try:
            self._save_event(items)
        except _ERRORS as error:
            raise _StateLost(str(error)) from error
        try:
            remove = self._remover(first)
            for item in items if first.kind == "checkpoints" else ():
                remove(f"{item.path}/{MANIFEST}", False)
            for item in items:
                self._current = item
                remove(item.path, not item.single_file)
                self._deleted.append(item)
                self._current = None
        except _ERRORS as error:
            self._current = None
            self._fail(items, str(error))
            if first.root is None and isinstance(error, (OSError, RuntimeError)):
                self._away = str(error)  # Another request would only wait for the same answer.

    def _remover(self, item: PruneItem) -> _Remove:
        if item.root is not None:
            root = Path(item.root)
            return lambda path, recursive: _remove_local(root, path, recursive)
        assert item.location is not None
        fields = {name: value for name, value in item.location.items() if name != "kind"}
        location = Location(str(item.location["kind"]), json.dumps(fields, sort_keys=True))
        # The plan compared the ID of this storage, and the open target keeps using that ID.
        files = self._targets.saved(location).files
        return lambda path, recursive: answered(
            lambda: files.remove(path, recursive=recursive), _no_check
        )

    def _save_event(self, items: list[PruneItem]) -> None:
        item = items[0]
        event = TEMPORARY_PRUNE if item.kind == "temporary" else CHECKPOINTS_PRUNE
        names = ", ".join(Path(item.path).name for item in items)
        if item.kind == "work":
            event, names = WORK_PRUNE, item.path
        detail = f"{names}, {sum(item.size_bytes for item in items)} bytes"
        with self._state.connection() as db:
            version = state_version(db)
        if version != 1:
            self._state.event(item.run_id, item.step, event, detail, attempt_id=item.attempt_id)
            return
        # A conversion would lock an older Forge out of the workspace, so write its own format.
        with closing(sqlite3.connect(self._state.path, timeout=5)) as db, db:
            db.execute(
                "INSERT INTO events (run_id,step,event,detail,created_at) VALUES (?,?,?,?,?)",
                (item.run_id, item.step, event, detail, now()),
            )


def _remove_local(root: Path, path: str, recursive: bool) -> None:
    """Remove a file or a folder below ``root``. A link in the way stops this."""
    parent, _, name = path.rpartition("/")
    folder = folder_below(root, path if recursive else parent)
    if folder is None:
        return
    if recursive:
        shutil.rmtree(folder)  # It removes a link in the folder and does not follow it.
    else:
        (folder / name).unlink(missing_ok=True)


def _no_check() -> None:
    pass
