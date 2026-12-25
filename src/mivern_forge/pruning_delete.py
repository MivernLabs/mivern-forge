"""Delete the working copies and checkpoints that a preview from `pruning` names.

Each deletion can stop at any point. For the checkpoints of an attempt, the record of each one goes
first, because no start uses a checkpoint without its record. The event comes next and the files
last. After a stop the files are still there, so the next preview lists them again.
"""

from __future__ import annotations

import json
import shutil
import sqlite3
from collections.abc import Callable, Sequence
from contextlib import closing
from itertools import groupby
from pathlib import Path

from mivern_forge.compute.checkpoints import MANIFEST
from mivern_forge.compute.copies import answered
from mivern_forge.compute.profile import ModalProfile
from mivern_forge.compute.targets import Targets
from mivern_forge.pipeline.artifacts import Record
from mivern_forge.pipeline.state import Location, StateStore, controller_lock, now, state_version
from mivern_forge.pruning import (
    CHECKPOINTS_DELETED,
    WORK_DELETED,
    PruneItem,
    PrunePreview,
    folder_below,
    plan_prune,
)

_ERRORS = (OSError, ValueError, RuntimeError, sqlite3.Error)
_NOT_REACHED = "Forge stopped before it was done with this folder"

_Remove = Callable[[str, bool], None]


class PruneFailure(Record):
    item: PruneItem
    reason: str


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
    state: StateStore, runs: Sequence[str], profile: ModalProfile | None
) -> PrunePreview:
    """List what can go, while no other Forge process works in the workspace."""
    with controller_lock(state.workspace):
        return plan_prune(state, runs, profile, Targets())


def prune(
    state: StateStore, runs: Sequence[str], profile: ModalProfile | None, *, confirm: str
) -> PruneReport:
    """Delete the list with the code ``confirm``. Raise PreviewChanged if it is another list."""
    targets = Targets()
    with controller_lock(state.workspace):
        # The check of each result runs again here, right before its fallback goes.
        preview = plan_prune(state, runs, profile, targets)
        if not preview.items or preview.code != confirm:
            raise PreviewChanged(
                "The files that Forge can delete are not those of that preview, so Forge deleted "
                "nothing"
            )
        return _Deletion(state, targets).run(preview.items)


class _Deletion:
    def __init__(self, state: StateStore, targets: Targets) -> None:
        self._state, self._targets = state, targets
        self._deleted: list[PruneItem] = []
        self._failed: list[PruneFailure] = []
        # Why the provider is of no use for the rest of this command.
        self._away: str | None = None

    def run(self, items: Sequence[PruneItem]) -> PruneReport:
        try:
            # An attempt has its checkpoints in one place, and the plan lists them in a row.
            for _, group in groupby(items, key=lambda item: (item.attempt_id, item.kind)):
                self._delete(list(group))
        except KeyboardInterrupt:
            failed = [failure.item for failure in self._failed]
            self._fail([item for item in items if item not in failed], _NOT_REACHED)
            raise PruneInterrupted(self._report()) from None
        return self._report()

    def _report(self) -> PruneReport:
        return PruneReport(deleted=tuple(self._deleted), failed=tuple(self._failed))

    def _fail(self, items: Sequence[PruneItem], reason: str) -> None:
        """Save why items are not deleted. The ones before the failure can be gone."""
        left = [item for item in items if item not in self._deleted]
        self._failed += [PruneFailure(item=item, reason=reason) for item in left]

    def _delete(self, items: list[PruneItem]) -> None:
        """Delete the folders of one kind that one attempt has."""
        first = items[0]
        if first.root is None and self._away is not None:
            self._fail(items, self._away)
            return
        size = sum(item.size_bytes for item in items)
        try:
            remove = self._remover(first)
            if first.kind == "work":
                remove(first.path, True)
                self._event(first, WORK_DELETED, f"{first.path}, {size} bytes")
                self._deleted.append(first)
                return
            for item in items:
                remove(f"{item.path}/{MANIFEST}", False)
            names = ", ".join(Path(item.path).name for item in items)
            self._event(first, CHECKPOINTS_DELETED, f"{names}, {size} bytes")
            for item in items:
                remove(item.path, True)
                self._deleted.append(item)
        except _ERRORS as error:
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

    def _event(self, item: PruneItem, event: str, detail: str) -> None:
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
