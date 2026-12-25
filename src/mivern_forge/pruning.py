"""Decide which working copies and checkpoints of saved runs nothing needs any more.

This module only reads. `pruning_delete` removes what a preview from here names.

A working copy is `work/<attempt>/` in the workspace. Forge writes there while an attempt runs and
copies what it keeps to the artifact store, so nothing reads the folder after the attempt has ended.
A start resumes only from a checkpoint of its own run and step, and a step with a valid result does
not start again. Its checkpoints are then only the fallback for a result that is damaged later.
"""

from __future__ import annotations

import os
import stat
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal, TypeVar

from pydantic import JsonValue, TypeAdapter, ValidationError

from mivern_forge.compute.copies import answered, check_manifest
from mivern_forge.compute.profile import ModalProfile
from mivern_forge.compute.records import PathPart
from mivern_forge.compute.remote_follow import same_storage
from mivern_forge.compute.remote_results import RemoteResults
from mivern_forge.compute.targets import RemoteTarget, Targets
from mivern_forge.pipeline.artifacts import ArtifactRef, ContractRegistry, Record, digest
from mivern_forge.pipeline.state import (
    FINAL_STATUSES,
    IN_PROCESS,
    Location,
    SavedResult,
    StateStore,
    state_version,
)
from mivern_forge.pipeline.storage import FileArtifactStore

Kind = Literal["work", "checkpoints"]

# The events that a deletion saves for an attempt.
WORK_DELETED = "work-deleted"
CHECKPOINTS_DELETED = "checkpoints-deleted"

_CODE_LENGTH = 12
_PATH_PART: TypeAdapter[str] = TypeAdapter(PathPart)
_T = TypeVar("_T")


class PruneItem(Record):
    """One folder that Forge can delete."""

    run_id: str
    step: str
    attempt_id: str
    kind: Kind
    # The folder, from `root` on this machine or from the start of the storage at a provider.
    path: str
    root: str | None
    location: dict[str, JsonValue] | None = None
    files: int
    size_bytes: int


class KeptFiles(Record):
    """Files of an attempt that a user can expect to go, and why they stay."""

    run_id: str
    step: str
    attempt_id: str
    kind: Kind
    reason: str
    # Unknown if Forge did not look at the files.
    size_bytes: int | None = None


class PrunePreview(Record):
    """What one `forge prune` would delete. Its code stands for exactly this list."""

    # The selected runs. Empty means every run of the workspace.
    runs: tuple[str, ...]
    # The storage at a provider that the preview looked at.
    volume: str | None = None
    environment: str | None = None
    items: tuple[PruneItem, ...]
    kept: tuple[KeptFiles, ...]
    # The runs that can have files at a provider at which the preview did not look.
    remote_runs: tuple[str, ...] = ()

    @property
    def code(self) -> str:
        facts = {
            "runs": self.runs,
            "volume": self.volume,
            "environment": self.environment,
            "items": [item.model_dump(mode="json") for item in self.items],
        }
        return digest(facts)[:_CODE_LENGTH]

    @property
    def size_bytes(self) -> int:
        return sum(item.size_bytes for item in self.items)


class _Stays(Exception):
    """Forge must not or cannot delete some files. The message is for the user."""


class _NeedsProfile(_Stays):
    """The files are at a provider, and the user did not allow a look there."""


@dataclass(frozen=True)
class _Attempt:
    attempt_id: str
    step: str
    status: str
    in_process: bool
    location: Location


@dataclass(frozen=True)
class _Folder:
    path: str
    files: int
    size_bytes: int


def plan_prune(
    state: StateStore, runs: Sequence[str], profile: ModalProfile | None, targets: Targets
) -> PrunePreview:
    """List what can go. The caller holds the workspace lock. This changes nothing."""
    selected = tuple(dict.fromkeys(runs))
    storage = _Storage(profile, targets)
    items: list[PruneItem] = []
    kept: list[KeptFiles] = []
    remote_runs: list[str] = []
    for run_id in selected or _all_runs(state):
        plan = _RunPlan(state, run_id, storage)
        items += plan.items
        kept += plan.kept
        if plan.needs_profile:
            remote_runs.append(run_id)
    return PrunePreview(
        runs=selected,
        volume=None if profile is None else profile.volume,
        environment=None if profile is None else profile.environment,
        items=tuple(items),
        kept=tuple(kept),
        remote_runs=tuple(remote_runs),
    )


def deleted_checkpoints(state: StateStore, run_id: str) -> set[str]:
    """Return the attempts of a run whose checkpoints Forge deleted."""
    with state.connection() as db:
        if state_version(db) == 1:  # It had no checkpoints and no attempt in its events.
            return set()
        rows = db.execute(
            "SELECT DISTINCT attempt_id FROM events WHERE run_id=? AND event=?",
            (run_id, CHECKPOINTS_DELETED),
        )
        return {row[0] for row in rows}


def folder_below(root: Path, path: str) -> Path | None:
    """Return a folder below ``root``, or None if there is none.

    Raise ValueError if a part of the path is a link or no folder. The files are then not where
    Forge put them.
    """
    folder = root
    for part in path.split("/"):
        folder = folder / _name(part)
        try:
            mode = os.lstat(folder).st_mode
        except FileNotFoundError:
            return None
        if not stat.S_ISDIR(mode):
            raise ValueError(f"{folder} is a link or a file, and Forge deletes only real folders")
    return folder


class _RunPlan:
    """Sort the files of one run into those that can go and those that stay."""

    def __init__(self, state: StateStore, run_id: str, storage: _Storage) -> None:
        self._state, self._run_id, self._storage = state, run_id, storage
        self._remote = RemoteResults(storage.targets, state.receipt)
        self.items: list[PruneItem] = []
        self.kept: list[KeptFiles] = []
        self.needs_profile = False
        steps = {task["name"]: _result(task) for task in state.status(run_id)["tasks"]}
        attempts = _attempts(state, run_id)
        for step, result in steps.items():
            own = [attempt for attempt in attempts if attempt.step == step]
            for attempt in own:
                self._plan_work(attempt)
            self._plan_checkpoints([item for item in own if not item.in_process], result)

    def _plan_work(self, attempt: _Attempt) -> None:
        if attempt.location.remote:  # It worked on another machine.
            return
        path = f"work/{_name(attempt.attempt_id)}"
        try:
            folder = folder_below(self._state.workspace, path)
            if folder is None:
                return
            found = _measured(path, folder)
        except (OSError, ValueError) as error:
            self._keep(attempt, "work", str(error))
            return
        if problem := _not_ended(attempt):
            self._keep(attempt, "work", problem, found.size_bytes)
        else:
            self._add(attempt, "work", [found], self._state.workspace)

    def _plan_checkpoints(self, attempts: list[_Attempt], result: SavedResult | None) -> None:
        candidates: list[tuple[_Attempt, list[_Folder]]] = []
        for attempt in attempts:
            try:
                folders = self._checkpoints(attempt)
            except _NeedsProfile:
                if result is not None and not _not_ended(attempt):
                    self.needs_profile = True
                continue
            except _Stays as error:
                self._keep(attempt, "checkpoints", str(error))
                continue
            if not folders:
                continue
            problem = _not_ended(attempt)
            if problem is None and result is None:
                problem = "The step has no valid result in this run, and a resume needs them"
            if problem is None:
                candidates.append((attempt, folders))
            else:
                self._keep(attempt, "checkpoints", problem, _size(folders))
        if not candidates or result is None:
            return
        try:
            self._check_result(result)
        except _Stays as error:
            for attempt, folders in candidates:
                self._keep(attempt, "checkpoints", str(error), _size(folders))
            return
        for attempt, folders in candidates:
            location = attempt.location
            root = None if location.remote else _store(self._state, location)
            self._add(attempt, "checkpoints", folders, root)

    def _checkpoints(self, attempt: _Attempt) -> list[_Folder]:
        """Return the checkpoint folders of an attempt, whole or not. Raise _Stays without a look."""
        name = _name(attempt.attempt_id)
        if attempt.location.remote:
            files = self._storage.ask(
                attempt.location, lambda target: target.files.list(f"attempts/{name}")
            )
            return _remote_checkpoints(name, files)
        store = _store(self._state, attempt.location)
        try:
            if not store.is_dir():
                raise _Stays(f"The artifact store {store} is not available")
            return list(_local_checkpoints(store, name))
        except (OSError, ValueError) as error:
            raise _Stays(str(error)) from error

    def _check_result(self, result: SavedResult) -> None:
        """Raise _Stays unless the files of a result are whole.

        On this machine that is a check of every byte. At a provider it covers the manifest, and
        the names and sizes of the files.
        """
        refs = [ArtifactRef.model_validate(value) for value in result.outputs.values()]
        try:
            if result.location.remote:
                files = self._storage.ask(result.location, lambda target: target.files)
                self._remote.check_outputs(result, _no_check)
                for ref in refs:
                    manifest = self._remote.manifest(result.result_id, ref)
                    check_manifest(files, ref, manifest, _no_check)
                return
            store = FileArtifactStore(_store(self._state, result.location), ContractRegistry())
            for ref in refs:
                store.verify(ref)
        except (OSError, ValueError, RuntimeError, _Stays) as error:
            raise _Stays(f"Forge cannot confirm that the result is whole. {error}") from error

    def _add(
        self, attempt: _Attempt, kind: Kind, folders: list[_Folder], root: Path | None
    ) -> None:
        location = attempt.location
        self.items += [
            PruneItem(
                run_id=self._run_id,
                step=attempt.step,
                attempt_id=attempt.attempt_id,
                kind=kind,
                path=folder.path,
                root=None if root is None else str(root),
                location={"kind": location.kind, **location.fields} if root is None else None,
                files=folder.files,
                size_bytes=folder.size_bytes,
            )
            for folder in folders
        ]

    def _keep(
        self, attempt: _Attempt, kind: Kind, reason: str, size_bytes: int | None = None
    ) -> None:
        self.kept.append(
            KeptFiles(
                run_id=self._run_id,
                step=attempt.step,
                attempt_id=attempt.attempt_id,
                kind=kind,
                reason=reason,
                size_bytes=size_bytes,
            )
        )


class _Storage:
    """The one storage at a provider that the user allowed, if there is one."""

    def __init__(self, profile: ModalProfile | None, targets: Targets) -> None:
        self._profile = profile
        self.targets = targets
        # Why the provider is of no use for the rest of this command.
        self._problem: str | None = None

    def ask(self, location: Location, call: Callable[[RemoteTarget], _T]) -> _T:
        """Call the storage of a saved location. Raise _Stays if it is another one or is gone."""
        fields = location.fields
        environment = fields.get("environment")
        place = f"the Volume {fields.get('volume')}"
        place += f" in the environment {environment}" if environment else ""
        if self._profile is None:
            raise _NeedsProfile(f"The files are on {place}")
        wanted = (self._profile.volume, self._profile.environment)
        if (fields.get("volume"), environment) != wanted:
            raise _Stays(f"The files are on {place}, and the profile names another Volume")
        if self._problem is not None:
            raise _Stays(self._problem)
        try:
            target = self.targets.saved(location)
            if not answered(lambda: same_storage(target, location), _no_check):
                raise _Stays(f"Somebody deleted {place}, or created it again")
            return answered(lambda: call(target), _no_check)
        except (OSError, ValueError, RuntimeError) as error:
            self._problem = str(error)
            raise _Stays(self._problem) from error


def _all_runs(state: StateStore) -> list[str]:
    with state.connection() as db:
        return [row[0] for row in db.execute("SELECT run_id FROM runs ORDER BY rowid")]


def _attempts(state: StateStore, run_id: str) -> list[_Attempt]:
    with state.connection() as db:
        if state_version(db) == 1:  # Every step ran in the Forge process.
            query = (
                f"SELECT attempt_id, step, status, '{IN_PROCESS}' AS adapter, 'local' AS kind, "
                "NULL AS identity_json FROM attempts WHERE run_id=? ORDER BY rowid"
            )
        else:
            query = (
                "SELECT attempt_id, step, status, adapter, kind, identity_json "
                "FROM attempts JOIN locations USING (location_id) WHERE run_id=? "
                "ORDER BY attempts.rowid"
            )
        return [
            _Attempt(
                attempt_id=row["attempt_id"],
                step=row["step"],
                status=row["status"],
                in_process=row["adapter"] == IN_PROCESS,
                location=Location(row["kind"], row["identity_json"]),
            )
            for row in db.execute(query, (run_id,))
        ]


def _result(task: Mapping[str, Any]) -> SavedResult | None:
    """Return the valid result of a step. Version 1 has no result IDs and no checkpoints."""
    if task["result_id"] is None:
        return None
    return SavedResult(
        result_id=task["result_id"],
        origin_id=None,
        step=task["name"],
        migrated=False,
        location=Location(task["location_kind"], task["store"]),
        outputs=task["outputs"],
    )


def _not_ended(attempt: _Attempt) -> str | None:
    """Say why an attempt can still need its files. The state does not always have its end time."""
    if attempt.status in FINAL_STATUSES:
        return None
    if attempt.status == "running":
        return "The attempt has not ended. Resume or cancel its run first"
    return "Forge does not know how the attempt ended. Resume or cancel its run first"


def _store(state: StateStore, location: Location) -> Path:
    # Version 1 did not save which store it used, so this can miss files. They then stay.
    return state.workspace / str(location.fields.get("path", "artifacts"))


def _name(name: str) -> str:
    try:
        return _PATH_PART.validate_python(name)
    except ValidationError as error:
        raise ValueError(f"The saved name {name!r} is not the name of a folder of Forge") from error


def _is_name(name: str) -> bool:
    try:
        _name(name)
    except ValueError:
        return False
    return True


def _local_checkpoints(store: Path, attempt_id: str) -> Iterator[_Folder]:
    base = f"attempts/{attempt_id}"
    folder = folder_below(store, base)
    for generation in () if folder is None else sorted(os.listdir(folder)):
        if not generation.startswith("gen-") or not _is_name(generation):
            continue
        parent = f"{base}/{generation}/checkpoints"
        saves = folder_below(store, parent)
        for name in () if saves is None else sorted(os.listdir(saves)):
            path = f"{parent}/{name}"
            if _is_name(name) and (save := folder_below(store, path)) is not None:
                yield _measured(path, save)


def _remote_checkpoints(attempt_id: str, files: Mapping[str, int]) -> list[_Folder]:
    sizes: dict[str, list[int]] = {}
    for path, size in files.items():
        match path.split("/"):
            case ["attempts", attempt, generation, "checkpoints", name, _, *_] if (
                attempt == attempt_id
                and generation.startswith("gen-")
                and _is_name(generation)
                and _is_name(name)
            ):
                folder = f"attempts/{attempt}/{generation}/checkpoints/{name}"
                sizes.setdefault(folder, []).append(size)
    return [_Folder(path, len(found), sum(found)) for path, found in sorted(sizes.items())]


def _measured(path: str, folder: Path) -> _Folder:
    """Count the files of a folder and their bytes. A link counts as itself."""
    files = 0
    sizes: dict[tuple[int, int], int] = {}  # Two names of one file share its bytes.
    waiting = [folder]
    while waiting:
        with os.scandir(waiting.pop()) as entries:
            for entry in entries:
                if entry.is_dir(follow_symlinks=False):
                    waiting.append(Path(entry.path))
                    continue
                info = entry.stat(follow_symlinks=False)
                files += 1
                sizes[info.st_dev, info.st_ino] = info.st_size
    return _Folder(path, files, sum(sizes.values()))


def _size(folders: Sequence[_Folder]) -> int:
    return sum(folder.size_bytes for folder in folders)


def _no_check() -> None:
    pass
