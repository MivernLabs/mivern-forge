"""Decide which files of saved runs nothing needs any more.

This module only reads. `pruning_delete` removes what a preview from here names. A run with
`--prune-work` uses the same two modules for the working copy of each step that it finished.

A working copy is `work/<attempt>/` in the workspace. Forge writes there while an attempt runs and
copies what it keeps to the artifact store, so nothing reads the folder after the attempt has ended.
A start resumes only from a checkpoint of its own run and step, and a step with a valid result does
not start again. Its checkpoints are then only the fallback for a result that is damaged later.

Some providers need temporary files next to those of an attempt, such as its uploaded job and the
pieces of its live log. After the end of the attempt only a person can want them, to see why it
failed.
"""

from __future__ import annotations

import os
import stat
from collections.abc import Callable, Collection, Iterator, Mapping, Sequence
from dataclasses import dataclass
from itertools import chain
from pathlib import Path
from typing import Any, Literal, TypeVar

from pydantic import JsonValue, TypeAdapter, ValidationError

from mivern_forge.compute.copies import answered, wrong_file
from mivern_forge.compute.provider_rules import (
    NamedStorage,
    UnknownLocationKind,
    require_location_rules,
)
from mivern_forge.compute.records import PathPart
from mivern_forge.compute.remote import RemoteTarget
from mivern_forge.compute.remote_follow import same_storage
from mivern_forge.compute.remote_results import RemoteResults
from mivern_forge.compute.targets import Targets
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

Kind = Literal["work", "checkpoints", "temporary"]

# The events that Forge saves for an attempt right before it deletes the files. The deletion can
# still fail or stop after that, so they only say that it started.
WORK_PRUNE = "work-prune-started"
CHECKPOINTS_PRUNE = "checkpoints-prune-started"
TEMPORARY_PRUNE = "temporary-prune-started"

_CODE_LENGTH = 12
_PATH_PART: TypeAdapter[str] = TypeAdapter(PathPart)
_T = TypeVar("_T")


class AttemptFiles(Record):
    """Where one attempt has files of one kind."""

    run_id: str
    step: str
    attempt_id: str
    kind: Kind
    # The folder on this machine or the storage at a provider in which `path` starts.
    root: str | None = None
    location: dict[str, JsonValue] | None = None


class PruneItem(AttemptFiles):
    """One folder or file that Forge can delete."""

    path: str
    files: int
    size_bytes: int
    # Whether `path` is a file. Otherwise it is a folder, and everything in it goes.
    single_file: bool = False


class KeptFiles(AttemptFiles):
    """A folder or file that a user can expect to go, and why it stays."""

    reason: str
    # Unknown if Forge did not look. This then stands for all such folders of the attempt.
    path: str | None = None
    files: int | None = None
    size_bytes: int | None = None


class UnseenStorage(Record):
    """A storage at a provider at which the preview did not look."""

    location: dict[str, JsonValue]
    # The runs that can have files there that Forge can delete.
    runs: tuple[str, ...]


class PrunePreview(Record):
    """What one `forge prune` would delete. Its code stands for exactly this list."""

    # The selected runs. Empty means every run of the workspace.
    runs: tuple[str, ...]
    # The storage at a provider that the preview looked at. A Modal Volume is also in `volume` and
    # `environment`.
    storage: NamedStorage | None = None
    volume: str | None = None
    environment: str | None = None
    items: tuple[PruneItem, ...]
    kept: tuple[KeptFiles, ...]
    # The runs that can have files at a provider at which the preview did not look.
    remote_runs: tuple[str, ...] = ()
    # The same runs for each storage, because one preview looks at one storage.
    unseen: tuple[UnseenStorage, ...] = ()

    @property
    def code(self) -> str:
        # Each item names its own storage.
        facts = {
            "runs": self.runs,
            "volume": self.volume,
            "environment": self.environment,
            "items": [item.model_dump(mode="json", exclude={"single_file"}) for item in self.items],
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
    single_file: bool = False


def plan_prune(
    state: StateStore, runs: Sequence[str], named: NamedStorage | None, targets: Targets
) -> PrunePreview:
    """List what can go. The caller holds the workspace lock. This changes nothing."""
    selected = tuple(dict.fromkeys(runs))
    storage = _Storage(named, targets)
    items: list[PruneItem] = []
    kept: list[KeptFiles] = []
    remote_runs: list[str] = []
    unseen: dict[Location, list[str]] = {}
    for run_id in selected or _all_runs(state):
        plan = _RunPlan(state, run_id, storage)
        plan.add_all()
        items += plan.items
        kept += plan.kept
        if plan.unseen:
            remote_runs.append(run_id)
        for location in dict.fromkeys(plan.unseen):
            unseen.setdefault(location, []).append(run_id)
    return PrunePreview(
        runs=selected,
        storage=named,
        volume=_field(named, "volume"),
        environment=_field(named, "environment"),
        items=tuple(items),
        kept=tuple(kept),
        remote_runs=tuple(remote_runs),
        unseen=tuple(
            UnseenStorage(location=_saved_place(location), runs=tuple(found))
            for location, found in unseen.items()
        ),
    )


def plan_finished_work(state: StateStore, run_id: str, step: str) -> PrunePreview:
    """List the working copy of the attempt that made the result of a step in this run.

    The caller holds the workspace lock. A step with the result of another run has no such attempt.
    """
    plan = _RunPlan(state, run_id, _Storage(None, Targets()))
    attempt_id = state.task(run_id, step)["attempt_id"]
    for attempt in _attempts(state, run_id, attempt_id) if attempt_id is not None else ():
        if attempt.status == "succeeded":
            plan.add_work(attempt)
    return PrunePreview(runs=(run_id,), items=tuple(plan.items), kept=tuple(plan.kept))


def pruned_checkpoints(state: StateStore, run_id: str) -> set[str]:
    """Return the attempts of a run whose checkpoints Forge deleted or started to delete."""
    with state.connection() as db:
        if state_version(db) == 1:  # It had no checkpoints and no attempt in its events.
            return set()
        rows = db.execute(
            "SELECT DISTINCT attempt_id FROM events WHERE run_id=? AND event=?",
            (run_id, CHECKPOINTS_PRUNE),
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
        # Where attempts can have such files at a provider, if the user allowed no look there.
        self.unseen: list[Location] = []
        # The files of the attempts at a provider at which Forge looked.
        self._listed: dict[str, Mapping[str, int]] = {}

    def add_all(self) -> None:
        """Look at every attempt of the run."""
        status = self._state.status(self._run_id)
        # A part of a step has its own attempts and its own result, like a step.
        tasks = chain(status["tasks"], *status.get("parts", {}).values())
        steps = {task["name"]: _result(task) for task in tasks}
        attempts: dict[str, list[_Attempt]] = {}
        for attempt in _attempts(self._state, self._run_id):
            attempts.setdefault(attempt.step, []).append(attempt)
        for step, result in steps.items():
            own = attempts.get(step, [])
            for attempt in own:
                self.add_work(attempt)
            started = [attempt for attempt in own if not attempt.in_process]
            self._plan_checkpoints(started, result)
            for attempt in started:
                self._plan_temporary(attempt, result)

    def add_work(self, attempt: _Attempt) -> None:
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
            self._keep(attempt, "work", problem, [found])
        else:
            self._add(attempt, "work", [found])

    def _plan_checkpoints(self, attempts: list[_Attempt], result: SavedResult | None) -> None:
        candidates: list[tuple[_Attempt, list[_Folder]]] = []
        for attempt in attempts:
            try:
                folders = self._checkpoints(attempt)
            except _NeedsProfile:
                can_go = result is not None or _temporary_files(attempt, ())
                if can_go and not _not_ended(attempt):
                    self.unseen.append(attempt.location)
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
                self._keep(attempt, "checkpoints", problem, folders)
        if not candidates or result is None:
            return
        try:
            self._check_result(result)
        except _Stays as error:
            for attempt, folders in candidates:
                self._keep(attempt, "checkpoints", str(error), folders)
            return
        for attempt, folders in candidates:
            self._add(attempt, "checkpoints", folders)

    def _plan_temporary(self, attempt: _Attempt, result: SavedResult | None) -> None:
        """Sort the temporary files. If Forge could not look, the checkpoints already say why."""
        files = self._listed.pop(attempt.attempt_id, None)
        if files is None:
            return
        for path, shows_failure in _temporary_files(attempt, files).items():
            is_folder = path.endswith("/")
            sizes = [
                size
                for name, size in files.items()
                if name == path or (is_folder and name.startswith(path))
            ]
            if not sizes:
                continue
            found = [_Folder(path.removesuffix("/"), len(sizes), sum(sizes), not is_folder)]
            problem = _not_ended(attempt)
            if problem is None and shows_failure and result is None:
                problem = (
                    "The step has no result in this run, and they can show why the attempt failed"
                )
            if problem is None:
                self._add(attempt, "temporary", found)
            else:
                self._keep(attempt, "temporary", problem, found)

    def _checkpoints(self, attempt: _Attempt) -> list[_Folder]:
        """Return the checkpoint folders of an attempt, whole or not. Raise _Stays without a look."""
        name = _name(attempt.attempt_id)
        if attempt.location.remote:
            files = self._storage.ask(
                attempt.location, lambda target: target.files.list(f"attempts/{name}")
            )
            self._listed[attempt.attempt_id] = files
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
        the names and sizes of the files. Forge looks there once, because the step ended before
        this command took the workspace lock.
        """
        refs = [ArtifactRef.model_validate(value) for value in result.outputs.values()]
        try:
            if result.location.remote:
                require_location_rules(result.location.kind)
                for ref in refs:
                    self._check_remote_output(result, ref)
                return
            store = FileArtifactStore(_store(self._state, result.location), ContractRegistry())
            for ref in refs:
                store.verify(ref)
        except (OSError, ValueError, RuntimeError, _Stays) as error:
            raise _Stays(f"Forge cannot confirm that the result is whole. {error}") from error

    def _check_remote_output(self, result: SavedResult, ref: ArtifactRef) -> None:
        manifest = self._remote.manifest(result.result_id, ref)
        name = f"{ref.path}/artifact.json"
        found, content = self._storage.ask(
            result.location, lambda target: (target.files.list(ref.path), target.files.read(name))
        )
        if wrong := wrong_file(found, ref, manifest):
            raise ValueError(f"{wrong} is missing or has the wrong size")
        if content != manifest.encode():
            raise ValueError(f"{name} has other content")

    def _add(self, attempt: _Attempt, kind: Kind, folders: list[_Folder]) -> None:
        files = self._files(attempt, kind)
        self.items += [
            PruneItem(
                **files,
                path=folder.path,
                files=folder.files,
                size_bytes=folder.size_bytes,
                single_file=folder.single_file,
            )
            for folder in folders
        ]

    def _keep(
        self, attempt: _Attempt, kind: Kind, reason: str, folders: Sequence[_Folder] = ()
    ) -> None:
        """Save why files stay. Without folders Forge did not look at them."""
        files = self._files(attempt, kind)
        if not folders:
            self.kept.append(KeptFiles(**files, reason=reason))
        self.kept += [
            KeptFiles(
                **files,
                reason=reason,
                path=folder.path,
                files=folder.files,
                size_bytes=folder.size_bytes,
            )
            for folder in folders
        ]

    def _files(self, attempt: _Attempt, kind: Kind) -> dict[str, Any]:
        """Return the fields of `AttemptFiles`."""
        location = attempt.location
        place: dict[str, Any] = {"root": str(self._state.workspace)}
        if location.remote:
            place = {"location": _saved_place(location)}
        elif kind == "checkpoints":
            place = {"root": str(_store(self._state, location))}
        own = {"run_id": self._run_id, "step": attempt.step, "attempt_id": attempt.attempt_id}
        return {**own, "kind": kind, **place}


class _Storage:
    """The one storage at a provider that the user allowed, if there is one."""

    def __init__(self, named: NamedStorage | None, targets: Targets) -> None:
        self._named = named
        self.targets = targets
        # Why the provider is of no use for the rest of this command.
        self._problem: str | None = None

    def ask(self, location: Location, call: Callable[[RemoteTarget], _T]) -> _T:
        """Call the storage of a saved location. Raise _Stays if it is another one or is gone."""
        try:
            rules = require_location_rules(location.kind)
        except UnknownLocationKind as error:
            raise _Stays(str(error)) from error
        fields = location.fields
        place = rules.storage_label(fields)
        if self._named is None:
            raise _NeedsProfile(f"The files are on {place}")
        if problem := rules.provider_mismatch(self._named):
            raise _Stays(f"The files are on {place}, {problem}")
        if not rules.matches(fields, self._named):
            mismatch = rules.profile_mismatch(fields, self._named.fields)
            raise _Stays(f"The files are on {mismatch}")
        if self._problem is not None:
            raise _Stays(self._problem)
        try:
            target = self.targets.saved(location)
            if not answered(lambda: same_storage(target, location), _no_check):
                raise _Stays(rules.missing_storage(fields, "files"))
            return answered(lambda: call(target), _no_check)
        except (OSError, ValueError, RuntimeError) as error:
            self._problem = str(error)
            raise _Stays(self._problem) from error


def _field(storage: NamedStorage | None, name: str) -> str | None:
    value = None if storage is None else storage.fields.get(name)
    return value if isinstance(value, str) else None


def _saved_place(location: Location) -> dict[str, JsonValue]:
    return {"kind": location.kind, **location.fields}


def _all_runs(state: StateStore) -> list[str]:
    with state.connection() as db:
        return [row[0] for row in db.execute("SELECT run_id FROM runs ORDER BY rowid")]


def _attempts(state: StateStore, run_id: str, attempt_id: str | None = None) -> list[_Attempt]:
    """Read the attempts of a run, or only the one with this ID."""
    one = "" if attempt_id is None else " AND attempt_id=:attempt"
    with state.connection() as db:
        if state_version(db) == 1:  # Every step ran in the Forge process.
            query = (
                f"SELECT attempt_id, step, status, '{IN_PROCESS}' AS adapter, 'local' AS kind, "
                f"NULL AS identity_json FROM attempts WHERE run_id=:run{one} ORDER BY rowid"
            )
        else:
            query = (
                "SELECT attempt_id, step, status, adapter, kind, identity_json "
                f"FROM attempts JOIN locations USING (location_id) WHERE run_id=:run{one} "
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
            for row in db.execute(query, {"run": run_id, "attempt": attempt_id})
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


def _temporary_files(attempt: _Attempt, files: Collection[str]) -> Mapping[str, bool]:
    """Ask the rules of the storage in which a remote attempt has its files."""
    rules = require_location_rules(attempt.location.kind)
    return rules.temporary_files(_name(attempt.attempt_id), files)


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
    for generation in _names_below(store, base):
        if not generation.startswith("gen-"):
            continue
        parent = f"{base}/{generation}/checkpoints"
        for name in _names_below(store, parent):
            path = f"{parent}/{name}"
            if (save := folder_below(store, path)) is not None:
                yield _measured(path, save)


def _names_below(store: Path, path: str) -> list[str]:
    """Return the names in a folder that can be folders of Forge.

    A loose file, such as one that a file manager leaves, is not one. A link stays in the list,
    so that `folder_below` refuses it.
    """
    folder = folder_below(store, path)
    if folder is None:
        return []
    with os.scandir(folder) as entries:
        return sorted(
            entry.name
            for entry in entries
            if _is_name(entry.name) and not entry.is_file(follow_symlinks=False)
        )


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


def _no_check() -> None:
    pass
