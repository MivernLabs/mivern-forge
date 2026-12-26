"""``forge prune`` on workspaces that real runs made, here and on the fake provider."""

from __future__ import annotations

import io
import json
import os
import re
import shlex
import shutil
import sqlite3
import time
from collections.abc import Callable, Iterator
from contextlib import closing
from pathlib import Path
from typing import Any

import pytest
from forge_state_fixture import Numbers, number, numbers, run_numbers, version_1_workspace
from remote_fakes import CALL_KIND, FakeFiles
from terminal_program import forge as terminal_forge
from test_checkpoints import DONE, Training, saves
from test_checkpoints import training as training
from test_remote_steps import NUMBERS, Forge, Project, remote, until, waiting
from test_remote_steps import forge as forge
from test_remote_steps import project as project

from mivern_forge import PrunePreview, Workspace, cli_prune, pruning_delete
from mivern_forge.compute import copies, targets
from mivern_forge.compute.profile import ModalProfile
from mivern_forge.compute.remote import ProviderUnavailable, RemoteTarget
from mivern_forge.pipeline import authoring
from mivern_forge.pipeline.runner import LocalRunner
from mivern_forge.pipeline.state import StateStore, controller_lock
from mivern_forge.pipeline.storage import FileArtifactStore
from mivern_forge.terminal import Terminal

HEADER = "ACTION\tRUN ID\tSTEP\tFILES\tBYTES\tPLACE\tPATH\tREASON"
PRUNED = ", which forge prune deleted or started to delete"
NO_RESULT = "The step has no valid result in this run, and a resume needs them"


class Prune:
    """Run ``forge prune`` in the workspace of a test, and read what it says as JSON."""

    def __init__(self, project: Project, forge: Forge, *, modal: bool) -> None:
        self.project, self.forge, self.modal = project, forge, modal

    def text(self, *arguments: str, code: int = 0) -> str:
        profile = ("--profile", str(self.project.root / "profile.yaml"), "--allow-modal")
        place = ("--workspace", str(self.project.workspace))
        return self.forge("prune", *arguments, *place, *(profile if self.modal else ()), code=code)

    def preview(self, *runs: str) -> dict[str, Any]:
        shown: dict[str, Any] = json.loads(self.text(*runs, "--json"))
        return shown

    def confirm(self, *runs: str, code: int = 0) -> dict[str, Any]:
        """Preview, and delete that list."""
        confirmed = ("--confirm", self.preview(*runs)["code"], "--json")
        report: dict[str, Any] = json.loads(self.text(*runs, *confirmed, code=code))
        return report


@pytest.fixture(scope="module")
def home(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """The folder of each test, beside the copies of finished runs."""
    return tmp_path_factory.mktemp("home")


@pytest.fixture
def tmp_path(home: Path) -> Iterator[Path]:
    """An empty folder with the same path in each test.

    The state and the plan of a run hold full paths, so a copy of a finished run only works there.
    """
    folder = home / "now"
    folder.mkdir()
    yield folder
    for path, _, _ in os.walk(folder):
        os.chmod(path, 0o755)
    end = time.monotonic() + 10
    while folder.exists():
        # The job of a stopped Forge can still write its last files.
        shutil.rmtree(folder, ignore_errors=time.monotonic() < end)


@pytest.fixture
def prune(training: Training) -> Prune:
    return Prune(training.project, training.forge, modal=training.remote)


@pytest.fixture
def local(project: Project, forge: Forge) -> Training:
    return Training(project, forge, remote=False)


@pytest.fixture
def local_prune(local: Training) -> Prune:
    return Prune(local.project, local.forge, modal=False)


@pytest.fixture
def far(project: Project, forge: Forge) -> Training:
    return Training(project, forge, remote=True)


@pytest.fixture
def far_prune(far: Training) -> Prune:
    return Prune(far.project, far.forge, modal=True)


@pytest.fixture
def no_waits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(copies, "RETRY_WAITS", (0, 0))


def tree(*roots: Path) -> dict[str, bytes]:
    """Read every file. SQLite and the lock files are Forge's own bookkeeping."""
    own = {"control.sqlite", "control.sqlite-journal", "controller.lock", "active-run"}
    return {
        str(path): path.read_bytes()
        for root in roots
        for path in sorted(root.rglob("*"))
        if path.is_file() and path.name not in own
    }


def paths(shown: dict[str, Any], kind: str, entries: str = "items") -> list[str]:
    return sorted(item["path"] for item in shown[entries] if item["kind"] == kind)


def reasons(shown: dict[str, Any], kind: str = "checkpoints") -> list[str]:
    """Return each reason once. Several folders can have the same one."""
    return list(dict.fromkeys(item["reason"] for item in shown["kept"] if item["kind"] == kind))


def fail_once(training: Training) -> None:
    """Fail a training after two checkpoints. The next attempt of the step succeeds."""
    training.run([*saves("a", "b"), "fail"], DONE, code=1)


def run_twice(training: Training) -> None:
    fail_once(training)
    training.forge.retry()


def failed(training: Training) -> None:
    """Put the project in the state after `fail_once`."""
    _copy(training, "failed", lambda: fail_once(training))


def retried(training: Training) -> None:
    """Put the project in the state after `run_twice`."""

    def finish() -> None:
        failed(training)
        training.forge.retry()

    _copy(training, "retried", finish)


def _copy(training: Training, state: str, run: Callable[[], None]) -> None:
    """Restore a state of the project. Only the first test that needs it waits for real runs."""
    folder = training.project.root.parent
    saved = folder.with_name(f"{state}-{'remote' if training.remote else 'local'}")
    if saved.exists():
        shutil.copytree(saved, folder, symlinks=True, dirs_exist_ok=True)
        return
    run()
    training.project.close()  # No process of the provider writes there any more.
    shutil.copytree(folder, saved, symlinks=True)


# What the command can delete.


def test_finished_step_loses_its_work_and_checkpoints(training: Training, prune: Prune) -> None:
    retried(training)
    roots = training.project.workspace, training.project.provider.root / "volume"
    before = tree(*roots)
    attempts = [attempt.attempt_id for attempt in training.project.attempts()]
    saved = [training.path("a"), training.path("b")]

    preview = prune.preview()
    assert tree(*roots) == before, "The preview changed a file"
    work = [] if training.remote else sorted(f"work/{attempt}" for attempt in attempts)
    assert (paths(preview, "work"), paths(preview, "checkpoints")) == (work, saved)
    assert preview["kept"] == [] and preview["remote_runs"] == []
    sizes = {
        folder: sum(len(content) for path, content in before.items() if f"/{folder}/" in path)
        for folder in [*work, *saved]
    }
    assert {item["path"]: item["size_bytes"] for item in preview["items"]} == sizes
    assert preview["size_bytes"] == sum(sizes.values()) > 0

    report = json.loads(prune.text("--confirm", preview["code"], "--json"))
    assert report["deleted"] == preview["items"] and report["failed"] == []
    after = tree(*roots)
    gone = [path for path in before if path not in after]
    assert gone and all(any(f"/{folder}/" in path for folder in sizes) for path in gone)
    assert after == {
        path: content
        for path, content in before.items()
        if not any(f"/{folder}/" in path for folder in sizes)
    }

    # The run is still complete, and a second cleanup finds nothing.
    prune.forge.run("one", "--resume", remote=training.remote)
    assert len(training.project.attempts()) == 2
    assert prune.preview()["items"] == []
    assert prune.preview()["code"] is None
    assert "Forge deleted nothing" in prune.text("--confirm", preview["code"], code=1)


def test_events_and_show_name_what_is_gone(training: Training, prune: Prune) -> None:
    retried(training)
    place = ("--workspace", str(training.project.workspace))
    source = training.path("b")
    assert "forge prune" not in training.forge("show", "one", "--all", *place)
    prune.confirm()
    first = training.project.attempts()[0].attempt_id
    logs = Workspace(training.project.workspace).logs("one", step="fit", limit=1000)
    (started,) = [event for event in logs if event.event == "checkpoints-prune-started"]
    assert started.attempt_id == first and re.fullmatch(r"a, b, \d+ bytes", started.detail)
    work = [event for event in logs if event.event == "work-prune-started"]
    assert len(work) == (0 if training.remote else 2)
    assert all(event.detail.startswith(f"work/{event.attempt_id}, ") for event in work)
    assert "\tcheckpoints-prune-started\ta, b, " in training.forge("logs", "one", *place)
    (line,) = [
        line
        for line in training.forge("show", "one", "--all", *place).splitlines()
        if "resumed from" in line
    ]
    assert source in line and line.endswith(PRUNED)


def test_failed_step_keeps_its_checkpoints_for_a_resume(training: Training, prune: Prune) -> None:
    failed(training)
    preview = prune.preview()
    assert paths(preview, "checkpoints") == []
    assert reasons(preview) == [NO_RESULT]
    kept = paths(preview, "checkpoints", "kept")
    assert kept == [training.path("a"), training.path("b")]
    if training.remote:
        assert preview["items"] == []
    else:  # The working copy has another copy of the checkpoints.
        assert len(prune.confirm()["deleted"]) == 1
        assert not list((training.project.workspace / "work").iterdir())
    assert training.saved() == ["a", "b"]
    training.forge.retry()
    assert training.found() == [None, "b"]


def test_checkpoints_without_a_record_go_too(training: Training, prune: Prune) -> None:
    """An upload that never finished costs as much as a whole one."""
    retried(training)
    (training.folder("a") / "checkpoint.json").unlink()
    saved = [training.path("a"), training.path("b")]
    assert paths(prune.confirm(), "checkpoints", "deleted") == saved


def test_only_the_selected_runs(local: Training, local_prune: Prune) -> None:
    local.project.pipeline(fit=NUMBERS | {"cache": "never"})
    (local.project.root / "steps.py").write_text("def numbers() -> list[int]:\n    return [1]\n")
    for run_id in ("one", "two"):
        local.forge.run(run_id, remote=False)
    shown = local_prune.preview("two", "two")
    assert [item["run_id"] for item in shown["items"]] == ["two"]
    assert "Forge deleted nothing" in local_prune.text("--confirm", shown["code"], code=1)
    local_prune.confirm("two")
    # The code stands for the selection too, also where the list is the same.
    every, one = local_prune.preview(), local_prune.preview("one")
    assert [item["run_id"] for item in every["items"]] == ["one"]
    assert every["items"] == one["items"] and every["code"] != one["code"]
    assert "Forge deleted nothing" in local_prune.text("--confirm", one["code"], code=1)
    assert "Unknown pipeline run: three" in local_prune.text("three", code=1)


# The result has to be whole.


@pytest.mark.parametrize("problem", ["damaged", "missing", "manifest"])
def test_result_that_is_not_whole_keeps_its_checkpoints(
    training: Training, prune: Prune, monkeypatch: pytest.MonkeyPatch, problem: str
) -> None:
    retried(training)

    def wait(*arguments: object) -> None:
        raise AssertionError("Forge waited for files of a step that ended long ago")

    # As at Modal, a new file can need a while to show up.
    training.project.provider.change(settle_seconds=30)
    monkeypatch.setattr(copies, "pause", wait)
    code = prune.preview()["code"]
    payload = training.project.payload()
    payload.parent.chmod(0o755)
    if problem == "missing":
        payload.unlink()
    elif problem == "damaged":
        content = payload.read_bytes()
        payload.chmod(0o644)
        # Forge reads every byte here. At a provider it only sees names and sizes.
        payload.write_bytes(content[:-1] if training.remote else b"?" * len(content))
    else:
        manifest = payload.parent.parent / "artifact.json"
        content = manifest.read_bytes()
        manifest.chmod(0o644)
        manifest.write_bytes(content.replace(b"json", b"jsom", 1))
    preview = prune.preview()
    assert paths(preview, "checkpoints") == []
    (reason,) = reasons(preview)
    assert reason.startswith("Forge cannot confirm that the result is whole. ")
    # The confirmation checks the result again.
    assert "Forge deleted nothing" in prune.text("--confirm", code, code=1)
    assert training.saved() == ["a", "b"]


def test_invalid_result_counts_as_none(local: Training, local_prune: Prune) -> None:
    retried(local)
    result = local.project.result()
    assert result.result_id is not None
    StateStore(local.project.workspace).mark_invalid(
        result.result_id, "corrupt", run_id="one", step="fit", detail="A test says so"
    )
    assert reasons(local_prune.preview()) == [NO_RESULT]


def retried_outside(training: Training, monkeypatch: pytest.MonkeyPatch, store: Path) -> None:
    """Keep the artifacts of new runs in a folder that is not in the workspace."""
    training.store = store

    def runner(workspace: Any, registry: Any, *arguments: Any, **options: Any) -> LocalRunner:
        assert not arguments and "store" not in options
        artifacts = FileArtifactStore(store, registry.contracts)
        return LocalRunner(workspace, registry, artifacts, **options)

    monkeypatch.setattr(authoring, "LocalRunner", runner)
    _copy(training, f"retried-{store.name}", lambda: run_twice(training))


def test_store_that_is_not_mounted(
    local: Training, local_prune: Prune, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    store = tmp_path / "disk"
    retried_outside(local, monkeypatch, store)
    assert local.saved() == ["a", "b"]
    store.rename(tmp_path / "away")
    preview = local_prune.preview()
    assert paths(preview, "checkpoints") == []
    assert reasons(preview) == [f"The artifact store {store} is not available"]
    local_prune.confirm()  # The working copies are here, so they can go.
    assert not store.exists(), "Forge made a folder where the disk belongs"
    (tmp_path / "away").rename(store)
    assert len(paths(local_prune.confirm(), "checkpoints", "deleted")) == 2


def test_files_that_the_state_does_not_name_stay(
    local: Training, local_prune: Prune, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Two workspaces share one store, and one of them also has files that nobody knows."""
    store = tmp_path / "disk"
    retried_outside(local, monkeypatch, store)
    own = tree(store)
    first = local.project.workspace
    local.project.workspace = tmp_path / "other-runs"
    for folder in local.project.shared.glob("start-*"):
        shutil.rmtree(folder)
    retried_again = [[*saves("c"), "fail"], DONE]
    local.script(*retried_again)
    local.forge.run(code=1, remote=False)
    local.forge.retry()
    local.project.workspace = first

    unknown = store / "attempts/0123/gen-1/checkpoints/x"
    loose = store / Path(local.path("a")).parent / "loose"
    for file in (unknown / "checkpoint.json", first / "work/0123/file", loose):
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text("not from a run of this workspace")
    others = {path: content for path, content in tree(store).items() if path not in own}
    assert any("/checkpoints/c/" in path for path in others) and str(loose) in others
    deleted = local_prune.confirm()["deleted"]
    assert {Path(item["path"]).name for item in deleted if item["kind"] == "checkpoints"} == {
        "a",
        "b",
    }
    assert others.items() <= tree(store).items()
    assert (first / "work/0123/file").exists()


def test_provider_files_that_the_state_does_not_name_stay(far: Training, far_prune: Prune) -> None:
    retried(far)
    key = far.path("a").split("/")[1]
    others = [
        "attempts/0123/gen-1/checkpoints/x/checkpoint.json",
        f"attempts/{key}/gen-1/outputs/checkpoints/file",
        f"attempts/{key}/gen-1/checkpoints/loose",
        f"attempts/{key}0/gen-1/checkpoints/x/checkpoint.json",
    ]
    for path in others:
        file = far.store / path
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text("not a checkpoint of this attempt")
    assert len(far_prune.confirm()["deleted"]) == 2
    assert all((far.store / path).exists() for path in others)


# Links.


def test_link_in_a_working_copy_is_not_followed(
    local: Training, local_prune: Prune, tmp_path: Path
) -> None:
    retried(local)
    (tmp_path / "model").mkdir()
    (tmp_path / "model/weights").write_text("precious" * 1000)
    attempt = local.project.attempts()[0].attempt_id
    folder = local.project.workspace / "work" / attempt
    (folder / "step/model").symlink_to(tmp_path / "model")
    (folder / "step/weights").symlink_to(tmp_path / "model/weights")
    item = next(i for i in local_prune.preview()["items"] if i["path"] == f"work/{attempt}")
    assert item["size_bytes"] < 8000
    local_prune.confirm()
    assert not folder.exists()
    assert (tmp_path / "model/weights").read_text() == "precious" * 1000


@pytest.mark.parametrize("place", ["work", "attempt", "checkpoints", "checkpoint"])
def test_folder_that_is_a_link_stays(
    local: Training, local_prune: Prune, tmp_path: Path, place: str
) -> None:
    retried(local)
    workspace = local.project.workspace
    attempt = local.project.attempts()[0].attempt_id
    folder = {
        "work": workspace / "work",
        "attempt": workspace / "work" / attempt,
        "checkpoints": local.folder("a").parent,
        "checkpoint": local.folder("a"),
    }[place]
    folder.rename(tmp_path / "moved")
    folder.symlink_to(tmp_path / "moved")
    before = tree(tmp_path / "moved")
    preview = local_prune.preview()
    kind = "work" if place in ("work", "attempt") else "checkpoints"
    assert set(reasons(preview, kind)) == {
        f"{folder} is a link or a file, and Forge deletes only real folders"
    }
    local_prune.confirm()
    assert folder.is_symlink() and tree(tmp_path / "moved") == before


def test_link_that_appears_after_the_check(local: Training, tmp_path: Path) -> None:
    """The deletion looks at the path itself, and does not rely on the preview."""
    retried(local)
    folder = local.folder("a")
    folder.parent.rename(tmp_path / "moved")
    folder.parent.symlink_to(tmp_path / "moved")
    with pytest.raises(ValueError, match="is a link or a file"):
        pruning_delete._remove_local(local.store, folder.relative_to(local.store).as_posix(), True)
    assert (tmp_path / "moved/a/checkpoint.json").exists()


def test_artifacts_folder_can_be_a_link(
    local: Training, local_prune: Prune, tmp_path: Path
) -> None:
    """A user can move the whole store to a larger disk. The rest of Forge follows that link."""
    retried(local)
    local.store.rename(tmp_path / "disk")
    local.store.symlink_to(tmp_path / "disk")
    assert len(paths(local_prune.confirm(), "checkpoints", "deleted")) == 2
    assert local.saved() == []


@pytest.mark.parametrize("name", ["../artifacts", "a/b", "..", "/tmp"])
def test_saved_attempt_id_that_is_no_folder_name(
    local: Training, local_prune: Prune, name: str
) -> None:
    retried(local)
    before = tree(local.project.workspace)
    attempt = local.project.attempts()[0].attempt_id
    with closing(sqlite3.connect(local.project.workspace / "control.sqlite")) as db, db:
        db.execute("UPDATE attempts SET attempt_id=? WHERE attempt_id=?", (name, attempt))
    assert "is not the name of a folder of Forge" in local_prune.text(code=1)
    assert tree(local.project.workspace) == before


# Attempts without a known end.


def test_attempt_of_a_killed_forge_stays(local: Training, local_prune: Prune) -> None:
    ready = local.project.shared / "ready"
    process = local.start([*saves("a"), "touch ready", "until never"], DONE)
    try:
        until(ready.exists)
        assert "Another local controller owns this workspace" in local_prune.text(code=1)
        assert "Another local controller owns" in local_prune.text("--confirm", "0", code=1)
    finally:
        process.kill()
        process.communicate()
    shown = local_prune.preview()
    assert shown["items"] == []
    ended = "The attempt has not ended. Resume or cancel its run first"
    assert reasons(shown) == reasons(shown, "work") == [ended]
    local.forge.run("one", "--resume", code=1, remote=False)
    local.forge.retry()
    assert local.found() == [None, "a"]


def test_job_that_a_stopped_forge_left_does_not_block_the_rest(
    project: Project, forge: Forge
) -> None:
    prune = Prune(project, forge, modal=True)
    project.pipeline(fit=remote("fail"), data=NUMBERS)
    forge.run("done", code=1)
    project.pipeline(data=NUMBERS | {"cache": "never"}, fit=waiting(project))
    project.die(CALL_KIND)
    key = project.attempts()[0].attempt_id
    save = project.provider.root / f"volume/attempts/{key}/gen-1/checkpoints/x/checkpoint.json"
    save.parent.mkdir(parents=True)
    save.write_text("{}")
    shown = prune.preview()
    assert {(item["run_id"], item["step"]) for item in shown["items"]} == {
        ("done", "data"),
        ("one", "data"),
    }
    (kept,) = shown["kept"]
    assert (kept["run_id"], kept["step"], kept["attempt_id"]) == ("one", "fit", key)
    assert kept["reason"].startswith("The attempt has not ended.")
    prune.confirm()
    assert save.exists()
    project.go()
    forge.resume()
    assert project.causes() == [("first", "succeeded")]


@pytest.mark.parametrize("status", ["running", "unknown", "unresolved"])
def test_attempt_with_no_known_end_stays_beside_a_result(
    training: Training, prune: Prune, status: str
) -> None:
    """An ``unknown`` attempt can have an end time, so that time proves nothing."""
    retried(training)
    first = training.project.attempts()[0]
    assert first.ended_at is not None
    with closing(sqlite3.connect(training.project.workspace / "control.sqlite")) as db, db:
        db.execute("UPDATE attempts SET status=? WHERE attempt_id=?", (status, first.attempt_id))
    deleted = prune.confirm()["deleted"] if not training.remote else prune.preview()["items"]
    assert all(item["attempt_id"] != first.attempt_id for item in deleted)
    assert training.saved() == ["a", "b"]


# A list that changed, and a stop in the middle.


def test_changed_list_needs_a_new_preview(training: Training, prune: Prune) -> None:
    retried(training)
    code = prune.preview()["code"]
    (training.folder("a") / "files/late").write_text("new")
    before = tree(training.project.workspace, training.store)
    said = prune.text("--confirm", code, code=1)
    assert "are not those of that preview, so Forge deleted nothing" in said
    assert tree(training.project.workspace, training.store) == before
    command = shlex.split(said.partition("See the new list with: ")[2])
    assert command[:2] == ["forge", "prune"] and "--confirm" not in command
    assert prune.forge(*command[1:]).count("--confirm") == 1


@pytest.mark.parametrize("point", [1, 2, 3, 4])
def test_ctrl_c_leaves_a_state_that_the_next_command_can_use(
    local: Training, local_prune: Prune, monkeypatch: pytest.MonkeyPatch, point: int
) -> None:
    """Stop in the middle of each folder: two working copies and two checkpoints."""
    retried(local)
    remove = shutil.rmtree
    calls: list[Path] = []

    def stop(path: Path) -> None:
        calls.append(path)
        if len(calls) < point:
            remove(path)
            return
        for file in list(path.rglob("rank-0")):
            file.unlink()
        raise KeyboardInterrupt

    listed = local_prune.preview()
    with monkeypatch.context() as patch:
        patch.setattr(shutil, "rmtree", stop)
        report = json.loads(local_prune.text("--confirm", listed["code"], "--json", code=130))
    deleted = [item["path"] for item in report["deleted"]]
    failed = [failure["item"]["path"] for failure in report["failed"]]
    assert len(deleted) == point - 1
    assert sorted(deleted + failed) == sorted(item["path"] for item in listed["items"])
    # A checkpoint that lost a file has no record, so nothing can take it for a good one.
    for folder in local.store.glob("attempts/*/gen-*/checkpoints/*"):
        files = list(folder.glob("files/rank-*"))
        assert len(files) == 2 or not (folder / "checkpoint.json").exists()
    place = ("--workspace", str(local.project.workspace))
    # Forge names a deletion before the record goes, and never after it.
    assert PRUNED in local.forge("show", "one", "--all", *place) or "b" in local.saved()
    local.forge.run("one", "--resume", remote=False)
    assert local_prune.confirm()["failed"] == []
    assert local.saved() == [] and not list((local.project.workspace / "work").iterdir())
    assert PRUNED in local.forge("show", "one", "--all", *place)


def test_ctrl_c_right_after_a_removal(
    training: Training, prune: Prune, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The folder is gone, but the removal did not return to Forge."""
    retried(training)
    listed = prune.preview()
    first = listed["items"][0]["path"]
    requests = []
    remove_local, remove_remote = shutil.rmtree, FakeFiles.remove

    def local(path: Path) -> None:
        remove_local(path)
        raise KeyboardInterrupt

    def remote(files: FakeFiles, path: str, *, recursive: bool = False) -> None:
        requests.append(path)
        remove_remote(files, path, recursive=recursive)
        if recursive:
            raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        if training.remote:
            patch.setattr(FakeFiles, "remove", remote)
        else:
            patch.setattr(shutil, "rmtree", local)
        report = json.loads(prune.text("--confirm", listed["code"], "--json", code=130))
    failed = {failure["item"]["path"]: failure["reason"] for failure in report["failed"]}
    if training.remote:
        # Forge asks no provider after Ctrl-C, so it says what it does not know.
        assert report["deleted"] == [] and requests[-1] == first
        assert failed.pop(first).endswith("so all or a part of them can be gone")
    else:
        assert [item["path"] for item in report["deleted"]] == [first]
    assert len(failed) == len(listed["items"]) - 1
    assert set(failed.values()) == {"Forge stopped before it was done with these files"}
    assert first not in {item["path"] for item in prune.confirm()["deleted"]}


def nothing_deleted(training: Training, prune: Prune, code: str) -> None:
    """Confirm a list while Forge cannot write to the state."""
    roots = training.project.workspace, training.store
    before = tree(*roots)
    text = prune.text("--confirm", code, code=1)
    assert tree(*roots) == before
    assert "Deleted 0 folders, 0 bytes." in text
    failed = [line for line in text.splitlines() if line.startswith("failed\t")]
    assert len(failed) == (2 if training.remote else 4)
    assert all("because it cannot write to the state. " in line for line in failed)


def test_no_deletion_in_a_read_only_state(training: Training, prune: Prune) -> None:
    if os.geteuid() == 0:
        pytest.skip("Root can write to every file")
    retried(training)
    code = prune.preview()["code"]
    database = training.project.workspace / "control.sqlite"
    database.chmod(0o444)
    nothing_deleted(training, prune, code)
    database.chmod(0o644)
    prune.confirm()
    assert training.saved() == []


def test_no_deletion_in_a_locked_state(
    local: Training, local_prune: Prune, monkeypatch: pytest.MonkeyPatch
) -> None:
    retried(local)
    code = local_prune.preview()["code"]
    connect: Any = sqlite3.connect

    def at_once(*arguments: Any, **options: Any) -> sqlite3.Connection:
        """Open the database without the seconds that Forge waits for a lock."""
        connection: sqlite3.Connection = connect(*arguments, **{**options, "timeout": 0})
        return connection

    monkeypatch.setattr(sqlite3, "connect", at_once)
    database = local.project.workspace / "control.sqlite"
    with closing(sqlite3.connect(database, isolation_level=None)) as db:
        db.execute("BEGIN IMMEDIATE")
        nothing_deleted(local, local_prune, code)


def test_state_that_fails_later_stops_the_rest(
    local: Training, local_prune: Prune, monkeypatch: pytest.MonkeyPatch
) -> None:
    retried(local)
    save = StateStore.event
    saved: list[object] = []

    def fail_second(state: StateStore, *arguments: Any, **options: Any) -> None:
        saved.append(arguments)
        if len(saved) == 2:
            raise sqlite3.OperationalError("disk I/O error")
        save(state, *arguments, **options)

    monkeypatch.setattr(StateStore, "event", fail_second)
    report = local_prune.confirm(code=1)
    assert len(report["deleted"]) == 1 and len(report["failed"]) == 3
    assert len(list((local.project.workspace / "work").iterdir())) == 1
    assert local.saved() == ["a", "b"]


def test_record_goes_before_the_files(
    training: Training, prune: Prune, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A checkpoint of which only the files are left is never used, even if a result is lost."""
    retried(training)

    def lost(*arguments: Any, **options: Any) -> None:
        raise OSError("The disk is gone")

    if training.remote:
        remove = FakeFiles.remove

        def refuse(files: FakeFiles, path: str, *, recursive: bool = False) -> None:
            if recursive:
                raise OSError("The disk is gone")
            remove(files, path)

        monkeypatch.setattr(FakeFiles, "remove", refuse)
    else:
        monkeypatch.setattr(shutil, "rmtree", lost)
    report = prune.confirm(code=1)
    assert report["deleted"] == []
    assert {failure["reason"] for failure in report["failed"]} == {"The disk is gone"}
    assert training.saved() == []
    assert (training.folder("b") / "files/rank-0").exists()


def test_lost_connection_leaves_the_rest_for_the_next_time(
    far: Training, far_prune: Prune, no_waits: None
) -> None:
    retried(far)
    listed = far_prune.preview()
    far.project.provider.change(lose_remove_answer=True)
    text = far_prune.text("--confirm", listed["code"], code=1)
    lines = [line.split("\t") for line in text.splitlines() if line.startswith("failed\t")]
    assert [line[6] for line in lines] == [item["path"] for item in listed["items"]]
    assert all(line[-1].startswith("The provider does not answer.") for line in lines)
    assert "Deleted 0 folders, 0 bytes." in text
    assert far.saved() == []
    far.forge.resume()
    far.project.provider.change(lose_remove_answer=False)
    left = far_prune.confirm()
    # Forge stopped inside the first folder, and did not start with the second one.
    assert [(Path(item["path"]).name, item["files"]) for item in left["deleted"]] == [
        ("a", 1),
        ("b", 2),
    ]


def test_no_other_attempt_after_a_lost_connection(
    far: Training, far_prune: Prune, no_waits: None
) -> None:
    failed(far)
    far.script(DONE, [*saves("c"), "fail"], DONE)
    far.forge.retry(code=1)
    far.forge.retry()
    assert len(far_prune.preview()["items"]) == 3
    far.project.provider.change(lose_remove_answer=True)
    report = far_prune.confirm(code=1)
    assert report["deleted"] == [] and len(report["failed"]) == 3
    # Another request would wait for the same answer again, so the second attempt gets none.
    assert far.saved() == ["c"]
    far.project.provider.change(lose_remove_answer=False)
    assert len(far_prune.confirm()["deleted"]) == 3


def test_folder_that_the_system_does_not_let_go(local: Training, local_prune: Prune) -> None:
    if os.geteuid() == 0:
        pytest.skip("Root can delete from every folder")
    retried(local)
    folder = local.project.workspace / "work" / local.project.attempts()[0].attempt_id / "step/x"
    folder.mkdir()
    (folder / "file").touch()
    folder.chmod(0o500)
    try:
        report = local_prune.confirm(code=1)
    finally:
        folder.chmod(0o700)
    (failure,) = report["failed"]
    assert "Permission denied" in failure["reason"]
    assert len(report["deleted"]) == 3
    assert len(local_prune.confirm()["deleted"]) == 1


# Files at a provider.


def test_no_look_at_a_provider_without_a_profile(
    far: Training, far_prune: Prune, monkeypatch: pytest.MonkeyPatch
) -> None:
    retried(far)

    def refuse(profile: ModalProfile) -> RemoteTarget:
        raise AssertionError("Forge contacted the provider")

    with monkeypatch.context() as patch:
        patch.setattr(targets, "open_profile", refuse)
        shown = Prune(far.project, far.forge, modal=False).text()
    assert "These runs can have files to delete there: one." in shown
    (line,) = [line for line in shown.splitlines() if "--allow-modal" in line]
    command = shlex.split(line)
    assert command[:2] == ["forge", "prune"] and "FILE" in command
    profile = str(far.project.root / "profile.yaml")
    listed = far.forge(*(profile if part == "FILE" else part for part in command[1:]))
    assert "delete\tone\tfit\tcheckpoints\t" in listed
    for options in (
        ("--allow-modal",),
        ("--profile", profile),
        ("--profile", profile, "--allow-vast"),
    ):
        alone = Prune(far.project, far.forge, modal=False).text(*options, code=1)
        assert "Looking at files on Modal needs both a profile and allow_modal" in alone
        assert "add --profile FILE --allow-modal" in alone


def test_volume_with_the_same_name_is_not_the_same_volume(far: Training, far_prune: Prune) -> None:
    retried(far)
    code = far_prune.preview()["code"]
    (far.project.provider.root / "volume-id").write_text("vo-new")
    preview = far_prune.preview()
    assert preview["items"] == []
    assert all(
        reason == "The Volume 'data' with the files was deleted or created again"
        for reason in reasons(preview)
    )
    far_prune.text("--confirm", code, code=1)
    assert far.saved() == ["a", "b"]


def test_prune_keeps_checkpoints_if_the_result_location_is_unknown(
    training: Training,
    prune: Prune,
) -> None:
    retried(training)
    before = prune.preview()
    assert paths(before, "checkpoints") == sorted([training.path("a"), training.path("b")])
    state = StateStore(training.project.workspace)
    result = training.project.result()
    with state.connection(write=True) as db:
        location = db.execute(
            "INSERT INTO locations (kind, identity_json) VALUES (?, ?)",
            ("new-store", '{"volume":"data"}'),
        ).lastrowid
        db.execute(
            "UPDATE results SET location_id=? WHERE result_id=?", (location, result.result_id)
        )

    preview = prune.preview()
    assert paths(preview, "checkpoints") == []
    assert paths(preview, "checkpoints", entries="kept") == paths(before, "checkpoints")
    (reason,) = reasons(preview)
    assert "This Forge cannot open saved location kind 'new-store'" in reason
    assert "Use the Forge version that wrote it" in reason
    prune.text("--confirm", before["code"], code=1)
    assert training.saved() == ["a", "b"]


def test_profile_of_another_volume(far: Training, far_prune: Prune) -> None:
    retried(far)
    far.project.volume("other")
    far.project.profile(volume="other")
    preview = far_prune.preview()
    assert preview["items"] == []
    assert all("the profile names the Volume 'other'" in reason for reason in reasons(preview))


@pytest.mark.parametrize("problem", ["silent", "refused"])
def test_provider_that_does_not_let_forge_look(
    far: Training, far_prune: Prune, no_waits: None, problem: str
) -> None:
    retried(far)
    far.project.provider.change(**{problem: ("list",)})
    preview = far_prune.preview()
    assert preview["items"] == [] and len(preview["kept"]) == 2
    far.project.provider.change(**{problem: ("read",)})  # The manifest of the result.
    (reason,) = reasons(far_prune.preview())
    assert reason.startswith("Forge cannot confirm that the result is whole. ")


def test_lost_provider_is_not_asked_about_the_next_step(
    far: Training, far_prune: Prune, no_waits: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    steps: dict[str, dict[str, Any]] = {}
    for step in ("fit", "more"):
        folder = far.project.shared / step
        folder.mkdir()
        script = {"store": str(far.store), "starts": [saves(step)]}
        (folder / "script.json").write_text(json.dumps(script))
        steps[step] = remote("train", inputs={"folder": str(folder)})
    far.project.pipeline("x", 2, **steps)
    far.forge.run()
    assert len(far_prune.preview()["items"]) == 2
    reads = []

    def lost(files: FakeFiles, path: str) -> bytes:
        reads.append(path)
        raise ProviderUnavailable("No network")

    monkeypatch.setattr(FakeFiles, "read", lost)
    preview = far_prune.preview()
    assert preview["items"] == [] and {item["step"] for item in preview["kept"]} == {"fit", "more"}
    assert all("The provider does not answer. No network" in said for said in reasons(preview))
    # The three tries for the first step are enough.
    assert len(reads) == 3 and len(set(reads)) == 1


def test_result_on_another_volume_than_the_checkpoints(far: Training, far_prune: Prune) -> None:
    """One command looks at one Volume, so it cannot check this result."""
    failed(far)
    far.project.volume("other")
    far.project.profile(volume="other")
    far.forge.retry("--profile", str(far.project.root / "profile.yaml"))
    for volume, reason in (
        ("data", "cannot confirm that the result"),
        ("other", "The files are on the Volume 'data' in"),
    ):
        far.project.profile(volume=volume)
        shown = far_prune.preview()
        assert shown["items"] == [] and any(reason in said for said in reasons(shown))


# Old workspaces.


def test_version_1_workspace_stays_version_1(tmp_path: Path, forge: Forge) -> None:
    path = version_1_workspace(tmp_path / "old")
    database = path / "control.sqlite"
    with closing(sqlite3.connect(database)) as db:
        attempts = dict(db.execute("SELECT attempt_id, status FROM attempts").fetchall())
        schema = db.execute("SELECT sql FROM sqlite_master").fetchall()
    for attempt in attempts:
        (path / "work" / attempt).mkdir(parents=True)
        (path / "work" / attempt / "file").write_text("a copy")
    artifacts = tree(path / "artifacts", path / "outside")
    place = ("--workspace", str(path))
    shown = json.loads(forge("prune", "--json", *place))
    ended = {attempt for attempt, status in attempts.items() if status != "running"}
    assert {item["attempt_id"] for item in shown["items"]} == ended != set(attempts)
    assert {item["attempt_id"] for item in shown["kept"]} == set(attempts) - ended
    forge("prune", "--confirm", shown["code"], *place)
    assert {folder.name for folder in (path / "work").iterdir()} == set(attempts) - ended
    assert tree(path / "artifacts", path / "outside") == artifacts
    # The Forge that wrote this workspace can still open it.
    with closing(sqlite3.connect(database)) as db:
        assert db.execute("PRAGMA user_version").fetchone() == (1,)
        assert db.execute("SELECT sql FROM sqlite_master").fetchall() == schema
    assert not (path / "control.v1.sqlite").exists()
    assert re.search(
        r"\twork-prune-started\twork/\w+, 6 bytes\n", forge("logs", "executed", *place)
    )


def test_converted_attempts_have_no_end_time(tmp_path: Path, forge: Forge) -> None:
    path = version_1_workspace(tmp_path / "old")
    run_numbers(LocalRunner(path, Numbers().registry), numbers(a=number(99)), "new")
    attempt = Workspace(path).run("executed").steps["number"].attempts[0]
    assert attempt.ended_at is None
    (path / "work" / attempt.attempt_id).mkdir(parents=True)
    shown = json.loads(forge("prune", "executed", "--json", "--workspace", str(path)))
    assert [item["attempt_id"] for item in shown["items"]] == [attempt.attempt_id]


# The output, and Python.


def test_text_in_a_pipe(training: Training, prune: Prune) -> None:
    retried(training)
    preview = prune.preview()
    header, *lines = prune.text().splitlines()
    place = "this machine"
    if training.remote:
        volume = f"vo-{(training.project.provider.root / 'volume-id').read_text()[3:]}"
        place = f"fake-volume (id {volume}, volume data)"
    count = len(preview["items"])

    def cells(action: str) -> list[list[str]]:
        what = {"work": "working copies", "checkpoints": "checkpoints"}
        return [
            [action, "one", "fit", what[item["kind"]], str(item["size_bytes"]), place, path, "-"]
            for item in preview["items"]
            for path in [str(Path(item["root"] or "", item["path"]))]
        ]

    assert header == HEADER
    assert [line.split("\t") for line in lines[:count]] == cells("delete")
    assert re.fullmatch(rf"Total: [\d.]+ (bytes|kB) in {count} folders\.", lines[count])
    assert lines[count + 1] == "Nothing has been deleted. To delete exactly this list, run:"
    command = shlex.split(lines[count + 2])
    assert command[:2] == ["forge", "prune"] and command[-2:] == ["--confirm", preview["code"]]
    header, *lines = training.forge(*command[1:]).splitlines()
    assert header == HEADER
    assert [line.split("\t") for line in lines[:-1]] == cells("deleted")
    assert re.fullmatch(rf"Deleted {count} folders, [\d.]+ (bytes|kB)\.", lines[-1])
    assert prune.text() == f"{HEADER}\nThere is nothing to delete.\n"


def test_kept_files_in_a_pipe(far: Training, far_prune: Prune) -> None:
    """Forge has a line for each kept folder, and one without a path if it did not look."""
    retried(far)
    far.project.payload().unlink()
    kept = [line.split("\t") for line in far_prune.text().splitlines() if line.startswith("keep")]
    assert [line[6] for line in kept] == [far.path("a"), far.path("b")]
    assert all(int(line[4]) > 0 and "volume data" in line[5] for line in kept)
    far.project.volume("other")
    far.project.profile(volume="other")
    kept = [line.split("\t") for line in far_prune.text().splitlines() if line.startswith("keep")]
    assert len(kept) == 2  # One for each attempt.
    assert all(line[4] == line[6] == "-" and "volume data" in line[5] for line in kept)


def test_text_at_a_terminal(local: Training) -> None:
    failed(local)
    workspace = local.project.workspace
    wide = terminal_forge(workspace, "prune", tty="stdout", columns=110)
    text = re.sub(r"\x1b\[[0-9;]*m", "", wide.out.decode()).replace("\r\n", "\n")
    assert wide.code == 0, wide
    row = r"  one     fit   {}  +[\d.]+ (kB|bytes)  +this machine\n"
    assert re.search(r"Forge can delete\n  RUN ID  STEP  FILES +SIZE +PLACE\n", text)
    assert re.search(row.format(r"working copies \(1\)"), text)
    # Both lists count folders. One attempt has these two.
    assert re.search(row.format(r"checkpoints \(2\)") + f"    {NO_RESULT}\\.\n", text)
    assert "Add --json to list each folder and file.\n" in text and "\t" not in text
    code = Workspace(workspace).preview_prune().code
    assert f"→ forge prune --workspace {workspace} --confirm {code}\n" in text
    done = terminal_forge(workspace, "prune", "--confirm", code, tty="stdout")
    assert "✓ Deleted 1 folder, " in done.out.decode()


def test_no_count_without_a_look(local: Training) -> None:
    retried(local)
    local.store.rename(local.store.with_name("away"))
    shown = terminal_forge(local.project.workspace, "prune", tty="stdout", columns=110)
    text = re.sub(r"\x1b\[[0-9;]*m", "", shown.out.decode())
    assert re.search(r"  one     fit   checkpoints  not known  this machine\r?\n", text)


def test_reason_ends_with_one_period() -> None:
    output = io.StringIO()
    rows = [cli_prune._Row("one", "fit", "checkpoints", "this machine", 1, "Modal said no.")]
    cli_prune._table(Terminal(output), rows)
    assert output.getvalue().endswith("    Modal said no.\n")


@pytest.mark.parametrize(
    ("size", "text"),
    [
        (0, "0 bytes"),
        (1, "1 byte"),
        (999, "999 bytes"),
        (1000, "1.0 kB"),
        (999_949, "999.9 kB"),
        (999_999, "1.0 MB"),
        (999_999_999, "1.0 GB"),
        (999_999_999_999, "1.0 TB"),
    ],
)
def test_sizes(size: int, text: str) -> None:
    assert cli_prune._size(size) == text


def test_python(training: Training) -> None:
    retried(training)
    workspace = Workspace(training.project.workspace)
    with pytest.raises(ValueError, match="needs both a profile and allow_modal"):
        workspace.preview_prune(profile=training.project.root / "profile.yaml")
    profile = training.project.root / "profile.yaml" if training.remote else None
    modal = training.remote
    preview = workspace.preview_prune(["one"], profile=profile, allow_modal=modal)
    assert PrunePreview.model_validate_json(preview.model_dump_json()).code == preview.code
    with controller_lock(training.project.workspace):
        with pytest.raises(ValueError, match="Another local controller"):
            workspace.prune(preview)
    (training.folder("a") / "files/late").write_text("new")
    with pytest.raises(pruning_delete.PreviewChanged):
        workspace.prune(preview)
    assert training.saved() == ["a", "b"]
    preview = workspace.preview_prune(["one"], profile=profile, allow_modal=modal)
    report = workspace.prune(preview)
    assert report.deleted == preview.items and report.size_bytes == preview.size_bytes
    assert training.saved() == []
