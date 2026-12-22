from __future__ import annotations

import hashlib
import io
import json
import os
import platform
import shutil
import subprocess
import sys
import tarfile
from collections.abc import Callable
from functools import lru_cache
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from mivern_forge import Pipeline, Step, Workspace
from mivern_forge.cli import main
from mivern_forge.config import load_pipeline
from mivern_forge.pipeline import provenance
from mivern_forge.pipeline.identity_code import TracedFile
from mivern_forge.pipeline.identity_environment import SourceInventory
from mivern_forge.pipeline.provenance import (
    CodeSnapshot,
    ProvenanceDetails,
    SnapshotFile,
    collect_provenance,
    read_provenance,
    read_snapshot,
)


def _git(root: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", *args], cwd=root, check=True, capture_output=True, text=True, timeout=10
    )
    return result.stdout.strip()


@pytest.fixture
def repo(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    # The machine's own Git settings, such as commit signing, must not reach these tests.
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path))
    root = tmp_path / "repo"
    root.mkdir()
    _git(root, "init", "--initial-branch=main")
    _git(root, "config", "user.name", "Fixture Author")
    _git(root, "config", "user.email", "fixture@example.invalid")
    _git(root, "remote", "add", "origin", "https://fixture:synthetic-token@example.invalid/repo")
    (root / "number.py").write_bytes(b"return 1\n")
    _commit(root, "number.py")
    return root


def _commit(root: Path, *paths: str) -> None:
    _git(root, "add", *paths)
    _git(root, "commit", "-m", "Code")


@lru_cache
def _installed() -> SourceInventory:
    inventory = SourceInventory(Path(__file__).parent)
    assert inventory.environment.packages
    return inventory


@pytest.fixture(autouse=True)
def installed() -> None:
    """Read the packages before a test replaces Git."""
    _installed()


def _collect(
    repo: Path, *sources: str, inventory: SourceInventory | None = None, **options: Any
) -> ProvenanceDetails:
    document = collect_provenance(
        {"number": [TracedFile(source, "c" * 64, "d" * 64, ()) for source in sources]},
        repo.parent / "workspace",
        inventory or _installed(),
        base_dir=repo,
        **options,
    )
    details = read_provenance(json.loads(json.dumps(document)))
    assert details is not None
    return details


def _files(repo: Path, details: ProvenanceDetails) -> dict[str, bytes]:
    assert details.snapshot is not None, details.problems
    saved = read_snapshot(repo.parent / "workspace", details.snapshot)
    return {file.path: file.content for file in saved}


def _repository_state(repo: Path) -> dict[str, bytes]:
    paths = [path for path in (repo / ".git").rglob("*") if path.is_file()]
    return {str(path): path.read_bytes() for path in paths}


def test_records_a_run_and_reuses_its_snapshot(repo: Path) -> None:
    (repo / "pipeline.yaml").write_bytes(b"name: example\n")
    (repo / "run.sh").write_bytes(b"echo\n")
    (repo / "run.sh").chmod(0o755)
    _commit(repo, "pipeline.yaml", "run.sh")
    (repo / ".env").write_bytes(b"untracked secret")
    clean = _collect(repo, "number.py", pipeline_file=Path("pipeline.yaml"))
    assert clean.git is not None and clean.git.dirty is False

    (repo / "number.py").write_bytes(b"return 2\n")
    before = _repository_state(repo)
    first = _collect(repo, "number.py", pipeline_file=Path("pipeline.yaml"))
    archives = repo.parent / "workspace/code-snapshots"
    assert first.snapshot is not None and clean.snapshot is not None
    archive = archives / f"{first.snapshot.tree}-{first.snapshot.sha256}.tar"
    inode = archive.stat().st_ino
    assert archive.stat().st_mode & 0o777 == 0o444
    os.utime(repo / "number.py", (1_700_000_000, 1_700_000_000))
    assert _collect(repo, "number.py", pipeline_file=Path("pipeline.yaml")) == first
    assert archive.stat().st_ino == inode
    assert {path.name.partition("-")[0] for path in archives.iterdir()} == {
        clean.snapshot.tree,
        first.snapshot.tree,
    }
    assert _repository_state(repo) == before

    assert first.problems == () and first.snapshot.missing == ()
    assert first.python_version and first.platform and first.distributions
    assert "mivern-forge" in {item.name for item in first.distributions}
    assert first.git is not None
    assert (first.git.commit, first.git.branch) == (_git(repo, "rev-parse", "HEAD"), "main")
    assert first.git.dirty is True
    assert first.pipeline_file is not None and first.pipeline_file.path == "pipeline.yaml"
    assert first.step_sources is not None
    (source,) = first.step_sources[0].files
    assert source.path == "number.py" and source.in_snapshot
    assert source.sha256 == hashlib.sha256(b"return 2\n").hexdigest()
    assert source.code_sha256 == "c" * 64
    assert read_snapshot(repo.parent / "workspace", first.snapshot) == (
        SnapshotFile("number.py", 0o644, b"return 2\n"),
        SnapshotFile("pipeline.yaml", 0o644, b"name: example\n"),
        SnapshotFile("run.sh", 0o755, b"echo\n"),
    )
    encoded = first.model_dump_json()
    for private in ("synthetic-token", "Fixture Author", "fixture@example.invalid"):
        assert private not in encoded


def test_same_tree_gives_the_same_archive(repo: Path) -> None:
    first = _collect(repo).snapshot
    shutil.rmtree(repo.parent / "workspace")
    assert _collect(repo).snapshot == first


def test_altered_archive_is_replaced(repo: Path) -> None:
    first = _collect(repo).snapshot
    (archive,) = (repo.parent / "workspace/code-snapshots").iterdir()
    archive.chmod(0o644)
    archive.write_bytes(b"altered")
    details = _collect(repo)
    assert details.snapshot == first
    assert _files(repo, details) == {"number.py": b"return 1\n"}


def test_collects_the_whole_repository_from_a_subfolder(repo: Path) -> None:
    (repo / "steps").mkdir()
    (repo / "steps/step.py").write_bytes(b"step\n")
    _commit(repo, "steps")
    (repo / "number.py").write_bytes(b"return 2\n")
    details = collect_provenance(
        {"step": [TracedFile("step.py", "c" * 64, "d" * 64, ())]},
        repo.parent / "workspace",
        _installed(),
        base_dir=repo / "steps",
    )
    saved = read_provenance(details)
    assert saved is not None and saved.step_sources is not None
    assert saved.step_sources[0].files[0].path == "steps/step.py"
    assert _files(repo, saved) == {"number.py": b"return 2\n", "steps/step.py": b"step\n"}


def test_worktree_set_in_the_configuration(repo: Path) -> None:
    inner, files = repo / "inner", repo / "files"
    for folder in (inner, files):
        folder.mkdir()
    _git(inner, "init", "--initial-branch=inner")
    _git(inner, "config", "core.worktree", str(files))
    (files / "inner.py").write_bytes(b"inner\n")
    _git(inner, "--git-dir", str(inner / ".git"), "add", str(files / "inner.py"))
    details = _collect(repo, "number.py")
    assert details.git is not None and details.git.branch == "main"
    saved = read_provenance(
        collect_provenance({}, repo.parent / "workspace", _installed(), base_dir=inner)
    )
    assert saved is not None and saved.git is not None and saved.git.branch == "inner"
    assert _files(repo, saved) == {"inner.py": b"inner\n"}


def test_split_index_stays_as_it_was(repo: Path) -> None:
    _git(repo, "config", "splitIndex.maxPercentChange", "0")
    _git(repo, "update-index", "--split-index")
    (repo / "number.py").write_bytes(b"return 2\n")
    before = _repository_state(repo)
    assert _files(repo, _collect(repo)) == {"number.py": b"return 2\n"}
    assert _repository_state(repo) == before


def test_edit_with_the_time_and_size_of_the_index_entry(repo: Path) -> None:
    _git(repo, "config", "core.trustctime", "false")
    past = (1_700_000_000, 1_700_000_000)
    os.utime(repo / "number.py", past)
    _git(repo, "add", "number.py")
    os.utime(repo / ".git/index", past)
    (repo / "number.py").write_bytes(b"return 2\n")
    os.utime(repo / "number.py", past)
    details = _collect(repo)
    assert details.git is not None and details.git.dirty is True
    assert _files(repo, details) == {"number.py": b"return 2\n"}


def test_file_named_like_a_status_header(repo: Path) -> None:
    (repo / "# branch.head wrong").write_bytes(b"x" * 50)
    _commit(repo, "# branch.head wrong")
    _git(repo, "mv", "# branch.head wrong", "renamed")
    details = _collect(repo)
    assert details.git is not None and (details.git.branch, details.git.dirty) == ("main", True)


def test_partial_clone_downloads_nothing(repo: Path) -> None:
    _git(repo, "config", "uploadpack.allowFilter", "true")
    (repo / "other").mkdir()
    (repo / "other/large.py").write_bytes(b"large\n")
    _commit(repo, "other")
    clone = repo.parent / "clone"
    _git(repo.parent, "clone", "--filter=blob:none", "--sparse", f"file://{repo}", str(clone))
    before = _repository_state(clone)
    details = _collect(clone)
    assert details.git is not None and details.git.dirty is False
    assert details.snapshot is None
    (problem,) = details.problems
    assert problem.startswith("snapshot: ")
    assert _repository_state(clone) == before


def _line_endings(repo: Path) -> None:
    (repo / ".gitattributes").write_text("*.txt text eol=crlf\n")
    (repo / "note.txt").write_bytes(b"a\r\nb\r\n")
    _commit(repo, ".gitattributes", "note.txt")


def _clean_filter(repo: Path) -> None:
    _git(repo, "config", "filter.pointer.clean", "echo pointer")
    _git(repo, "config", "filter.pointer.smudge", "echo weights")
    (repo / ".gitattributes").write_text("*.bin filter=pointer\n")
    (repo / "model.bin").write_bytes(b"weights\n")
    _commit(repo, ".gitattributes", "model.bin")


def _sparse_checkout(repo: Path) -> None:
    (repo / "other").mkdir()
    (repo / "other/hidden.py").write_bytes(b"hidden\n")
    _commit(repo, "other")
    _git(repo, "sparse-checkout", "set", "--cone", "kept")
    assert not (repo / "other/hidden.py").exists()


def _export_ignore(repo: Path) -> None:
    (repo / ".gitattributes").write_text("number.py export-ignore\n")
    _commit(repo, ".gitattributes")


@pytest.mark.parametrize(
    ("prepare", "name", "content"),
    [
        (_line_endings, "note.txt", b"a\nb\n"),
        (_clean_filter, "model.bin", b"pointer\n"),
        (_sparse_checkout, "other/hidden.py", b"hidden\n"),
        (_export_ignore, "number.py", b"return 1\n"),
    ],
)
def test_clean_repository_is_clean_and_complete(
    repo: Path, prepare: Callable[[Path], None], name: str, content: bytes
) -> None:
    prepare(repo)
    details = _collect(repo)
    assert details.git is not None and details.git.dirty is False
    assert _files(repo, details)[name] == content
    assert details.snapshot is not None and details.snapshot.missing == ()


def test_new_repository_has_no_commit(repo: Path) -> None:
    shutil.rmtree(repo / ".git")
    _git(repo, "init", "--initial-branch=trunk")
    empty = _collect(repo)
    assert empty.git is not None and (empty.git.commit, empty.git.branch) == (None, "trunk")
    assert _files(repo, empty) == {}
    _git(repo, "add", "number.py")
    staged = _collect(repo)
    assert staged.git is not None and staged.git.dirty is True
    assert _files(repo, staged) == {"number.py": b"return 1\n"}


def test_names_what_the_snapshot_leaves_out(repo: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(provenance, "MAX_FILE_BYTES", 100)
    _git(repo, "init", "library")
    _git(repo / "library", "config", "user.name", "Fixture Author")
    _git(repo / "library", "config", "user.email", "fixture@example.invalid")
    (repo / "library/code.py").write_bytes(b"1\n")
    _commit(repo / "library", "code.py")
    (repo / "data.bin").write_bytes(b"x" * 101)
    (repo / "link").symlink_to("number.py")
    (repo / "deleted.py").write_bytes(b"deleted\n")
    _commit(repo, "library", "data.bin", "link", "deleted.py")
    assert (git := _collect(repo).git) is not None and git.dirty is False
    (repo / "library/code.py").write_bytes(b"2\n")
    assert (git := _collect(repo).git) is not None and git.dirty is True

    (repo / "deleted.py").unlink()
    (repo / "untracked.py").write_bytes(b"untracked\n")
    os.mkfifo(repo / "pipe")  # Opening it for reading would hang.
    details = _collect(repo, "number.py", "untracked.py", "pipe", "gone.py", "data.bin")
    assert _files(repo, details) == {"number.py": b"return 1\n"}
    assert details.snapshot is not None
    assert details.snapshot.missing == (
        "data.bin",
        "gone.py",
        "library",
        "link",
        "pipe",
        "untracked.py",
    )
    assert details.step_sources is not None
    digests = {file.path: file.sha256 for file in details.step_sources[0].files}
    assert digests["pipe"] is digests["gone.py"] is None
    assert digests["untracked.py"] == hashlib.sha256(b"untracked\n").hexdigest()


def test_source_paths_are_real(repo: Path) -> None:
    (repo / "code").mkdir()
    (repo / "code/step.py").write_bytes(b"step\n")
    _commit(repo, "code")
    (repo.parent / "alias").symlink_to(repo / "code", target_is_directory=True)
    (repo.parent / "outside.py").write_bytes(b"outside\n")
    details = _collect(repo, "../alias/step.py", "../outside.py")
    assert details.step_sources is not None
    step, outside = details.step_sources[0].files
    assert step.path == "code/step.py" and step.in_snapshot
    assert outside.path == str((repo.parent / "outside.py").resolve()) and not outside.in_snapshot


def test_records_the_closest_lockfile_of_the_repository(repo: Path) -> None:
    (repo.parent / "uv.lock").write_bytes(b"outside")
    folder = repo / "steps"
    folder.mkdir()
    assert _collect(folder).lockfile is None
    (repo / "uv.lock").write_bytes(b"locked")
    lockfile = _collect(folder).lockfile
    assert lockfile is not None and lockfile.path == "uv.lock" and not lockfile.in_snapshot
    assert lockfile.sha256 == hashlib.sha256(b"locked").hexdigest()
    (folder / "poetry.lock").write_bytes(b"closer")
    closer = _collect(folder).lockfile
    assert closer is not None and closer.path == "steps/poetry.lock"


def test_runs_no_hook_and_ignores_the_environment_of_one(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    hook = repo.parent / "hook"
    hook.write_text(f"#!/bin/sh\ntouch {repo.parent}/hook-ran\n", encoding="utf-8")
    hook.chmod(0o755)
    _git(repo, "config", "core.fsmonitor", str(hook))
    shutil.copy(hook, repo / ".git/hooks/post-index-change")
    monkeypatch.setenv("GIT_DIR", str(repo.parent / "another"))
    monkeypatch.setenv("GIT_INDEX_FILE", str(repo.parent / "another-index"))
    (repo / "number.py").write_bytes(b"return 2\n")
    assert _files(repo, _collect(repo)) == {"number.py": b"return 2\n"}
    assert not (repo.parent / "hook-ran").exists()


def test_repository_path_with_separators(repo: Path) -> None:
    moved = repo.rename(repo.parent / 'a:b "c"')
    assert _files(moved, _collect(moved)) == {"number.py": b"return 1\n"}


def test_unreadable_names_stay_valid_json(repo: Path) -> None:
    blob = _git(repo, "rev-parse", "HEAD:number.py")
    entry = b"100644 " + blob.encode() + b"\tbad-\xff\n"
    subprocess.run(["git", "update-index", "--index-info"], cwd=repo, input=entry, check=True)
    _git(repo, "update-index", "--skip-worktree", os.fsdecode(b"bad-\xff"))
    details = _collect(repo)
    assert details.snapshot is not None and details.snapshot.missing == ("bad-\\udcff",)


@pytest.mark.parametrize("problem", ["not_a_git_repository", "git_missing", "git_timeout"])
def test_run_without_git(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, problem: str) -> None:
    root = tmp_path / "source"
    root.mkdir()
    (root / "number.py").write_bytes(b"return 1\n")
    if problem != "not_a_git_repository":
        tools = tmp_path / "bin"
        tools.mkdir()
        monkeypatch.setenv("PATH", str(tools))
        if problem == "git_timeout":
            (tools / "git").write_text("#!/bin/sh\nexec /bin/sleep 10\n", encoding="utf-8")
            (tools / "git").chmod(0o755)
            monkeypatch.setattr(provenance, "_GIT_TIMEOUT", 0.1)
    details = _collect(root, "number.py")
    assert details.git is None and details.snapshot is None
    assert details.problems == (f"git: {problem}",)
    assert details.step_sources is not None and details.step_sources[0].files[0].sha256
    assert not (tmp_path / "workspace").exists()


def test_failures_never_stop_a_run(repo: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    broken = repo.parent / "packages/broken-1.0.dist-info"
    broken.mkdir(parents=True)
    (broken / "METADATA").write_bytes(b"\xff\xfe")
    monkeypatch.syspath_prepend(str(broken.parent))
    (repo.parent / "workspace").mkdir()
    (repo.parent / "workspace/code-snapshots").write_bytes(b"not a folder")

    def fail() -> str:
        raise OSError

    inventory = SourceInventory(repo)
    assert inventory.environment.packages
    monkeypatch.setattr(platform, "machine", fail)
    details = _collect(repo, "number.py", inventory=inventory)
    assert details.distributions and details.platform is None
    assert details.git is not None and details.snapshot is None
    assert [problem.partition(":")[0] for problem in details.problems] == ["platform", "snapshot"]

    (repo.parent / "loop").symlink_to("loop")
    details = _collect(repo.parent / "loop", "number.py")
    assert details.git is None and details.problems


def test_interrupted_write_leaves_no_archive(repo: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    folder = repo.parent / "workspace/code-snapshots"
    folder.mkdir(parents=True)

    def interrupt(*_: object) -> None:
        raise KeyboardInterrupt

    with monkeypatch.context() as patch, pytest.raises(KeyboardInterrupt):
        patch.setattr(os, "fsync", interrupt)
        _collect(repo)
    assert list(folder.iterdir()) == []
    for _ in range(2):
        (folder / "abandoned.tmp").write_bytes(b"partial")
        assert _files(repo, _collect(repo)) == {"number.py": b"return 1\n"}
        assert len(list(folder.iterdir())) == 1


def test_large_repository_is_read_in_batches(repo: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(provenance, "_BATCH_BYTES", 10)
    contents = {f"{index}.py": b"x" * index for index in range(12)}
    for name, content in contents.items():
        (repo / name).write_bytes(content)
    _commit(repo, *contents)
    assert _files(repo, _collect(repo)) == {**contents, "number.py": b"return 1\n"}


def test_older_and_newer_documents() -> None:
    assert read_provenance(None) is read_provenance({}) is None
    for document in ({"version": 2}, {"python_version": "3.11"}):
        assert read_provenance(document) is None
    for document in ({"version": 1, "unknown": 1}, {"version": 1, "problems": 1}):
        with pytest.raises(ValidationError):
            read_provenance(document)


def _saved(workspace: Path, content: bytes) -> CodeSnapshot:
    (workspace / "code-snapshots").mkdir()
    snapshot = CodeSnapshot(tree="a" * 40, sha256=hashlib.sha256(content).hexdigest())
    _archive(workspace, snapshot).write_bytes(content)
    return snapshot


def _archive(workspace: Path, snapshot: CodeSnapshot) -> Path:
    return workspace / "code-snapshots" / f"{snapshot.tree}-{snapshot.sha256}.tar"


@pytest.mark.parametrize("member", ["../external", "/external", "symlink", "hardlink", "twice"])
def test_reader_rejects_unsafe_members(tmp_path: Path, member: str) -> None:
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w") as archive:
        item = tarfile.TarInfo(member)
        if member in {"symlink", "hardlink"}:
            item.type = tarfile.SYMTYPE if member == "symlink" else tarfile.LNKTYPE
            item.linkname = "../external"
        archive.addfile(item)
        if member == "twice":
            archive.addfile(item)
    with pytest.raises(ValueError):
        read_snapshot(tmp_path, _saved(tmp_path, buffer.getvalue()))


def test_reader_rejects_a_changed_archive(tmp_path: Path) -> None:
    snapshot = _saved(tmp_path, b"expected")
    _archive(tmp_path, snapshot).write_bytes(b"changed")
    with pytest.raises(ValueError, match="checksum"):
        read_snapshot(tmp_path, snapshot)


_PIPELINE = """
apiVersion: mivern.forge/v1
kind: Pipeline
name: example
steps:
  number:
    operation: {python: ./steps.py:number}
"""


def _forge(repo: Path, *args: str) -> str:
    result = subprocess.run(
        [sys.executable, "-m", "mivern_forge", *args, "--workspace", str(repo.parent / "runs")],
        cwd=repo,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr
    return result.stdout


def test_run_saves_its_record_once(repo: Path) -> None:
    (repo / "steps.py").write_text("def number() -> int:\n    return 1\n")
    (repo / "pipeline.yaml").write_text(_PIPELINE)
    _commit(repo, "steps.py", "pipeline.yaml")
    (repo / "number.py").write_bytes(b"return 2\n")
    _forge(repo, "run", "pipeline.yaml", "--run-id", "first")

    workspace = repo.parent / "runs"
    first = Workspace(workspace).run("first")
    details = read_provenance(first.details)
    assert details is not None and details.problems == ()
    assert details.step_sources is not None and details.pipeline_file is not None
    assert [(step.step, [file.path for file in step.files]) for step in details.step_sources] == [
        ("number", ["steps.py"])
    ]
    assert details.pipeline_file.path == "pipeline.yaml" and details.pipeline_file.in_snapshot
    assert details.git is not None and details.snapshot is not None
    files = {file.path: file.content for file in read_snapshot(workspace, details.snapshot)}
    assert files["number.py"] == b"return 2\n"

    shown = _forge(repo, "show", "first")
    assert f"Git       main {details.git.commit}"[:27] in shown
    assert "with uncommitted changes" in shown
    assert f"Code      {details.snapshot.path}\n" in shown

    (repo / "number.py").write_bytes(b"return 3\n")
    _forge(repo, "run", "pipeline.yaml", "--run-id", "first")
    assert Workspace(workspace).run("first").details == first.details
    assert len(list((workspace / "code-snapshots").iterdir())) == 1
    _forge(repo, "run", "pipeline.yaml", "--run-id", "second")
    assert Workspace(workspace).run("second").details != first.details


_ADAPTER = """
from mivern_forge.adapters.base import Adapter


class Numbers(Adapter):
    def configuration(self):
        return {}

    def one(self) -> int:
        return 1
"""


def test_adapter_step_records_only_project_files(repo: Path) -> None:
    (repo / "numbers_adapter.py").write_text(_ADAPTER)
    (repo / "pipeline.yaml").write_text(
        "apiVersion: mivern.forge/v1\nkind: Pipeline\nname: example\n"
        "adapters:\n  numbers: {python: './numbers_adapter.py:Numbers'}\n"
        "steps:\n  number: {operation: numbers.one}\n"
    )
    _commit(repo, "numbers_adapter.py", "pipeline.yaml")
    _git(repo, "checkout", "--detach")
    _forge(repo, "run", "pipeline.yaml", "--run-id", "first")
    details = read_provenance(Workspace(repo.parent / "runs").run("first").details)
    assert details is not None and details.step_sources is not None
    assert [file.path for file in details.step_sources[0].files] == ["numbers_adapter.py"]
    assert details.snapshot is not None and details.snapshot.missing == ()
    assert "Git       detached " in _forge(repo, "show", "first")


def test_resume_keeps_the_first_record(repo: Path) -> None:
    (repo / "steps.py").write_text(
        "from pathlib import Path\n\n"
        "def number() -> int:\n"
        "    if not Path(__file__).with_name('ready').exists():\n"
        "        raise RuntimeError('not ready')\n"
        "    return 1\n"
    )
    (repo / "pipeline.yaml").write_text(f"{_PIPELINE}    replay_safe: true\n")
    arguments = ["run", str(repo / "pipeline.yaml"), "--run-id", "first"]
    arguments += ["--workspace", str(repo.parent / "runs")]
    assert main(arguments) == 1
    workspace = Workspace(repo.parent / "runs")
    first = workspace.run("first").details
    (repo / "ready").touch()
    (repo / "number.py").write_bytes(b"return 2\n")
    assert main([*arguments, "--resume"]) == 0
    assert first is not None and workspace.run("first").details == first


def test_run_starts_without_an_archive(repo: Path) -> None:
    workspace = repo.parent / "runs"
    workspace.mkdir()
    (workspace / "code-snapshots").write_text("This file is in the way.")
    result = Pipeline("example", [Step("one", _one)], base_dir=repo).run(workspace)
    assert result.status == "succeeded"
    details = read_provenance(Workspace(workspace).run(result.run_id).details)
    assert details is not None and details.git is not None and details.snapshot is None
    assert details.problems == ("snapshot: FileExistsError",)


def _one() -> int:
    return 1


def test_run_outside_a_repository(tmp_path: Path) -> None:
    (tmp_path / "steps.py").write_text("def number() -> int:\n    return 1\n")
    (tmp_path / "pipeline.yaml").write_text(_PIPELINE)
    result = load_pipeline(tmp_path / "pipeline.yaml").run(tmp_path / "runs")
    assert result.status == "succeeded"
    details = read_provenance(Workspace(tmp_path / "runs").run(result.run_id).details)
    assert details is not None and details.step_sources is not None
    assert details.problems == ("git: not_a_git_repository",)
    (source,) = details.step_sources[0].files
    assert source.path == str((tmp_path / "steps.py").resolve())
    assert source.sha256 is not None and source.code_sha256 != source.sha256
