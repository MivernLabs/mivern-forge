"""Record what a new run was made from, and keep a copy of its tracked source files."""

from __future__ import annotations

import hashlib
import io
import os
import platform
import shutil
import subprocess
import sys
import tarfile
from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from typing import Any, Literal

from pydantic import Field

from mivern_forge.pipeline.artifacts import SHA256, Record, file_digest, relative_path
from mivern_forge.pipeline.identity_code import TracedFile
from mivern_forge.pipeline.identity_environment import SourceInventory

SNAPSHOTS = "code-snapshots"
# Larger tracked files are data. The archive would copy them again after every code edit.
MAX_FILE_BYTES = 10 * 1024 * 1024
_BATCH_BYTES = 64 * 1024 * 1024
_GIT_TIMEOUT = 30
_LOCKFILES = ("uv.lock", "poetry.lock", "pdm.lock", "pylock.toml", "Pipfile.lock", "conda-lock.yml")


def _archive_name(tree: str, sha256: str) -> str:
    return f"{tree}-{sha256}.tar"


class DistributionVersion(Record):
    """``origin`` identifies the content of a package that can change without a new version."""

    name: str
    version: str
    origin: str | None = None


class SourceFile(Record):
    """The digest of a file on disk, or none if Forge could not read it.

    ``in_snapshot`` says that the archive has this path. Git may store other bytes for it, for
    example after a line ending conversion. ``code_sha256`` covers the part of the file that counts
    for the key of a step.
    """

    path: str
    sha256: str | None = Field(default=None, pattern=SHA256)
    code_sha256: str | None = Field(default=None, pattern=SHA256)
    in_snapshot: bool = False


class StepSources(Record):
    step: str
    files: tuple[SourceFile, ...]


class GitDetails(Record):
    """``dirty`` ignores untracked files. A new repository has no commit."""

    commit: str | None
    branch: str | None
    dirty: bool


class CodeSnapshot(Record):
    """An archive of the tracked files. ``missing`` names the files that it leaves out.

    Those are symlinks, submodules, files over ``MAX_FILE_BYTES``, and step sources that Git
    does not track. A deleted file is named only if a step uses it. A file marked with
    ``git add --intent-to-add`` counts as tracked.
    """

    tree: str = Field(pattern=r"^([0-9a-f]{40}|[0-9a-f]{64})$")
    sha256: str = Field(pattern=SHA256)
    missing: tuple[str, ...] = ()

    @property
    def path(self) -> str:
        """The archive's path in the workspace."""
        return f"{SNAPSHOTS}/{_archive_name(self.tree, self.sha256)}"


class ProvenanceDetails(Record):
    """A field without a value was not recorded. ``problems`` says why, when Forge tried."""

    version: Literal[1]
    python_version: str | None = None
    python_implementation: str | None = None
    python_optimize: int | None = None
    platform: str | None = None
    distributions: tuple[DistributionVersion, ...] | None = None
    step_sources: tuple[StepSources, ...] | None = None
    pipeline_file: SourceFile | None = None
    lockfile: SourceFile | None = None
    git: GitDetails | None = None
    snapshot: CodeSnapshot | None = None
    problems: tuple[str, ...] = ()


@dataclass(frozen=True)
class SnapshotFile:
    path: str
    mode: int
    content: bytes


class _GitError(Exception):
    pass


class _Repository:
    """Run Git in a folder, without the repository's hooks and without downloads."""

    def __init__(self, folder: Path) -> None:
        # Inside a Git hook, GIT_DIR and GIT_INDEX_FILE name the hook's repository.
        self._env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
        self._env.update(LC_ALL="C", GIT_OPTIONAL_LOCKS="0", GIT_NO_LAZY_FETCH="1")
        self._folder = folder
        self.root = Path(os.path.realpath(self._line("rev-parse", "--show-toplevel")))

    def _run(self, *args: str, env: Mapping[str, str] | None = None, stdin: bytes = b"") -> bytes:
        # A split index would write its shared part next to the real index.
        settings = (f"core.hooksPath={os.devnull}", "core.fsmonitor=false", "core.splitIndex=false")
        options = [part for setting in settings for part in ("-c", setting)]
        try:
            result = subprocess.run(
                ("git", *options, *args),
                cwd=self._folder,
                env={**self._env, **(env or {})},
                input=stdin,
                capture_output=True,
                timeout=_GIT_TIMEOUT,
                check=False,
            )
        except subprocess.TimeoutExpired as error:
            raise _GitError("git_timeout") from error
        except FileNotFoundError as error:
            raise _GitError("git_missing") from error
        if result.returncode:
            outside = b"not a git repository" in result.stderr
            raise _GitError("not_a_git_repository" if outside else "git_failed")
        return result.stdout

    def _line(self, *args: str, env: Mapping[str, str] | None = None) -> str:
        return os.fsdecode(self._run(*args, env=env)).removesuffix("\n")

    def _path(self, name: str) -> str:
        return os.path.abspath(self._folder / self._line("rev-parse", "--git-path", name))

    def details(self) -> GitDetails:
        status = self._run("status", "--porcelain=v2", "--branch", "--untracked-files=no", "-z")
        header: dict[str, str] = {}
        dirty = False
        for entry in os.fsdecode(status).split("\0"):
            if not entry.startswith("# "):
                # The headers come first, and a changed file can have any name.
                dirty = entry != ""
                break
            key, _, value = entry.removeprefix("# ").partition(" ")
            header[key] = value
        commit, branch = header["branch.oid"], header["branch.head"]
        return GitDetails(
            commit=None if commit == "(initial)" else commit,
            branch=None if branch == "(detached)" else _printable(branch),
            dirty=dirty,
        )

    def snapshot(self, folder: Path) -> tuple[CodeSnapshot, set[str]]:
        """Archive the tracked files, with uncommitted edits, as Git would commit them."""
        with TemporaryDirectory() as scratch:
            # New objects and the updated index stay in scratch, so the repository keeps its own.
            index, objects = Path(scratch, "index"), Path(scratch, "objects")
            objects.mkdir()
            current = Path(self._path("index"))
            if current.exists():
                # Git needs the time of the index to notice an edit made right after it.
                shutil.copy2(current, index)
            stored = self._path("objects").replace("\\", "\\\\").replace('"', '\\"')
            env = {
                "GIT_INDEX_FILE": str(index),
                "GIT_OBJECT_DIRECTORY": str(objects),
                # Quotes keep a colon in the path from splitting it.
                "GIT_ALTERNATE_OBJECT_DIRECTORIES": f'"{stored}"',
            }
            self._run("add", "--update", env=env)
            tree = self._line("write-tree", env=env)
            blobs, missing = self._blobs(tree, env)
            # The caller holds the workspace lock, so nobody is still writing these.
            for abandoned in folder.glob("*.tmp"):
                abandoned.unlink()
            sha256 = _saved_archive(folder, tree) or self._write(folder, tree, blobs, env)
        snapshot = CodeSnapshot(tree=tree, sha256=sha256, missing=tuple(missing))
        return snapshot, {blob.path for blob in blobs}

    def _blobs(self, tree: str, env: Mapping[str, str]) -> tuple[list[_Blob], list[str]]:
        blobs, missing = [], []
        for line in self._run("ls-tree", "--full-tree", "-r", "-l", "-z", tree, env=env).split(
            b"\0"
        )[:-1]:
            facts, _, name = line.partition(b"\t")
            mode, _, object_id, size = facts.decode("ascii").split()
            path = os.fsdecode(name)
            regular = mode in ("100644", "100755")
            if regular and int(size) <= MAX_FILE_BYTES and _archivable(path):
                blobs.append(_Blob(path, int(mode[-3:], 8), object_id, int(size)))
            else:
                missing.append(_printable(path))
        return blobs, missing

    def _write(
        self, folder: Path, tree: str, blobs: Sequence[_Blob], env: Mapping[str, str]
    ) -> str:
        folder.mkdir(parents=True, exist_ok=True)
        with NamedTemporaryFile(dir=folder, suffix=".tmp", delete=False) as stream:
            temporary = Path(stream.name)
            try:
                with tarfile.open(fileobj=stream, mode="w", format=tarfile.PAX_FORMAT) as tar:
                    for blob, content in self._contents(blobs, env):
                        item = tarfile.TarInfo(blob.path)
                        item.size, item.mode = blob.size, blob.mode
                        tar.addfile(item, io.BytesIO(content))
                stream.flush()
                os.fchmod(stream.fileno(), 0o444)
                os.fsync(stream.fileno())
                sha256 = file_digest(temporary)[0]
                temporary.replace(folder / _archive_name(tree, sha256))
                return sha256
            finally:
                temporary.unlink(missing_ok=True)

    def _contents(
        self, blobs: Sequence[_Blob], env: Mapping[str, str]
    ) -> Iterator[tuple[_Blob, bytes]]:
        for batch in _batches(blobs):
            ids = "".join(f"{blob.object_id}\n" for blob in batch).encode("ascii")
            output = memoryview(self._run("cat-file", "--batch", env=env, stdin=ids))
            start = 0
            for blob in batch:
                header = f"{blob.object_id} blob {blob.size}\n".encode("ascii")
                if output[start : start + len(header)] != header:
                    raise _GitError("git_failed")
                start += len(header)
                yield blob, bytes(output[start : start + blob.size])
                start += blob.size + 1


@dataclass(frozen=True)
class _Blob:
    path: str
    mode: int
    object_id: str
    size: int


def _saved_archive(folder: Path, tree: str) -> str | None:
    """Return the digest of an earlier archive of the same files, if it is still intact."""
    for archive in folder.glob(f"{tree}-*.tar"):
        sha256 = file_digest(archive)[0]
        if archive.name == _archive_name(tree, sha256):
            return sha256
    return None


def _batches(blobs: Sequence[_Blob]) -> Iterator[list[_Blob]]:
    """Limit how much file content is in memory at once."""
    batch: list[_Blob] = []
    size = 0
    for blob in blobs:
        if batch and size + blob.size > _BATCH_BYTES:
            yield batch
            batch, size = [], 0
        batch.append(blob)
        size += blob.size
    if batch:
        yield batch


def _printable(text: str) -> str:
    """Escape bytes that are not UTF-8, because the details are stored as JSON."""
    return text.encode("utf-8", "backslashreplace").decode("utf-8")


def _archivable(path: str) -> bool:
    try:
        return _printable(relative_path(path)) == path
    except ValueError:
        return False


def _lockfile(base_dir: Path, root: Path | None) -> Path | None:
    """Find the closest lockfile between the pipeline's folder and the top of its repository."""
    folder = Path(os.path.realpath(base_dir))
    folders = [folder, *folder.parents]
    if root is None or root not in folders:
        folders = [folder]
    else:
        folders = folders[: folders.index(root) + 1]
    candidates = (folder / name for folder in folders for name in _LOCKFILES)
    return next((path for path in candidates if path.is_file()), None)


def _source_file(
    path: Path, root: Path | None, tracked: set[str], *, code_sha256: str | None = None
) -> SourceFile:
    # Git tracks a file under its real path, not under a symlinked folder.
    real = Path(os.path.realpath(path))
    name = str(real)
    if root is not None and real.is_relative_to(root):
        name = real.relative_to(root).as_posix()
    try:
        # Opening a pipe would wait for a writer.
        sha256 = file_digest(real)[0] if real.is_file() else None
    except OSError:
        sha256 = None
    return SourceFile(
        path=_printable(name),
        sha256=sha256,
        code_sha256=code_sha256,
        in_snapshot=name in tracked,
    )


@contextmanager
def _part(name: str, problems: list[str]) -> Iterator[None]:
    try:
        yield
    except _GitError as error:
        problems.append(f"{name}: {error}")
    except Exception as error:  # noqa: BLE001 - A run must start even if this fails.
        problems.append(f"{name}: {type(error).__name__}")


def collect_provenance(
    step_sources: Mapping[str, Iterable[TracedFile]],
    workspace: Path,
    inventory: SourceInventory,
    *,
    base_dir: Path,
    pipeline_file: Path | None = None,
    write_snapshot: bool = True,
) -> dict[str, Any]:
    """Return the JSON document for a new run and write its code snapshot to the workspace.

    Hold the workspace lock when writing the snapshot. A preview can skip that write.
    A part that fails is named in ``problems``.
    Relative source paths start at ``base_dir``. The lockfile is only for display.
    """
    problems: list[str] = []
    python = system = distributions = steps = pipeline = lockfile = None
    repository = git = snapshot = None
    tracked: set[str] = set()
    with _part("platform", problems):
        python = platform.python_version()
        system = f"{platform.system()} {platform.release()} {platform.machine()}"
    with _part("distributions", problems):
        distributions = tuple(
            # A damaged installation can lack a version. It must not hide the other packages.
            DistributionVersion(
                name=package.name, version=package.version or "unknown", origin=package.origin
            )
            for package in inventory.environment.packages
        )
    with _part("git", problems):
        repository = _Repository(base_dir)
        git = repository.details()
    if repository is not None and write_snapshot:
        with _part("snapshot", problems):
            snapshot, tracked = repository.snapshot(workspace / SNAPSHOTS)

    root = None if repository is None else repository.root
    with _part("sources", problems):
        steps = tuple(
            StepSources(
                step=step,
                files=tuple(
                    _source_file(base_dir / file.path, root, tracked, code_sha256=file.sha256)
                    for file in files
                ),
            )
            for step, files in step_sources.items()
        )
        if pipeline_file is not None:
            pipeline = _source_file(base_dir / pipeline_file, root, tracked)
        found = _lockfile(base_dir, root)
        if found is not None:
            lockfile = _source_file(found, root, tracked)
    if snapshot is not None:
        sources = [file for step in steps or () for file in step.files]
        sources += [pipeline] if pipeline else []
        untracked = {file.path for file in sources if not file.in_snapshot}
        missing = tuple(sorted(untracked.union(snapshot.missing)))
        snapshot = snapshot.model_copy(update={"missing": missing})
    return ProvenanceDetails(
        version=1,
        python_version=python,
        python_implementation=sys.implementation.name,
        python_optimize=sys.flags.optimize,
        platform=system,
        distributions=distributions,
        step_sources=steps,
        pipeline_file=pipeline,
        lockfile=lockfile,
        git=git,
        snapshot=snapshot,
        problems=tuple(problems),
    ).model_dump(mode="json")


def read_provenance(details: Mapping[str, object] | None) -> ProvenanceDetails | None:
    """Return None if there is no record, or if it has a version that this Forge does not know."""
    if not details or details.get("version") != 1:
        return None
    return ProvenanceDetails.model_validate(details)


def read_snapshot(workspace: Path, snapshot: CodeSnapshot) -> tuple[SnapshotFile, ...]:
    """Verify a code snapshot and return its files, without extracting them to disk."""
    content = (workspace / snapshot.path).read_bytes()
    if hashlib.sha256(content).hexdigest() != snapshot.sha256:
        raise ValueError("Code snapshot checksum mismatch")
    files: dict[str, SnapshotFile] = {}
    with tarfile.open(fileobj=io.BytesIO(content), mode="r:") as archive:
        for item in archive:
            payload = archive.extractfile(item) if item.isreg() else None
            if payload is None or item.name in files:
                raise ValueError("Invalid code snapshot entry")
            path = relative_path(item.name)
            files[path] = SnapshotFile(path, item.mode, payload.read())
    return tuple(files.values())
