from __future__ import annotations

import os
import re
import shutil
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import BinaryIO

import pytest

from mivern_forge import ArtifactLimits, Compute, DirectoryExport, FileExport, Pipeline, Step
from mivern_forge.adapters import files
from mivern_forge.adapters.files import FilesAdapter
from mivern_forge.compute.profile import ModalProfile, VastProfile, VastStorage
from mivern_forge.config import load_pipeline
from mivern_forge.pipeline.planning import CompiledPlan
from mivern_forge.pipeline.runner import LocalRunner, PipelineCancelled
from mivern_forge.pipeline.state import PlanChanged
from mivern_forge.pipeline.storage import _ordinary_reader


def _run_plan(
    plan: CompiledPlan, runner: LocalRunner, check_cancelled: Callable[[], None] | None = None
) -> dict[str, object]:
    return runner._run_plan(
        plan,
        source=None,
        run_id="first",
        resume=False,
        expected_plan_key=plan.key,
        check_cancelled=check_cancelled,
        log=None,
        on_step_completed=None,
    )


def test_yaml_files_keys_and_reuse(tmp_path: Path) -> None:
    project = tmp_path / "project"
    project.mkdir()
    source = project / "data.txt"
    source.write_text("first")
    yaml = project / "pipeline.yaml"
    yaml.write_text(
        "apiVersion: mivern.forge/v1\nkind: Pipeline\nname: tracked\n"
        "adapters: {files: {type: files}}\nsteps:\n"
        "  raw: {operation: files.read, inputs: {path: data.txt}}\n"
        "  clean:\n    operation: {python: ./steps.py:clean}\n"
        "    inputs: {raw: step://raw/result}\n    cache: reuse\n"
    )
    (project / "steps.py").write_text(
        "from pathlib import Path\n\ndef clean(raw: Path) -> str:\n"
        "    return f'{raw.name} {raw.read_text()}'\n"
    )
    workspace = tmp_path / "workspace"
    pipeline = load_pipeline(yaml)
    plan = pipeline.plan(workspace)
    assert plan.steps[0].warnings == ()
    first = pipeline.run(workspace, run_id="first")
    assert first["clean"].value == "data.txt first"
    assert isinstance(export := first["raw"].value, FileExport)
    assert export.path != source and export.path.read_text() == "first"

    moved = tmp_path / "moved"
    shutil.copytree(project, moved)
    moved_source = moved / source.name
    os.utime(moved_source, (1, 1))
    moved_pipeline = load_pipeline(moved / yaml.name)
    assert moved_pipeline.plan(workspace).snapshot["steps"]["raw"] == plan.snapshot["steps"]["raw"]
    second = moved_pipeline.run(workspace, run_id="moved")
    assert second["raw"].ref == first["raw"].ref
    assert second["clean"].value == first["clean"].value

    moved_source.write_text("other")
    os.utime(moved_source, (1, 1))
    changed = moved_pipeline.run(workspace, run_id="changed")
    assert changed["clean"].value == "data.txt other"
    assert changed["raw"].ref != first["raw"].ref
    assert export.path.read_text() == "first"

    moved_source.rename(moved / "renamed.txt")
    (moved / yaml.name).write_text(yaml.read_text().replace("data.txt", "renamed.txt"))
    renamed = load_pipeline(moved / yaml.name).run(workspace, run_id="renamed")
    assert renamed["clean"].value == "renamed.txt other"


def describe_folder(root: Path) -> dict[str, str]:
    return {
        path.relative_to(root).as_posix(): path.read_text() for path in sorted(root.rglob("*.txt"))
    }


def test_python_folder_reaches_local_compute_and_counts_relative_names(tmp_path: Path) -> None:
    source = tmp_path / "folder"
    nested = source / "nested"
    nested.mkdir(parents=True)
    (source / "a.txt").write_text("one")
    (nested / "b.txt").write_text("two")
    raw = Step("raw", FilesAdapter().read_folder, inputs={"path": "folder"}, compute=Compute())
    consume = Step("consume", describe_folder, inputs={"root": raw.output}, compute=Compute())
    pipeline = Pipeline("folders", [raw, consume], base_dir=tmp_path)
    workspace = tmp_path / "workspace"
    first = pipeline.run(workspace)
    assert first[consume].value == {"a.txt": "one", "nested/b.txt": "two"}
    assert isinstance(first[raw].value, DirectoryExport)
    assert pipeline.run(workspace, run_id="unchanged")[raw].ref == first[raw].ref
    moved = tmp_path / "moved"
    shutil.copytree(source, moved / source.name)
    moved_pipeline = Pipeline("folders", [raw, consume], base_dir=moved)
    assert moved_pipeline.run(workspace, run_id="moved")[raw].ref == first[raw].ref
    (nested / "b.txt").rename(nested / "c.txt")
    second = pipeline.run(workspace)
    assert second[consume].value == {"a.txt": "one", "nested/c.txt": "two"}
    assert first[raw].ref != second[raw].ref


@pytest.mark.parametrize("compute", [None, Compute()])
@pytest.mark.parametrize("change", ["file", "folder", "folder-symlink"])
def test_source_changed_after_planning_fails_before_publication(
    tmp_path: Path, compute: Compute | None, change: str
) -> None:
    folder = change != "file"
    root = tmp_path / "folder"
    root.mkdir()
    source = root / "source.txt"
    source.write_text("one")
    adapter = FilesAdapter()
    raw = Step(
        "raw",
        adapter.read_folder if folder else adapter.read,
        inputs={"path": (root if folder else source).relative_to(tmp_path).as_posix()},
        compute=compute,
    )
    pipeline = Pipeline("file", [raw], base_dir=tmp_path)
    workspace = tmp_path / "workspace"
    plan, runner = pipeline._compile_local_plan(workspace)
    message = "changed after planning"
    if change == "folder-symlink":
        root.rename(root.with_name("original"))
        root.symlink_to(root)
        message += ".*cannot be a symlink"
    else:
        source.write_text("two")
    with pytest.raises(ValueError, match=message):
        _run_plan(plan, runner)
    assert not list(workspace.rglob("artifact.json"))


def test_each_with_tracked_files_names_what_works(tmp_path: Path) -> None:
    raw = Step("raw", FilesAdapter().read, each={"path": ["a.txt", "b.txt"]})
    with pytest.raises(ValueError, match="Write one step for each value, or do the work"):
        Pipeline("file", [raw], base_dir=tmp_path).plan()


def test_cancellation_during_copy_leaves_a_cancelled_attempt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = tmp_path / "source.txt"
    source.write_bytes(b"x" * (2 * 1024**2))
    raw = Step("raw", FilesAdapter().read, inputs={"path": source.name})
    pipeline = Pipeline("file", [raw], base_dir=tmp_path)
    plan, runner = pipeline._compile_local_plan(tmp_path / "workspace")
    chunks: list[int] = []

    @contextmanager
    def observe_reads(path: Path) -> Iterator[BinaryIO]:
        with _ordinary_reader(path) as stream:
            read = stream.read

            def observe(size: int = -1) -> bytes:
                chunk = read(size)
                chunks.append(len(chunk))
                return chunk

            monkeypatch.setattr(stream, "read", observe)
            yield stream

    def cancel_after_first_read() -> None:
        if chunks:
            raise PipelineCancelled("Stop copying input")

    monkeypatch.setattr(files, "_ordinary_reader", observe_reads)
    assert _run_plan(plan, runner, cancel_after_first_read)["status"] == "cancelled"
    assert chunks == [1024**2]
    assert not list(runner.store.root.rglob("artifact.json"))
    with runner.state.connection() as db:
        attempt = db.execute("SELECT status, error FROM attempts").fetchone()
        assert tuple(attempt) == ("cancelled", "Stop copying input")

    source.write_bytes(b"changed")
    with pytest.raises(PlanChanged, match="new run ID"):
        pipeline.run(runner.workspace, run_id="first", resume=True)
    with pytest.raises(PlanChanged, match="new run ID"):
        pipeline.retry(raw, runner.workspace, run_id="first", confirmed=True)


def test_large_file_uses_step_limits_and_reads_source_once_per_phase(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = tmp_path / "source.txt"
    source.write_bytes(b"x" * (1024**2 + 1))
    reads: list[Path] = []

    @contextmanager
    def count_reads(path: Path) -> Iterator[BinaryIO]:
        reads.append(path)
        with _ordinary_reader(path) as stream:
            yield stream

    monkeypatch.setattr(files, "_ordinary_reader", count_reads)
    raw = Step(
        "raw", FilesAdapter().read, inputs={"path": source.name}, limits=ArtifactLimits(max_bytes=1)
    )
    pipeline = Pipeline("file", [raw], base_dir=tmp_path)
    with pytest.raises(ValueError, match=rf"raw.*{re.escape(str(source))}.*limits\.max_bytes"):
        pipeline.plan(tmp_path / "workspace")
    assert reads == []
    raw.limits = ArtifactLimits(max_bytes=source.stat().st_size)
    result = pipeline.run(tmp_path / "workspace")
    assert isinstance(export := result[raw].value, FileExport)
    assert export.path.read_bytes() == source.read_bytes()
    assert reads == [source, source]
    raw.limits = ArtifactLimits(max_bytes=1)
    with pytest.raises(ValueError, match=r"limits\.max_bytes.*ArtifactLimits\(max_bytes="):
        pipeline.run(tmp_path / "workspace", run_id="lowered")
    assert reads == [source, source]


@pytest.mark.parametrize(
    ("entry", "message"),
    [
        ("empty", "is empty"),
        ("symlink", "requires ordinary files without symlinks"),
        ("fifo", "requires ordinary files without symlinks"),
        ("backslash", "an artifact cannot have a backslash in a file name"),
        ("oversized", "exceeds 4096 files or 1 bytes"),
    ],
)
def test_folder_uses_directory_export_validation(tmp_path: Path, entry: str, message: str) -> None:
    folder = tmp_path / "folder"
    folder.mkdir()
    if entry == "symlink":
        (folder / "link").symlink_to(tmp_path / "other")
    elif entry == "fifo":
        os.mkfifo(folder / "pipe")
    elif entry == "backslash":
        (folder / "back\\slash").touch()
    elif entry == "oversized":
        (folder / "big.txt").write_text("big")
    with pytest.raises(ValueError, match=rf"{re.escape(str(folder))}.*{message}"):
        FilesAdapter().bind(
            "read_folder", {"path": folder.name}, tmp_path, limits=ArtifactLimits(max_bytes=1)
        )


@pytest.mark.parametrize("folder", [False, True], ids=["file", "folder"])
@pytest.mark.parametrize("problem", ["missing", "wrong-type", "symlink"])
def test_bad_input_names_the_path_and_step(tmp_path: Path, folder: bool, problem: str) -> None:
    source = tmp_path / "input"
    message = "was not found"
    if problem == "wrong-type":
        if folder:
            source.touch()
            message = "must be a folder"
        else:
            source.mkdir()
            message = "must be an ordinary file"
    elif problem == "symlink":
        source.symlink_to(tmp_path / "other")
        message = "cannot be a symlink. Pass the resolved path"
    adapter = FilesAdapter()
    raw = Step("raw", adapter.read_folder if folder else adapter.read, inputs={"path": source.name})
    pipeline = Pipeline("file", [raw], base_dir=tmp_path)
    with pytest.raises(ValueError, match=rf"raw.*{re.escape(str(source))}.*{message}") as error:
        pipeline.plan(tmp_path / "workspace")
    assert "export" not in str(error.value).lower()


def test_folder_containing_workspace_is_refused(tmp_path: Path) -> None:
    (tmp_path / "input.txt").write_text("source")
    raw = Step("raw", FilesAdapter().read_folder, inputs={"path": "."})
    pipeline = Pipeline("folders", [raw], base_dir=tmp_path)
    workspace = tmp_path / ".forge"
    with pytest.raises(
        ValueError, match=r"contains the workspace.*--workspace.*workspace in Python"
    ):
        pipeline.run(workspace)
    assert not list(workspace.rglob("artifact.json"))


def test_remote_consumers_plan_offline(tmp_path: Path) -> None:
    source = tmp_path / "folder"
    source.mkdir()
    (source / "a.txt").write_text("one")
    raw = Step("raw", FilesAdapter().read_folder, inputs={"path": source.name})
    consume = Step(
        "consume",
        describe_folder,
        inputs={"root": raw.output},
        compute=Compute(gpus=1, device_type="h100", max_duration="30m"),
    )
    pipeline = Pipeline("folders", [raw, consume], base_dir=tmp_path)
    image = "registry.example/worker@sha256:" + "a" * 64
    profiles = (
        ModalProfile(provider="modal", volume="test-files", image=image),
        VastProfile(
            provider="vast",
            image=image,
            max_price_per_hour=1.0,
            max_price_per_gb=0.1,
            storage=VastStorage(kind="r2", account="a" * 32, bucket="test-files", root="ci"),
        ),
    )
    for profile in profiles:
        plan = pipeline.plan(tmp_path / "workspace", profile=profile)
        raw_step, consumer = plan.steps
        assert raw_step.compute is None
        assert consumer.compute is not None and consumer.compute.target == profile.provider
        assert consumer.spec.inputs == {"root": "step://raw/result"}
