"""Read and copy accepted outputs without importing the pipeline source."""

from __future__ import annotations

import io
import json
import re
import sqlite3
import subprocess
import sys
from contextlib import closing
from dataclasses import replace
from pathlib import Path

import pytest
from forge_state_fixture import Numbers, number, numbers, run_numbers, version_1_workspace
from pydantic import BaseModel

from mivern_forge import Workspace, cli_get
from mivern_forge.cli import main
from mivern_forge.completion import candidates
from mivern_forge.pipeline.artifacts import ArtifactDraft, ArtifactManifest, ArtifactRef
from mivern_forge.pipeline.operations import OperationRegistry, TaskContext
from mivern_forge.pipeline.runner import LocalRunner
from mivern_forge.pipeline.storage import FileArtifactStore, _copy_pinned

_SOURCE = r"""
from mivern_forge import DirectoryExport, FileExport
from mivern_forge.adapters.base import ModelExport, current_task_context

def report() -> dict[str, int]:
    return {"rows": 3, "columns": 2}

def string() -> str:
    return "one\ttwo\n\x1b[31mthree\x1b[0m\x07"

def object_value() -> dict[str, str]:
    return {"name": "café", "control": "\x9b"}

def numbers() -> list[int]:
    return [2, 2, 3]

def square(n: int) -> int:
    return n * n

def write() -> FileExport:
    path = current_task_context().workdir / "original.txt"
    path.write_text("one file")
    return FileExport(path)

def directory() -> DirectoryExport:
    root = current_task_context().workdir / "result"
    (root / "sub").mkdir(parents=True)
    (root / "sub/rows.txt").write_text("one folder")
    return DirectoryExport(root)

def model() -> ModelExport:
    return ModelExport(directory().path)
"""

_PIPELINE = """
apiVersion: mivern.forge/v1
kind: Pipeline
name: get-result
steps:
  report:
    operation: {python: "./steps.py:report"}
    cache: reuse
  string:
    operation: {python: "./steps.py:string"}
  object:
    operation: {python: "./steps.py:object_value"}
  numbers:
    operation: {python: "./steps.py:numbers"}
  square:
    replay_safe: true
    operation: {python: "./steps.py:square"}
    each: {n: "step://numbers/result"}
  file:
    operation: {python: "./steps.py:write"}
  directory:
    operation: {python: "./steps.py:directory"}
  train:
    operation: {python: "./steps.py:model"}
"""


@pytest.fixture
def saved(tmp_path: Path) -> Path:
    pipeline = tmp_path / "pipeline.yaml"
    source = tmp_path / "steps.py"
    pipeline.write_text(_PIPELINE)
    source.write_text(_SOURCE)
    workspace = tmp_path / "runs"
    command = ["run", str(pipeline), "--workspace", str(workspace), "--run-id"]
    assert main([*command, "first"]) == 0
    assert main([*command, "second"]) == 0
    source.unlink()
    pipeline.unlink()
    return workspace


def _get(workspace: Path, run: str, step: str, *options: str) -> list[str]:
    return ["get", run, step, "--workspace", str(workspace), *options]


def test_get_reads_json_in_a_fresh_process(saved: Path) -> None:
    process = subprocess.run(
        [sys.executable, "-m", "mivern_forge", *_get(saved, "second", "report")],
        cwd=saved.parent,
        capture_output=True,
        text=True,
        check=True,
        timeout=30,
    )
    assert process.stdout == '{"rows": 3, "columns": 2}\n'
    assert process.stderr == ""
    assert Workspace(saved).result("first", "report").value == {"rows": 3, "columns": 2}


def test_get_each(saved: Path, capsys: pytest.CaptureFixture[str]) -> None:
    workspace = Workspace(saved)
    assert workspace.result("first", "square").value == [4, 4, 9]
    assert workspace.result("first", "square", part=1).value == 4
    assert workspace.result("first", "square", part=2).value == 9
    capsys.readouterr()
    assert main(_get(saved, "first", "square", "--part", "1")) == 0
    assert capsys.readouterr().out == "4\n"
    destination = saved.parent / "squares.json"
    assert main(_get(saved, "first", "square", "--to", str(destination))) == 0
    assert json.loads(destination.read_bytes()) == [4, 4, 9]


@pytest.mark.parametrize(
    ("step", "filename", "content"),
    [
        ("file", "", "one file"),
        ("directory", "sub/rows.txt", "one folder"),
        ("train", "sub/rows.txt", "one folder"),
        ("report", "", '{"rows":3,"columns":2}'),
    ],
)
def test_get_copies_writable_payload(
    saved: Path, capsys: pytest.CaptureFixture[str], step: str, filename: str, content: str
) -> None:
    destination = saved.parent / "result"
    capsys.readouterr()
    assert main(_get(saved, "first", step, "--to", str(destination), "--json")) == 0
    artifact = Workspace(saved).result("first", step)
    assert json.loads(capsys.readouterr().out) == {
        "path": str(destination),
        "artifact_id": artifact.ref.artifact_id,
    }
    file = destination / filename if filename else destination
    assert file.read_text() == content
    assert file.stat().st_mode & 0o200
    file.write_text("changed")
    assert artifact.path.is_dir()


def test_get_rejects_unsafe_destination(saved: Path, capsys: pytest.CaptureFixture[str]) -> None:
    parent = saved.parent
    target = parent / "destination"
    target.symlink_to(parent / "absent")
    assert main(_get(saved, "first", "file", "--to", str(target))) == 1
    assert "already exists" in capsys.readouterr().err
    assert not (parent / "absent").exists()
    assert target.is_symlink()
    assert main(_get(saved, "first", "train", "--to", str(target / "model"))) == 1
    assert "parent" in capsys.readouterr().err
    assert main(_get(saved, "first", "train")) == 1
    assert "model" in (message := capsys.readouterr().err) and "--to" in message


def test_get_refuses_damaged_and_invalid_results(saved: Path) -> None:
    workspace = Workspace(saved)
    output = workspace.result("second", "report")
    output.path.joinpath("value.json").write_text("{}")
    with pytest.raises(ValueError, match="digest/size mismatch"):
        workspace.result("second", "report")

    with closing(sqlite3.connect(saved / "control.sqlite")) as db, db:
        db.execute(
            "UPDATE results SET invalid_at = 'now', invalid_reason = 'missing' "
            "WHERE result_id IN (SELECT result_id FROM tasks WHERE name = 'report')"
        )
    with pytest.raises(ValueError, match="invalid.*missing"):
        workspace.result("second", "report")


def test_get_displays_options_and_completed_parts(
    saved: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    capsys.readouterr()
    with pytest.raises(SystemExit) as help_exit:
        main(["--help"])
    assert help_exit.value.code == 0
    assert "get" in capsys.readouterr().out
    command = _get(saved, "first", "square")
    assert [item.value for item in candidates([*command, "--allow"])] == [
        "--allow-modal",
        "--allow-vast",
    ]
    assert [item.value for item in candidates([*command, "--part", ""])] == ["0", "2"]
    assert [item.kind for item in candidates([*command, "--to", ""])] == ["file"]


def test_get_preserves_a_destination_created_during_copy(
    saved: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    destination = saved.parent / "model"

    def create_destination(source: Path, target: Path, size: int) -> tuple[str, int]:
        destination.mkdir()
        return _copy_pinned(source, target, size)

    monkeypatch.setattr(cli_get, "_copy_pinned", create_destination)
    assert main(_get(saved, "first", "train", "--to", str(destination))) == 1
    assert "already exists" in capsys.readouterr().err
    assert list(destination.iterdir()) == []
    assert list(destination.parent.glob(".forge-get-*")) == []


def test_get_reads_an_application_owned_result_from_state_v1(tmp_path: Path) -> None:
    saved = version_1_workspace(tmp_path / "old")
    workspace = Workspace(saved)
    result = workspace.result("reused", "number")
    assert (result.path / "number.json").is_file()
    with pytest.raises(ValueError, match="application-owned artifact contract"):
        _ = result.value
    with pytest.raises(ValueError, match="no result.*interrupted"):
        workspace.result("interrupted", "b")
    destination = tmp_path / "number"
    assert main(_get(saved, "reused", "number", "--to", str(destination))) == 0
    assert json.loads((destination / "number.json").read_bytes()) == {"value": 1}


def test_get_selects_a_named_output(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    numbers_registry = Numbers().registry
    operation = numbers_registry.require("example.number@1")

    def execute(context: TaskContext, raw: BaseModel) -> dict[str, ArtifactDraft]:
        draft = operation.execute(context, raw)["number"]
        second = context.workdir / "another"
        second.mkdir()
        (second / "number.json").write_text('{"value": 9}')
        return {"number": draft, "another": draft}

    port = operation.outputs["number"]
    registry = OperationRegistry(numbers_registry.contracts)
    registry.register(
        replace(operation, outputs={"number": port, "another": port}, execute=execute)
    )
    workspace = tmp_path / "runs"
    workspace.mkdir()
    assert run_numbers(LocalRunner(workspace, registry), numbers(report=number(1)), "first") == (
        "succeeded"
    )
    target = str(tmp_path / "chosen")
    assert main(_get(workspace, "first", "report", "--to", target)) == 1
    assert re.search(r"\(another, number\).*--output NAME", capsys.readouterr().err)
    with pytest.raises(ValueError, match=r"\(another, number\).*with output"):
        Workspace(workspace).result("first", "report")
    assert main(_get(workspace, "first", "report", "--to", target, "--output", "another")) == 0
    assert json.loads((Path(target) / "number.json").read_text()) == {"value": 9}


class _TTY(io.TextIOWrapper):
    def isatty(self) -> bool:
        return True


@pytest.mark.parametrize("encoding", ["ascii", "utf-8"])
def test_get_prints_safe_terminal_text(
    saved: Path, monkeypatch: pytest.MonkeyPatch, encoding: str
) -> None:
    buffer = io.BytesIO()
    with (
        _TTY(buffer, encoding=encoding, write_through=True) as stream,
        monkeypatch.context() as env,
    ):
        env.setattr(sys, "stdout", stream)
        assert main(_get(saved, "first", "string")) == 0
        assert buffer.getvalue().decode(encoding) == "one\ttwo\nthree\n"
        if encoding == "utf-8":
            stream.seek(0)
            stream.truncate()
            assert main(_get(saved, "first", "object")) == 0
            rendered = buffer.getvalue().decode(encoding)
            assert "café" in rendered and "\x9b" not in rendered
            assert json.loads(rendered) == {"name": "café", "control": "\x9b"}


def test_get_checks_producer_of_a_verified_result(saved: Path) -> None:
    with closing(sqlite3.connect(saved / "control.sqlite")) as db, db:
        db.execute("UPDATE results SET task_key = ? WHERE step = 'report'", ("0" * 64,))
    with pytest.raises(ValueError, match="another producer"):
        Workspace(saved).result("first", "report")


def test_get_names_the_requested_part_in_errors(saved: Path) -> None:
    with closing(sqlite3.connect(saved / "control.sqlite")) as db, db:
        db.execute(
            "UPDATE results SET invalid_at = 'now', invalid_reason = 'missing' "
            "WHERE step = 'square:0'"
        )
    with pytest.raises(ValueError, match=r"part 1 of step 'square'.*invalid.*missing") as error:
        Workspace(saved).result("first", "square", part=1)
    assert "forge show" not in str(error.value)
    with pytest.raises(ValueError, match="square:1 is a part, not a step"):
        Workspace(saved).result("first", "square:1")


def test_get_rejects_bytes_changed_after_verification(
    saved: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    verify = FileArtifactStore.verify
    verified = []

    def count_verification(
        store: FileArtifactStore, ref: ArtifactRef
    ) -> tuple[Path, ArtifactManifest]:
        result = verify(store, ref)
        verified.append(ref)
        return result

    def change_payload(source: Path, target: Path, size: int) -> tuple[str, int]:
        source.chmod(0o644)
        source.write_bytes(b"x" * size)
        return _copy_pinned(source, target, size)

    monkeypatch.setattr(FileArtifactStore, "verify", count_verification)
    monkeypatch.setattr(cli_get, "_copy_pinned", change_payload)
    target = saved.parent / "copy.txt"
    assert main(_get(saved, "first", "file", "--to", str(target))) == 1
    assert "changed during the copy" in capsys.readouterr().err
    assert len(verified) == 1
    assert not target.exists()
    assert list(target.parent.glob(".forge-get-*")) == []


def test_get_publishes_through_path_rename(saved: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    destination = saved.parent / "exported"
    renamed: list[Path] = []
    rename = Path.rename

    def remember_rename(staged: Path, target: Path) -> Path:
        renamed.append(target)
        return rename(staged, target)

    monkeypatch.setattr(Path, "rename", remember_rename)
    assert main(_get(saved, "first", "directory", "--to", str(destination))) == 0
    assert renamed == [destination.resolve()]
    assert (destination / "sub/rows.txt").read_text() == "one folder"
