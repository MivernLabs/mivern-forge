"""File and directory outputs keep every artifact guarantee and accept raised limits."""

from __future__ import annotations

import os
import tracemalloc
from collections.abc import Callable
from pathlib import Path
from typing import BinaryIO

import pytest
from forge_number_fixture import fixture_registry, unexpected_execution
from pydantic import ValidationError

from mivern_forge import ArtifactLimits, DirectoryExport, FileExport, Pipeline, Step
from mivern_forge.adapters.base import ModelExport, current_task_context
from mivern_forge.config import load_pipeline, load_pipeline_document
from mivern_forge.pipeline.authoring import ArtifactValue, PipelineResult
from mivern_forge.pipeline.values import ValueKind, dump_value

MIB = 1024**2
LEAKED: list[BinaryIO] = []


def write_rows(count: int = 3) -> FileExport:
    path = current_task_context().workdir / "rows.jsonl"
    path.write_text("".join(f'{{"row":{index}}}\n' for index in range(count)), encoding="utf-8")
    return FileExport(path)


def split_rows(rows: Path) -> DirectoryExport:
    root = current_task_context().workdir / "shards"
    (root / "nested").mkdir(parents=True)
    lines = rows.read_text(encoding="utf-8").splitlines(keepends=True)
    (root / "first.jsonl").write_text(lines[0], encoding="utf-8")
    (root / "nested/rest.jsonl").write_text("".join(lines[1:]), encoding="utf-8")
    (root / "empty.txt").touch()
    return DirectoryExport(root)


def summarize(rows: FileExport, shards: Path) -> dict[str, object]:
    return {
        "name": rows.path.name,
        "bytes": rows.path.stat().st_size,
        "shards": sorted(p.relative_to(shards).as_posix() for p in shards.rglob("*.jsonl")),
    }


def write_model(count: int = 3) -> ModelExport:
    root = current_task_context().workdir / "model"
    root.mkdir()
    for index in range(count):
        (root / f"{index}.bin").write_bytes(b"x")
    return ModelExport(root)


def write_large(size: int) -> FileExport:
    path = current_task_context().workdir / "large.bin"
    with path.open("wb") as output:
        for _ in range(size // MIB):
            output.write(b"\x5a" * MIB)
        output.write(b"tail")
    return FileExport(path)


def leak_writer() -> FileExport:
    path = current_task_context().workdir / "leaked.bin"
    stream = path.open("wb")
    stream.write(b"committed")
    stream.flush()
    LEAKED.append(stream)
    return FileExport(path)


def file_named_result() -> FileExport:
    path = current_task_context().workdir / "result"
    path.write_bytes(b"value")
    return FileExport(path)


def file_inside_result() -> FileExport:
    path = current_task_context().workdir / "result" / "value.bin"
    path.parent.mkdir()
    path.write_bytes(b"value")
    return FileExport(path)


def optional_file() -> FileExport | None:
    return None


def several_files() -> dict[str, list[DirectoryExport]]:
    return {}


def number() -> int:
    return 1


def workflow() -> Pipeline:
    rows = Step("rows", write_rows, cache="reuse", replay_safe=True)
    shards = Step("shards", split_rows, {"rows": rows.output}, cache="reuse", replay_safe=True)
    summary = Step("summary", summarize, {"rows": rows.output, "shards": shards.output})
    return Pipeline("files", [rows, shards, summary])


def artifact(result: PipelineResult, step: str) -> ArtifactValue:
    value = result[step].outputs["result"]
    assert isinstance(value, ArtifactValue)
    return value


def committed(workspace: Path) -> list[Path]:
    return list(workspace.glob("artifacts/attempts/*/result/artifact.json"))


def test_file_and_directory_commit_feed_a_consumer_and_reuse(tmp_path: Path) -> None:
    first = workflow().run(tmp_path, run_id="first")
    assert first["summary"].value == {
        "name": "rows.jsonl",
        "bytes": 30,
        "shards": ["first.jsonl", "nested/rest.jsonl"],
    }
    rows, shards = artifact(first, "rows"), artifact(first, "shards")
    assert (rows.ref.kind, rows.ref.contract) == ("file", "mivern.forge.file/v1")
    assert (shards.ref.kind, shards.ref.contract) == ("directory", "mivern.forge.directory/v1")
    assert rows.value == FileExport(rows.path / "rows.jsonl")
    assert shards.value == DirectoryExport(shards.path)
    _, manifest = shards.store.read(shards.ref)
    assert [(item.path, item.size_bytes) for item in manifest.payloads] == [
        ("empty.txt", 0),
        ("first.jsonl", 10),
        ("nested/rest.jsonl", 20),
    ]
    assert [item.artifact_id for item in manifest.lineage] == [rows.ref.artifact_id]

    second = workflow().run(tmp_path, run_id="second")
    assert (second["rows"].ref, second["shards"].ref) == (rows.ref, shards.ref)


@pytest.mark.parametrize(
    ("step", "name"), [("rows", "rows.jsonl"), ("shards", "nested/rest.jsonl")]
)
def test_one_corrupt_byte_is_refused_and_recomputed(tmp_path: Path, step: str, name: str) -> None:
    first = workflow().run(tmp_path, run_id="first")
    original = first[step].ref
    target = first[step].path / name
    content = target.read_bytes()
    target.chmod(0o644)
    target.write_bytes(content[:-2] + b"!" + content[-1:])
    with pytest.raises(ValueError, match="digest/size mismatch"):
        _ = first[step].value

    second = workflow().run(tmp_path, run_id="second")
    assert second[step].ref.path != original.path
    assert (second[step].path / name).read_bytes() == content


@pytest.mark.parametrize("step", ["rows", "shards"])
@pytest.mark.parametrize("change", ["file", "directory", "symlink"])
def test_unlisted_payload_entries_are_refused(tmp_path: Path, step: str, change: str) -> None:
    result = workflow().run(tmp_path)
    extra = result[step].path / "extra"
    if change == "file":
        extra.write_bytes(b"")
    elif change == "directory":
        extra.mkdir()
    else:
        extra.symlink_to(tmp_path)
    with pytest.raises(ValueError, match="exactly one top-level|complete directory"):
        _ = result[step].path


@pytest.mark.parametrize("operation", [file_named_result, file_inside_result])
def test_file_may_already_use_the_output_name(
    tmp_path: Path, operation: Callable[[], FileExport]
) -> None:
    value = Pipeline("name", [Step("name", operation)]).run(tmp_path)["name"].value
    assert isinstance(value, FileExport)
    assert value.path.read_bytes() == b"value"


def directory_inside_result() -> DirectoryExport:
    root = current_task_context().workdir / "result"
    (root / "tree").mkdir(parents=True)
    (root / "scratch").write_bytes(b"scratch")
    (root / "tree/value.bin").write_bytes(b"value")
    return DirectoryExport(root / "tree")


def file_beside_result() -> FileExport:
    workdir = current_task_context().workdir
    (workdir / "result").mkdir()
    (workdir / "result/scratch").write_bytes(b"scratch")
    (workdir / "value.bin").write_bytes(b"value")
    return FileExport(workdir / "value.bin")


@pytest.mark.parametrize("operation", [directory_inside_result, file_beside_result])
def test_a_step_may_use_the_output_name_for_scratch(
    tmp_path: Path, operation: Callable[..., object]
) -> None:
    result = Pipeline("scratch", [Step("output", operation)]).run(tmp_path)
    root = artifact(result, "output").path
    assert [path.name for path in root.iterdir()] == ["value.bin"]
    assert (root / "value.bin").read_bytes() == b"value"


def _link_result(target: str) -> Path:
    workdir = current_task_context().workdir
    (workdir / "result").symlink_to(target, target_is_directory=True)
    return workdir


def file_with_scratch_link(target: str) -> FileExport:
    workdir = _link_result(target)
    (workdir / "export").mkdir()
    (workdir / "export/value.bin").write_bytes(b"value")
    return FileExport(workdir / "export/value.bin")


def directory_with_scratch_link(target: str) -> DirectoryExport:
    return DirectoryExport(file_with_scratch_link(target).path.parent)


@pytest.mark.parametrize("target", ["result", ".", "export", "gone"])
@pytest.mark.parametrize("operation", [file_with_scratch_link, directory_with_scratch_link])
def test_a_scratch_symlink_may_use_the_output_name(
    tmp_path: Path, operation: Callable[..., object], target: str
) -> None:
    result = Pipeline("scratch", [Step("output", operation, inputs={"target": target})]).run(
        tmp_path
    )
    root = artifact(result, "output").path
    assert not root.is_symlink()
    assert [path.name for path in root.iterdir()] == ["value.bin"]


def overwrite(value: Path) -> int:
    target = value if value.is_file() else next(p for p in value.rglob("*") if p.is_file())
    return target.write_bytes(b"changed")


@pytest.mark.skipif(os.geteuid() == 0, reason="Root ignores file permissions")
@pytest.mark.parametrize("operation", [file_beside_result, directory_inside_result])
def test_a_consumer_cannot_overwrite_a_stored_input(
    tmp_path: Path, operation: Callable[..., object]
) -> None:
    source = Step("source", operation, cache="reuse")
    consumer = Step("consumer", overwrite, {"value": source.output})
    with pytest.raises(PermissionError):
        Pipeline("overwrite", [source, consumer]).run(tmp_path, run_id="first")
    result = Pipeline("source", [source]).run(tmp_path, run_id="second")
    assert (artifact(result, "source").path / "value.bin").read_bytes() == b"value"


def test_a_payload_directory_replaced_by_a_symlink_is_refused(tmp_path: Path) -> None:
    result = Pipeline("rows", [Step("rows", write_rows)]).run(tmp_path / "workspace")
    payload = artifact(result, "rows").path
    payload.rename(tmp_path / "outside")
    payload.symlink_to(tmp_path / "outside")
    with pytest.raises(ValueError, match="payload directory is a symlink"):
        artifact(result, "rows").path  # noqa: B018 - reading the property verifies the artifact


def test_a_stored_model_may_hold_empty_directories(tmp_path: Path) -> None:
    result = Pipeline("model", [Step("model", write_model)]).run(tmp_path)
    (artifact(result, "model").path / "empty/nested").mkdir(parents=True)
    assert artifact(result, "model").path.is_dir()


def test_descriptor_kept_open_by_a_step_cannot_change_the_artifact(tmp_path: Path) -> None:
    result = Pipeline("leak", [Step("leak", leak_writer)]).run(tmp_path)
    with LEAKED.pop() as stream:
        stream.write(b" and changed later")
    value = result["leak"].value
    assert isinstance(value, FileExport)
    assert value.path.read_bytes() == b"committed"


def test_large_file_is_streamed(tmp_path: Path) -> None:
    size = 32 * MIB
    # Outside a Git repository. The code snapshot of this one needs about 8 MiB.
    step = Step("large", write_large, {"size": size})
    pipeline = Pipeline("large", [step], base_dir=tmp_path)
    pipeline.plan(tmp_path)  # Load lazy imports before measuring.
    tracemalloc.start()
    try:
        result = pipeline.run(tmp_path)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert (result["large"].path / "large.bin").stat().st_size == size + 4
    assert peak < 8 * MIB


def test_default_refuses_and_raised_limit_resumes_the_same_run(tmp_path: Path) -> None:
    def pipeline(limits: ArtifactLimits) -> Pipeline:
        step = Step("rows", write_rows, cache="reuse", replay_safe=True, limits=limits)
        return Pipeline("limits", [step])

    small, raised = (pipeline(ArtifactLimits(max_bytes=size)) for size in (29, 30))
    assert small.plan(tmp_path).key == raised.plan(tmp_path).key
    with pytest.raises(ValueError, match="File export exceeds 29 bytes"):
        small.run(tmp_path, run_id="run")
    assert committed(tmp_path) == []
    result = raised.run(tmp_path, run_id="run", resume=True)
    assert result.status == "succeeded"
    # A limit guards publication, so lowering it leaves a verified result reusable.
    assert small.run(tmp_path, run_id="again")["rows"].ref == result["rows"].ref


@pytest.mark.parametrize("operation", [write_model, split_rows])
def test_file_count_limit_applies_to_directories_and_models(
    tmp_path: Path, operation: Callable[..., object]
) -> None:
    def pipeline(limits: ArtifactLimits) -> Pipeline:
        rows = Step("rows", write_rows)
        inputs = {"rows": rows.output} if operation is split_rows else {}
        return Pipeline("count", [rows, Step("tree", operation, inputs, limits=limits)])

    with pytest.raises(ValueError, match="exceeds 2 files or"):
        pipeline(ArtifactLimits(max_files=2)).run(tmp_path, run_id="small")
    assert pipeline(ArtifactLimits(max_files=3)).run(tmp_path, run_id="raised")["tree"].path


@pytest.mark.parametrize(
    ("kind", "export"),
    [("file", FileExport), ("directory", DirectoryExport), ("model", ModelExport)],
)
def test_default_byte_limit_is_512_mib(
    tmp_path: Path, kind: ValueKind, export: Callable[[Path], object]
) -> None:
    assert ArtifactLimits() == ArtifactLimits(max_bytes=512 * MIB, max_files=4096)
    root = tmp_path / "tree"
    root.mkdir()
    payload = root / "large.bin"
    payload.touch()
    os.truncate(payload, 512 * MIB + 1)  # Sparse, so the test writes no data.
    value = export(payload if kind == "file" else root)
    with pytest.raises(ValueError, match="exceeds .*536870912 bytes"):
        dump_value(value, kind, tmp_path / "result", tmp_path)
    raised = ArtifactLimits(max_bytes=512 * MIB + 1)
    draft = dump_value(value, kind, tmp_path / "result", tmp_path, raised)
    assert list(draft.files) == ["large.bin"]


def test_entry_limit_counts_empty_directories(tmp_path: Path) -> None:
    root = tmp_path / "tree"
    root.mkdir()
    for index in range(5):
        (root / str(index)).mkdir()
    with pytest.raises(ValueError, match="exceeds 4 filesystem entries"):
        dump_value(
            DirectoryExport(root),
            "directory",
            tmp_path / "x",
            tmp_path,
            ArtifactLimits(max_files=2),
        )


@pytest.mark.parametrize("problem", ["outside", "escape", "symlink", "wrong-type", "missing"])
@pytest.mark.parametrize("kind", ["file", "directory"])
def test_exports_must_be_private_and_ordinary(
    tmp_path: Path, kind: ValueKind, problem: str
) -> None:
    workdir, outside = tmp_path / "work", tmp_path / "outside"
    workdir.mkdir()
    (outside / "tree").mkdir(parents=True)
    (outside / "tree/file").write_bytes(b"x")
    (outside / "file").write_bytes(b"x")
    name = "file" if kind == "file" else "tree"
    source = outside / name
    if problem == "escape":
        source = workdir / ".." / "outside" / name
    elif problem == "symlink":
        source = workdir / "link"
        source.symlink_to(outside / name)
    elif problem == "wrong-type":
        source = workdir / "other"
        source.mkdir() if kind == "file" else source.touch()
    elif problem == "missing":
        source = workdir / "missing"
    value = FileExport(source) if kind == "file" else DirectoryExport(source)
    with pytest.raises(ValueError, match="private"):
        dump_value(value, kind, workdir / "result", workdir)
    assert not (workdir / "result").exists()


@pytest.mark.parametrize("problem", ["workdir", "empty", "symlink", "fifo"])
def test_directory_contents_must_be_ordinary_files(tmp_path: Path, problem: str) -> None:
    root = tmp_path if problem == "workdir" else tmp_path / "tree"
    root.mkdir(exist_ok=True)
    if problem != "empty":
        (root / "file").write_bytes(b"x")
    if problem == "symlink":
        (root / "link").symlink_to(tmp_path)
    elif problem == "fifo":
        os.mkfifo(root / "pipe")
    message = {"workdir": "private directory", "empty": "is empty"}.get(problem, "ordinary files")
    with pytest.raises(ValueError, match=message):
        dump_value(DirectoryExport(root), "directory", tmp_path / "result", tmp_path)


@pytest.mark.parametrize("operation", [optional_file, several_files])
def test_nested_export_annotations_fail_at_planning(
    tmp_path: Path, operation: Callable[..., object]
) -> None:
    with pytest.raises(ValueError, match="whole return annotation"):
        Pipeline("nested", [Step("nested", operation)]).plan(tmp_path)


def test_limits_are_validated_before_execution(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="Use limits with file, directory, model or table outputs"):
        Pipeline("json", [Step("json", number, limits=ArtifactLimits())]).plan(tmp_path)
    registry = fixture_registry(unexpected_execution)
    step = Step("registered", registry.require("example.number@1"), params={"value": 7})
    step.limits = ArtifactLimits()
    with pytest.raises(ValueError, match="only to callable steps"):
        Pipeline("registered", [step], registry=registry).plan(tmp_path)
    invalid = Step("file", file_beside_result)
    invalid.limits = 5  # type: ignore[assignment]  # A caller's mistake.
    with pytest.raises(ValueError, match="must be an ArtifactLimits value"):
        Pipeline("invalid", [invalid]).to_document()
    for field in ("max_bytes", "max_files"):
        for value in (0, -1, True, 1.5, "1"):
            with pytest.raises(ValidationError):
                ArtifactLimits.model_validate({field: value})


YAML_STEPS = """
from pathlib import Path
from mivern_forge import FileExport
from mivern_forge.adapters.base import current_task_context

def write() -> FileExport:
    path = current_task_context().workdir / "data.txt"
    path.write_text("four")
    return FileExport(path)

def read(data: Path) -> str:
    return data.read_text()
"""
YAML_PIPELINE = """
apiVersion: mivern.forge/v1
kind: Pipeline
name: yaml-files
steps:
  write:
    operation: {python: ./steps.py:write}
    limits: {max_bytes: 3}
  read:
    operation: {python: ./steps.py:read}
    inputs: {data: step://write/result}
"""


def test_yaml_limits_and_declaration_round_trip(tmp_path: Path) -> None:
    (tmp_path / "steps.py").write_text(YAML_STEPS, encoding="utf-8")
    config = tmp_path / "pipeline.yaml"
    config.write_text(YAML_PIPELINE, encoding="utf-8")
    refused = load_pipeline(config)
    with pytest.raises(ValueError, match="exceeds 3 bytes"):
        refused.run(tmp_path / "small")

    config.write_text(YAML_PIPELINE.replace("max_bytes: 3", "max_bytes: 4"), encoding="utf-8")
    raised = load_pipeline(config)
    assert raised.run(tmp_path / "raised")["read"].value == "four"
    assert raised.plan(tmp_path / "a").key == refused.plan(tmp_path / "a").key

    exported = Pipeline("yaml-files", raised.steps, base_dir=tmp_path).to_document()
    restored = load_pipeline_document(exported, base_dir=tmp_path)
    assert restored.steps[0].limits == ArtifactLimits(max_bytes=4)
    assert raised.to_document() == raised.document
    # A document without limits must keep the digest that names hosted Modal runs.
    for document in (exported, raised.document):
        assert document is not None
        steps = document["steps"]
        assert isinstance(steps, dict) and isinstance(steps["read"], dict)
        assert "limits" not in steps["read"]
