"""The local artifact store verifies publication and keeps attempts immutable."""

from pathlib import Path

import pytest
from forge_number_fixture import fixture_registry, unexpected_execution

from mivern_forge.pipeline.artifacts import ArtifactDraft
from mivern_forge.pipeline.storage import FileArtifactStore


def test_artifact_identity_is_distinct_from_task_and_payload(tmp_path: Path) -> None:
    registry = fixture_registry(unexpected_execution)
    store = FileArtifactStore(tmp_path / "store", registry.contracts)
    producer = registry.require("example.number@1").producer("3" * 64)
    source = tmp_path / "source"
    source.mkdir()
    (source / "number.json").write_text('{"value":1}', encoding="utf-8")
    draft = ArtifactDraft(
        kind="number", contract="example.number/v1", files={"number.json": "application/json"}
    )

    first = store.publish(draft, source, producer, (), "first", "number")
    replica = store.publish(draft, source, producer, (), "replica", "number")
    manifest = store.read(first)[1]
    assert first.identity() == replica.identity() and first.path != replica.path
    assert len({manifest.payloads[0].sha256, first.artifact_id, producer.task_key}) == 3
    with pytest.raises(FileExistsError):
        store.publish(draft, source, producer, (), "first", "number")
    assert store.read(first)[1] == manifest


@pytest.mark.parametrize("path", ["../escape", "/absolute", "a/../escape", "a//b", "a\\b"])
def test_artifact_draft_requires_normalized_relative_payload_paths(path: str) -> None:
    with pytest.raises(ValueError, match="normalized relative POSIX paths"):
        ArtifactDraft(kind="number", contract="example.number/v1", files={path: "application/json"})


def test_store_refuses_unknown_contract_before_writing_and_rejects_symlink(tmp_path: Path) -> None:
    registry = fixture_registry(unexpected_execution)
    store = FileArtifactStore(tmp_path / "store", registry.contracts)
    producer = registry.require("example.number@1").producer("3" * 64)
    source = tmp_path / "source"
    source.mkdir()
    outside = tmp_path / "outside.json"
    outside.write_text('{"value":1}', encoding="utf-8")
    (source / "number.json").symlink_to(outside)
    unknown = ArtifactDraft(
        kind="number", contract="example.number/v2", files={"number.json": "application/json"}
    )

    with pytest.raises(ValueError, match="Unsupported"):
        store.publish(unknown, source, producer, (), "first", "number")
    assert not store.root.exists()
    with pytest.raises(ValueError, match="Invalid artifact payload"):
        store.publish(
            unknown.model_copy(update={"contract": "example.number/v1"}),
            source,
            producer,
            (),
            "first",
            "number",
        )
    assert not list(store.root.rglob("artifact.json"))
