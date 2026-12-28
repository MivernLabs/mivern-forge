from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from mivern_forge import ArtifactLimits, Pipeline, Step, Workspace
from mivern_forge.adapters.base import current_task_context
from mivern_forge.cli import main
from mivern_forge.datasets import DatasetInput, TableExport
from mivern_forge.datasets.table import (
    TABLE_CONTRACT,
    dump_table,
    open_table,
    validate_table,
)
from mivern_forge.pipeline.artifacts import ContractRegistry, Producer, canonical_bytes
from mivern_forge.pipeline.state import StateStore
from mivern_forge.pipeline.storage import FileArtifactStore
from mivern_forge.release import verify_bundle_payload


def _export(root: Path, *, rows: int = 5, shards: int = 2) -> tuple[Path, Path]:
    work = root.resolve() / "work"
    source = work / "shards"
    source.mkdir(parents=True)
    for index in range(shards):
        numbers = list(range(index * rows, (index + 1) * rows))
        table = pa.table({"id": numbers, "query": [f"q{number}" for number in numbers]})
        pq.write_table(table, source / f"{index:04d}.parquet", row_group_size=2)
    return work, source


def _producer() -> Producer:
    return Producer(
        operation="test.table@1",
        code_sha256="1" * 64,
        environment_sha256="2" * 64,
        task_key="3" * 64,
    )


def test_real_sharded_scan_is_ordered_batched_and_store_verified(tmp_path: Path) -> None:
    work, source = _export(tmp_path)
    destination = work / "dataset"
    draft = dump_table(TableExport(source), destination, work)
    registry = ContractRegistry()
    registry.register(TABLE_CONTRACT, validate_table)
    store = FileArtifactStore(tmp_path / "store", registry)
    ref = store.publish(draft, destination, _producer(), (), "attempt", "dataset")
    payload, manifest = store.read(ref)
    assert len(manifest.payloads) == 3
    dataset = open_table(payload)
    assert dataset.describe().rows == 10
    assert dataset.describe().shards == 2
    assert dataset.describe().columns == {"id": "int64", "query": "string"}
    batches = list(dataset.scan(columns=["id"], batch_size=3))
    assert all(batch.num_rows <= 3 for batch in batches)
    assert [value for batch in batches for value in batch.column(0).to_pylist()] == list(range(10))
    assert dataset.to_pandas()["id"].tolist() == list(range(10))
    (payload / "0000.parquet").write_bytes(b"corrupt")
    with pytest.raises(ValueError, match="digest/size"):
        store.read(ref)


def test_field_view_preserves_source_and_is_lazy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    work, source = _export(tmp_path)
    destination = work / "dataset"
    dump_table(TableExport(source), destination, work)
    dataset = open_table(destination)

    def no_pandas(*args: object, **kwargs: object) -> None:
        raise AssertionError("A lazy view must not materialize a DataFrame")

    monkeypatch.setattr(pd, "read_parquet", no_pandas)
    selected = dataset.select({"question": "query"})
    assert dataset.describe().columns == {"id": "int64", "query": "string"}
    assert selected.describe().columns == {"question": "string"}
    assert list(selected.scan(batch_size=2))[0].schema.names == ["question"]
    assert selected.to_pandas()["question"].tolist() == [f"q{index}" for index in range(10)]
    assert selected.select({"query": "question"}).describe().columns == {"query": "string"}


@pytest.mark.parametrize("bound", [{"max_rows": 9}, {"max_bytes": 1}])
def test_to_pandas_enforces_explicit_materialization_bounds(
    tmp_path: Path, bound: dict[str, int]
) -> None:
    work, source = _export(tmp_path)
    dump_table(TableExport(source), work / "dataset", work)
    with pytest.raises(ValueError, match="allowance"):
        open_table(work / "dataset").to_pandas(**bound)


def test_zero_row_table_preserves_typed_columns(tmp_path: Path) -> None:
    work = tmp_path.resolve() / "work"
    source = work / "shards"
    source.mkdir(parents=True)
    pq.write_table(pa.table({"query": pa.array([], type=pa.string())}), source / "empty.parquet")
    draft = dump_table(TableExport(source), work / "dataset", work)
    assert draft.metadata["rows"] == 0
    dataset = open_table(work / "dataset")
    assert dataset.describe().rows == 0
    assert dataset.to_pandas().columns.tolist() == ["query"]
    assert dataset.to_pandas().empty


def test_empty_export_needs_an_explicit_typed_empty_shard(tmp_path: Path) -> None:
    work = tmp_path.resolve() / "work"
    source = work / "shards"
    source.mkdir(parents=True)
    with pytest.raises(ValueError, match="at least one"):
        dump_table(TableExport(source), work / "dataset", work)


def test_schema_mismatch_fails_before_moving_export(tmp_path: Path) -> None:
    work, source = _export(tmp_path, shards=1)
    pq.write_table(pa.table({"id": ["text"], "query": ["q"]}), source / "second.parquet")
    with pytest.raises(ValueError, match="identical schemas"):
        dump_table(TableExport(source), work / "dataset", work)
    assert source.is_dir()
    assert not (work / "dataset").exists()


@pytest.mark.parametrize("damage", ["missing", "rows", "schema", "extra", "truncated", "duplicate"])
def test_table_rejects_missing_or_malformed_metadata(tmp_path: Path, damage: str) -> None:
    work, source = _export(tmp_path)
    root = work / "dataset"
    dump_table(TableExport(source), root, work)
    descriptor_path = root / "table.json"
    descriptor = json.loads(descriptor_path.read_bytes())
    if damage == "missing":
        descriptor_path.unlink()
    elif damage == "rows":
        descriptor["rows"] += 1
        descriptor_path.write_bytes(canonical_bytes(descriptor))
    elif damage == "schema":
        descriptor["schema_base64"] = "invalid"
        descriptor_path.write_bytes(canonical_bytes(descriptor))
    elif damage == "extra":
        pq.write_table(pa.table({"extra": [1]}), root / "extra.parquet")
    elif damage == "truncated":
        descriptor_path.write_bytes(b"{")
    else:
        descriptor_path.write_bytes(b'{"format":"wrong",' + descriptor_path.read_bytes()[1:])
    with pytest.raises(ValueError):
        open_table(root)


@pytest.mark.parametrize("kind", ["shard", "directory", "root"])
def test_exports_reject_symlinks(tmp_path: Path, kind: str) -> None:
    work, source = _export(tmp_path, shards=1)
    if kind == "shard":
        (source / "linked.parquet").symlink_to(source / "0000.parquet")
    elif kind == "directory":
        (source / "linked").symlink_to(source, target_is_directory=True)
    else:
        alias = work / "alias"
        alias.symlink_to(source, target_is_directory=True)
        source = alias
    with pytest.raises(ValueError, match="ordinary|symlinks"):
        dump_table(TableExport(source), work / "dataset", work)


def test_export_rejects_special_files_before_opening(tmp_path: Path) -> None:
    work, source = _export(tmp_path)
    os.mkfifo(source / "blocked.parquet")
    with pytest.raises(ValueError, match="ordinary"):
        dump_table(TableExport(source), work / "dataset", work)


@pytest.mark.parametrize("bound", ["files", "entries", "bytes", "footer"])
def test_table_inventory_and_metadata_admission_are_bounded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, bound: str
) -> None:
    import mivern_forge.datasets.table as table_format

    work, source = _export(tmp_path)
    if bound == "files":
        monkeypatch.setattr(table_format, "MAX_TABLE_FILES", 1)
    elif bound == "entries":
        monkeypatch.setattr(table_format, "MAX_TABLE_FILES", 3)
        for index in range(4):
            (source / f"empty-{index}").mkdir()
    elif bound == "bytes":
        monkeypatch.setattr(table_format, "MAX_TABLE_BYTES", 1)
    else:
        monkeypatch.setattr(table_format, "MAX_TABLE_METADATA_BYTES", 1)
    with pytest.raises(
        ValueError, match="filesystem entry allowance" if bound == "entries" else "allowance"
    ):
        dump_table(TableExport(source), work / "dataset", work)
    assert source.is_dir()
    assert not (work / "dataset").exists()


def make_table() -> TableExport:
    _, source = _export(current_task_context().workdir)
    return TableExport(source)


def count_table_rows(table: DatasetInput) -> int:
    return sum(batch.num_rows for batch in table.scan(batch_size=2))


def test_table_limits_are_publication_only_across_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    import mivern_forge.datasets.table as table_format

    workspace = tmp_path / "forge"
    wide = Step("table", make_table, limits=ArtifactLimits(max_bytes=12 * 1024**3), cache="reuse")
    tight = Step("table", make_table, limits=ArtifactLimits(max_bytes=1), cache="reuse")
    producer = Pipeline("produce-table", [wide], base_dir=tmp_path)
    lowered = Pipeline("produce-table", [tight], base_dir=tmp_path)
    monkeypatch.setattr(table_format, "MAX_TABLE_BYTES", 1)
    assert producer.plan(workspace).key == lowered.plan(workspace).key
    first = producer.run(workspace, run_id="first", prune_work=True)
    resumed = lowered.run(workspace, run_id="first", resume=True, prune_work=True)
    reused = lowered.run(workspace, run_id="reused")
    saved = Workspace(workspace).result("first", "table")
    assert first[wide].ref == resumed[tight].ref == reused[tight].ref == saved.ref
    assert isinstance(dataset := saved.value, DatasetInput)
    assert dataset.describe().rows == 10
    consumer = Step("count", count_table_rows, inputs={"table": saved.ref})
    assert (
        Pipeline("count-table", [consumer], base_dir=tmp_path).run(workspace)[consumer].value == 10
    )
    capsys.readouterr()
    target = tmp_path / "table-copy"
    assert main(["get", "first", "table", "--workspace", str(workspace), "--to", str(target)]) == 0
    assert open_table(target).describe().rows == 10
    capsys.readouterr()
    assert (
        main(["explain", "reused", "table", "--workspace", str(workspace), "--against", "first"])
        == 0
    )
    assert "Forge reused a verified saved result" in capsys.readouterr().out
    card = tmp_path / "card.md"
    card.write_text("---\nlicense: apache-2.0\n---\n# Sample table\n", encoding="utf-8")
    catalog = Workspace(workspace)
    release = catalog.release("reused", dataset="table", card=card)
    assert len(release.body.payload) == 3
    assert verify_bundle_payload(catalog, StateStore(workspace), release) == saved.path


def test_table_limit_defaults_apply_only_to_unset_fields(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import mivern_forge.datasets.table as table_format

    work, source = _export(tmp_path)
    destination = work / "dataset"
    monkeypatch.setattr(table_format, "MAX_TABLE_BYTES", 1)
    with pytest.raises(ValueError, match="payload allowance"):
        dump_table(TableExport(source), destination, work, limits=ArtifactLimits(max_files=3))
    monkeypatch.setattr(table_format, "MAX_TABLE_FILES", 2)
    with pytest.raises(ValueError, match="including table.json"):
        dump_table(TableExport(source), destination, work, limits=ArtifactLimits(max_bytes=4096))
    draft = dump_table(
        TableExport(source),
        destination,
        work,
        limits=ArtifactLimits(max_bytes=4096, max_files=3),
    )
    assert len(draft.files) == 3
    assert open_table(destination).describe().shards == 2


def test_export_root_and_destination_are_private_and_fresh(tmp_path: Path) -> None:
    work, source = _export(tmp_path)
    with pytest.raises(ValueError, match="private"):
        dump_table(TableExport(source), work / "dataset", work / "other")
    (work / "dataset").mkdir()
    with pytest.raises(ValueError, match="fresh"):
        dump_table(TableExport(source), work / "dataset", work)
    with pytest.raises(ValueError, match="within"):
        dump_table(TableExport(source), tmp_path / "outside", work)


def test_dataframe_bridge_takes_a_snapshot_and_projects_without_mutating() -> None:
    frame = pd.DataFrame({"query": ["one", "two"], "count": [1, 2]})
    dataset = DatasetInput.from_dataframe(frame)
    frame.loc[0, "query"] = "changed"
    frame.loc[0, "count"] = 100
    assert dataset.to_pandas()["query"].tolist() == ["one", "two"]
    assert dataset.to_pandas()["count"].tolist() == [1, 2]
    with pytest.raises(ValueError, match="distinct"):
        dataset.select({"query": "query", "positive": "query"})
    with pytest.raises(ValueError, match="does not exist"):
        dataset.select({"query": "absent"})


def test_to_pandas_accounts_for_dataframe_overhead() -> None:
    source = DatasetInput.from_dataframe(pd.DataFrame({"query": ["x"]}))
    with pytest.raises(ValueError, match="DataFrame byte allowance"):
        source.to_pandas(max_bytes=50)


@pytest.mark.parametrize("size", [0, -1, 65537, True])
def test_scan_batch_size_is_bounded(size: int) -> None:
    dataset = DatasetInput.from_dataframe(pd.DataFrame({"query": ["q"]}))
    with pytest.raises(ValueError, match="batch_size"):
        list(dataset.scan(batch_size=size))


def test_optional_imports_remain_lazy_in_fresh_process() -> None:
    script = """
import importlib.abc
import sys
class Block(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] in {'pandas','pyarrow','torch','modal','transformers','mivern_embed'}:
            raise AssertionError('optional import: ' + fullname)
sys.meta_path.insert(0, Block())
from mivern_forge.datasets import DatasetInput, DatasetDescription, DatasetRequirement, RoleRequirement
assert DatasetRequirement(roles={'query':RoleRequirement()}).roles['query'].kind == 'text'
"""
    result = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, timeout=20
    )
    assert result.returncode == 0, result.stderr
