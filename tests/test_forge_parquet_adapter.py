from __future__ import annotations

import hashlib
import io
import os
from collections.abc import Callable
from pathlib import Path
from types import TracebackType

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pydantic import JsonValue, ValidationError

from mivern_forge import ArtifactLimits, DatasetBinding, Pipeline, Step
from mivern_forge.adapters.base import CallBinding, task_context
from mivern_forge.adapters.datasets.parquet import ParquetAdapter, SourceShard
from mivern_forge.datasets import DatasetInput, DatasetRequirement, RoleRequirement
from mivern_forge.datasets.table import TABLE_CONTRACT, dump_table, open_table
from mivern_forge.pipeline.operations import TaskContext


def _source(root: Path, name: str, values: list[int]) -> SourceShard:
    path = root / name
    pq.write_table(pa.table({"id": values, "query": [f"q{value}" for value in values]}), path)
    content = path.read_bytes()
    return SourceShard(
        path=str(path), sha256=hashlib.sha256(content).hexdigest(), size_bytes=len(content)
    )


def _arguments(files: list[SourceShard]) -> dict[str, JsonValue]:
    encoded: list[JsonValue] = [
        {"path": item.path, "sha256": item.sha256, "size_bytes": item.size_bytes} for item in files
    ]
    return {"files": encoded}


def _context(
    root: Path, binding: CallBinding, cancel: Callable[[], None] = lambda: None
) -> TaskContext:
    root.mkdir()
    return TaskContext(
        workdir=root,
        inputs={},
        input_refs={},
        input_manifests={},
        semantic_parameters={"binding": binding.semantic},
        log=lambda message: None,
        check_cancelled=cancel,
    )


def consume_rows(dataset: DatasetInput) -> list[str]:
    return [
        value for batch in dataset.scan(columns=["query"]) for value in batch.column(0).to_pylist()
    ]


def test_binding_is_declaration_only_even_for_remote_only_source(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    adapter = ParquetAdapter(max_source_bytes=1000, max_shards=2)
    source = SourceShard(path="worker-only/input.parquet", sha256="1" * 64, size_bytes=100)

    def forbid_io(*args: object, **kwargs: object) -> None:
        raise AssertionError("Binding must not inspect source files")

    with monkeypatch.context() as blocked:
        blocked.setattr(os, "stat", forbid_io)
        blocked.setattr(os, "open", forbid_io)
        blocked.setattr(Path, "resolve", forbid_io)
        blocked.setattr(Path, "open", forbid_io)
        bound = adapter.bind("read_shards", _arguments([source]), tmp_path)
    assert bound.arguments["files"] == [
        {"path": str(tmp_path / source.path), "sha256": source.sha256, "size_bytes": 100}
    ]
    assert bound.semantic == {
        "format": "parquet",
        "limits": {"max_source_bytes": 1000, "max_shards": 2},
        "shards": [{"sha256": "1" * 64, "size_bytes": 100}],
    }
    assert adapter.dataset_type is DatasetInput
    assert adapter.packages == ("pyarrow",)
    assert adapter.cache == "reuse" and adapter.replay_safe


def test_symlinked_shard_directory_is_named(tmp_path: Path) -> None:
    root = tmp_path.resolve()
    nested = root / "data" / "nested"
    nested.mkdir(parents=True)
    original = _source(nested, "input.parquet", [1])
    link = root / "link"
    link.symlink_to(root / "data", target_is_directory=True)
    files = [original.model_copy(update={"path": str(link / "nested" / "input.parquet")})]
    adapter = ParquetAdapter()
    binding = adapter.bind("read_shards", _arguments(files), root)
    with task_context(_context(root / "worker", binding), binding):
        with pytest.raises(ValueError, match=r"Path\(path\)\.resolve\(\)") as error:
            adapter.read_shards(files)
    assert repr(str(link)) in str(error.value)


def test_source_location_does_not_change_semantics_but_order_does(tmp_path: Path) -> None:
    adapter = ParquetAdapter()
    first = SourceShard(path="a.parquet", sha256="1" * 64, size_bytes=1)
    second = SourceShard(path="b.parquet", sha256="2" * 64, size_bytes=2)
    relocated = SourceShard(path="different.parquet", sha256=first.sha256, size_bytes=1)
    a = adapter.bind("read_shards", _arguments([first, second]), tmp_path)
    b = adapter.bind("read_shards", _arguments([relocated, second]), tmp_path)
    assert a.semantic == b.semantic
    assert a.placement != b.placement
    assert a.semantic != adapter.bind("read_shards", _arguments([second, first]), tmp_path).semantic


@pytest.mark.parametrize("option", [0, -1, True])
def test_source_byte_configuration_requires_positive_integers(option: int) -> None:
    with pytest.raises(ValueError, match="max_source_bytes"):
        ParquetAdapter(max_source_bytes=option)


@pytest.mark.parametrize("option", [0, -1, True])
def test_source_shard_configuration_requires_positive_integers(option: int) -> None:
    with pytest.raises(ValueError, match="max_shards"):
        ParquetAdapter(max_shards=option)


def test_binding_accepts_more_than_default_bytes_and_shards(tmp_path: Path) -> None:
    max_bytes = 8 * 1024**3 + 1
    files = [
        SourceShard(path=f"{index:04}.parquet", sha256="1" * 64, size_bytes=size)
        for index, size in enumerate([max_bytes, *([0] * 4095)])
    ]
    arguments = _arguments(files)
    with pytest.raises(ValueError, match="max_shards"):
        ParquetAdapter().bind("read_shards", arguments, tmp_path)
    with pytest.raises(ValueError, match="max_source_bytes"):
        ParquetAdapter(max_shards=4096).bind("read_shards", arguments, tmp_path)
    binding = ParquetAdapter(max_source_bytes=max_bytes, max_shards=4096).bind(
        "read_shards", arguments, tmp_path
    )
    assert isinstance(binding.arguments["files"], list)
    assert len(binding.arguments["files"]) == 4096


def test_declared_pins_are_complete_strict_and_bounded(tmp_path: Path) -> None:
    source = SourceShard(path="source.parquet", sha256="1" * 64, size_bytes=100)
    with pytest.raises(ValidationError):
        SourceShard.model_validate({"path": "source", "sha256": "1" * 64, "size_bytes": "100"})
    with pytest.raises(ValidationError):
        SourceShard(path="source", sha256="not-a-sha", size_bytes=100)
    with pytest.raises(ValueError, match="allowance"):
        ParquetAdapter(max_source_bytes=99).bind("read_shards", _arguments([source]), tmp_path)
    with pytest.raises(ValueError, match="distinct"):
        ParquetAdapter().bind("read_shards", _arguments([source, source]), tmp_path)
    with pytest.raises(ValueError, match="distinct"):
        alias = source.model_copy(update={"path": "sub/../source.parquet"})
        ParquetAdapter().bind("read_shards", _arguments([source, alias]), tmp_path)
    with pytest.raises(ValueError, match="empty"):
        ParquetAdapter().bind("read_shards", {"files": []}, tmp_path)
    with pytest.raises(ValueError, match="only"):
        ParquetAdapter().bind("read_parquet", _arguments([source]), tmp_path)


def test_actual_shards_copy_in_input_order_and_publish_as_a_table(tmp_path: Path) -> None:
    root = tmp_path.resolve()
    files = [
        _source(root, "z-last-name.parquet", [7, 8]),
        _source(root, "a-first-name.parquet", [1]),
    ]
    adapter = ParquetAdapter()
    binding = adapter.bind("read_shards", _arguments(files), root)
    context = _context(root / "work", binding)
    with task_context(context, binding):
        exported = adapter.read_shards(files)
    draft = dump_table(exported, context.workdir / "result", context.workdir)
    assert draft.contract == TABLE_CONTRACT
    rows = open_table(context.workdir / "result")
    assert rows.to_pandas()["id"].tolist() == [7, 8, 1]
    assert (root / "z-last-name.parquet").exists()
    assert draft.metadata["rows"] == 3


@pytest.mark.parametrize("change", ["hash", "size", "missing", "symlink", "fifo"])
def test_changed_or_nonordinary_sources_never_produce_a_table(tmp_path: Path, change: str) -> None:
    root = tmp_path.resolve()
    source = _source(root, "source.parquet", [1])
    adapter = ParquetAdapter()
    binding = adapter.bind("read_shards", _arguments([source]), root)
    path = Path(source.path)
    if change == "hash":
        content = bytearray(path.read_bytes())
        content[10] ^= 1
        path.write_bytes(content)
    elif change == "size":
        with path.open("ab") as target:
            target.write(b"changed")
    elif change == "missing":
        path.unlink()
    elif change == "symlink":
        original = path.rename(root / "original.parquet")
        path.symlink_to(original)
    else:
        path.unlink()
        os.mkfifo(path)
    context = _context(root / "work", binding)
    with task_context(context, binding), pytest.raises((OSError, ValueError)):
        adapter.read_shards([source])
    assert not (context.workdir / "result").exists()
    assert not list(context.workdir.rglob("table.json"))


def test_source_stream_uses_chunked_reads_and_detects_growth_after_stat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import mivern_forge.adapters.datasets.parquet as parquet_adapter

    root = tmp_path.resolve()
    source = _source(root, "source.parquet", list(range(100)))
    adapter = ParquetAdapter()
    binding = adapter.bind("read_shards", _arguments([source]), root)
    reads: list[int] = []

    class Reader:
        def __init__(self, descriptor: int, mode: str) -> None:
            self.stream = io.BufferedReader(io.FileIO(descriptor, mode))

        def __enter__(self) -> Reader:
            return self

        def __exit__(
            self,
            kind: type[BaseException] | None,
            error: BaseException | None,
            traceback: TracebackType | None,
        ) -> None:
            self.stream.close()

        def fileno(self) -> int:
            return self.stream.fileno()

        def read(self, size: int) -> bytes:
            reads.append(size)
            return self.stream.read(size)

    monkeypatch.setattr(parquet_adapter, "COPY_CHUNK_BYTES", 17)
    monkeypatch.setattr(os, "fdopen", Reader)
    context = _context(root / "work", binding)
    with task_context(context, binding):
        exported = adapter.read_shards([source])
    assert max(reads) == 17
    assert len(reads) > 2
    assert (exported.path / "0000.parquet").read_bytes() == Path(source.path).read_bytes()

    appended = False

    def append_after_stat() -> None:
        nonlocal appended
        if appended:
            return
        appended = True
        with Path(source.path).open("ab") as target:
            target.write(b"extra")

    with pytest.raises(ValueError, match="grew beyond"):
        parquet_adapter._copy_shard(source, root / "changed.parquet", append_after_stat)


def test_schema_mismatch_is_rejected_by_table_publication(tmp_path: Path) -> None:
    root = tmp_path.resolve()
    first = _source(root, "first.parquet", [1])
    second_path = root / "second.parquet"
    pq.write_table(pa.table({"different": [1]}), second_path)
    second = SourceShard(
        path=str(second_path),
        sha256=hashlib.sha256(second_path.read_bytes()).hexdigest(),
        size_bytes=second_path.stat().st_size,
    )
    files = [first, second]
    adapter = ParquetAdapter()
    binding = adapter.bind("read_shards", _arguments(files), root)
    context = _context(root / "work", binding)
    with task_context(context, binding):
        exported = adapter.read_shards(files)
    with pytest.raises(ValueError, match="identical schemas"):
        dump_table(exported, context.workdir / "result", context.workdir)


def test_cancellation_stops_copy_without_success(tmp_path: Path) -> None:
    root = tmp_path.resolve()
    source = _source(root, "source.parquet", [1])
    adapter = ParquetAdapter()
    binding = adapter.bind("read_shards", _arguments([source]), root)
    calls = 0

    def cancel() -> None:
        nonlocal calls
        calls += 1
        if calls >= 3:
            raise RuntimeError("cancelled")

    context = _context(root / "work", binding, cancel)
    with task_context(context, binding), pytest.raises(RuntimeError, match="cancelled"):
        adapter.read_shards([source])
    assert not (context.workdir / "result").exists()


def test_actual_pipeline_uses_shards_and_a_consumer_binding(tmp_path: Path) -> None:
    root = tmp_path.resolve()
    files = [_source(root, "z.parquet", [3, 4]), _source(root, "a.parquet", [1, 2])]
    source = Step("source", ParquetAdapter().read_shards, inputs={"files": files})
    consumer = Step(
        "consumer",
        consume_rows,
        inputs={
            "dataset": DatasetBinding(
                source.output, requirement=DatasetRequirement(roles={"query": RoleRequirement()})
            )
        },
    )
    pipeline = Pipeline("pinned-shards", [source, consumer], base_dir=root)
    first = pipeline.run(root / "state")
    assert first[consumer].value == ["q3", "q4", "q1", "q2"]
    assert first[source].ref.contract == TABLE_CONTRACT
    second = pipeline.run(root / "state")
    assert second[source].ref == first[source].ref


@pytest.mark.parametrize(
    "limits", [None, ArtifactLimits(max_files=3), ArtifactLimits(max_bytes=10_000)]
)
def test_adapter_constructor_raises_the_publication_limits_that_the_step_leaves_open(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, limits: ArtifactLimits | None
) -> None:
    import mivern_forge.adapters.datasets.parquet as parquet_adapter
    import mivern_forge.datasets.table as table_format

    root = tmp_path.resolve()
    files = [_source(root, "a.parquet", [1]), _source(root, "b.parquet", [2])]
    monkeypatch.setattr(table_format, "MAX_TABLE_BYTES", 256)
    monkeypatch.setattr(table_format, "MAX_TABLE_FILES", 2)
    monkeypatch.setattr(parquet_adapter, "MAX_SOURCE_BYTES", 256)
    monkeypatch.setattr(parquet_adapter, "MAX_SHARDS", 1)
    adapter = ParquetAdapter(max_source_bytes=sum(item.size_bytes for item in files), max_shards=2)
    source = Step("source", adapter.read_shards, inputs={"files": files}, limits=limits)
    result = Pipeline("raised-source", [source], base_dir=root).run(root / "state")
    output = result[source].value
    assert isinstance(output, DatasetInput)
    assert output.to_pandas()["id"].tolist() == [1, 2]

    tight = Step(
        "source", adapter.read_shards, inputs={"files": files}, limits=ArtifactLimits(max_files=2)
    )
    with pytest.raises(ValueError, match="Raise the step's limits"):
        Pipeline("tight-source", [tight], base_dir=root).run(root / "tight")


def test_a_pin_list_above_the_default_shard_count_plans(tmp_path: Path) -> None:
    files = [
        SourceShard(path=f"data/part-{index:05}.parquet", sha256="1" * 64, size_bytes=1)
        for index in range(4096)
    ]
    source = Step("source", ParquetAdapter(max_shards=5_000).read_shards, inputs={"files": files})
    assert Pipeline("many-shards", [source], base_dir=tmp_path).plan().steps[0].name == "source"
