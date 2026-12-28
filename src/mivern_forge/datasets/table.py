"""Executor-local, immutable Parquet shards with bounded batch access.

Footer checks establish schema and counts, not payload integrity. Callers obtain
roots from their executor's verified artifact store before opening a table.
"""

from __future__ import annotations

import base64
import os
import stat
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from mivern_forge.datasets.contracts import DatasetDescription
from mivern_forge.pipeline.artifacts import ArtifactDraft, ArtifactManifest, canonical_bytes
from mivern_forge.pipeline.files import ArtifactLimits, _walk

if TYPE_CHECKING:
    import pandas as pd
    import pyarrow as pa

TABLE_CONTRACT = "mivern.forge.table/v1"
MAX_TABLE_FILES = 4096
MAX_TABLE_BYTES = 8 * 1024**3
MAX_TABLE_METADATA_BYTES = 1024**2
MAX_VALIDATION_GROUPS = 1_000_000
PARQUET_MEDIA_TYPE = "application/vnd.apache.parquet"


class _Shard(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)
    path: str
    rows: int = Field(ge=0)

    @field_validator("path")
    @classmethod
    def shard_path(cls, value: str) -> str:
        from mivern_forge.pipeline.artifacts import relative_path

        relative_path(value)
        if not value.endswith(".parquet"):
            raise ValueError("Table shards must use .parquet paths")
        return value


class _TableDescriptor(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)
    format: Literal["mivern.forge.table/v1"] = "mivern.forge.table/v1"
    schema_base64: str
    rows: int = Field(ge=0)
    shards: tuple[_Shard, ...] = Field(min_length=1)

    @model_validator(mode="after")
    def ordered_inventory(self) -> _TableDescriptor:
        paths = [shard.path for shard in self.shards]
        if paths != sorted(set(paths)):
            raise ValueError("Table shard inventory must be unique and sorted")
        if self.rows != sum(shard.rows for shard in self.shards):
            raise ValueError("Table row count disagrees with its shards")
        return self


def _ordinary_root(path: Path) -> Path:
    absolute = path.absolute()
    resolved = path.resolve()
    if absolute != resolved or not stat.S_ISDIR(path.lstat().st_mode):
        raise ValueError("Table root must be a canonical ordinary directory without symlinks")
    return resolved


def table_limits(limits: ArtifactLimits | None) -> ArtifactLimits:
    configured = limits or ArtifactLimits()
    fields = configured.model_fields_set
    return ArtifactLimits(
        max_bytes=configured.max_bytes if "max_bytes" in fields else MAX_TABLE_BYTES,
        max_files=configured.max_files if "max_files" in fields else MAX_TABLE_FILES,
    )


def _inventory(
    root: Path, *, limits: ArtifactLimits | None = None, expected: set[str] | None = None
) -> tuple[dict[str, str], int]:
    files: dict[str, str] = {}
    size = 0
    # Publication reserves one entry for table.json, which has not been created yet.
    for entries, (path, details) in enumerate(_walk(root), start=2):
        if limits is not None and entries > 2 * limits.max_files:
            raise ValueError(
                "Table exceeds its filesystem entry allowance. Raise max_files in limits"
            )
        if stat.S_ISDIR(details.st_mode):
            continue
        if not stat.S_ISREG(details.st_mode):
            raise ValueError("Table requires ordinary files without symlinks")
        if path != "table.json" and not path.endswith(".parquet"):
            raise ValueError(f"Table directory contains an unexpected file, {path}")
        if expected is not None and path not in expected:
            raise ValueError("Table descriptor must inventory every Parquet shard exactly")
        files[path] = "application/json" if path == "table.json" else PARQUET_MEDIA_TYPE
        size += details.st_size
        if limits is not None and (len(files) > limits.max_files or size > limits.max_bytes):
            raise ValueError(
                "Table exceeds its file count or payload allowance. Raise the step's limits"
            )
    if expected is not None and files.keys() != expected:
        raise ValueError("Table descriptor must inventory every Parquet shard exactly")
    return dict(sorted(files.items())), size


def _parquet_metadata(path: Path) -> tuple[pa.Schema, int]:
    import pyarrow.parquet as pq

    size = path.stat().st_size
    if size < 12:
        raise ValueError("Invalid Parquet shard")
    with path.open("rb") as source:
        source.seek(-8, os.SEEK_END)
        trailer = source.read(8)
    if trailer[4:] != b"PAR1":
        raise ValueError("Invalid Parquet footer")
    footer_bytes = int.from_bytes(trailer[:4], "little")
    if footer_bytes > MAX_TABLE_METADATA_BYTES or footer_bytes > size - 8:
        raise ValueError("Parquet footer exceeds the metadata allowance")
    with pq.ParquetFile(path) as parquet:
        schema = parquet.schema_arrow.remove_metadata()
        rows = parquet.metadata.num_rows
    if len(set(schema.names)) != len(schema.names):
        raise ValueError("Table columns must have unique names")
    if not schema.names:
        raise ValueError("Table must declare at least one column")
    return schema, int(rows)


def _measure(root: Path, paths: Sequence[str]) -> tuple[pa.Schema, tuple[_Shard, ...]]:
    if not paths:
        raise ValueError("Table export needs at least one Parquet shard, including for zero rows")
    first_schema, first_rows = _parquet_metadata(root / paths[0])
    shards = [_Shard(path=paths[0], rows=first_rows)]
    for path in paths[1:]:
        schema, rows = _parquet_metadata(root / path)
        if not schema.equals(first_schema, check_metadata=False):
            raise ValueError("Table shards must have identical schemas")
        shards.append(_Shard(path=path, rows=rows))
    return first_schema, tuple(shards)


def _descriptor(
    root: Path, manifest: ArtifactManifest | None = None
) -> tuple[_TableDescriptor, pa.Schema]:
    import pyarrow as pa

    path = root / "table.json"
    try:
        mode = path.lstat().st_mode
    except FileNotFoundError as error:
        raise ValueError("Table is missing table.json") from error
    if not stat.S_ISREG(mode):
        raise ValueError("Table requires ordinary files without symlinks")
    with path.open("rb") as source:
        payload = source.read(MAX_TABLE_METADATA_BYTES + 1)
    if len(payload) > MAX_TABLE_METADATA_BYTES:
        raise ValueError("Table descriptor exceeds its metadata allowance")
    descriptor = _TableDescriptor.model_validate_json(payload, strict=True)
    if payload != canonical_bytes(descriptor.model_dump(mode="json")):
        raise ValueError("Table descriptor must use canonical JSON without duplicate keys")
    paths = tuple(shard.path for shard in descriptor.shards)
    files, _ = _inventory(root, expected={"table.json", *paths})
    if manifest is not None:
        if files.keys() != {item.path for item in manifest.payloads}:
            raise ValueError("Table manifest must inventory the entire closed table")
        for item in manifest.payloads:
            if item.media_type != files[item.path]:
                raise ValueError("Table payload has an unexpected media type")
    schema, shards = _measure(root, paths)
    encoded_schema = base64.b64encode(schema.serialize().to_pybytes()).decode("ascii")
    if descriptor.schema_base64 != encoded_schema or descriptor.shards != shards:
        raise ValueError("Table descriptor disagrees with measured footer schema or row counts")
    # Decode only the canonical schema just measured from bounded Parquet footers.
    checked_schema = pa.ipc.read_schema(pa.BufferReader(base64.b64decode(encoded_schema)))
    return descriptor, checked_schema


@dataclass(frozen=True)
class TableExport:
    """A closed private directory containing only schema-consistent Parquet shards."""

    path: Path


@dataclass(frozen=True)
class DatasetInput:
    """A read-only handle for verified table or DataFrame data in the current process."""

    _paths: tuple[Path, ...]
    _schema: pa.Schema
    _rows: int
    _table: pa.Table | None = None
    _fields: Mapping[str, str] = field(default_factory=lambda: MappingProxyType({}))

    @classmethod
    def from_dataframe(cls, frame: pd.DataFrame) -> DatasetInput:
        import pandas as pd
        import pyarrow as pa

        if not isinstance(frame, pd.DataFrame):
            raise ValueError("DatasetInput.from_dataframe requires a DataFrame")
        table = pa.Table.from_pandas(frame.copy(deep=True), preserve_index=False)
        schema = table.schema.remove_metadata()
        if not schema.names or len(set(schema.names)) != len(schema.names):
            raise ValueError("Dataset columns must be nonempty and uniquely named")
        return cls((), schema, len(frame), table)

    @property
    def physical_schema(self) -> pa.Schema:
        return self._schema

    @property
    def fields(self) -> Mapping[str, str]:
        return self._fields

    def describe(self) -> DatasetDescription:
        columns = {item.name: str(item.type) for item in self._schema}
        if self._fields:
            columns = {role: columns[name] for role, name in self._fields.items()}
        return DatasetDescription(
            columns=columns, rows=self._rows, shards=len(self._paths) if self._paths else 1
        )

    def select(self, fields: Mapping[str, str]) -> DatasetInput:
        selected: dict[str, str] = {}
        for role, name in fields.items():
            if not role.strip() or not name.strip():
                raise ValueError("Dataset field selections require nonempty names")
            physical = self._fields.get(name, name)
            if physical not in self._schema.names:
                raise ValueError(f"Dataset column does not exist: {name}")
            selected[role] = physical
        if not selected or len(set(selected.values())) != len(selected):
            raise ValueError("Dataset field selection must be nonempty and distinct")
        return DatasetInput(
            self._paths, self._schema, self._rows, self._table, MappingProxyType(selected)
        )

    def scan_physical(
        self, *, columns: Sequence[str] | None = None, batch_size: int = 1024
    ) -> Iterator[pa.RecordBatch]:
        """Scan source columns, including fields omitted from a consumer projection."""
        import pyarrow.parquet as pq

        if type(batch_size) is not int or not 1 <= batch_size <= 65536:
            raise ValueError("Dataset batch_size must be between 1 and 65536")
        names = list(self._schema.names if columns is None else columns)
        if len(set(names)) != len(names) or set(names) - set(self._schema.names):
            raise ValueError("Dataset scan columns must be unique existing names")
        if self._table is not None:
            yield from self._table.select(names).to_batches(max_chunksize=batch_size)
            return
        for path in self._paths:
            with pq.ParquetFile(path) as parquet:
                yield from parquet.iter_batches(batch_size=batch_size, columns=names)

    def scan(
        self, *, columns: Sequence[str] | None = None, batch_size: int = 1024
    ) -> Iterator[pa.RecordBatch]:
        names = list(self.describe().columns if columns is None else columns)
        if len(set(names)) != len(names) or set(names) - set(self.describe().columns):
            raise ValueError("Dataset scan columns must be unique existing names")
        physical = [self._fields.get(name, name) for name in names]
        for batch in self.scan_physical(columns=physical, batch_size=batch_size):
            yield batch.rename_columns(names)

    def to_pandas(self, *, max_rows: int = 100000, max_bytes: int = 64 * 1024**2) -> pd.DataFrame:
        """Materialize within row, Arrow-buffer and resulting DataFrame byte allowances.

        Arrow batches and the resulting DataFrame coexist during conversion; this
        convenience method does not establish a hard process memory limit.
        """
        import pyarrow as pa

        if type(max_rows) is not int or max_rows < 0 or type(max_bytes) is not int or max_bytes < 0:
            raise ValueError("Dataset materialization bounds must be nonnegative integers")
        if self._rows > max_rows:
            raise ValueError("Dataset exceeds materialization row allowance")
        batches: list[pa.RecordBatch] = []
        size = 0
        for batch in self.scan():
            size += batch.nbytes
            if size > max_bytes:
                raise ValueError("Dataset exceeds materialization byte allowance")
            batches.append(batch)
        schema = self._schema
        if self._fields:
            schema = pa.schema(
                [pa.field(role, schema.field(name).type) for role, name in self._fields.items()]
            )
        table = pa.Table.from_batches(batches, schema=schema)
        result: pd.DataFrame = table.to_pandas()
        if int(result.memory_usage(index=True, deep=True).sum()) > max_bytes:
            raise ValueError("Dataset exceeds materialization DataFrame byte allowance")
        return result


def dump_table(
    value: TableExport, destination: Path, workdir: Path, *, limits: ArtifactLimits | None = None
) -> ArtifactDraft:
    """Measure closed shards and move the private export into its fresh output directory."""
    if not isinstance(value, TableExport):
        raise ValueError("Table step must return TableExport")
    source = _ordinary_root(value.path)
    private = workdir.resolve()
    if source == private or not source.is_relative_to(private):
        raise ValueError("Table export must be a private directory under the task workdir")
    if destination.exists() or destination.is_symlink():
        raise ValueError("Table destination must be fresh")
    if not destination.parent.resolve().is_relative_to(private):
        raise ValueError("Table destination must remain within the task workdir")
    active = table_limits(limits)
    files, size = _inventory(source, limits=active)
    if "table.json" in files:
        raise ValueError("Table export descriptor must not already exist")
    schema, shards = _measure(source, tuple(files))
    descriptor = _TableDescriptor(
        schema_base64=base64.b64encode(schema.serialize().to_pybytes()).decode("ascii"),
        rows=sum(item.rows for item in shards),
        shards=shards,
    )
    encoded = canonical_bytes(descriptor.model_dump(mode="json"))
    if len(encoded) > MAX_TABLE_METADATA_BYTES:
        raise ValueError("Table descriptor exceeds its metadata allowance")
    if len(files) + 1 > active.max_files or size + len(encoded) > active.max_bytes:
        raise ValueError(
            "Table including table.json exceeds its publication allowance. Raise the step's limits"
        )
    with (source / "table.json").open("xb") as output:
        output.write(encoded)
    source.rename(destination)
    return ArtifactDraft(
        kind="dataset",
        contract=TABLE_CONTRACT,
        files={**files, "table.json": "application/json"},
        metadata={"rows": descriptor.rows, "shards": len(shards)},
    )


def open_table(root: Path) -> DatasetInput:
    root = _ordinary_root(root)
    descriptor, schema = _descriptor(root)
    return DatasetInput(
        tuple(root / item.path for item in descriptor.shards), schema, descriptor.rows
    )


def validate_table(root: Path, manifest: ArtifactManifest) -> None:
    root = _ordinary_root(root)
    if manifest.contract != TABLE_CONTRACT or manifest.kind != "dataset":
        raise ValueError("Table requires its dataset kind and table contract")
    _descriptor(root, manifest)
