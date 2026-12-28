"""Pinned Parquet acquisition within the executor that owns the source files.

Binding inspects declarations only. Sources can therefore live exclusively inside
an admitted remote worker; this adapter does not download or mount anything.
"""

from __future__ import annotations

import hashlib
import os
import stat
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, JsonValue, TypeAdapter, field_validator

from mivern_forge.adapters.base import CallBinding, DatasetAdapter, current_task_context
from mivern_forge.datasets.table import MAX_TABLE_METADATA_BYTES, DatasetInput, TableExport
from mivern_forge.pipeline.files import ArtifactLimits

MAX_SOURCE_BYTES = 8 * 1024**3
MAX_SHARDS = 4095
COPY_CHUNK_BYTES = 1024**2


class SourceShard(BaseModel):
    """A pinned Parquet shard with its path, lowercase SHA-256 digest and byte size."""

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)
    path: str = Field(min_length=1)
    sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    size_bytes: int = Field(ge=0)

    @field_validator("path")
    @classmethod
    def nonempty_path(cls, value: str) -> str:
        if not value.strip() or "\x00" in value:
            raise ValueError("Parquet source path must be nonempty and contain no NUL")
        return value


_SOURCES = TypeAdapter(list[SourceShard])


def _canonical_path(path: str, base_dir: Path) -> str:
    source = Path(path).expanduser()
    if not source.is_absolute():
        source = base_dir / source
    # abspath normalizes '.'/'..' without inspecting any source filesystem entry.
    return os.path.abspath(source)


def _check_source_directory(path: Path) -> None:
    for folder in reversed(path.parents):
        if folder.is_symlink():
            raise ValueError(
                f"Parquet source {str(path)!r} goes through the symlinked folder {str(folder)!r}. "
                "Pass the resolved source path with Path(path).resolve()"
            )


def _copy_shard(
    source: SourceShard, destination: Path, check_cancelled: Callable[[], None]
) -> None:
    path = Path(source.path)
    _check_source_directory(path)
    descriptor = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    with os.fdopen(descriptor, "rb") as reader:
        details = os.fstat(reader.fileno())
        if not stat.S_ISREG(details.st_mode):
            raise ValueError("Parquet source must be an ordinary file")
        if details.st_size != source.size_bytes:
            raise ValueError("Parquet source size differs from its declared pin")
        checksum = hashlib.sha256()
        remaining = source.size_bytes
        with destination.open("xb") as writer:
            while remaining:
                check_cancelled()
                chunk = reader.read(min(remaining, COPY_CHUNK_BYTES))
                if not chunk:
                    raise ValueError("Parquet source ended before its pinned byte count")
                writer.write(chunk)
                checksum.update(chunk)
                remaining -= len(chunk)
            if reader.read(1):
                raise ValueError("Parquet source grew beyond its pinned byte count")
            if checksum.hexdigest() != source.sha256:
                raise ValueError("Parquet source SHA-256 differs from its declared pin")
            check_cancelled()
            writer.flush()


class ParquetAdapter(DatasetAdapter):
    """Copy exact pinned shards into a closed, schema-checked table artifact.

    Input order is meaningful: ordinal output filenames preserve it independently
    of the original filenames. Schema checking belongs to the table publication
    codec; a failed copy or invalid schema never produces a committed artifact.
    """

    packages = ("pyarrow",)
    cache: Literal["reuse", "never"] = "reuse"
    replay_safe = True

    def __init__(
        self, max_source_bytes: int = MAX_SOURCE_BYTES, max_shards: int = MAX_SHARDS
    ) -> None:
        if type(max_source_bytes) is not int or max_source_bytes <= 0:
            raise ValueError("max_source_bytes must be a positive integer")
        if type(max_shards) is not int or max_shards <= 0:
            raise ValueError("max_shards must be a positive integer")
        self.max_source_bytes = max_source_bytes
        self.max_shards = max_shards

    @property
    def dataset_type(self) -> type[DatasetInput]:
        return DatasetInput

    def configuration(self) -> dict[str, JsonValue]:
        return {"max_source_bytes": self.max_source_bytes, "max_shards": self.max_shards}

    def _publication_limits(self, step_limits: ArtifactLimits | None) -> ArtifactLimits:
        """Make room for the sources that the constructor allows, unless the step says otherwise."""
        limits: dict[str, int] = {}
        if self.max_source_bytes > MAX_SOURCE_BYTES:
            limits["max_bytes"] = self.max_source_bytes + MAX_TABLE_METADATA_BYTES
        if self.max_shards > MAX_SHARDS:
            limits["max_files"] = self.max_shards + 1
        if step_limits is not None:
            limits.update(step_limits.model_dump(exclude_unset=True))
        return ArtifactLimits(**limits)

    def _checked_sources(self, files: object, base_dir: Path) -> list[SourceShard]:
        sources = _SOURCES.validate_python(files, strict=True)
        if not sources or len(sources) > self.max_shards:
            raise ValueError(
                "Parquet shard count exceeds the configured allowance or is empty. "
                "Supply shards or raise max_shards"
            )
        checked = [
            SourceShard(
                path=_canonical_path(item.path, base_dir),
                sha256=item.sha256,
                size_bytes=item.size_bytes,
            )
            for item in sources
        ]
        if len({item.path for item in checked}) != len(checked):
            raise ValueError("Parquet sources must have distinct canonical paths")
        if sum(item.size_bytes for item in checked) > self.max_source_bytes:
            raise ValueError(
                "Parquet source bytes exceed the configured allowance. Raise max_source_bytes"
            )
        return checked

    def _semantics(self, sources: list[SourceShard]) -> dict[str, JsonValue]:
        pins: list[JsonValue] = [
            {"sha256": source.sha256, "size_bytes": source.size_bytes} for source in sources
        ]
        return {"format": "parquet", "limits": self.configuration(), "shards": pins}

    def bind(self, method: str, arguments: Mapping[str, JsonValue], base_dir: Path) -> CallBinding:
        if method != "read_shards" or set(arguments) != {"files"}:
            raise ValueError("ParquetAdapter supports read_shards(files=...) only")
        sources = self._checked_sources(arguments["files"], base_dir)
        encoded: list[JsonValue] = [
            {"path": source.path, "sha256": source.sha256, "size_bytes": source.size_bytes}
            for source in sources
        ]
        return CallBinding(
            arguments={"files": encoded},
            semantic=self._semantics(sources),
            placement={"paths": [source.path for source in sources]},
            _tracked_file_inputs=frozenset({"files"}),
        )

    def read_shards(self, files: list[SourceShard]) -> TableExport:
        context = current_task_context()
        context.check_cancelled()
        # Revalidate Python values before serialization, including forged model copies.
        checked = self._checked_sources(
            [source.model_dump(mode="python") for source in files], context.workdir
        )
        if context.semantic_parameters.get("binding") != self._semantics(checked):
            raise ValueError("Parquet source pins differ from the accepted binding")
        destination = context.workdir / "parquet-shards"
        destination.mkdir()
        for index, source in enumerate(checked):
            context.check_cancelled()
            _copy_shard(source, destination / f"{index:04d}.parquet", context.check_cancelled)
        context.check_cancelled()
        return TableExport(destination)
