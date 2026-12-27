"""Bounded file readers using Pandas' ordinary DataFrame representation.

Import this optional integration only when Pandas is installed. Core Forge and JSON
operations do not import this module.
"""

from __future__ import annotations

import hashlib
import io
import os
import stat
from collections.abc import Mapping
from pathlib import Path
from typing import Literal

from pydantic import JsonValue

try:
    import pandas as pd
    from pandas import DataFrame as DataFrame
except ModuleNotFoundError as error:
    if error.name != "pandas":
        raise
    raise ImportError("PandasAdapter requires the optional 'pandas' package") from error

from mivern_forge.adapters.base import CallBinding, DatasetAdapter, current_task_context

MAX_SOURCE_BYTES = 64 * 1024 * 1024


def _read_source(path: Path, limit: int) -> bytes:
    """Read one bounded ordinary file without following a final symlink."""
    flags = os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW
    descriptor = os.open(path, flags)
    with os.fdopen(descriptor, "rb") as stream:
        metadata = os.fstat(stream.fileno())
        if not stat.S_ISREG(metadata.st_mode):
            raise ValueError("Dataset source must be an ordinary file")
        if metadata.st_size > limit:
            raise ValueError(f"Dataset source exceeds the {limit}-byte limit")
        content = stream.read(limit + 1)
    if len(content) > limit:
        raise ValueError(f"Dataset source exceeds the {limit}-byte limit")
    return content


def _source_semantic(format_name: str, content: bytes) -> dict[str, JsonValue]:
    return {
        "format": format_name,
        "options": {},
        "source": {"sha256": hashlib.sha256(content).hexdigest(), "size": len(content)},
    }


class PandasAdapter(DatasetAdapter):
    """Read pinned CSV/Parquet files and concatenate ordinary DataFrames.

    File operations run within Forge so the bytes parsed can be checked against
    the exact source pin accepted when the task was bound.
    """

    packages = ("pandas",)
    cache: Literal["reuse", "never"] = "reuse"
    replay_safe = True

    def __init__(self, max_source_bytes: int = 1024 * 1024) -> None:
        if type(max_source_bytes) is not int or not 0 < max_source_bytes <= MAX_SOURCE_BYTES:
            raise ValueError(f"max_source_bytes must be between 1 and {MAX_SOURCE_BYTES}")
        self.max_source_bytes = max_source_bytes

    @property
    def dataset_type(self) -> type[DataFrame]:
        dataframe_type: type[DataFrame] = DataFrame
        return dataframe_type

    def configuration(self) -> dict[str, JsonValue]:
        return {"max_source_bytes": self.max_source_bytes}

    def bind(self, method: str, arguments: Mapping[str, JsonValue], base_dir: Path) -> CallBinding:
        if method == "concat":
            return CallBinding(dict(arguments), {})
        if method not in {"read_csv", "read_parquet"}:
            raise ValueError(f"Unsupported PandasAdapter operation: {method}")
        if set(arguments) != {"path"} or not isinstance(arguments["path"], str):
            raise ValueError("Dataset reader requires exactly one string path")
        source = Path(arguments["path"])
        if not source.is_absolute():
            source = base_dir / source
        # Keep the final path component unresolved so the read rejects symlinks.
        source = source.absolute()
        content = _read_source(source, self.max_source_bytes)
        return CallBinding(
            {"path": str(source)},
            _source_semantic(method.removeprefix("read_"), content),
            _tracked_file_inputs=frozenset({"path"}),
        )

    def _verified_source(self, path: str, format_name: str) -> bytes:
        context = current_task_context()
        context.check_cancelled()
        content = _read_source(Path(path), self.max_source_bytes)
        if context.semantic_parameters.get("binding") != _source_semantic(format_name, content):
            raise ValueError("Dataset source differs from its bound source pin")
        return content

    def read_csv(self, path: str) -> DataFrame:
        """Read the exact pinned CSV bytes with Pandas' default CSV semantics."""
        return pd.read_csv(io.BytesIO(self._verified_source(path, "csv")))

    def read_parquet(self, path: str) -> DataFrame:
        """Read pinned Parquet bytes; a supported Pandas Parquet engine is required."""
        return pd.read_parquet(io.BytesIO(self._verified_source(path, "parquet")))

    def concat(self, left: DataFrame, right: DataFrame) -> DataFrame:
        """Append rows in input order, using a fresh integer index."""
        return pd.concat([left, right], ignore_index=True)
