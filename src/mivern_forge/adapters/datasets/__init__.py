"""Public dataset integrations; optional backends load only when selected."""

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from mivern_forge.adapters.datasets.pandas import PandasAdapter
    from mivern_forge.adapters.datasets.parquet import ParquetAdapter, SourceShard

__all__ = ["PandasAdapter", "ParquetAdapter", "SourceShard"]


def __getattr__(name: str) -> object:
    if name == "PandasAdapter":
        from mivern_forge.adapters.datasets.pandas import PandasAdapter

        return PandasAdapter
    if name in {"ParquetAdapter", "SourceShard"}:
        from mivern_forge.adapters.datasets import parquet

        return getattr(parquet, name)
    raise AttributeError(name)
