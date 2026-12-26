---
title: Datasets and tabular adapters
description: Reference for DatasetBinding, Preparation, Resolve, DatasetMetadata, PandasAdapter, ParquetAdapter and DatasetInput.
---

## `DatasetBinding`

```python
DatasetBinding(
    source: object,
    fields: Mapping[str, str] | Resolve | object | None = None,
    prepare: Sequence[Preparation] = (),
    requirement: DatasetRequirement | None = None,
) -> DatasetBinding
```

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `source` | `object` | Required | Step output or immutable artifact reference to a table or DataFrame. |
| `fields` | `Mapping[str, str] \| Resolve \| object \| None` | `None` | Role-to-column mapping, `Resolve` declaration, or JSON map from a step output or artifact. `None` uses existing column names and consumer requirements. |
| `prepare` | `Sequence[Preparation]` | `()` | Ordered transformations applied before describing, resolving, and validating. |
| `requirement` | `DatasetRequirement \| None` | `None` | Additional dataset validation checks merged with any training adapter requirements. |

Returns a `DatasetBinding` declaration. Construction does not validate the binding. Compilation or execution raises `ValueError` for invalid sources or mappings, invalid role values, missing columns or splits, group overlaps, cyclic bindings, or nesting deeper than 32 levels.

## `DatasetMetadata`

```python
DatasetMetadata(source: object) -> DatasetMetadata
```

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `source` | `object` | Required | Step output, artifact reference, or `DatasetBinding`. |

Returns a `DatasetMetadata` declaration. Forge lowers it to a describe step that supplies a `DatasetDescription` (`columns: dict[str, str]`, `rows: int | None`, `shards: int`, `split_names: tuple[str, ...]`). If `source` is a `DatasetBinding`, Forge runs its preparations and checks first. Wrong or unsupported artifact inputs raise `ValueError` or an argument-validation error during compilation or decode.

## `Preparation`

```python
Preparation(
    operation: Callable[..., object],
    inputs: Mapping[str, object] = {},
    input_name: str = "dataset",
    code_dependencies: Sequence[Path] = (),
    packages: Sequence[str] = (),
    cache: Literal["reuse", "never"] | None = None,
    replay_safe: bool = False,
) -> Preparation
```

`inputs` allocates a fresh dictionary by default.

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `operation` | `Callable[..., object]` | Required | Callable accepting the upstream dataset via `input_name` and returning a dataset artifact value. |
| `inputs` | `Mapping[str, object]` | `{}` | Extra declared inputs passed to `operation`. Cannot contain `input_name`. |
| `input_name` | `str` | `"dataset"` | Parameter name receiving the upstream dataset. |
| `code_dependencies` | `Sequence[Path]` | `()` | Extra files that count for the code identity. |
| `packages` | `Sequence[str]` | `()` | Distribution names that must be installed. |
| `cache` | `Literal["reuse", "never"] \| None` | `None` | Shared cache policy (`None` inherits the callable default `never`). |
| `replay_safe` | `bool` | `False` | Replay policy for the preparation step. |

Returns a `Preparation` declaration. Compilation raises `ValueError` if the function in memory differs from its source file or an `inputs` entry overwrites `input_name`. Callable signature and codec errors follow `Step`.

## `Resolve`

```python
Resolve(
    operation: Callable[..., object],
    inputs: Mapping[str, object] = {},
    input_name: str = "info",
    code_dependencies: Sequence[Path] = (),
    packages: Sequence[str] = (),
    cache: Literal["reuse", "never"] | None = None,
    replay_safe: bool = False,
) -> Resolve
```

`inputs` allocates a fresh dictionary by default.

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `operation` | `Callable[..., object]` | Required | Callable receiving a `DatasetDescription` via `input_name` after the preparation chain and returning a role-to-column mapping. |
| `inputs` | `Mapping[str, object]` | `{}` | Extra declared inputs passed to `operation`. Cannot contain `input_name`. |
| `input_name` | `str` | `"info"` | Parameter name receiving the `DatasetDescription`. |
| `code_dependencies` | `Sequence[Path]` | `()` | Extra files that count for the code identity. |
| `packages` | `Sequence[str]` | `()` | Distribution names that must be installed. |
| `cache` | `Literal["reuse", "never"] \| None` | `None` | Shared cache policy (`None` inherits the callable default `never`). |
| `replay_safe` | `bool` | `False` | Replay policy for the resolver step. |

Returns a `Resolve` declaration. Compilation raises `ValueError` if the function in memory differs from its source file or an `inputs` entry overwrites `input_name`. Execution validates the returned role-to-column mapping and raises `ValueError` for invalid mapping values or missing columns.

## Dataset adapters (`mivern_forge.adapters.datasets`)

Import `PandasAdapter`, `ParquetAdapter`, and `SourceShard` from `mivern_forge.adapters.datasets`. Both adapters require the `pandas` extra and default to `cache="reuse"` and `replay_safe=True`.

### `PandasAdapter`

```python
PandasAdapter(max_source_bytes: int = 1024 * 1024) -> PandasAdapter
```

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `max_source_bytes` | `int` | `1048576` (1 MiB) | Maximum allowed byte size per ordinary source file. Must be an exact integer from `1` through `67,108,864` (64 MiB). |

Returns a `PandasAdapter` instance. Raises `ValueError` if `max_source_bytes` is outside `1` through `67,108,864` or not an exact integer. Exposes `dataset_type: type[DataFrame]`.

| Method | Signature | Behavior and errors |
| --- | --- | --- |
| `read_csv` | `(path: str) -> DataFrame` | Reads one CSV file resolved relative to `base_dir` or absolute. Fingerprints exact bytes at binding and rechecks before parsing. Raises `OSError` for missing or unreadable paths, `ValueError` for nonordinary, oversized, or changed files, and Pandas parse errors on malformed CSV. |
| `read_parquet` | `(path: str) -> DataFrame` | Reads one Parquet file with the same path resolution, byte fingerprinting, and error rules as `read_csv`. |
| `concat` | `(left: DataFrame, right: DataFrame) -> DataFrame` | Appends `left` and `right` rows and resets the index. Bind first when physical column names differ and need alignment. |

### `ParquetAdapter`

```python
ParquetAdapter(
    max_source_bytes: int = 8 * 1024**3,
    max_shards: int = 4095,
) -> ParquetAdapter
```

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `max_source_bytes` | `int` | `8589934592` (8 GiB) | Maximum total declared bytes across all shards. Must be an exact positive integer at most 8 GiB. |
| `max_shards` | `int` | `4095` | Maximum shard count. Must be an exact positive integer at most 4,095. |

Returns a `ParquetAdapter` instance. Raises `ValueError` for invalid bounds. Exposes `dataset_type: type[DatasetInput]`.

| Method | Signature | Behavior and errors |
| --- | --- | --- |
| `read_shards` | `(files: list[SourceShard]) -> TableExport` | Copies bounded ordinary Parquet files in the given order, verifies pinned SHA-256 digests and byte counts, and returns a task-private `TableExport`. The sharded-table codec checks schema agreement across shards and adds `table.json` during publication. Binding raises `ValueError` for empty, duplicate, or oversized inventories and Pydantic `ValidationError` for malformed shard fields. Execution and publication raise `OSError` for unreadable sources and `ValueError` for invalid shard contents or conflicting schemas. |

### `SourceShard`

```python
SourceShard(*, path: str, sha256: str, size_bytes: int) -> SourceShard
```

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `path` | `str` | Required | Nonempty file path. |
| `sha256` | `str` | Required | Lowercase 64-character hex SHA-256 digest of the file. |
| `size_bytes` | `int` | Required | Nonnegative integer byte count. |

Returns a validated `SourceShard`. Malformed fields raise Pydantic `ValidationError`.

### Supporting dataset value types

Import these types from `mivern_forge.datasets`:

```python
from mivern_forge.datasets import (
    DatasetDescription,
    DatasetInput,
    DatasetRequirement,
    RoleRequirement,
    TableExport,
)
```

#### `DatasetRequirement` and `RoleRequirement`

```python
DatasetRequirement(
    *,
    roles: dict[str, RoleRequirement],
    required_splits: tuple[str, ...] = (),
    disjoint_groups: bool = False,
) -> DatasetRequirement

RoleRequirement(
    *,
    kind: Literal["text", "text_list", "id", "number", "nonnull"] = "text",
    min_items: int = 1,
    max_items: int | None = None,
) -> RoleRequirement
```

| Type | Parameter | Type | Default | Meaning |
| --- | --- | --- | --- | --- |
| `DatasetRequirement` | `roles` | `dict[str, RoleRequirement]` | Required | Nonempty map from nonblank role names to role rules. |
| `DatasetRequirement` | `required_splits` | `tuple[str, ...]` | `()` | Nonblank distinct split names that must appear in the dataset. |
| `DatasetRequirement` | `disjoint_groups` | `bool` | `False` | When `True`, each group must appear in at most one split. |
| `RoleRequirement` | `kind` | `Literal["text", "text_list", "id", "number", "nonnull"]` | `"text"` | Expected value rule for the role. |
| `RoleRequirement` | `min_items` | `int` | `1` | Minimum list length for `text_list` (`>= 0`). |
| `RoleRequirement` | `max_items` | `int \| None` | `None` | Optional maximum list length for `text_list` (`>= min_items`). |

Pydantic raises `ValidationError` for unknown or invalid types, blank keys or split names, duplicate split names, or `max_items < min_items`.

#### `DatasetInput` and `TableExport`

`TableExport(path: Path) -> TableExport` represents a closed, task-private directory containing only schema-consistent Parquet shards. Forge validates it at publish and raises `ValueError` for unsafe roots, nonordinary files, bad shards, or incompatible schemas.

`DatasetInput` is the verified table reader passed to annotated callables and returned by `.value` for sharded table artifacts:

| Member | Signature / Type | Behavior and errors |
| --- | --- | --- |
| `from_dataframe` | `(frame: pd.DataFrame) -> DatasetInput` | Adapts an in-memory Pandas DataFrame. |
| `physical_schema` | `pa.Schema` | Reports physical Arrow columns. |
| `fields` | `Mapping[str, str]` | Active semantic role-to-column projection. |
| `describe` | `() -> DatasetDescription` | Returns `DatasetDescription(columns, rows, shards, split_names)`. |
| `select` | `(fields: Mapping[str, str]) -> DatasetInput` | Projects physical columns under semantic role names. Invalid projections raise `ValueError`. |
| `scan_physical` | `(*, columns: Sequence[str] \| None = None, batch_size: int = 1024) -> Iterator[pa.RecordBatch]` | Iterates physical columns (all physical columns when `columns=None`). `batch_size` must be `1` through `65,536`. |
| `scan` | `(*, columns: Sequence[str] \| None = None, batch_size: int = 1024) -> Iterator[pa.RecordBatch]` | Iterates logical role columns (all available names when `columns=None`). `batch_size` must be `1` through `65,536`. |
| `to_pandas` | `(*, max_rows: int = 100000, max_bytes: int = 64 * 1024**2) -> pd.DataFrame` | Materializes a DataFrame within nonnegative row and byte limits. Raises `ValueError` for invalid or exceeded allowances. |
