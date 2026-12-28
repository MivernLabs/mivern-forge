---
title: Datasets and tabular adapters
description: Reference for DatasetBinding, Preparation, Resolve, DatasetMetadata, PandasAdapter, ParquetAdapter and DatasetInput.
---

Use this page to bind, prepare, validate and scan tabular datasets in Python using Forge's dataset declarations and the `pandas` extra.

## `DatasetBinding`

Import `DatasetBinding` from `mivern_forge`. Declares a dataset input with optional preparation steps, role-to-column mapping and validation rules that Forge compiles into graph steps.

```python
from mivern_forge import DatasetBinding, Step
from mivern_forge.adapters.datasets import PandasAdapter
from mivern_forge.datasets import DatasetInput, DatasetRequirement, RoleRequirement

files = PandasAdapter()
raw = Step("raw", files.read_csv, inputs={"path": "pairs.csv"})
binding = DatasetBinding(
    source=raw.output,
    fields={"query": "question", "positive": "answer"},
    requirement=DatasetRequirement(
        roles={"query": RoleRequirement(kind="text"), "positive": RoleRequirement(kind="text")}
    ),
)
```

```python
DatasetBinding(
    source: object,
    fields: Mapping[str, str] | Resolve | object | None = None,
    prepare: Sequence[Preparation] = (),
    requirement: DatasetRequirement | None = None,
) -> DatasetBinding
```

| Parameter or return | Type | Default | Meaning |
| --- | --- | --- | --- |
| `source` | `object` | Required | `StepOutput` or immutable artifact reference to a table or DataFrame. |
| `fields` | `Mapping[str, str] \| Resolve \| object \| None` | `None` | Role-to-column mapping, `Resolve` declaration or JSON map from a step output or artifact. `None` keeps existing column names. |
| `prepare` | `Sequence[Preparation]` | `()` | Ordered transformations run before describing, resolving and validating. |
| `requirement` | `DatasetRequirement \| None` | `None` | Validation checks merged with any training adapter requirements. |
| Returns | `DatasetBinding` | | Frozen declaration passed as a step input or inside `TrainingRequest`. |

Construction does not validate the binding. Compilation or execution raises `ValueError` for invalid sources or mappings, invalid role values, missing columns or splits, group overlaps, cyclic bindings or nesting deeper than 32 levels.

## `DatasetMetadata`

Import `DatasetMetadata` from `mivern_forge`. Compiles into a describe step that supplies a `DatasetDescription` for a table, DataFrame or `DatasetBinding`.

```python
DatasetMetadata(source: object) -> DatasetMetadata
```

| Parameter or return | Type | Default | Meaning |
| --- | --- | --- | --- |
| `source` | `object` | Required | `StepOutput`, immutable artifact reference or `DatasetBinding`. If a `DatasetBinding`, Forge runs its preparations and checks first. |
| Returns | `DatasetMetadata` | | Frozen declaration that delivers a `DatasetDescription` (`columns`, `rows`, `shards`, `split_names`) to the consuming step. |

Invalid or unsupported artifact inputs raise `ValueError` or Pydantic `ValidationError` during compilation or decode.

## `Preparation`

Import `Preparation` from `mivern_forge`. Wraps a callable transformation applied to a dataset inside `DatasetBinding.prepare`.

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

Each `{}` default allocates a fresh dictionary.

| Parameter or return | Type | Default | Meaning |
| --- | --- | --- | --- |
| `operation` | `Callable[..., object]` | Required | Callable accepting the upstream dataset via `input_name` and returning a dataset artifact value. |
| `inputs` | `Mapping[str, object]` | `{}` | Extra declared inputs passed to `operation`. Cannot contain `input_name`. |
| `input_name` | `str` | `"dataset"` | Parameter name receiving the upstream dataset. |
| `code_dependencies` | `Sequence[Path]` | `()` | Extra files counted for code identity. |
| `packages` | `Sequence[str]` | `()` | Distribution names that must be installed. |
| `cache` | `Literal["reuse", "never"] \| None` | `None` | Shared cache policy (`None` inherits the callable default `"never"`). |
| `replay_safe` | `bool` | `False` | Replay policy for the preparation step. |
| Returns | `Preparation` | | Frozen preparation declaration. |

Compilation raises `ValueError` if the in-memory function differs from its source file or `inputs` overwrites `input_name`. Callable signature and codec errors match [`Step`](https://docs.mivern.ai/forge/reference/python/pipelines#step).

## `Resolve`

Import `Resolve` from `mivern_forge`. Wraps a callable that inspects a `DatasetDescription` after preparation and returns a role-to-column mapping.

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

Each `{}` default allocates a fresh dictionary.

| Parameter or return | Type | Default | Meaning |
| --- | --- | --- | --- |
| `operation` | `Callable[..., object]` | Required | Callable receiving a `DatasetDescription` via `input_name` and returning `dict[str, str]`. |
| `inputs` | `Mapping[str, object]` | `{}` | Extra declared inputs passed to `operation`. Cannot contain `input_name`. |
| `input_name` | `str` | `"info"` | Parameter name receiving the `DatasetDescription`. |
| `code_dependencies` | `Sequence[Path]` | `()` | Extra files counted for code identity. |
| `packages` | `Sequence[str]` | `()` | Distribution names that must be installed. |
| `cache` | `Literal["reuse", "never"] \| None` | `None` | Shared cache policy (`None` inherits the callable default `"never"`). |
| `replay_safe` | `bool` | `False` | Replay policy for the resolver step. |
| Returns | `Resolve` | | Frozen resolver declaration. |

Compilation raises `ValueError` if the in-memory function differs from its source file or `inputs` overwrites `input_name`. Execution raises `ValueError` if the returned mapping is invalid or names missing columns.

## Dataset adapters (`mivern_forge.adapters.datasets`)

Import `PandasAdapter`, `ParquetAdapter` and `SourceShard` from `mivern_forge.adapters.datasets`. Both adapters require the `pandas` extra and default to `cache="reuse"` and `replay_safe=True`.

### `PandasAdapter`

Reads bounded CSV or Parquet files into `pandas.DataFrame` artifacts and concatenates compatible frames.

```python
PandasAdapter(max_source_bytes: int = 1048576) -> PandasAdapter
```

| Parameter or return | Type | Default | Meaning |
| --- | --- | --- | --- |
| `max_source_bytes` | `int` | `1048576` (1 MiB) | Maximum byte size per ordinary source file, as an exact integer from `1` through `67,108,864` (64 MiB). |
| Returns | `PandasAdapter` | | Adapter exposing `dataset_type: type[DataFrame]` and the methods below. |

Raises `ValueError` if `max_source_bytes` is outside `1` through `67,108,864` or not an exact integer.

| Method | Signature | Behavior and errors |
| --- | --- | --- |
| `read_csv` | `(path: str) -> DataFrame` | Reads one CSV file resolved relative to `base_dir` or absolute, pinning exact bytes at binding and rechecking before parse. Raises `OSError` for missing or unreadable paths, `ValueError` for nonordinary, oversized or changed files, and Pandas parse errors on malformed CSV. |
| `read_parquet` | `(path: str) -> DataFrame` | Reads one Parquet file with the same path resolution, byte pinning and error rules as `read_csv`. |
| `concat` | `(left: DataFrame, right: DataFrame) -> DataFrame` | Appends `left` and `right` rows and resets the index. Bind first if physical column names differ. |

### `ParquetAdapter`

Assembles pinned Parquet shards into a verified sharded table artifact.

```python
from mivern_forge import Step
from mivern_forge.adapters.datasets import ParquetAdapter, SourceShard

parquet = ParquetAdapter()
shards = [
    SourceShard(
        path="part-000.parquet",
        sha256="0" * 64,
        size_bytes=4096,
    )
]
load = Step("load", parquet.read_shards, inputs={"files": shards})
```

```python
ParquetAdapter(
    max_source_bytes: int = 8589934592,
    max_shards: int = 4095,
) -> ParquetAdapter
```

| Parameter or return | Type | Default | Meaning |
| --- | --- | --- | --- |
| `max_source_bytes` | `int` | `8589934592` (8 GiB) | Maximum total declared bytes across all shards. Accepts any positive integer. |
| `max_shards` | `int` | `4095` | Maximum shard count. Accepts any positive integer. The pin list must fit the step's 1 MiB JSON input allowance. |
| Returns | `ParquetAdapter` | | Adapter exposing `dataset_type: type[DatasetInput]` and `read_shards`. |

Raises `ValueError` for bounds that are not positive integers. With no step `limits`, constructor values above the defaults raise the corresponding table publication limit. Forge reserves up to 1 MiB for `table.json` when raising the byte limit and one extra file when raising the shard limit. A field that you set in step `limits` replaces the value from the constructor. The constructor still governs source pins.

| Method | Signature | Behavior and errors |
| --- | --- | --- |
| `read_shards` | `(files: list[SourceShard]) -> TableExport` | Copies ordinary Parquet files in order, verifies pinned SHA-256 digests and byte counts, checks schema agreement and publishes `table.json`. Raises `ValueError` for empty, duplicate, oversized or schema-conflicting shards, Pydantic `ValidationError` for malformed shard fields, and `OSError` for unreadable files. |

If a source path goes through a symlinked folder such as macOS `/tmp`, pass `str(Path(path).resolve())` to `SourceShard`. Forge refuses symlinked source folders when reading the files.

### `SourceShard`

Immutable pin for one Parquet shard file passed to `ParquetAdapter.read_shards`.

```python
SourceShard(*, path: str, sha256: str, size_bytes: int) -> SourceShard
```

| Parameter or return | Type | Default | Meaning |
| --- | --- | --- | --- |
| `path` | `str` | Required | Nonempty file path. |
| `sha256` | `str` | Required | Lowercase 64-character hex SHA-256 digest. |
| `size_bytes` | `int` | Required | Nonnegative integer byte count. |
| Returns | `SourceShard` | | Frozen validated shard pin. |

Invalid or missing fields raise Pydantic `ValidationError`.

## Supporting dataset value types (`mivern_forge.datasets`)

Import `DatasetDescription`, `DatasetInput`, `DatasetRequirement`, `RoleRequirement` and `TableExport` from `mivern_forge.datasets`.

### `DatasetRequirement` and `RoleRequirement`

Validate semantic roles, required splits and group disjointness during dataset execution.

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

Invalid types, blank keys or split names, duplicate splits or `max_items < min_items` raise Pydantic `ValidationError`.

### `DatasetDescription`, `TableExport` and `DatasetInput`

```python
DatasetDescription(
    *,
    columns: dict[str, str],
    rows: int | None,
    shards: int,
    split_names: tuple[str, ...] = (),
) -> DatasetDescription
TableExport(path: Path) -> TableExport
```

`DatasetDescription` is a frozen summary returned by `DatasetInput.describe()` and delivered by `DatasetMetadata`. `TableExport` wraps a closed, task-private directory containing only schema-consistent Parquet shards. Publication raises `ValueError` for unsafe roots, nonordinary files, bad shards or incompatible schemas. Set [`Step.limits`](https://docs.mivern.ai/forge/reference/python/pipelines#step) to change the 8 GiB or 4,096-file default, including the generated `table.json`.

`DatasetInput` is a read-only handle for verified table or DataFrame data in the current process, passed to annotated callables and returned by `.value` for sharded table artifacts.

| Member | Signature or type | Behavior and errors |
| --- | --- | --- |
| `from_dataframe` | `(frame: pd.DataFrame) -> DatasetInput` | Class method adapting an in-memory Pandas DataFrame. |
| `physical_schema` | `pa.Schema` | Reports physical Arrow columns. |
| `fields` | `Mapping[str, str]` | Active semantic role-to-column projection. |
| `describe` | `() -> DatasetDescription` | Returns `DatasetDescription(columns, rows, shards, split_names)`. |
| `select` | `(fields: Mapping[str, str]) -> DatasetInput` | Projects physical columns under semantic role names. Invalid projections raise `ValueError`. |
| `scan_physical` | `(*, columns: Sequence[str] \| None = None, batch_size: int = 1024) -> Iterator[pa.RecordBatch]` | Iterates physical columns (all when `columns=None`). `batch_size` must be `1` through `65,536` or raises `ValueError`. |
| `scan` | `(*, columns: Sequence[str] \| None = None, batch_size: int = 1024) -> Iterator[pa.RecordBatch]` | Iterates logical role columns (all available when `columns=None`). `batch_size` must be `1` through `65,536` or raises `ValueError`. |
| `to_pandas` | `(*, max_rows: int = 100000, max_bytes: int = 67108864) -> pd.DataFrame` | Materializes a DataFrame within nonnegative row and byte limits. Raises `ValueError` for invalid or exceeded limits. |

Read [Bind and validate a dataset](https://docs.mivern.ai/forge/guides/bind-a-dataset) for end-to-end examples.
