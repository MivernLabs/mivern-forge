---
title: Datasets
description: Learn how DatasetBinding lowers preparation, column resolution and row validation into static graph steps.
---

Forge separates raw data ingestion from consumer requirements. A dataset step produces a verified DataFrame or sharded Parquet table, and each consumer binds that dataset to the semantic roles it needs.

## Four dataset declarations

Forge provides four package-root declarations for dataset workflows:

- `DatasetBinding` connects an upstream table or DataFrame artifact to one consumer. It can chain ordered `Preparation` transforms, map physical column names to semantic roles through `fields`, and enforce a `DatasetRequirement`.
- `Preparation` wraps a Python callable that takes a dataset artifact (by `input_name`, default `"dataset"`) and returns a transformed dataset artifact.
- `Resolve` wraps a Python callable that inspects a `DatasetDescription` (by `input_name`, default `"info"`) after all preparations complete and returns a role-to-column mapping.
- `DatasetMetadata` requests a `DatasetDescription` for a step output, artifact reference, or `DatasetBinding` as an explicit step input, even when you do not use `Resolve`.

## Lowering into the static graph

Before execution begins, Forge lowers every `DatasetBinding`, `Preparation`, `Resolve`, and `DatasetMetadata` declaration into ordinary graph steps:

1. Each `Preparation` becomes a step that consumes the previous dataset artifact in order.
2. When `Resolve` is present, Forge inserts a describe step on the prepared dataset before its own `fields` mapping runs. When `DatasetMetadata` wraps a `DatasetBinding`, Forge runs the binding's validation first so `DatasetMetadata` sees the projected column names. The built-in `describe()` produces a `DatasetDescription` with column types (`columns`), row count (`rows`), shard count (`shards`), and an empty `split_names` tuple.
3. A `Resolve` callable runs on that `DatasetDescription` to compute the `fields` mapping.
4. A validation step checks the prepared dataset against the resolved role mapping and combined requirements before the consumer executes.

Because lowering happens during planning, the graph shape stays fixed. A `Resolve` function can choose which columns map to which roles at runtime, and it cannot add or remove pipeline steps. Generated describe and validate steps default to `cache="reuse"`.

## Semantic roles and validation

A `fields` mapping translates consumer role names (such as `query` and `positive`) to physical column names (such as `question` and `paraphrase`). You can supply `fields` in four ways:

- A static dictionary (`{"query": "question", "positive": "paraphrase"}`).
- A `Resolve` declaration computed from dataset metadata.
- A JSON mapping produced by another step output or artifact.
- `None`, which tells Forge to match existing column names directly against consumer requirements.

Before the consumer runs, Forge validates the binding strictly:

- Every required semantic role must map to a distinct existing physical column.
- Physical column types and every row value must satisfy the declared `RoleRequirement` rules:
  - `text` requires nonblank text.
  - `text_list` requires a list of nonblank text items within `min_items` (default `1`) and optional `max_items`.
  - `id` requires nonblank text or integers.
  - `number` requires finite integers or floats (excluding booleans).
  - `nonnull` rejects nulls and nonfinite floats.
- If `required_splits` is set, the dataset needs a mapped or default `split` column of nonblank strings, and every listed split name must appear in the dataset.
- If `disjoint_groups` is `True`, the dataset needs a mapped or default `split` column of nonblank strings and a mapped or default `group` column of nonblank strings or integers. Forge checks that no group identifier appears in more than one split (up to 1,000,000 unique groups).

Forge validation is strictly read-only. Forge performs no automatic label discovery, row sampling, filtering, type coercion, or row dropping.

## Projection and provenance

After validation passes, Forge passes a `DatasetInput` view to consumers that accept it, projecting physical columns under their logical role names while keeping the original artifact unchanged on disk. Forge records the validation evidence in the consumer output's provenance.

When you pass a `DatasetBinding` inside a `TrainingRequest` to `SentenceTransformersAdapter.train`, the training adapter automatically adds its objective requirements (for example, `query` and `positive` for `mnrl`, plus `negative` for `mnrl_hard_negatives` and `triplet`) to any explicit `DatasetRequirement` on the binding.

## Tabular adapters

Forge ships two dataset adapters behind the `pandas` extra:

- `PandasAdapter` reads single CSV or Parquet files (default cap 1 MiB, configurable up to 64 MiB) and concatenates two DataFrames with `concat`. During planning, it fingerprints the exact source file bytes and rechecks them before parsing.
- `ParquetAdapter` reads an ordered list of pinned `SourceShard` records (path, SHA-256, and byte size; up to 4,095 shards and 8 GiB total), verifies every shard's bytes and schema agreement, and publishes a closed `TableExport`.

Both adapters default to `cache="reuse"` and `replay_safe=True`.

## Related pages

- [Train and evaluate a model](https://docs.mivern.ai/forge/getting-started/first-ml-pipeline)
- [Python API reference](https://docs.mivern.ai/forge/reference/python)
- [YAML schema reference](https://docs.mivern.ai/forge/reference/yaml-schema)
- [Limits](https://docs.mivern.ai/forge/reference/limits)
