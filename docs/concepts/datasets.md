---
title: Datasets
description: Learn how DatasetBinding expands preparation, column resolution and row validation into checked pipeline steps.
---

Training for hours only to find a misspelled column, a blank text row, or a test leak wastes GPU time. Forge catches those mistakes before training starts.

One step loads raw CSV or Parquet files into a verified table. Each consumer then attaches a `DatasetBinding` that maps physical columns to expected roles and checks every row before the consumer runs.

## How a binding runs

The [bind-a-dataset pipeline](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/bind-a-dataset/bind.yaml) declares only two steps: `source` reads `text.csv`, and `counts` binds it with a `clean_text` preparation and a `disjoint_groups` check. Running it from `examples/how-to/bind-a-dataset` executes four steps:

```bash
forge run bind.yaml --workspace binding-runs --run-id first
```

```text
forge: 19:48:03 Run first of pipeline bind-text, 4 steps
forge: 19:48:03 · source                    started   in this process
forge: 19:48:03 ✓ source                    done      in 0.28s
forge: 19:48:03 · counts.dataset.prepare.0  started   in this process
forge: 19:48:03 ✓ counts.dataset.prepare.0  done      in 0.24s
forge: 19:48:04 · counts.dataset.validate   started   in this process
forge: 19:48:04 ✓ counts.dataset.validate   done      in 0.13s
forge: 19:48:04 · counts                    started   in this process
forge: 19:48:04 ✓ counts                    done      in 0.17s
forge: 19:48:04 ✓ Run first succeeded in 1s, 4 steps done
```

Now add one bad row to `text.csv` that puts group `a` into both `train` and `test`, and run again as `second`:

```text
forge: 19:48:09 · counts.dataset.validate   started   in this process
forge: 19:48:09 ✗ counts.dataset.validate   failed    after 0.09s
forge: 19:48:09 · counts                    skipped   Forge did not start the step
forge: 19:48:09 ✗ Run second failed in 0.63s, 2 steps done
forge: Step counts.dataset.validate failed. ValueError: Dataset group occurs in multiple splits
```

(The two earlier lines showing `source` and `counts.dataset.prepare.0` are omitted.)

Validation caught the split leak and blocked `counts` from starting.

## Four building blocks

During planning, Forge expands every dataset declaration into ordinary graph steps, so the graph shape stays fixed. Generated describe and validate steps default to `cache="reuse"` and `replay_safe=True`.

- `DatasetBinding` attaches preparations, column mappings (`fields`), and a `DatasetRequirement` to an upstream table.
- `Preparation` wraps a Python transform that runs before validation.
- `Resolve` inspects dataset metadata after preparations and returns a role-to-column mapping dynamically.
- `DatasetMetadata` passes a dataset's schema and row count into any step as an input.

You can pass `fields` as a static dictionary, a `Resolve` function, a JSON mapping from another step, or `None` to match existing column names directly.

## Role checks

Validation is strictly read-only. Forge never drops rows, coerces types, samples data, or guesses labels.

| Rule | What Forge checks |
| --- | --- |
| Distinct columns | Every required role maps to a distinct existing column. |
| `text` | Every value is a nonblank string. |
| `text_list` | List of nonblank strings within `min_items` and `max_items`. |
| `id` | Every value is a nonblank string or integer. |
| `number` | Every value is a finite integer or float, not a boolean. |
| `nonnull` | No nulls, NaN values, or infinities. |
| `required_splits` | Every listed split name appears in the `split` column. |
| `disjoint_groups` | No `group` ID appears in two splits (up to 1,000,000 groups). |

When validation passes, a consumer accepting `DatasetInput` sees the logical role names while the stored table stays untouched. `SentenceTransformersAdapter.train` adds its recipe's required roles (such as `query` and `positive`) automatically.

## Tabular adapters

The `pandas` extra provides two adapters, both defaulting to `cache="reuse"` and `replay_safe=True`. `PandasAdapter` fingerprints and reads one CSV or Parquet file (default 1 MiB, up to 64 MiB). `ParquetAdapter` checks and reads an ordered list of SHA-256-pinned Parquet shards (4,095 shards and 8 GiB by default). Raise those source limits in the adapter constructor. For a step that writes its own `TableExport`, set `ArtifactLimits` on the step. See [Forge limits](https://docs.mivern.ai/forge/reference/limits#artifact-and-dataset-limits).

Next, follow [Bind and validate a dataset](https://docs.mivern.ai/forge/guides/bind-a-dataset) to write a Python or YAML binding pipeline.
