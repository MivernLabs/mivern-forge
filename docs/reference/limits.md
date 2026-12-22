# Limits

This page lists the current size bounds, platform constraints, and execution limits in Mivern Forge.

## Platforms and local control

- Documented local host platforms are macOS and Linux.
- Native Windows is not supported because local control imports `fcntl` and uses nonblocking exclusive `flock` locks alongside SQLite.
- One local controller holds `controller.lock` per workspace at a time.
- `LocalExecutor` `concurrency` must be an exact integer from `1` through `64`.

## Artifact and codec size limits

| Component | Limit |
| --- | --- |
| Callable JSON artifact | Canonical serialized JSON is capped at 1 MiB. Arbitrary Python objects are not pickled. |
| Pipeline result (`PipelineResult.as_dict()`) | Canonical serialized JSON of the whole result (also used by `forge run`) is capped at 1 MiB. |
| DataFrame artifact | Stored as one `data.parquet` file. Does not apply the sharded table limits. |
| `ModelExport` directory | At least 1 file, at most 4,096 ordinary files, at most 8,192 filesystem entries, and at most 512 MiB total. No symlinks. Must be a private directory strictly inside the task work directory. |
| Sharded Parquet table | 1 through 4,095 Parquet shards, at most 4,096 files total, at most 8,192 filesystem entries, and at most 8 GiB total including `table.json`. All files must be ordinary and all shards must share a compatible schema. |
| Sharded table descriptor and Parquet footers | `table.json` and each Parquet file footer are capped at 1 MiB each. |
| `DatasetInput.scan` / `scan_physical` | `batch_size` must be `1` through `65,536`. |
| `DatasetInput.to_pandas` | Defaults to `max_rows=100,000` and `max_bytes=64 MiB`. Checks both accumulated Arrow buffers and resulting DataFrame size, and both representations can coexist in memory during conversion. |
| Disjoint-group validation | Exact `disjoint_groups` check caps its index at 1,000,000 groups. |
| Nested `DatasetBinding` | Cyclic bindings and nesting deeper than 32 levels are rejected. |

## Adapter limits

| Adapter | Limit |
| --- | --- |
| `PandasAdapter` | `max_source_bytes` defaults to 1 MiB per ordinary source file and allows `1` through `67,108,864` bytes (64 MiB). |
| `ParquetAdapter` | Defaults and upper caps are 8 GiB of declared source bytes and 4,095 shards. The published table adds `table.json` and must still stay within sharded table publication caps. |
| `SentenceTransformersAdapter` local model directory | Nonempty ordinary local directory with at most 64 files, 128 entries, and 256 MiB total. Loader metadata and selected configuration files are capped at 1 MiB each. A model's `modules.json` may list only the native `Transformer`, `Pooling`, and `Normalize` modules. Symlinks, configurations requiring external weights, remote model IDs, and any non-`None` `revision` are rejected. |
| `SentenceTransformersAdapter` Hub export | Does not upload to Hugging Face Hub (`push_to_hub=False`). |

## Modal execution limits

- Built-in Modal profiles are CPU-only and execute one serial graph on a single worker. There is no GPU field and no per-step mixed placement field.
- A Modal run admits at most 64 compiled steps, counting generated dataset steps.
- The authored control payload for a hosted Modal request or result is capped at 960 KiB.
- Plan, execute, and verify run as separate hosted phases.
- Built-in Modal rejects any `SentenceTransformersAdapter` device other than `"cpu"` and requires known dataset and model paths to stay under `profile.paths.resources`.
- Built-in Modal rejects `resume=True` and `--resume` because worker SQLite state is temporary and discarded.
- Canonical JSON of `executor.profile` is capped at 32 KiB.
- `profile.python_references` and `profile.code_dependencies` each allow at most 256 unique strings. Admitted image files must be ordinary files outside the Volume mount and at most 1 MiB each.
- `profile.volume.version` must be `1`, and `mount_path` cannot be `/`, `/root`, or `/tmp`.
- `profile.resources.max_control_bytes` must be `1,048,576` (1 MiB), and `max_log_entries` must be `1` through `1,000`.
- YAML `executor.type` supports only `local` and `modal`. Custom non-Modal `ExecutionAdapter` subclasses are available only in Python.

## Remote artifact access

Hosted Modal runs return `RemoteArtifactValue` objects whose payloads remain on the mounted remote volume. Calling `.path` or `.value` locally raises `ValueError("Remote artifacts require executor-side access or an explicit transfer")`. Read remote payloads inside a hosted step or arrange an explicit transfer outside those accessors.

## Checkpoints

- Default local `Pipeline.run()` does not expose a checkpoint publisher or automatic checkpoint recovery.
- `SentenceTransformersAdapter.train` and `SentenceTransformersAdapter.fine_tune` disable checkpoint saving and pass `resume_from_checkpoint=False`.
- Built-in Modal profiles can declare `profile.checkpoints` to provide a hosted checkpoint publisher to custom task code only.

## Cancellation, Ctrl-C, and replay limits

- Forge has no `cancel` command or public `Pipeline.cancel()` method.
- Step code that calls `current_task_context().check_cancelled()` stops at those checks when a cancellation is recorded.
- A cancelled local `forge run` exits `3` and reports `"status": "cancelled"` on stdout.
- Ctrl-C interrupts a local `forge run`. Forge exits `130` without a traceback and prints the run ID and resume command on stderr once it has started the run. The saved run and unfinished active attempts stay `running`. Python callers of `Pipeline.run()` receive `KeyboardInterrupt`.
- In parallel local runs, Forge stops scheduling steps, signals active steps through `current_task_context().check_cancelled()`, and waits for its worker threads to exit. A step that blocks or ignores the interruption can delay exit. Forge cannot forcibly stop in-process Python threads. Steps that start subprocesses must stop and reap them as part of their own cleanup.
- On resume, Forge reuses verified outputs and refuses to replay an incomplete step unless it was already replay-safe. Marking a callable step `replay_safe=True` afterward changes the compiled plan and requires a new run ID.
