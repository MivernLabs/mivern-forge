# Limits

This page lists the current size bounds, platform constraints, and execution limits in Mivern Forge.

## Platforms and local control

- Documented local host platforms are macOS and Linux.
- Native Windows is not supported because local control imports `fcntl` and uses nonblocking exclusive `flock` locks alongside SQLite.
- One local controller holds `controller.lock` per workspace at a time. It holds an exclusive lock on `active-run` while it drives the named run.
- Local SQLite state has version 2. The run catalog also reads version 1, and the next run [converts it](../concepts/pipelines-steps-runs.md#upgrade-a-workspace). An older Forge refuses version 2. Hosted worker state is temporary and does not appear in the local catalog.
- `LocalExecutor` `concurrency` must be an exact integer from `1` through `64`.

## Artifact and codec size limits

| Component | Limit |
| --- | --- |
| Callable JSON artifact | Canonical serialized JSON is capped at 1 MiB. Arbitrary Python objects are not pickled. |
| Set inputs and default values | Python gives the items of a set of strings another order in each process, and the order is part of the result key. A step with such an input or default value therefore reuses no result of an earlier process. Pass a sorted list instead. With a compute request, a set that is a default value also stops the step before its code runs. Pass it through `inputs`. |
| Pipeline result (`PipelineResult.as_dict()`) | Canonical serialized JSON of the whole result (also used by `forge run`) is capped at 1 MiB. |
| DataFrame artifact | Stored as one `data.parquet` file. Does not apply the sharded table limits. |
| `FileExport` file | Exactly 1 ordinary file of at most 512 MiB by default. It may be empty. No symlinks. Must be inside the task work directory. |
| `DirectoryExport` and `ModelExport` directory | At least 1 file. By default at most 4,096 ordinary files, 8,192 filesystem entries and 512 MiB total. No symlinks. Must be a private directory strictly inside the task work directory. |
| Sharded Parquet table | 1 through 4,095 Parquet shards, at most 4,096 files total, at most 8,192 filesystem entries, and at most 8 GiB total including `table.json`. All files must be ordinary and all shards must share a compatible schema. |
| Sharded table descriptor and Parquet footers | `table.json` and each Parquet file footer are capped at 1 MiB each. |
| `DatasetInput.scan` / `scan_physical` | `batch_size` must be `1` through `65,536`. |
| `DatasetInput.to_pandas` | Defaults to `max_rows=100,000` and `max_bytes=64 MiB`. Checks both accumulated Arrow buffers and resulting DataFrame size, and both representations can coexist in memory during conversion. |
| Disjoint-group validation | Exact `disjoint_groups` check caps its index at 1,000,000 groups. |
| Nested `DatasetBinding` | Cyclic bindings and nesting deeper than 32 levels are rejected. |

### Raise a limit

Set `limits` on a callable step that returns a `FileExport`, `DirectoryExport` or `ModelExport`. A callable step has one output, so the step's limits are that output's limits.

```python
from mivern_forge import ArtifactLimits, Step

Step("train", train, limits=ArtifactLimits(max_bytes=8 * 1024**3, max_files=10_000))
```

```yaml
steps:
  train:
    operation: {python: ./train.py:train}
    limits: {max_bytes: 8589934592, max_files: 10000}
```

| Field | Default | Meaning |
| --- | --- | --- |
| `max_bytes` | `536870912` (512 MiB) | Largest total size of the output's files. |
| `max_files` | `4096` | Largest number of files. A directory or model may hold twice this many filesystem entries, counting subdirectories. |

Both fields accept any positive integer, and Forge has no upper cap. A lower value makes the limit stricter. Forge rejects `limits` during planning on steps with other output types and on registered operations.

Forge checks limits once, after the step returns and before it writes to the store. A process that the step left running can still grow a file after that check. Limits are not part of [plan keys or task keys](../concepts/identity.md#plan-keys), which has two effects:

- You can raise a limit and continue the failed run under the same run ID with `--resume` when the step permits replay, or with `forge retry` or `Pipeline.retry`.
- Lowering a limit does not reject an artifact that an earlier run already published. Forge verifies and reuses it.

Publication needs free disk space for a second copy of the output. Forge also reads the whole output again each time it verifies it.

## Adapter limits

| Adapter | Limit |
| --- | --- |
| `PandasAdapter` | `max_source_bytes` defaults to 1 MiB per ordinary source file and allows `1` through `67,108,864` bytes (64 MiB). |
| `ParquetAdapter` | Defaults and upper caps are 8 GiB of declared source bytes and 4,095 shards. The published table adds `table.json` and must still stay within sharded table publication caps. |
| `SentenceTransformersAdapter` local model directory | Nonempty ordinary local directory with at most 64 files, 128 entries, and 256 MiB total. Loader metadata and selected configuration files are capped at 1 MiB each. A model's `modules.json` may list only the native `Transformer`, `Pooling`, and `Normalize` modules. Symlinks, configurations requiring external weights, remote model IDs, and any non-`None` `revision` are rejected. |
| `SentenceTransformersAdapter` Hub export | Does not upload to Hugging Face Hub (`push_to_hub=False`). |

## Compute requests

- Compute requests run on the local machine only. Modal refuses any pipeline that has a step with `compute`.
- `gpus` discovers NVIDIA GPUs through `nvidia-smi` and accepts up to `8` GPUs per step. Apple GPUs and AMD GPUs are not supported.
- Forge starts one process per step, not one per GPU. A multi-GPU step starts its own launcher.
- `cpu`, `memory`, and `local_disk` are lower limits checked at planning time. Forge does not limit a step to them or reserve them.
- Inside one workspace, two steps never hold the same GPU at the same time. Two workspaces on one machine do not coordinate GPU assignments. Give each workspace a different `CUDA_VISIBLE_DEVICES` when you start Forge.
- A step waiting for GPUs uses one of the `concurrency` slots.
- A process that leaves its process group, for example with `setsid`, escapes Forge's automatic cleanup.
- If a prior Forge process was killed and Forge cannot tell whether a leftover process belongs to the step, the attempt becomes `unknown`, its GPUs stay reserved, Forge prints the process IDs, and that run stops.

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

- Forge saves and restores checkpoints only for steps with a compute request, on this machine or with a profile. Other local steps get no `FORGE_CHECKPOINT_DIR`.
- Your trainer loads its own checkpoint from `FORGE_RESUME_DIR`. Forge checks the bytes of the files and knows nothing about their content.
- Forge deletes no checkpoint. Checkpoints use disk or Volume storage until you remove them.
- A local checkpoint takes its size twice while your trainer keeps its own copy.
- If your trainer completes several checkpoints during one upload, Forge saves only the newest of them.
- After a failure, Forge saves the newest checkpoint for at most 10 minutes. At a provider, it also stops 15 seconds after the time limit of the step. After a preemption, it stops after 10 seconds. If that is too short for your files, the next start uses an older checkpoint.
- At Modal, an upload of a checkpoint that takes more than an hour fails. Forge then starts it again.
- A step that succeeds ends the upload of its last checkpoint.
- Forge does not copy checkpoints between file locations. A step that moves to another Volume starts from the beginning.
- The check of a checkpoint reads every byte before your code runs. At a provider, that time counts toward `max_duration`.
- `SentenceTransformersAdapter.train` and `SentenceTransformersAdapter.fine_tune` disable checkpoint saving and pass `resume_from_checkpoint=False`.
- Built-in Modal profiles can declare `profile.checkpoints` to provide a hosted checkpoint publisher to custom task code only.

## Cancellation, Ctrl-C, and replay limits

- `forge cancel` works on local runs only. Forge has no public `Pipeline.cancel()` method.
- Forge looks for requests of other runs between steps, so a long step delays them.
- For a step without a compute request, step code stops on cancellation only when it calls `current_task_context().check_cancelled()`. A step with a compute request and the processes it started end at once without help from step code.
- A cancelled local `forge run` or `forge retry` exits `3` and reports `"status": "cancelled"` on stdout.
- Ctrl-C interrupts a local `forge run` or `forge retry`. Forge exits `130` without a traceback and prints the run ID and resume command on stderr once it has started the run. The run and its unfinished steps then show as `interrupted` in the run catalog. Python callers of `Pipeline.run()` and `Pipeline.retry()` receive `KeyboardInterrupt`.
- In parallel local runs, Forge stops scheduling steps and ends active steps with a compute request along with their child processes. For active steps without a compute request, Forge signals them through `current_task_context().check_cancelled()` and waits for their worker threads to exit. An in-process step that blocks or ignores the interruption can delay exit, because Forge cannot forcibly stop in-process Python threads, and those steps must stop and reap any subprocesses they start.
- A run also shows as `interrupted` when its controller was killed. In a workspace that is not converted yet, runs from Forge versions without `active-run` show the saved status.
- Forge reads and hashes every result that a run already has when you resume it or attach to it again. The time grows with the size of the saved files.
- Forge automatically starts a new attempt only for a step with a compute request and `replay_safe=True` after an infrastructure failure (the machine or a Forge helper process failed, not the step code). Each step gets at most 2 automatic attempts in one run, and this limit has no setting. Failures of the step code (including a step killed by a signal, such as out-of-memory), timeouts, and cancellations get no automatic attempt.
- On resume, Forge reuses verified outputs and refuses to replay an incomplete step unless it was already replay-safe. Use `forge retry` or `Pipeline.retry` to approve one more attempt of one step in a local run without changing the plan. `forge retry` and `Pipeline.retry` work for local runs only. Marking a callable step `replay_safe=True` afterward changes the compiled plan and requires a new run ID.
