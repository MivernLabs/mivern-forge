---
title: Limits
description: Hard bounds on platforms, artifacts, datasets, releases, Hub publishing, compute requests, Modal and checkpoints.
---

This page lists the current size bounds, platform constraints, and execution limits in Mivern Forge.

## Platforms and local control

- Documented local host platforms are macOS and Linux.
- Native Windows is not supported because local control imports `fcntl` and uses nonblocking exclusive `flock` locks alongside SQLite.
- One local controller holds `controller.lock` per workspace at a time. It holds an exclusive lock on `active-run` while it drives the named run.
- Local SQLite state has version 2. The run catalog also reads version 1, and the next run [converts it](https://docs.mivern.ai/forge/concepts/pipelines-steps-runs#upgrade-a-workspace). An older Forge refuses version 2. Forge records remote step attempts in the local workspace.
- Python and YAML `concurrency` must be an exact integer from `1` through `64`.

## Artifact and codec size limits

| Component | Limit |
| --- | --- |
| Callable JSON artifact | Canonical serialized JSON is capped at 1 MiB. Arbitrary Python objects are not pickled. |
| Evaluation artifact | One `evaluation.json` file of at most 1 MiB, including the benchmark identity. |
| Table as a benchmark | A Parquet file holds the versions of pandas and PyArrow that wrote it. After an upgrade, equal rows can give another content digest, and `forge compare` does not rank the runs. Use a file or a directory for a benchmark that has to last. |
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

Forge checks limits after the step returns and before it writes to the store. `HubAdapter` also checks the selected file sizes and count before it downloads. A process that the step left running can still grow a file after that check. Limits are not part of [plan keys or task keys](https://docs.mivern.ai/forge/concepts/identity#plan-keys), which has two effects:

- You can raise a limit and continue the failed run under the same run ID with `--resume` when the step permits replay, or with `forge retry` or `Pipeline.retry`.
- Lowering a limit does not reject an artifact that an earlier run already published. Forge verifies and reuses it.

Publication needs free disk space for a second copy of the output. Forge also reads the whole output again each time it verifies it.

## Adapter limits

| Adapter | Limit |
| --- | --- |
| `HubAdapter` | A nonempty selection within the step's artifact limits. Forge reads the files and their sizes from the Hub before it downloads them. Publication checks the actual output. |
| `PandasAdapter` | `max_source_bytes` defaults to 1 MiB per ordinary source file and allows `1` through `67,108,864` bytes (64 MiB). |
| `ParquetAdapter` | Defaults and upper caps are 8 GiB of declared source bytes and 4,095 shards. The published table adds `table.json` and must still stay within sharded table publication caps. |
| `SentenceTransformersAdapter` local model directory | Nonempty ordinary local directory. `max_model_files` defaults to 64 files and `max_model_bytes` to 256 MiB, and both accept any positive integer. The directory can have twice as many entries as files. Symlinks, remote model IDs, and any non-`None` `revision` are rejected. |
| `SentenceTransformersAdapter` model from an earlier step | The [`limits`](https://docs.mivern.ai/forge/reference/limits#raise-a-limit) of the step that made the model. `max_model_files` and `max_model_bytes` do not apply. |
| `SentenceTransformersAdapter` model metadata | Applies to both kinds of model. Loader metadata and selected configuration files are capped at 1 MiB each. A model's `modules.json` may list only the native `Transformer`, `Pooling`, and `Normalize` modules. Configurations that require external weights, such as PEFT adapters, are rejected. |
| `SentenceTransformersAdapter` Hub export | Does not upload to Hugging Face Hub (`push_to_hub=False`). |

## Release bundle limits

A release allows up to 10,000 entries per folder. Forge counts files and
direct subfolders, including the generated `README.md` at the root. Use
`--include` to select fewer files or `--card-only` to release the card alone.

Forge checks license identifiers from user cards and pinned Hub cards.
Repositories that a step downloads outside `HubAdapter` are outside this
check's view. A license finding records a missing declaration, an unknown
license of the card or a source, a base model mismatch or a restricted source
license.
Forge compares identifiers, names and links.

The scan finds secrets with known prefixes for Hugging Face, AWS, GitHub,
GitLab, OpenAI, Anthropic, Google, Slack and Stripe. It also finds private key
blocks. It cannot find passwords, keys for other services, AWS secret access
keys or personal data. It misses secrets that are encoded, such as Base64 or
UTF-16, split across values, inside images or inside unrecognized compressed
content such as compressed HDF5 datasets. Forge does not support Arrow streams
from before version 0.15 or pickle protocol 0.

Scanning most files needs less than 100 MB of memory. Parquet and Arrow can
need more, depending on how the files were written. A measured scan of a
300 MB Parquet file of images used about 700 MB.

## Publish limits

One publish adds, replaces and deletes at most 100 files together. Forge refuses
more before it sends anything. The Hub
[recommends 50 to 100 files for one commit](https://huggingface.co/docs/hub/repositories-recommendations).
Use `--include` for several smaller releases.

- The limit of 10,000 entries per folder counts the files that stay in the
  repository too.
- Forge refuses a release that has a file where the repository has a folder, or
  the other way round. Delete the old one on the Hub first.
- A `.gitignore` in the repository can keep files out of an upload. Forge then
  stops before `main` changes.
- Forge creates only private repositories. Create a public one, or change the
  visibility, on the Hub.
- The scan has the gaps that [Release bundle limits](https://docs.mivern.ai/forge/reference/limits#release-bundle-limits)
  lists. A preview without findings does not prove that a release has no secret.
- A publish holds the workspace lock until it ends, so no run starts in that
  workspace during an upload.
- Forge waits at most 300 seconds for each reply of the Hub. A connection that
  still moves data has no limit in total.
- If the history of `main` was rewritten during a publish, Forge cannot tell
  whether that publish reached `main`. It writes no receipt for it.
- If a file name of the release looks like a secret, Forge hides the progress
  bars of the Hub client. It refuses to upload while
  `HF_HUB_DISABLE_PROGRESS_BARS=0` is set, because the client then shows them.
- An older Forge or another program can change the repository between two
  publishes. The next preview shows the result.

The automatic tests use the real Hub client with a local stand-in for the Hub.
One [publish to the real Hub](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-qwen-publish-run.md) created a
private repository and uploaded 1.0 GB through Xet storage. The tests turn Xet off
and use the older upload path.

These points about the real Hub are `unverified`:

| Point | What Forge does |
| --- | --- |
| The status code when `main` moved before the last commit | Forge reads the history and does not use the code. |
| Whether the Hub compares uploaded bytes with their SHA-256 | Forge compares the size and the digest that the Hub lists. It does not download the files again. |
| How long the Hub works on one commit | Forge waits up to 120 seconds after the reply is lost, then asks you to run the command again. |
| The errors for full storage, and for a token that can write but not create | Forge names the status code and both causes. |
| Whether a branch, commit or repository is always visible at once after it was created | It was in the one publish. Forge stops with an error if it is not. Run the same command again. |

## Compute requests

- Compute requests run on the local machine unless you pass a Modal profile. The local limits below apply without a profile.
- `gpus` discovers NVIDIA GPUs through `nvidia-smi` and accepts up to `8` GPUs per step. Apple GPUs and AMD GPUs are not supported.
- Forge starts one process per step, not one per GPU. A multi-GPU step starts its own launcher.
- `cpu`, `memory`, and `local_disk` are lower limits checked at planning time. Forge does not limit a step to them or reserve them.
- Inside one workspace, two steps never hold the same GPU at the same time. Two workspaces on one machine do not coordinate GPU assignments. Give each workspace a different `CUDA_VISIBLE_DEVICES` when you start Forge.
- A step waiting for GPUs uses one of the `concurrency` slots.
- A process that leaves its process group, for example with `setsid`, escapes Forge's automatic cleanup.
- If a prior Forge process was killed and Forge cannot tell whether a leftover process belongs to the step, the attempt becomes `unknown`, its GPUs stay reserved, Forge prints the process IDs, and that run stops.

## Modal execution limits

- A Modal profile places each step with a compute request in its own job. Each
  job runs on one node. The GPU count limits depend on the device.
- The profile requires an existing version 2 Modal Volume. Forge uploads local
  input files and stores remote step outputs on that Volume.
- The maximum step duration plus a 30-second finish margin must fit within the
  24-hour function timeout. The sum of `max_queue_time`, `max_duration` and the
  finish margin must stay below seven days.

See the [Modal step guide](https://docs.mivern.ai/forge/guides/run-on-modal) for supported
requests, time limits and how to read outputs.

## Checkpoints

- The `FORGE_CHECKPOINT_DIR` protocol applies to steps with a compute request, locally or with a profile.
- Your trainer loads its own checkpoint from `FORGE_RESUME_DIR`. Forge checks the bytes of the files and knows nothing about their content.
- Checkpoints use disk or Volume storage until you delete them with [`forge prune`](https://docs.mivern.ai/forge/reference/cli/prune). It deletes them only for a step with a whole result in the same run.
- `forge prune` leaves the partial outputs of failed attempts, and the inputs that Forge uploaded to `copies/` on a Volume.
- `forge prune` deletes working copies in `work/`. If a step returned the text of a path in its work directory, that path then leads nowhere. Return a [`FileExport` or `DirectoryExport`](https://docs.mivern.ai/forge/concepts/artifacts#files-and-directories) to keep the files.
- Two workspaces that share an artifact store and have the same run ID share the checkpoints of that run only through `forge retry --checkpoint`. A `forge prune` in the workspace that saved them takes them from the other one too.
- A job that Forge lost, and that you replaced with `forge retry`, can still write files. They show up in the next `forge prune` preview.
- A local checkpoint takes its size twice while your trainer keeps its own copy.
- At the start of a save, Forge makes hard links to the files of the checkpoint. If your trainer deletes the checkpoint after that, the save still works, and the files take disk space until it ends. A checkpoint that is deleted earlier, or on a file system without hard links, can be lost.
- If your trainer completes several checkpoints during one upload, Forge saves only the newest of them.
- After a failure, Forge saves the newest checkpoint for at most 10 minutes. At a provider, it also stops 15 seconds after the time limit of the step. After a preemption, it stops after 10 seconds. If that is too short for your files, the next start uses an older checkpoint.
- At Modal, an upload of a checkpoint that takes more than an hour fails. Forge then starts it again.
- A step that succeeds ends the upload of its last checkpoint.
- Forge does not copy checkpoints between file locations. A step that moves to another Volume starts from the beginning.
- The check of a checkpoint reads every byte before your code runs. At a provider, that time counts toward `max_duration`.
- `SentenceTransformersAdapter.train` saves checkpoints only with `save_steps` in its recipe, and keeps two of them in the folder of the trainer. `SentenceTransformersAdapter.fine_tune` saves none.
- An [internal registered operation](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/internals/learning-operations.md) can also publish checkpoint artifacts through [`TaskContext.checkpoints`](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/internals/learning-operations.md#publish-native-checkpoints-from-a-registered-operation) when its local runner enables it.

## Cancellation, Ctrl-C, and replay limits

- `forge cancel` accepts runs in the local workspace, including runs with Modal steps. Forge has no public `Pipeline.cancel()` method.
- Forge looks for requests of other runs between steps, so a long step delays them.
- For a step without a compute request, step code stops on cancellation only when it calls `current_task_context().check_cancelled()`. A step with a compute request and the processes it started end at once without help from step code.
- A cancelled local `forge run` or `forge retry` exits `3`. In a pipe or with `--json` it reports `"status": "cancelled"` on stdout.
- Ctrl-C interrupts a local `forge run` or `forge retry`. Forge exits `130` without a traceback and prints the run ID and resume command on stderr once it has started the run. The run and its unfinished steps then show as `interrupted` in the run catalog. Python callers of `Pipeline.run()` and `Pipeline.retry()` receive `KeyboardInterrupt`.
- In parallel local runs, Forge stops scheduling steps and ends active steps with a compute request along with their child processes. For active steps without a compute request, Forge signals them through `current_task_context().check_cancelled()` and waits for their worker threads to exit. An in-process step that blocks or ignores the interruption can delay exit, because Forge cannot forcibly stop in-process Python threads, and those steps must stop and reap any subprocesses they start.
- A run also shows as `interrupted` when its controller was killed. In a workspace that is not converted yet, runs from Forge versions without `active-run` show the saved status.
- Forge reads and hashes every result that a run already has when you resume it or attach to it again. The time grows with the size of the saved files.
- Forge automatically starts a new attempt only for a step with a compute request and `replay_safe=True` after an infrastructure failure (the machine or a Forge helper process failed, not the step code). Each step gets at most 2 automatic attempts in one run, and this limit has no setting. Failures of the step code (including a step killed by a signal, such as out-of-memory), timeouts, and cancellations get no automatic attempt.
- On resume, Forge reuses verified outputs and refuses to replay an incomplete step unless it was already replay-safe. Use `forge retry` or `Pipeline.retry` to approve one more attempt of one step in a local run without changing the plan. Both accept runs with Modal steps. Marking a callable step `replay_safe=True` afterward changes the compiled plan and requires a new run ID.
