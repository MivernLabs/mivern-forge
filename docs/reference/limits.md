---
title: Limits
description: Hard bounds on platforms, artifacts, datasets, releases, Hub publishing, compute requests, Modal, Vast.ai and checkpoints.
---

Use this page to look up hard numeric bounds, units and failure behavior across Forge. For feature concepts and workflows, follow the links in each section.

## Platforms and local control

| Limit | Value | Unit | Beyond the limit |
| --- | --- | --- | --- |
| Supported local OS | macOS, Linux | OS | Native Windows fails at import because local control uses POSIX `fcntl` and `flock`. |
| Python version | `>= 3.11` | version | Older Python versions are unsupported. |
| Active controllers per workspace | `1` | process | A second controller fails with `Another local controller owns this workspace`. |
| `concurrency` | `1` to `64` | steps | Construction or YAML loading fails with `ValueError`. |
| Values of `each` for one step | `10,000` | values | A list in the pipeline fails at planning with `ValueError`. A list from an earlier step fails the step that uses `each`. A step over the saved results of another step with `each` has the same number of parts. |
| Failed parts of a step with `each` (`max_failed_parts`) | `1` to `10,000` (`10` default) | different parts | Forge stops starting new parts and stops running ones. Equal values count as one part, each step in a chain has its own limit, and errors list at most `10` failures. Rejected without `each`, and omitted from plan and task keys so you can raise it and resume. See [Choose how many parts may fail](https://docs.mivern.ai/forge/guides/run-a-step-for-each-file#choose-how-many-parts-may-fail). |
| Provenance source snapshot file | `10` | MiB | Larger tracked files are omitted from the snapshot archive and listed as skipped. |
| Git provenance probe timeout | `30` | seconds | Git metadata is omitted from provenance without failing the run. |

## Artifact and dataset limits

| Limit | Value | Unit | Beyond the limit |
| --- | --- | --- | --- |
| JSON input or output of a Python step | `1` | MiB | The step fails with `ValueError` and saves no artifact. |
| Evaluation artifact (`evaluation.json`) | `1` | MiB | Publication or read fails with `ValueError`. |
| `PipelineResult.as_dict()` JSON | `1` | MiB | `as_dict()` and `forge run` JSON serialization fail with `ValueError`. |
| `FileExport` files | `1` | file | Publication fails with `ValueError` for directories, symlinks or paths outside `workdir`. |
| `FileExport` default size | `512` | MiB | Publication fails with `ValueError` unless raised via `ArtifactLimits`. |
| `DirectoryExport` and `ModelExport` file count | `1` to `4,096` | files | Empty directories and counts above `max_files` fail with `ValueError`. |
| `DirectoryExport` and `ModelExport` entries | `2 * max_files` (`8,192` default) | entries | Excess directories and files fail with `ValueError`. |
| `DirectoryExport` and `ModelExport` default size | `512` | MiB | Publication fails with `ValueError` unless raised via `ArtifactLimits`. |
| Sharded Parquet table files and entries | `4,096` files and `8,192` entries by default | count | Publication fails with `ValueError` unless raised via `ArtifactLimits`. A table needs at least one shard, and `max_files` counts `table.json` with up to `2 * max_files` entries. |
| Sharded Parquet table size | `8` by default | GiB | Publication fails with `ValueError` unless raised via `ArtifactLimits`. `max_bytes` counts shards and `table.json`. |
| `table.json` and each Parquet footer | `1` | MiB | Read or publication fails with `ValueError`. |
| `DatasetInput.scan` / `scan_physical` batch | `1` to `65,536` | rows | Raises `ValueError`. |
| `DatasetInput.to_pandas` defaults | `100,000` rows, `64` MiB | rows, bytes | Raises `ValueError` unless higher explicit arguments are passed. |
| `disjoint_groups` validation index | `1,000,000` | groups | Validation fails with `ValueError`. |
| Nested `DatasetBinding` depth | `32` | levels | Compilation fails with `ValueError`. |

Forge sorts `set` and `frozenset` values in inputs, default arguments and results so they match across Python processes. Forge rejects a function during planning if it captures a set from an enclosing function; pass that set through `inputs` instead. See [Artifacts](https://docs.mivern.ai/forge/concepts/artifacts) and [Datasets](https://docs.mivern.ai/forge/concepts/datasets).

### Raise a limit

Set `limits` on any callable step returning `FileExport`, `DirectoryExport`, `ModelExport` or `TableExport`. Each omitted field uses the output type's default.

| Field | Default | Unit | Beyond the limit |
| --- | --- | --- | --- |
| `max_bytes` | `536870912` (512 MiB), or `8589934592` (8 GiB) for a table | bytes | Accepts any positive integer. Nonpositive values raise `ValidationError`. |
| `max_files` | `4096` | files | Accepts any positive integer. Directories allow `2 * max_files` entries. |

```python
from mivern_forge import ArtifactLimits, Step

Step("build-table", build_table, limits=ArtifactLimits(max_bytes=12 * 1024**3, max_files=10_001))
```

Limits do not enter plan keys or task keys, so raising a limit lets you resume or retry the same run ID. For steps that check limits at publication, reducing a limit still reuses previously verified artifacts. Planning rejects `limits` on other return types and registered operations.

A local test wrote and reopened a descriptor for 10,000 shards with names like `0000.parquet`, one row per shard and two columns (`id` and `text`). It measured `table.json` at 330,313 bytes. Longer names or wider schemas use more of the 1 MiB allowance. The test used tiny shards, so it measured descriptor size only. Release and publish have their own limits below.

## Adapter limits

| Adapter and limit | Value | Unit | Beyond the limit |
| --- | --- | --- | --- |
| `FilesAdapter` input | Step `limits` (512 MiB and 4,096 files per folder by default) | bytes, files | Forge rejects an oversized input during planning, before checking for reuse. |
| `HubAdapter` commit hash | `40` | hex chars | Planning fails with `ValueError`. |
| `HubAdapter` selection | Step `limits` | bytes, files | Preflight fails with `ValueError` before downloading. |
| `PandasAdapter.max_source_bytes` | `1` byte to `64` MiB (`1` MiB default) | bytes | Constructor or read fails with `ValueError`. |
| `ParquetAdapter.max_source_bytes` | Any positive integer (8 GiB default) | bytes | Binding fails if pinned source sizes sum to more than this value. |
| `ParquetAdapter.max_shards` | Any positive integer (`4,095` default) | shards | Binding fails if the pin list has more entries. The list must fit in 1 MiB of JSON, which is about 5,000 shards with paths of 80 characters. |
| `SentenceTransformersAdapter.max_model_bytes` | `256` default (any positive int) | MiB | Local model directory fails planning with `ValueError`. |
| `SentenceTransformersAdapter.max_model_files` | `64` default (any positive int) | files | Local model directory fails planning with `ValueError` (`2 * max_model_files` entries). |
| `SentenceTransformersAdapter` model metadata files | `1` | MiB | Model check fails with `ValueError`. |
| `SentenceTransformersAdapter` `modules.json` | `Transformer`, `Pooling`, `Normalize` | modules | Other module types or external-weight configs (such as PEFT) fail with `ValueError`. |
| `SentenceTransformersAdapter` Hub push | Disabled (`push_to_hub=False`) | boolean | Training never uploads to Hugging Face Hub. |

When `SentenceTransformersAdapter.train` consumes an upstream model artifact via `TrainingRequest(model=...)`, the producer step's `limits` govern model size instead of `max_model_bytes` and `max_model_files`.

## Release bundle limits

| Limit | Value | Unit | Beyond the limit |
| --- | --- | --- | --- |
| Entries per release folder | `10,000` | entries | `forge release` and `Workspace.release` fail with `ValueError` (counts files, direct subfolders and generated `README.md`). |
| Secret match window | `4,096` | bytes | Long token matches are bounded by rule patterns. |

License checks inspect user cards and Hub cards fetched through `HubAdapter`; downloads outside `HubAdapter` are not checked. Secret scanning checks known prefixes for Hugging Face, AWS, GitHub, GitLab, OpenAI, Anthropic, Google, Slack, Stripe and private key blocks. It does not detect arbitrary passwords, AWS secret access keys, personal data, Base64 or UTF-16 encoded tokens, split tokens, images, unrecognized compressed content, pre-0.15 Arrow streams or pickle protocol 0. See [`forge release`](https://docs.mivern.ai/forge/reference/cli/release).

## Publish limits

| Limit | Value | Unit | Beyond the limit |
| --- | --- | --- | --- |
| Changed files per publish | `100` | files | Adds, replacements and deletions combined above 100 fail with `ValueError` before upload. |
| Entries per repository folder | `10,000` | entries | Fails before upload (includes unchanged files already in the repository). |
| Hub HTTP connect, read and write timeout, unless the Hub client sets one | `300` | seconds | Stops the request with an error. |
| Post-loss commit reconciliation wait | `120` | seconds | Stops and instructs you to run `forge publish` again. |
| New repository visibility | `private` only | visibility | Forge never creates public repositories; pass `--public` / `public=True` only for existing public repositories. |
| Concurrent workspace operations | `1` | controller | Publishing holds the workspace lock until it finishes. |

Publishing also refuses path/folder type collisions, `.gitignore`-blocked files and `HF_HUB_DISABLE_PROGRESS_BARS=0` when a file name matches a secret pattern. Automated publish tests run against a local Hub stand-in (with one live 1.0 GB private upload exercised), so live Hub edge cases such as rewritten `main` history or eventual consistency after creation have not been tested live. See [`forge publish`](https://docs.mivern.ai/forge/reference/cli/publish).

## Compute requests

### Local compute

| Limit | Value | Unit | Beyond the limit |
| --- | --- | --- | --- |
| Nodes per step | `1` | node | Planning fails with `ValueError`. |
| NVIDIA GPUs per step | `0` to `8` | GPUs | Planning fails with `ValueError`. Apple and AMD GPUs are unsupported. |
| `cpu`, `memory`, `local_disk` | Host capacity | cores, MiB, GiB | Planning fails if the host reports less; Forge does not enforce cgroups or reserve them. |
| GPU reservation scope | `1` | workspace | Two workspaces on the same host do not coordinate GPUs; partition with `CUDA_VISIBLE_DEVICES`. |
| Step processes launched | `1` | process | Multi-GPU steps must launch their own worker processes inside the step. |

See [Run a step on a local GPU](https://docs.mivern.ai/forge/guides/local-compute).

### Modal compute

| Limit | Value | Unit | Beyond the limit |
| --- | --- | --- | --- |
| Nodes per step | `32` | nodes | Planning fails with `ValueError`. CPU steps, `rtx-pro-6000` steps, registered operations and training adapters are limited to `1` node. |
| Modal `a10` GPUs per node | `4` | GPUs | Planning fails with `ValueError`. A step on several nodes needs exactly this count. |
| Other allowed Modal GPUs per node | `8` | GPUs | Planning fails with `ValueError`. A step on several nodes needs exactly this count. Allowed models are `t4`, `l4`, `l40s`, `a100-40gb`, `a100-80gb`, `h100`, `h200`, `b200`, `b300`, and `rtx-pro-6000` on one node only. |
| CPU cores (all Modal steps / CPU-only max) | `0.125` min, `64` max (CPU-only) | cores | Planning fails with `ValueError`. |
| Memory (all Modal steps / CPU-only max) | `128` min, `344,064` max (CPU-only) | MiB | Planning fails with `ValueError`. |
| Ephemeral `local_disk` | `3,072` | GiB | Planning fails with `ValueError`. |
| `max_duration` | `> 30` seconds, `<= 24h - 30s` | time | Planning fails with `ValueError` (`30 s` finish margin reserved inside Modal's `24 h` function timeout). |
| `max_queue_time + max_duration + 30s` | `< 7` | days | Planning fails with `ValueError` (`max_queue_time` defaults to `1 h`). |
| Modal Volume version | `2` | version | Execution requires an existing version 2 Volume. |
| `preemptible` on GPU steps | `true` | boolean | `preemptible: false` fails planning on Modal GPU steps. |

Steps on more than two Modal nodes, or on nodes with other GPUs than `a10`, are `unverified` on Modal itself. Automatic retries on Modal and recovery from a real preemption are `unverified` too. The tests use a stubbed Modal server. In a live run, a container killed itself, and Modal started the step again. See [Run a step on Modal](https://docs.mivern.ai/forge/guides/run-on-modal).

### Vast.ai compute

| Limit | Value | Unit | Beyond the limit |
| --- | --- | --- | --- |
| Nodes per step | `1` | node | Planning fails with `ValueError`. |
| GPUs per step | `>= 1` | GPUs | Planning fails with `ValueError`. CPU-only machines are unsupported. |
| Allowed Vast.ai GPU models | `12` models | model | Planning fails with `ValueError`. Allowed models are `t4`, `l4`, `a10`, `l40s`, `a100-40gb`, `a100-80gb`, `h100`, `h200`, `b200`, `rtx-pro-6000`, `rtx-3090` and `rtx-4090`. |
| Default `local_disk` | `32` | GiB | Allocated when `local_disk` is omitted. |
| `max_duration` | `> 5m` (`300` s) | time | Planning fails with `ValueError` (`5m` finish margin reserved to upload results). |
| `max_queue_time + max_duration + 10m` | `<= 7` | days | Planning fails with `ValueError` (`max_queue_time` defaults to `20m`; temporary R2 keys expire `10m` after the deadline and last at most `7d`). |
| `preemptible` | `false` | boolean | `preemptible: true` fails profile loading. Forge does not rent interruptible instances. |
| Offer requirements | Verified, `amd64`, reliability `>= 0.98`, on-demand | filters | `datacenter: true` (default) requires verified datacenter hosts; `datacenter: false` also allows verified non-datacenter hosts. Unverified hosts are never rented. Forge tries up to `5` matching offers. |
| Container image Python | `>= 3.11` (`python3`) | version | Supervisor rejects older `python3` versions, writes `error.json` and destroys the machine. |
| R2 object or part transfer timeout | `600` (`10` min) | seconds | Transfer stops and retries up to `3` attempts (`64` MiB parts, up to `10,000` parts per file). |
| R2 temporary read token size | `64` | KiB | Submission fails with `ValueError` if a step reads too many separate input and checkpoint folders. |
| Vast.ai scheduled deletion | `deadline + 10m` for `24h`, hourly | schedule | If scheduling fails `3` times, Forge destroys the machine immediately. |

See [Run a step on Vast.ai](https://docs.mivern.ai/forge/guides/run-on-vast).

## Checkpoints

| Limit | Value | Unit | Beyond the limit |
| --- | --- | --- | --- |
| Final checkpoint save after failure | `600` (`10` min) | seconds | Save stops and the next attempt resumes from the previous saved checkpoint. |
| Final checkpoint save after provider timeout | `15` (Modal) or `150` (Vast.ai) after `max_duration` | seconds | Save stops inside the provider's finish margin (`30 s` on Modal, `300 s` on Vast.ai). |
| Final checkpoint save after preemption or `SIGTERM` | `10` | seconds | Save stops before container termination. |
| Modal checkpoint upload timeout | `3,600` (`1` h) | seconds | Upload fails and retries; never fails the running step. |
| `SentenceTransformersAdapter.train` trainer copies | `2` | checkpoints | Older trainer copies in `FORGE_CHECKPOINT_DIR` are rotated; `fine_tune` saves none. |

Checkpoints apply to steps with a `Compute` request, are not copied across different Volumes, R2 buckets or stores, and consume storage until deleted by [`forge prune`](https://docs.mivern.ai/forge/reference/cli/prune). See [Save and resume checkpoints](https://docs.mivern.ai/forge/guides/checkpoints).

## Cancellation and automatic retries

| Limit | Value | Unit | Beyond the limit |
| --- | --- | --- | --- |
| Automatic infrastructure retries (local and Modal) | `2` | retries per step | Run stops and requires `forge retry` or `Pipeline.retry`. Applies only to compute steps with `replay_safe=True` after infrastructure failures, not code errors, OOM kills, timeouts or cancellations. |
| Automatic infrastructure retries (Vast.ai) | `1` | retry per step | Run stops after at most `2` machines per step in one run and requires `forge retry` or `Pipeline.retry`. Applies only to `replay_safe=True` steps after infrastructure failures. |
| Cancelled CLI exit code | `3` | exit code | Returned by `forge run` and `forge retry` on cancellation. |
| Ctrl-C CLI exit code | `130` | exit code | Returned on `SIGINT`; Python callers receive `KeyboardInterrupt`. |

Forge exposes cancellation through `forge cancel`, with no public `Pipeline.cancel()` method. In-process steps stop on cancellation only when they call `current_task_context().check_cancelled()`. See [Reuse and recovery](https://docs.mivern.ai/forge/concepts/reuse-and-recovery).
