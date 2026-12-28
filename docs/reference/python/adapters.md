---
title: Files, Hub, training and custom adapters
description: Reference for FilesAdapter, HubAdapter, SentenceTransformersAdapter, TrainingRequest, recipes, ModelExport and Adapter.
---

Use these adapters to track local files, fetch files from Hugging Face Hub at a pinned commit, or train a Sentence Transformers model.

## Files adapter

Import `FilesAdapter` from `mivern_forge.adapters.files`. The base install includes it.

```python
from mivern_forge import ArtifactLimits, Step
from mivern_forge.adapters.files import FilesAdapter

raw = Step(
    "raw",
    FilesAdapter().read,
    inputs={"path": "data.txt"},
    limits=ArtifactLimits(max_bytes=1024**3),
)
```

| Method | Returns | What enters the key |
| --- | --- | --- |
| `read(path: str)` | `FileExport` | The file name and bytes. |
| `read_folder(path: str)` | `DirectoryExport` | The relative names and bytes of the files in the folder. |

Pass a literal path. Relative paths resolve from `Pipeline.base_dir`, which defaults to the current working directory. Both methods default to `cache="reuse"` and `replay_safe=True`. Forge checks the digest while copying each tracked file during execution. If the file or folder changed after planning, undo the change or start a new run. Forge saves the original path alongside the plan for [`forge explain`](https://docs.mivern.ai/forge/reference/cli/explain) and [`forge compare`](https://docs.mivern.ai/forge/reference/cli/compare).

`ArtifactLimits` defaults to 512 MiB and 4,096 files per folder. Both methods reject a symlink as the input path. A folder needs at least one ordinary file and cannot contain symlinks or special files. A later step can take the saved result as a verified `Path`. See [Track local inputs](https://docs.mivern.ai/forge/guides/files-and-models#track-local-inputs).

## Hub adapter

Import `HubAdapter` from `mivern_forge.adapters.hub` and install the `hub` extra. Fetches commit-pinned model or dataset files from Hugging Face Hub as verified Forge artifacts.

```python
from mivern_forge import Pipeline, Step
from mivern_forge.adapters.hub import HubAdapter

hub = HubAdapter()
model = Step(
    "base",
    hub.fetch_model,
    inputs={
        "repo_id": "sentence-transformers/all-MiniLM-L6-v2",
        "revision": "1110a243fdf4706b3f48f1d95db1a4f5529b4d41",
        "include": ["config.json", "modules.json", "model.safetensors"],
    },
)
```

```python
HubAdapter() -> HubAdapter
HubAdapter.fetch_model(
    repo_id: str,
    revision: str,
    include: list[str] | None = None,
    exclude: list[str] | None = None,
) -> ModelExport
HubAdapter.fetch_dataset(
    repo_id: str,
    revision: str,
    include: list[str] | None = None,
    exclude: list[str] | None = None,
) -> DirectoryExport
```

| Parameter or return | Type | Default | Meaning |
| --- | --- | --- | --- |
| `repo_id` | `str` | Required | Repository name or `namespace/name`. |
| `revision` | `str` | Required | Full 40-character hex commit hash. |
| `include` | `list[str] \| None` | `None` | Case-sensitive repository-relative globs. `None` selects all files; `[]` selects none. A trailing slash matches directory contents. |
| `exclude` | `list[str] \| None` | `None` | Case-sensitive repository-relative globs removed from the selection. |
| Returns | `ModelExport` or `DirectoryExport` | | Verified directory published under the step's artifact limits. |

Defaults to `cache="reuse"` and `replay_safe=True`. Raises `ValueError` when the `hub` extra is missing, `repo_id` or `revision` is invalid, globs are non-literal or empty, no files match, selected files exceed the step's limits, the repository is gated on a remote worker or cached bytes fail verification. See [Fetch files from Hugging Face Hub](https://docs.mivern.ai/forge/guides/fetch-from-the-hub).

## Training adapters and exports

Import `SentenceTransformersAdapter`, `SentenceTransformersTrainConfig` and `TrainingRequest` from `mivern_forge.adapters.training`. Import `TrainingAdapter` from `mivern_forge.adapters`. Import `ModelExport` from `mivern_forge`.

### `SentenceTransformersAdapter`

Trains a Sentence Transformers embedding model from a verified upstream model artifact or a local model directory and returns a verified `ModelExport`. Requires the `sentence-transformers` extra and defaults to `cache="never"` and `replay_safe=False`.

```python
SentenceTransformersAdapter(
    model: str | None = None,
    revision: str | None = None,
    device: str = "cpu",
    max_model_bytes: int = 268435456,
    max_model_files: int = 64,
) -> SentenceTransformersAdapter
```

| Parameter or return | Type | Default | Meaning |
| --- | --- | --- | --- |
| `model` | `str \| None` | `None` | Path to a local Sentence Transformers directory, relative to `base_dir` or absolute. Omit when `TrainingRequest.model` supplies the model. |
| `revision` | `str \| None` | `None` | Must be `None`. Any non-`None` value raises `ValueError`. |
| `device` | `str` | `"cpu"` | Nonblank PyTorch device string, such as `"cuda"`. A GPU in `Compute` does not change this setting. |
| `max_model_bytes` | `int` | `268435456` (256 MiB) | Positive integer cap on total bytes in the local model directory. |
| `max_model_files` | `int` | `64` | Positive integer cap on files in the local model directory. |
| Returns | `SentenceTransformersAdapter` | | Adapter with `model_capability == "mivern.sentence_embeddings/v1"`. |

Raises `ValueError` for blank or wrong-typed `model` or `device`, any non-`None` `revision` or nonpositive limits. Supply the base model either in `TrainingRequest(model=...)` (an upstream `ModelExport` artifact that Forge tracks in lineage and stages to providers under that producer's [`limits`](https://docs.mivern.ai/forge/reference/yaml-schema#stepsnamelimits)) or in `model` (a local directory pinned during planning and not staged to remote providers). Both paths reject loader metadata that can execute code or read external weights; see [Adapter limits](https://docs.mivern.ai/forge/reference/limits#adapter-limits).

#### `SentenceTransformersAdapter.train`

Validates the dataset, trains the model with optional checkpoint saving and resume, and writes a verified `ModelExport` without uploading to the Hub.

```python
SentenceTransformersAdapter.train(request: TrainingRequest) -> ModelExport
```

| Parameter or return | Type | Default | Meaning |
| --- | --- | --- | --- |
| `request` | `TrainingRequest` | Required | Resolved dataset, optional model artifact and validated `SentenceTransformersTrainConfig` recipe. |
| Returns | `ModelExport` | | Verified inference export directory. |

Raises `ValueError` for unresolved data, too few rows, missing or invalid roles, changed bindings, both or neither model sources supplied, or `save_steps` without a compute request. Raises Pydantic `ValidationError` for invalid recipe fields, `ImportError` if training libraries are missing, and propagates learner exceptions in-process. When `save_steps` is set on a compute step, a resumed attempt continues from the newest verified checkpoint using the trainer's `resume_from_checkpoint` path and counts `max_steps` from step 1 of the first attempt.

[`examples/how-to/train-an-embedding-model/train.yaml` (excerpt)](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/train-an-embedding-model/train.yaml)
```yaml
  train:
    operation: trainer.train
    # A repeat only writes a new result, and it goes on from the last checkpoint.
    replay_safe: true
    inputs:
      request:
        model: step://base/result
        dataset:
          from: step://pairs/result
          fields: {query: question, positive: answer}
        recipe: {objective: mnrl, batch_size: 8, max_steps: 40, save_steps: 20}
    limits: {max_bytes: 100000000, max_files: 16}
    compute: {max_duration: 30m}
```

See [Train an embedding model](https://docs.mivern.ai/forge/guides/train-embeddings) for the full pipeline.

#### `SentenceTransformersAdapter.fine_tune`

Fine-tunes the adapter's local model directory on a Pandas DataFrame with Multiple Negatives Ranking Loss without saving checkpoints or uploading to the Hub.

```python
SentenceTransformersAdapter.fine_tune(
    dataset: DataFrame,
    query_column: str = "query",
    document_column: str = "document",
    epochs: float = 1,
    batch_size: int = 16,
    max_steps: int = -1,
) -> ModelExport
```

| Parameter or return | Type | Default | Meaning |
| --- | --- | --- | --- |
| `dataset` | `DataFrame` | Required | Pandas DataFrame with at least 2 positive pairs. |
| `query_column` | `str` | `"query"` | Nonempty column name appearing once with nonblank text. |
| `document_column` | `str` | `"document"` | Nonempty column name distinct from `query_column`, appearing once with nonblank text. |
| `epochs` | `float` | `1` | Finite positive epoch count. |
| `batch_size` | `int` | `16` | Integer `>= 2`. |
| `max_steps` | `int` | `-1` | `-1` to follow `epochs`, or a positive integer to cap optimizer steps. |
| Returns | `ModelExport` | | Verified inference export directory. |

Raises `ValueError` if the adapter has no local `model` directory or any parameter or dataset constraint fails, and `ImportError` if training libraries are missing.

### `TrainingRequest`

Bundles a dataset declaration, adapter recipe and optional upstream model for `TrainingAdapter.train`.

```python
TrainingRequest(
    dataset: object,
    recipe: Mapping[str, JsonValue] | BaseModel = {},
    model: object = None,
) -> TrainingRequest
```

`recipe` allocates a fresh dictionary by default.

| Parameter or return | Type | Default | Meaning |
| --- | --- | --- | --- |
| `dataset` | `object` | Required | Author-time `DatasetBinding` or dataset reference, delivered as `DatasetInput` to `train`. |
| `recipe` | `Mapping[str, JsonValue] \| BaseModel` | `{}` | Adapter-specific training settings. |
| `model` | `object` | `None` | Upstream `ModelExport` step output or `ArtifactRef`, delivered as `ModelExport` to `train`. |
| Returns | `TrainingRequest` | | Frozen request passed as the single `request` input to `train`. |

Compilation raises `ValueError` if used outside `TrainingAdapter.train`, if extra step inputs accompany `request`, if `recipe` is not JSON-compatible or if `model` is not a model output.

### `TrainingAdapter.check_request`

Validates a `TrainingRequest` and optional `Compute` during planning before any training step runs.

```python
TrainingAdapter.check_request(
    request: TrainingRequest,
    compute: Compute | None,
) -> None
```

| Parameter or return | Type | Default | Meaning |
| --- | --- | --- | --- |
| `request` | `TrainingRequest` | Required | Authored training request with its dataset and optional model. |
| `compute` | `Compute \| None` | Required | Compute request of the step, or `None` for in-process execution. |
| Returns | `None` | | Raise `ValueError` to reject the step during planning. |

The default implementation rejects any request with `model is not None`; override it in custom training adapters that consume `request.model`.

### `SentenceTransformersTrainConfig`

Validates recipe settings passed to `SentenceTransformersAdapter.train`.

```python
SentenceTransformersTrainConfig(
    *,
    objective: Literal["mnrl", "mnrl_hard_negatives", "triplet"] = "mnrl",
    epochs: float = 1.0,
    batch_size: int = 16,
    max_steps: int = -1,
    learning_rate: float = 5e-5,
    warmup_ratio: float = 0.0,
    seed: int = 42,
    save_steps: int | None = None,
) -> SentenceTransformersTrainConfig
```

| Parameter or return | Type | Default | Allowed values and meaning |
| --- | --- | --- | --- |
| `objective` | `Literal["mnrl", "mnrl_hard_negatives", "triplet"]` | `"mnrl"` | `mnrl` requires `query`, `positive` and `>= 2` rows. `mnrl_hard_negatives` adds one nonempty `negative` per row and requires `>= 2` rows. `triplet` requires `query`, `positive`, `negative` and `>= 1` row. |
| `epochs` | `float` | `1.0` | Finite positive number. |
| `batch_size` | `int` | `16` | Integer `>= 2`. |
| `max_steps` | `int` | `-1` | `-1` to follow `epochs`, or a positive integer cap counted from step 1 across retries. |
| `learning_rate` | `float` | `5e-5` | Finite positive number. |
| `warmup_ratio` | `float` | `0.0` | Finite number in `[0.0, 1.0]`. |
| `seed` | `int` | `42` | Nonnegative integer. |
| `save_steps` | `int \| None` | `None` | Positive integer checkpoint interval, or `None`. Requires a `Compute` request on the step. |
| Returns | `SentenceTransformersTrainConfig` | | Frozen validated recipe configuration. |

Unknown fields and invalid values raise Pydantic `ValidationError`.

### `ModelExport`

Import `ModelExport` from `mivern_forge`. Wraps a closed inference directory produced under `current_task_context().workdir` for verified publication, and wraps the verified store directory when received downstream.

```python
ModelExport(path: Path) -> ModelExport
```

| Parameter or return | Type | Default | Meaning |
| --- | --- | --- | --- |
| `path` | `Path` | Required | Closed directory strictly inside `current_task_context().workdir` when returned, or verified store payload directory when received. |
| Returns | `ModelExport` | | Frozen model export wrapper. |

Publication raises `ValueError` for empty, oversized, symlinked or outside directories. Raise bounds with `Step(..., limits=ArtifactLimits(...))`.

## `Adapter`

Import `Adapter` from `mivern_forge`. Import `CallBinding` from `mivern_forge.adapters.base` when overriding `bind`. Subclass `Adapter` (`ABC`) to wrap an external library with explicit identity configuration, input binding and compute worker reconstruction.

```python
from mivern_forge import Adapter


class MultiplierAdapter(Adapter):
    cache = "reuse"
    replay_safe = True

    def __init__(self, factor: int = 2) -> None:
        self.factor = factor

    def configuration(self) -> dict[str, int]:
        return {"factor": self.factor}

    def declaration(self) -> dict[str, object]:
        return {"python": "my_adapters:MultiplierAdapter", "config": {"factor": self.factor}}

    def scale(self, value: int) -> int:
        return value * self.factor
```

```python
CallBinding(
    arguments: dict[str, JsonValue],
    semantic: dict[str, JsonValue],
    placement: dict[str, JsonValue] = {},
) -> CallBinding
```

| Type or member | Type or signature | Default or behavior |
| --- | --- | --- |
| `Adapter.cache` | `Literal["reuse", "never"]` | Defaults to `"never"`. |
| `Adapter.replay_safe` | `bool` | Defaults to `False`. |
| `Adapter.packages` | `tuple[str, ...]` | Required distribution names. Defaults to `()`. |
| `Adapter.configuration` | `() -> dict[str, JsonValue]` | Abstract method returning JSON configuration that affects step identity. |
| `Adapter.bind` | `(method: str, arguments: Mapping[str, JsonValue], base_dir: Path) -> CallBinding` | Resolves external inputs before execution with semantic fields separated from placement. Defaults to `CallBinding(dict(arguments), dict(arguments))`. |
| `Adapter.requirements` | `(method: str, arguments: Mapping[str, JsonValue]) -> dict[str, DatasetRequirement]` | Declares dataset validation requirements without reading data. Defaults to `{}`. |
| `Adapter.declaration` | `() -> dict[str, JsonValue]` | Returns `{"python": "module:Class", "config": {...}}` so compute workers and YAML export can reconstruct the adapter. Default raises `ValueError`. |
| `CallBinding` | `arguments`, `semantic`, `placement` | Frozen record returned by `Adapter.bind`. `placement` allocates `{}` by default. |

Calling `declaration()` without overriding it raises `ValueError`, which blocks `Pipeline.to_document()` and steps with a `Compute` request. Read [Write a custom adapter](https://docs.mivern.ai/forge/guides/write-an-adapter) for a full walkthrough.
