---
title: Hub, training and custom adapters
description: Reference for Adapter, HubAdapter, SentenceTransformersAdapter, TrainingRequest, recipes and ModelExport.
---

## Hub adapter

Import `HubAdapter` from `mivern_forge.adapters.hub` and install the `hub` extra.
The constructor takes no arguments. Use either bound method as a step operation.

```python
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

Pass a repository name or `namespace/name` and the full 40-character commit hash.
The optional lists use case-sensitive globs over repository-relative paths.
`include=None` selects every file, `include=[]` selects none, and `exclude`
removes matching paths from the selection. A trailing slash matches the
contents of a directory.

The adapter defaults to `cache="reuse"` and `replay_safe=True`. It uses the
Hub client's cache, checks the copy of each file against the selected commit and
returns the verified directory for Forge to publish. See [Fetch files from
Hugging Face Hub](https://docs.mivern.ai/forge/guides/fetch-from-the-hub).

## Training adapters and exports

Import `SentenceTransformersAdapter`, `SentenceTransformersTrainConfig`, and `TrainingRequest` from `mivern_forge.adapters.training`. Import `ModelExport` from `mivern_forge`.

`SentenceTransformersAdapter` requires the `sentence-transformers` extra and defaults to `cache="never"` and `replay_safe=False`.

### `SentenceTransformersAdapter`

```python
SentenceTransformersAdapter(
    model: str | None = None,
    revision: str | None = None,
    device: str = "cpu",
    max_model_bytes: int = 268435456,
    max_model_files: int = 64,
) -> SentenceTransformersAdapter
```

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `model` | `str \| None` | `None` | Path to an existing local Sentence Transformers directory, relative to `base_dir` or absolute. Leave it out when the training request has a model. |
| `revision` | `str \| None` | `None` | Must be `None`. Any non-`None` value raises `ValueError`. |
| `device` | `str` | `"cpu"` | Nonblank PyTorch device string, for example `"cuda"`. A GPU in the compute request does not change it. Runtime availability of non-CPU devices depends on the installed ML runtime. |
| `max_model_bytes` | `int` | `268435456` (256 MiB) | Largest total size of the files in the local directory. |
| `max_model_files` | `int` | `64` | Largest number of files in the local directory. |

Returns a `SentenceTransformersAdapter` instance with `model_capability == "mivern.sentence_embeddings/v1"`. Raises `ValueError` for blank or wrong-typed `model` or `device`, any non-`None` `revision`, or a limit that is not a positive integer.

A model comes from one of two places:

- `TrainingRequest(model=...)` takes the output of an earlier step, such as a pinned [fetch from the Hub](https://docs.mivern.ai/forge/guides/fetch-from-the-hub). The model is an ordinary artifact input of the step. Forge verifies it, records it in the lineage, and sends it to a provider with the step. An `ArtifactRef` does not name the step that made the model, so the card of a release then cannot name the base model. The [`limits`](https://docs.mivern.ai/forge/reference/yaml-schema#stepsnamelimits) of the step that made the model apply to its size.
- `model` in the adapter names a directory on this machine. Forge pins its files while it plans, and checks them against `max_model_bytes` and `max_model_files`. Forge does not send this directory to a provider, and `forge plan` says so in a note.

In both cases, the adapter refuses a model whose metadata can make the loader run code or read other files. See [Adapter limits](https://docs.mivern.ai/forge/reference/limits#adapter-limits). A higher limit does not change the identity of the step.

#### `SentenceTransformersAdapter.train`

```python
SentenceTransformersAdapter.train(request: TrainingRequest) -> ModelExport
```

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `request` | `TrainingRequest` | Required | Resolved dataset, model and validated recipe settings. |

Returns `ModelExport`. Counts and validates rows, loads the model, trains it, and writes a verified inference export. Never uploads to the Hub. Raises `ValueError` for unresolved data, too few rows, missing or invalid roles, or changed bindings. While Forge plans the step, it raises `ValueError` when both or neither of the request and the adapter have a model, and when the recipe has `save_steps` but the step has no compute request. Also raises Pydantic `ValidationError` for bad recipe fields; `ImportError` if required training libraries are missing; and propagates learner exceptions.

With `save_steps`, the trainer saves a checkpoint after each such number of steps and after the last step. Forge copies the newest checkpoint to its store, and can skip one if the next is complete before the copy starts. A later attempt of the same step continues from the newest good one, with the same optimizer state, learning rate schedule, order of rows, and random state. On a CPU, the result then equals that of a run that did not stop. `max_steps` counts from the first step of the first attempt. Set `replay_safe` to `True` to let Forge start that attempt without asking. See [Save and resume checkpoints](https://docs.mivern.ai/forge/guides/checkpoints).

This step trains the output of a step named `base` and saves a checkpoint every 20 steps:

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

See [Train an embedding model](https://docs.mivern.ai/forge/guides/train-embeddings) for the full pipeline, GPU settings, Modal profile, and evaluation step.

#### `SentenceTransformersAdapter.fine_tune`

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

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `dataset` | `DataFrame` | Required | Pandas DataFrame with at least 2 positive pairs. |
| `query_column` | `str` | `"query"` | Nonempty column name appearing once with nonblank text. |
| `document_column` | `str` | `"document"` | Nonempty column name distinct from `query_column`, appearing once with nonblank text. |
| `epochs` | `float` | `1` | Finite positive epoch count. |
| `batch_size` | `int` | `16` | Integer `>= 2`. |
| `max_steps` | `int` | `-1` | `-1` to follow `epochs`, or a positive integer to cap optimizer steps. |

Returns `ModelExport` trained with Multiple Negatives Ranking Loss inside a Forge task. Uses the local model directory of the adapter, and refuses an adapter without one. Saves no checkpoints and does not upload to the Hub. Raises `ValueError` for constraint violations.

### `TrainingRequest`

```python
TrainingRequest(
    dataset: object,
    recipe: Mapping[str, JsonValue] | BaseModel = {},
    model: object = None,
) -> TrainingRequest
```

`recipe` allocates a fresh dictionary by default.

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `dataset` | `object` | Required | Author-time `DatasetBinding` or dataset reference. Delivered as `DatasetInput` to `train`. |
| `recipe` | `Mapping[str, JsonValue] \| BaseModel` | `{}` | Adapter-specific training settings. |
| `model` | `object` | `None` | Output of a step that returns `ModelExport`, or the `ArtifactRef` of such an output. Delivered as `ModelExport` to `train`. |

Returns a frozen `TrainingRequest`. Lowering raises `ValueError` if used outside `TrainingAdapter.train`, if extra step inputs accompany `request`, if `recipe` is not JSON-compatible, or if `model` is not a model output.

### `TrainingAdapter.check_request`

Import `TrainingAdapter` from `mivern_forge.adapters`.

```python
TrainingAdapter.check_request(request: TrainingRequest, compute: Compute | None) -> None
```

Forge calls this method while it plans a `train` step. `request` has its dataset and model as authored, and `compute` is the compute request of the step. Raise `ValueError` to refuse the step.

The default refuses a request with a model, so an adapter that does not read `request.model` never ignores one. Override the method in an adapter that reads it.

### `SentenceTransformersTrainConfig`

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

| Parameter | Type | Default | Allowed values and meaning |
| --- | --- | --- | --- |
| `objective` | `Literal["mnrl", "mnrl_hard_negatives", "triplet"]` | `"mnrl"` | `mnrl` requires `query`, `positive`, and `>= 2` rows. `mnrl_hard_negatives` adds one nonempty `negative` per row and requires `>= 2` rows. `triplet` requires `query`, `positive`, `negative`, and `>= 1` row. |
| `epochs` | `float` | `1.0` | Finite positive number. |
| `batch_size` | `int` | `16` | Integer `>= 2`. |
| `max_steps` | `int` | `-1` | `-1` to follow `epochs`, or a positive integer override. A resumed attempt counts the steps before it. |
| `learning_rate` | `float` | `5e-5` | Finite positive number. |
| `warmup_ratio` | `float` | `0.0` | Finite number in `[0.0, 1.0]`. |
| `seed` | `int` | `42` | Nonnegative integer. |
| `save_steps` | `int \| None` | `None` | Positive integer, or `None` to save no checkpoints. Needs a compute request on the step. |

Unknown fields and invalid values raise Pydantic `ValidationError`.

### `ModelExport`

```python
ModelExport(path: Path) -> ModelExport
```

Import from `mivern_forge`.

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `path` | `Path` | Required | When returned by a step, a closed directory strictly inside the current task work directory. When received by a downstream callable, the verified payload tree. |

The model codec rejects empty, oversized, symlinked, or outside directories with `ValueError`. Raise its size limits with `Step(..., limits=ArtifactLimits(...))`.

## `Adapter`

Import `Adapter` from `mivern_forge`. Import `CallBinding` from `mivern_forge.adapters.base` to override `bind`. Subclass `Adapter` (`ABC`) to declare identity and binding metadata for a custom integration separately from its operations.

| Member | Type or signature | Default or behavior |
| --- | --- | --- |
| `cache` | `Literal["reuse", "never"]` | Defaults to `"never"`. |
| `replay_safe` | `bool` | Defaults to `False`. |
| `packages` | `tuple[str, ...]` | Distribution names that must be installed. Defaults to `()`. |
| `configuration` | `() -> dict[str, JsonValue]` | Abstract method. Returns JSON configuration that affects the adapter's behavior. |
| `bind` | `(method: str, arguments: Mapping[str, JsonValue], base_dir: Path) -> CallBinding` | Resolves external inputs before execution with semantic fields excluding placement. Defaults to `CallBinding(dict(arguments), dict(arguments))`. |
| `requirements` | `(method: str, arguments: Mapping[str, JsonValue]) -> dict[str, DatasetRequirement]` | Declares dataset requirements for a configured call without reading data. Defaults to `{}`. |
| `declaration` | `() -> dict[str, JsonValue]` | Provides an explicit factory and config for transporting a custom integration. A custom adapter needs it for steps with a compute request because another process builds the adapter. Return `{"python": "module:Class", "config": {...}}`. The default raises `ValueError`. |
