# Python API reference

This page lists the package-root exports in `mivern_forge` and the public dataset, training, and execution classes imported by the examples.

## Package-root exports (`mivern_forge`)

Import these classes from `mivern_forge`.

- `Pipeline`
- `Step`
- `PipelineResult`
- `DatasetBinding`
- `DatasetMetadata`
- `Preparation`
- `Resolve`
- `FileExport`
- `DirectoryExport`
- `ArtifactLimits`
- `Evaluation`, `Metric`, `Score`
- `RunComparison`, `StepComparison`, `ScoreComparison`
- `ReleaseBundle`
- `PublishPreview`, `PublishReceipt`
- `PrunePreview`, `PruneReport`
- `Compute`
- `Workspace`
- `complete_checkpoint`

### `Workspace`

Import `Workspace` from `mivern_forge`. Open an existing local workspace with
`Workspace(path)`, where `path` is a `str` or `Path`. A path without local
pipeline state raises `ValueError` and Forge creates nothing.

| Method | Return value |
| --- | --- |
| `runs(limit=50, before=None, pipeline=None, status=None)` | A tuple of `RunSummary` records in reverse registration order. Pass the last run ID from a page as `before`. The optional filters match the pipeline name and displayed status. |
| `run(run_id)` | A `RunRecord` with summary fields, the saved plan, source paths, [what the run was made from](../concepts/pipelines-steps-runs.md#what-forge-records-about-a-run) as `details`, and a map of step names to `StepRecord` records. Each step lists its saved attempts. It has a result if it has saved outputs. |
| `compare(run_a, run_b, *, step=None, profile=None, allow_modal=False)` | A `RunComparison` of verified saved evaluations. Pass the profile path and set `allow_modal=True` together to read from Modal. |
| `release(run_id, *, card, model=None, dataset=None, evaluation=None, include=(), card_only=False, profile=None, allow_modal=False)` | A checked `ReleaseBundle` from a successful run. Supply exactly one of `model` and `dataset` as a step name. |
| `open_release(release_id)` | A saved `ReleaseBundle` with its record, card and artifact verified. Accepts a full ID or an unambiguous prefix. |
| `releases(*, on_damage=None)` | Saved release bundles in reverse creation order. Checks the records and cards. Raises on damage unless `on_damage` handles each error. |
| `override_finding(release_id, finding_id, *, to, reason, public=False)` | A `PublishOverride`. Accepts one finding of a release for the Hub repository `to`, with the visibility that it has now. |
| `preview_publish(release_id, *, to, public=False)` | A `PublishPreview` of what a publish to the repository `to` would change. |
| `publish(preview)` | A `PublishReceipt`. Sends exactly what the preview shows, and raises `ValueError` if a fact in it changed. |
| `publishes(release_id=None)` | A tuple of `PublishRecord` records, oldest first. Pass a full release ID to read the publishes of one release. |
| `preview_prune(runs=(), *, profile=None, allow_modal=False)` | A `PrunePreview` of the working copies and checkpoints that nothing needs. Without `runs` it covers every run. |
| `prune(preview)` | A `PruneReport`. Deletes exactly what the preview lists, and raises `ValueError` if the list changed. |
| `reusable(result_key)` | A `ResultRecord` for the saved result that a new run would try first, or `None` when there is none. `outputs` maps output names to saved `ArtifactRef` records. `store` is the full path of the artifact store that holds the files, or `None` for the workspace's own `artifacts/` folder. It is also `None` for a result from state version 1, which did not save the store. |
| `logs(run_id, step=None, after=0, limit=100)` | A tuple of `LogRecord` entries in sequence order. Set `step` to include only that step and pass the last sequence number as `after` to continue reading. |

The record models are frozen and importable from `mivern_forge.workspace`.
Fields that the workspace did not record are `None`. For example, a run
registered by an older Forge has no pipeline name, source paths or details.
The reader opens state versions 1 and 2 and never converts a workspace. Fields
that only version 2 has, such as `created_at` and `result_id`, are `None` in
version 1.
Each call reads its records in a SQLite snapshot. The reader uses the workspace
lock to roll back an unfinished SQLite transaction when a crash leaves a hot
journal. This recovery needs write access.

The catalog reads saved metadata. Artifact stores verify files when the runner
opens or reuses a result and when `compare` reads evaluation scores. The local
CLI reuse preview also verifies files before it predicts a cache hit.

#### Compare saved steps

```python
from mivern_forge import Workspace
from mivern_forge.explanation import compare_step

workspace = Workspace(".forge")
record = compare_step(
    workspace.run("second"),
    "summary",
    workspace.run("first"),
    events=workspace.logs("second", step="summary"),
)
print(record.changed_parts, record.reason)
```

`compare_step(run, step, previous=None, *, events=())` returns a frozen
`StepExplanation` from saved records. It compares with `previous` when supplied.
Pass the step's saved events in sequence order to include the runner's cache
decision. Use the `after` cursor on `Workspace.logs` for additional pages.
`explain_step(workspace, run_id, step, *, against=None)` loads the events and
selects the same comparison run as [the CLI](cli.md#inspect-saved-runs).

#### Release a saved result

```python
from mivern_forge import Workspace

workspace = Workspace(".forge")
release = workspace.release(
    "training", model="fit", evaluation="evaluate", card="card.md"
)
print(release.id)
```

`card` accepts a path. Pass `include` as a sequence of repository-relative glob
patterns or set `card_only=True` for an empty payload selection. Supply both
`profile` and `allow_modal=True` when Forge needs to download a remote artifact.
`ReleaseBundle.id` is the full digest. The bundle's `body` contains the source,
selection, files, lineage, evaluation and findings about licences, secrets and
files that the scan could not read. See [Release bundles](cli.md#release-bundles)
for the input rules.

#### Publish a release

```python
from mivern_forge import Workspace

workspace = Workspace(".forge")
[release, *_] = workspace.releases()
preview = workspace.preview_publish(release.id, to="acme/support")
print(preview.deleted, preview.findings)

receipt = workspace.publish(preview)
print(receipt.revision)
```

`preview_publish` changes nothing on the Hub. Check the preview before you pass
it to `publish`, because `publish` does not ask again. The rules are those of
[`forge publish`](cli.md#forge-publish). Pass `public=True` to
`preview_publish` for a repository that is public already.

After an interruption, call `preview_publish` with the same release and pass the
result to `publish`. Forge goes on with the unfinished publish if nothing else
changed. If the earlier publish had reached `main`, the new preview has no
changes, and `publishes()` returns its receipt.

| Type | Fields |
| --- | --- |
| `PublishPreview` | `release_id`, `readme_sha256`, `selection`, `repo_type`, `endpoint`, `repo_id`, `url`, `new`, `visibility`, `base_revision`, `added`, `replaced`, `deleted`, `unchanged`, `upload_bytes`, `findings`, `overrides`, `notices`. `findings` holds only those that still block the publish. `base_revision` is the commit on `main`, or `None` for a new repository. The property `code` is the code of the command line, and `changes` counts the changed files. |
| `PublishReceipt` | `api_version`, `publish_id`, `release_id`, `endpoint`, `repo_type`, `repo_id`, `visibility`, `previous_revision`, `staging_revision`, `revision`, `files`, `deleted`, `overrides`, `started_at`, `finished_at`. `revision` is the commit on `main` that Forge compared with the release. Pin it to fetch these files again. |
| `PublishRecord` | `publish_id`, `release_id`, `endpoint`, `repo_type`, `repo_id`, `visibility`, `status`, `code`, `staging_branch`, `revision`, `receipt`, `error`, `created_at`, `updated_at`. [`status`](../design/state-format.md#publishes) says how far the publish came. |
| `PublishOverride` | `finding_id`, `rule`, `message`, `reason`. |

The names in `added`, `replaced`, `deleted` and `files` are the real ones. The
command line hides recognized secrets in them, and these records do not.
`PublishRecord` and `PublishOverride` are importable from
`mivern_forge.publishing`.

#### Delete files that nothing needs

```python
from mivern_forge import Workspace

workspace = Workspace(".forge")
preview = workspace.preview_prune()
for item in preview.items:
    print(item.run_id, item.step, item.path, item.size_bytes)

report = workspace.prune(preview)
print(report.size_bytes, report.failed)
```

The rules are those of [`forge prune`](cli.md#forge-prune). Check the preview
before you pass it to `prune`, because `prune` does not ask again. To include a
Volume, pass `profile` and `allow_modal=True` to `preview_prune`. `prune` then
contacts Modal too. Ctrl-C during the deletion raises `PruneInterrupted`, a
`KeyboardInterrupt` with the `report` so far.

| Type | Fields |
| --- | --- |
| `PrunePreview` | `runs`, `volume`, `environment`, `items`, `kept`, `remote_runs`. `remote_runs` names the runs that can have files on Modal if the preview did not look there. The properties `code` and `size_bytes` are those of the command line. |
| `PruneItem` | One folder, with `run_id`, `step`, `attempt_id`, `kind`, `path`, `root`, `location`, `files`, `size_bytes`. `kind` is `"work"` or `"checkpoints"`. `path` starts at the folder `root`, or at the storage in `location`. |
| `KeptFiles` | One folder with the fields of `PruneItem` and a `reason`. If Forge did not look at the files, `path`, `files` and `size_bytes` are `None`, and the entry stands for all such folders of the attempt. |
| `PruneReport` | `deleted`, a tuple of items, and `failed`, a tuple of records with an `item` and a `reason`. The property `size_bytes` adds up the deleted items. |

`PruneItem` and `KeptFiles` are importable from `mivern_forge.pruning`, and
`PruneInterrupted` from `mivern_forge.pruning_delete`.

### Evaluation results

| Type | Fields |
| --- | --- |
| `Metric` | `name`, `version`, `higher_is_better`. Change the version when the metric definition changes. |
| `Score` | `metric`, `value`, and by keyword `evaluated`, `expected`, `scope="all"`, `reason=None`. Values must be finite or `None`. Give a reason for a partial or unmeasured score. |
| `Evaluation` | `benchmark` names a step artifact input. `settings` holds the protocol as a JSON object. The type of a number counts, so `1` and `1.0` are different settings. `scores` takes a list or tuple of scores with unique metric and scope pairs and one definition per metric name. |
| `RunComparison` | `run_a`, `run_b`, `steps`. |
| `StepComparison` | `step`, `code_sha256_a`, `code_sha256_b`, `code_changed`, `scores`. |
| `ScoreComparison` | `metric`, `scope`, `a`, `b`, `difference`, `better`, `reasons`. `a` and `b` are scores or `None` for missing scores. `better` is `"a"`, `"b"`, `"tie"` or `None`. The difference is `B - A`, or `None` if Forge cannot rank the scores or the difference is too large for a float. |

`Evaluation` is the whole return annotation of an evaluation step. A later
step can accept the output with an `Evaluation` parameter annotation.
Forge trusts the reported counts and settings. Comparisons require matching
benchmark content and [dataset fields](#datasetbinding), protocol settings,
metric definitions and complete coverage. Forge does not compare the other inputs
of the step, so put everything that the scores depend on in the one benchmark artifact.
See [Compare two runs](../how-to/compare-two-runs.md).

### `Pipeline`

```python
Pipeline(
    name: str,
    steps: Sequence[Step],
    *,
    base_dir: str | Path | None = None,
    executor: ExecutionAdapter | None = None,
    registry: OperationRegistry | None = None,
    document: Mapping[str, JsonValue] | None = None,
) -> Pipeline
```

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `name` | `str` | Required | Pipeline identifier. Must be nonempty when compiled. |
| `steps` | `Sequence[Step]` | Required | Steps in the pipeline graph. Every step name must be unique. |
| `base_dir` | `str \| Path \| None` | `None` | Base directory for resolving relative resource and declaration paths. Defaults to the current working directory at construction. |
| `executor` | `ExecutionAdapter \| None` | `None` | Executor used for placement and execution. |
| `registry` | `OperationRegistry \| None` | `None` | Optional registry for custom registered operations and artifact contracts. |
| `document` | `Mapping[str, JsonValue] \| None` | `None` | Optional declaration deep-copied and retained for export and remote placement. |

Returns a `Pipeline` instance. Construction stores the arguments without compiling. Compilation raises `ValueError` for invalid or duplicate step names, references outside the pipeline, cycles, unsupported ports, or conflicting operation identities, and raises Pydantic `ValidationError` for invalid schema parameters.

#### `Pipeline.plan`

```python
Pipeline.plan(
    workspace: str | Path = ".forge",
    *,
    profile: ModalProfile | None = None,
) -> CompiledPlan
```

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `workspace` | `str \| Path` | `".forge"` | Local artifact and control root, or executor workspace. |
| `profile` | `ModalProfile \| None` | `None` | Checks the steps with a compute request against this [profile](#compute-profiles) instead of this machine. Asks no provider. |

Returns `CompiledPlan` with attributes `steps: tuple[PlannedStep, ...]`, `snapshot: dict[str, Any]`, `key: str`, and `default_run_id: str`. Uses the constructor `executor` when present, otherwise compiles locally. Planning runs adapter binding and validation and may read local sources, model inventories, and referenced artifacts. Raises `ValueError`, Pydantic `ValidationError`, or `OSError` on compilation or file errors.

The [CLI reuse preview](cli.md#local-reuse-preview) is additional CLI output.
`Pipeline.plan()` returns the compiled plan.

#### `Pipeline.run`

```python
Pipeline.run(
    workspace: str | Path = ".forge",
    *,
    executor: ExecutionAdapter | None = None,
    run_id: str | None = None,
    resume: bool = False,
    profile: ModalProfile | None = None,
) -> PipelineResult
```

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `workspace` | `str \| Path` | `".forge"` | Local workspace directory for state and artifacts. |
| `executor` | `ExecutionAdapter \| None` | `None` | Per-call executor override. Without this or a constructor executor, Forge creates `LocalExecutor()`. |
| `run_id` | `str \| None` | `None` | Logical run name within the workspace. `None` or `""` selects the plan's default run ID. |
| `resume` | `bool` | `False` | Explicitly permits resuming a `failed`, `cancelled`, or `cancelling` local run. |
| `profile` | `ModalProfile \| None` | `None` | Runs the steps with a compute request at the provider of this [profile](#compute-profiles), which costs money. Requires the local executor. |

Returns `PipelineResult`. Cooperative local cancellation returns a `PipelineResult` with `status == "cancelled"`. Raises `ValueError` for invalid run IDs, plan mismatches, missing resume state or disallowed replays. Operation failures propagate their original exception.

#### `Pipeline.retry`

```python
Pipeline.retry(
    step: Step | str,
    workspace: str | Path = ".forge",
    *,
    executor: ExecutionAdapter | None = None,
    run_id: str | None = None,
    confirmed: bool = False,
    checkpoint: str | None = None,
    profile: ModalProfile | None = None,
) -> PipelineResult
```

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `step` | `Step \| str` | Required | Step object or step name in the pipeline to approve for one more attempt. |
| `workspace` | `str \| Path` | `".forge"` | Local workspace directory for state and artifacts. |
| `executor` | `ExecutionAdapter \| None` | `None` | Per-call executor override. Must resolve to `LocalExecutor`. Without this or a constructor executor, Forge creates `LocalExecutor()`. |
| `run_id` | `str \| None` | `None` | Logical run name within the workspace. `None` or `""` selects the plan's default run ID. |
| `confirmed` | `bool` | `False` | Confirms repeating a step that finished without usable output files, or whose job Forge cannot find at the provider. When `False`, Forge raises `UnsettledStep` instead of repeating that step. |
| `checkpoint` | `str \| None` | `None` | Folder of the [checkpoint](#checkpoints-of-a-step) to resume from, relative to the file location of the step. `None` takes the newest one that passes its check. |
| `profile` | `ModalProfile \| None` | `None` | [Profile](#compute-profiles) for the steps with a compute request. Pass one if the run started with one. |

Returns `PipelineResult`. Approves one more attempt of `step` in an existing local run, including when `replay_safe` is `False`, and resumes the remaining steps. Results that the run already holds stay accepted. Forge runs `step` and the steps it needs first. Another step that needs approval stops the run afterward with `mivern_forge.ReplayRefused` (a `ValueError`) and needs its own `Pipeline.retry` call.

Raises `mivern_forge.UnsettledStep` (a `ValueError`) when an earlier attempt of `step` finished without usable files and `confirmed` is `False`. Restore the files, or call `Pipeline.retry` again with `confirmed=True` so Forge repeats the work and ignores the earlier attempt. Raises `ValueError` for a non-local executor, a missing workspace or run, a changed plan, an unknown step, a step that already has a verified result, an earlier process that can still be alive, an unavailable artifact store, or a `checkpoint` that is not the path of a checkpoint folder or belongs to a step without a compute request. Cooperative local cancellation returns a `PipelineResult` with `status == "cancelled"`. Operation failures propagate their original exception.

#### Compute profiles

`load_profile(path)` in `mivern_forge.compute.profile` reads a [profile file](cli.md#run-steps-at-a-provider) and returns a `ModalProfile`. It raises `ValueError` for invalid YAML or an invalid field.

```python
from mivern_forge.compute.profile import load_profile

result = pipeline.run("runs", profile=load_profile("modal.yaml"))
```

`Pipeline.run` and `Pipeline.retry` need the `modal` extra and raise `RuntimeError` without it. `Pipeline.plan` does not need it.

A `KeyboardInterrupt` leaves the steps at the provider running. Call `Pipeline.run` with the same `run_id`, `resume=True` and a profile to follow them again. Forge prints messages about these steps to stderr.

#### `Pipeline.to_document`

```python
Pipeline.to_document() -> dict[str, JsonValue]
```

Takes no parameters and returns an explicit `mivern.forge/v1` declaration dictionary. Requires inspectable, public, reconstructable Python references, literal defaults, and declarable inputs. Raises `ValueError` for closures, decorated functions, local functions, changed definitions or defaults, unsupported values, ambiguous reserved strings or mappings, references outside the pipeline, unexportable adapters, inconsistent original declarations, or a registered operation without an explicit registry factory in a stored document.

### `Step`

```python
Step(
    name: str,
    operation: Callable[..., object] | Operation,
    inputs: Mapping[str, object] = {},
    needs: Sequence[Step] = (),
    params: Mapping[str, JsonValue] = {},
    cache: Literal["reuse", "never"] | None = None,
    code_dependencies: Sequence[Path] = (),
    packages: Sequence[str] = (),
    replay_safe: bool = False,
    limits: ArtifactLimits | None = None,
    compute: Compute | None = None,
) -> Step
```

Each `{}` default allocates a fresh dictionary per `Step`.

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `name` | `str` | Required | Step name. Must match `[A-Za-z][A-Za-z0-9_.-]*` when compiled. |
| `operation` | `Callable[..., object] \| Operation` | Required | Source-backed Python function, bound method, class method, or registered operation. [Decorated functions](../concepts/identity.md#decorated-functions-and-class-methods) work if the decorator uses `functools.wraps`. |
| `inputs` | `Mapping[str, object]` | `{}` | Map of argument or port names to literals, `StepOutput`, immutable artifact references, or dataset declarations. |
| `needs` | `Sequence[Step]` | `()` | Ordering-only upstream step dependencies. |
| `params` | `Mapping[str, JsonValue]` | `{}` | Literal parameters for registered operations only. |
| `cache` | `Literal["reuse", "never"] \| None` | `None` | Shared cache policy. `None` inherits the operation default. |
| `code_dependencies` | `Sequence[Path]` | `()` | Files that count for the code identity in addition to those that [Forge finds by itself](../concepts/identity.md#callable-code-identity). Resolved from the current directory at construction. |
| `packages` | `Sequence[str]` | `()` | Distribution names that must be installed to plan the step. Every installed package counts for the environment identity, named or not. |
| `replay_safe` | `bool` | `False` | Permits replay of a callable step after a failed or incomplete attempt. Combines with an adapter method's own flag via logical OR. |
| `limits` | `ArtifactLimits \| None` | `None` | Size and file-count limits for a file, directory or model output. `None` uses the defaults. |
| `compute` | `Compute \| None` | `None` | Optional local compute request for NVIDIA GPUs, minimum host resources, or a time limit. `None` runs the step inside the Forge process. |

Returns a `Step` instance.

Errors raised during construction or compilation:

- `ValueError` for missing or changed source files, positional-only parameters, `*args`, `**kwargs`, unsupported types, invalid annotations, a function that holds an object which Forge cannot describe, or `limits` on a step without a file, directory or model output.
- `OSError` when a referenced file path is missing or unreadable.
- `TypeError` when `inputs` has missing or unexpected callable argument names.
- Pydantic `ValidationError` for invalid schema parameters.
- `ValueError` when a distribution listed in `packages` is not installed.

#### `Step.output` and `Step.outputs`

| Member | Type | Behavior and errors |
| --- | --- | --- |
| `Step.output` | `StepOutput` | Returns the single output reference (`StepOutput(step=..., port="result")` for callables). Raises `ValueError("Select a named output for a multi-output operation")` unless the step has exactly one output port. |
| `Step.outputs` | `dict[str, StepOutput]` | Maps output port names to `StepOutput` references. Unknown keys raise `KeyError`. |

### `PipelineResult`

```python
PipelineResult(
    run_id: str,
    plan_key: str,
    status: str,
    outputs: Mapping[str, StepResult],
) -> PipelineResult
```

Frozen record identifying a run, its semantic plan, its status, and its verified step outputs. Construction does not revalidate artifacts.

| Attribute or method | Signature / Type | Behavior and errors |
| --- | --- | --- |
| `run_id` | `str` | Logical run ID. |
| `plan_key` | `str` | Compiled plan SHA-256 digest. |
| `status` | `str` | Run status (`"succeeded"` or `"cancelled"`). |
| `outputs` | `Mapping[str, StepResult]` | Verified step results keyed by step name. |
| `__getitem__` | `(step: Step \| str) -> StepResult` | Looks up a step result via `result[step]` or `result["name"]`. Raises `KeyError` if absent. |
| `as_dict` | `() -> dict[str, JsonValue]` | Serializes `run_id`, `plan_key`, `status`, and output `ArtifactRef` mappings without decoding payloads. Applies the 1 MiB canonical JSON cap to the whole result and raises `ValueError` if exceeded. |

#### `StepResult` and `ArtifactValue`

`PipelineResult[step]` returns a frozen `StepResult` with an `ArtifactValue` for each output port.

| Type | Member | Type | Behavior and errors |
| --- | --- | --- | --- |
| `StepResult` | `outputs` | `Mapping[str, ArtifactValue]` | Output values keyed by port name. Unknown keys raise `KeyError`. |
| `StepResult` | `path` | `Path` | Single output payload directory. Raises `ValueError("Select a named result for a multi-output operation")` unless exactly one output exists. |
| `StepResult` | `value` | `object` | Single decoded output value. Same single-output `ValueError` rule. |
| `StepResult` | `ref` | `ArtifactRef` | Single immutable artifact reference. Same single-output `ValueError` rule. |
| `ArtifactValue` | `ref` | `ArtifactRef` | Immutable reference (`artifact_id`, `manifest_sha256`, `kind`, `contract`, `path`). |
| `ArtifactValue` | `path` | `Path` | Verifies manifest and payload bytes and returns the `payload/` directory. Downloads an output of a step that ran at a provider of a [profile](#compute-profiles) first. Raises `ValueError` if missing or corrupt. |
| `ArtifactValue` | `value` | `object` | Verifies and decodes via the matching codec (JSON value, `pandas.DataFrame`, `DatasetInput`, `ModelExport`, `FileExport`, or `DirectoryExport`). Raises `ValueError("Use path/ref for an application-owned artifact contract")` for application-owned contracts and `ValueError` on corrupt or missing payloads. |

### `DatasetBinding`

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

### `DatasetMetadata`

```python
DatasetMetadata(source: object) -> DatasetMetadata
```

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `source` | `object` | Required | Step output, artifact reference, or `DatasetBinding`. |

Returns a `DatasetMetadata` declaration. Forge lowers it to a describe step that supplies a `DatasetDescription` (`columns: dict[str, str]`, `rows: int | None`, `shards: int`, `split_names: tuple[str, ...]`). If `source` is a `DatasetBinding`, Forge runs its preparations and checks first. Wrong or unsupported artifact inputs raise `ValueError` or an argument-validation error during compilation or decode.

### `Preparation`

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

### `Resolve`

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

### `FileExport` and `DirectoryExport`

```python
FileExport(path: Path) -> FileExport
DirectoryExport(path: Path) -> DirectoryExport
```

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `path` | `Path` | Required | When a step returns it, a closed file or directory under the current task work directory. When a downstream callable receives it, the verified file or directory in the store. |

Annotate the producing step's return type as `FileExport` or `DirectoryExport`. The class must be the whole annotation. Planning raises `ValueError` for forms such as `FileExport | None` or `list[FileExport]`.

A consuming parameter annotated `Path` receives the path itself. A parameter annotated with the export class, or without an annotation, receives the export object. The stored files are read-only. Forge verifies step inputs again after the step returns and fails the step if they changed.

Publication raises `ValueError` for a missing or symlinked path, a path outside the work directory, an empty directory, a directory that contains a symlink or other nonordinary file, and an output over its limits.

### `ArtifactLimits`

```python
ArtifactLimits(*, max_bytes: int = 512 * 1024**2, max_files: int = 4096) -> ArtifactLimits
```

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `max_bytes` | `int` | `536870912` (512 MiB) | Largest total size of the output's files. Must be a positive integer. |
| `max_files` | `int` | `4096` | Largest number of files. Must be a positive integer. A directory or model may hold twice this many filesystem entries. |

Pass it as `Step(..., limits=...)`. Invalid values raise Pydantic `ValidationError`. Limits do not change plan keys or task keys. See [Limits](limits.md#raise-a-limit).

### `Compute`

```python
Compute(
    *,
    gpus: int = 0,
    device_type: str | None = None,
    precision: str | None = None,
    cpu: float | None = None,
    memory: int | None = None,
    local_disk: int | None = None,
    max_duration: float | str | None = None,
) -> Compute
```

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `gpus` | `int` | `0` | Number of NVIDIA GPUs, from `0` through `8`. |
| `device_type` | `str \| None` | `None` | GPU model (`t4`, `a10`, `a10g`, `a100-40gb`, `a100-80gb`, `l4`, `l40`, `l40s`, `h100`, `h200`), or `cpu` for a step without GPUs. Omit to use the GPU model on the machine. Required when the machine has more than one GPU model. |
| `precision` | `str \| None` | `None` | Passed to the step in `FORGE_PRECISION` without modifying step code. Allowed values are `fp32` and `fp64` on CPU, `fp32` and `fp16` on `t4`, and `fp32`, `fp16`, `bf16`, and `tf32` on other GPUs. |
| `cpu` | `float \| None` | `None` | Positive lower limit of CPU cores checked during planning. Forge does not limit the step to it or reserve it. |
| `memory` | `int \| None` | `None` | Positive lower limit of memory in MiB checked during planning. Forge does not limit the step to it or reserve it. |
| `local_disk` | `int \| None` | `None` | Positive lower limit of free disk space in GiB checked during planning. Forge does not limit the step to it or reserve it. |
| `max_duration` | `float \| str \| None` | `None` | Positive wall-clock limit in seconds or text such as `"30m"` or `"4h"`. `None` sets no limit. Waiting for GPUs does not count against the limit. |

Pass it as `Step(..., compute=...)`. Unknown fields and wrong types raise Pydantic `ValidationError`. See [Run a step on a GPU or with a time limit](../how-to/request-compute.md) and [Limits](limits.md#compute-requests).

### Checkpoints of a step

A step with a compute request can save checkpoints while it runs. If an attempt fails, the next one resumes from the newest good checkpoint. The rules are the same on this machine and at a provider.

| Variable | Meaning |
| --- | --- |
| `FORGE_CHECKPOINT_DIR` | Empty folder on local disk. Write each checkpoint to a new folder in it. |
| `FORGE_RESUME_DIR` | Read-only files of the checkpoint to resume from. Not set when there is none, so the step then starts from the beginning. |

#### `complete_checkpoint`

```python
complete_checkpoint(folder: str | Path) -> None
```

Marks a checkpoint as complete, so that Forge saves it. Call it in one process, after every process has written its files to `folder`. It hashes the files and writes `checkpoint.json` last. Forge then saves the checkpoint in the background, and your code goes on.

Raises `FileNotFoundError` if `folder` does not exist, `ValueError` if it has no files or has a link or another special file, and `FileExistsError` if the checkpoint is complete already.

```python
import json
import os
from pathlib import Path

from mivern_forge import complete_checkpoint


def train(steps: int) -> int:
    start = 0
    if resume := os.environ.get("FORGE_RESUME_DIR"):
        start = json.loads(Path(resume, "state.json").read_text())["step"]
    for step in range(start + 1, steps + 1):
        folder = Path(os.environ["FORGE_CHECKPOINT_DIR"], f"step-{step}")
        folder.mkdir()
        (folder / "state.json").write_text(json.dumps({"step": step}))
        complete_checkpoint(folder)
    return steps
```

A trainer can also write `checkpoint.json` without Forge, under a temporary name that it then renames. The file has this content:

```json
{"api_version": "mivern.checkpoint/v1", "files": [{"path": "state.json", "size_bytes": 11, "sha256": "<digest>"}]}
```

A checkpoint that Forge cannot save never fails the step. The log of the step says what happened to each one. See [Save and resume checkpoints](../how-to/save-checkpoints.md) and [Limits](limits.md#checkpoints).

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
Hugging Face Hub](../how-to/fetch-from-the-hub.md).

## Training adapters and exports

Import `SentenceTransformersAdapter`, `SentenceTransformersTrainConfig`, and `TrainingRequest` from `mivern_forge.adapters.training`. Import `ModelExport` from `mivern_forge.adapters.base`.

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

- `TrainingRequest(model=...)` takes the output of an earlier step, such as a pinned [fetch from the Hub](../how-to/fetch-from-the-hub.md). The model is an ordinary artifact input of the step. Forge verifies it, records it in the lineage, and sends it to a provider with the step. An `ArtifactRef` does not name the step that made the model, so the card of a release then cannot name the base model. The [`limits`](yaml-schema.md#stepsnamelimits) of the step that made the model apply to its size.
- `model` in the adapter names a directory on this machine. Forge pins its files while it plans, and checks them against `max_model_bytes` and `max_model_files`. Forge does not send this directory to a provider, and `forge plan` says so in a note.

In both cases, the adapter refuses a model whose metadata can make the loader run code or read other files. See [Adapter limits](limits.md#adapter-limits). A higher limit does not change the identity of the step.

#### `SentenceTransformersAdapter.train`

```python
SentenceTransformersAdapter.train(request: TrainingRequest) -> ModelExport
```

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `request` | `TrainingRequest` | Required | Resolved dataset, model and validated recipe settings. |

Returns `ModelExport`. Counts and validates rows, loads the model, trains it, and writes a verified inference export. Never uploads to the Hub. Raises `ValueError` for unresolved data, too few rows, missing or invalid roles, or changed bindings. While Forge plans the step, it raises `ValueError` when both or neither of the request and the adapter have a model, and when the recipe has `save_steps` but the step has no compute request. Also raises Pydantic `ValidationError` for bad recipe fields; `ImportError` if required training libraries are missing; and propagates learner exceptions.

With `save_steps`, the trainer saves a checkpoint after each such number of steps and after the last step. Forge copies the newest checkpoint to its store, and can skip one if the next is complete before the copy starts. A later attempt of the same step continues from the newest good one, with the same optimizer state, learning rate schedule, order of rows, and random state. On a CPU, the result then equals that of a run that did not stop. `max_steps` counts from the first step of the first attempt. Set `replay_safe` to `True` to let Forge start that attempt without asking. See [Save and resume checkpoints](../how-to/save-checkpoints.md).

This step trains the output of a step named `base` and saves a checkpoint every 20 steps:

```yaml title="examples/how-to/train-an-embedding-model/train.yaml (excerpt)"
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

To train on a GPU, set the device of the adapter and request the GPU in the step:

```yaml title="examples/how-to/train-an-embedding-model/train-gpu.yaml (excerpt)"
  trainer: {type: sentence_transformers, config: {device: cuda}}
```

```yaml title="examples/how-to/train-an-embedding-model/train-gpu.yaml (excerpt)"
    compute: {gpus: 1, device_type: t4, cpu: 4, memory: 16384, max_duration: 30m}
```

The compute profile names an image that has the training packages:

```yaml title="examples/how-to/train-an-embedding-model/modal.yaml"
provider: modal
volume: my-forge-files
image: gcr.io/kaggle-gpu-images/python@sha256:fc720c15545eb096a510e1f085b17fc118387a007599424d953a4f327b71cacf
max_queue_time: 15m
```

An ordinary function can then score the trained model on held-out questions:

```python title="examples/how-to/train-an-embedding-model/steps.py (excerpt)"
    count = len(benchmark)
    return Evaluation(
        benchmark="benchmark",
        settings={"candidates": len(answers)},
        scores=[Score(RECIPROCAL_RANK, total / count, evaluated=count, expected=count)],
    )
```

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

Import from `mivern_forge.adapters.base`.

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `path` | `Path` | Required | When returned by a step, a closed directory strictly inside the current task work directory. When received by a downstream callable, the verified payload tree. |

The model codec rejects empty, oversized, symlinked, or outside directories with `ValueError`. Raise its size limits with `Step(..., limits=ArtifactLimits(...))`.

## Task context (`mivern_forge.adapters.base`)

Import `current_task_context` from `mivern_forge.adapters.base` inside a step callable or adapter method to access the running task's scratch directory, logging, and cooperative cancellation check.

```python
current_task_context() -> TaskContext
```

Raises `ValueError("This adapter operation must run inside a Forge task")` if called outside an executing Forge task.

| Member | Type / Signature | Meaning |
| --- | --- | --- |
| `workdir` | `Path` | Private working directory for the current attempt (`<workspace>/work/<attempt-id>/`). |
| `limits` | `ArtifactLimits` | The limits of the running step for a file, directory or model output. |
| `remote` | `bool` | Whether the current step runs on a remote worker. |
| `log` | `(message: str) -> None` | Records a task log message (stored in local SQLite for a step in the Forge process, or in `log.txt` for a compute worker). |
| `check_cancelled` | `() -> None` | Raises `PipelineCancelled` when a cancellation is recorded for the run. |

Callables that produce a `ModelExport`, `DirectoryExport` or `TableExport` create a child directory under `current_task_context().workdir` and return the annotated export:

```python
from mivern_forge.adapters.base import ModelExport, current_task_context


def export_model() -> ModelExport:
    context = current_task_context()
    context.check_cancelled()
    output_dir = context.workdir / "export"
    output_dir.mkdir()
    (output_dir / "config.json").write_text('{"dim": 384}', encoding="utf-8")
    context.log("Exported model files")
    return ModelExport(output_dir)
```

## `Adapter`

Import `Adapter` from `mivern_forge.adapters.base`. Subclass `Adapter` (`ABC`) to declare identity and binding metadata for a custom integration separately from its operations.

| Member | Type or signature | Default or behavior |
| --- | --- | --- |
| `cache` | `Literal["reuse", "never"]` | Defaults to `"never"`. |
| `replay_safe` | `bool` | Defaults to `False`. |
| `packages` | `tuple[str, ...]` | Distribution names that must be installed. Defaults to `()`. |
| `configuration` | `() -> dict[str, JsonValue]` | Abstract method. Returns JSON configuration that affects the adapter's behavior. |
| `bind` | `(method: str, arguments: Mapping[str, JsonValue], base_dir: Path) -> CallBinding` | Resolves external inputs before execution with semantic fields excluding placement. Defaults to `CallBinding(dict(arguments), dict(arguments))`. |
| `requirements` | `(method: str, arguments: Mapping[str, JsonValue]) -> dict[str, DatasetRequirement]` | Declares dataset requirements for a configured call without reading data. Defaults to `{}`. |
| `declaration` | `() -> dict[str, JsonValue]` | Provides an explicit factory and config for transporting a custom integration. A custom adapter needs it for steps with a compute request because another process builds the adapter. Return `{"python": "module:Class", "config": {...}}`. The default raises `ValueError`. |

## Execution adapters (`mivern_forge.adapters.execution`)

Import `ExecutionAdapter` and `LocalExecutor` from `mivern_forge.adapters.execution`.

### `ExecutionAdapter`

```python
ExecutionAdapter()
```

Abstract base class for graph executors.

| Method | Signature | Behavior and errors |
| --- | --- | --- |
| `plan` | `(pipeline: Pipeline, *, workspace: str \| Path) -> CompiledPlan` | Defaults to local compilation. Subclasses may override it for remote planning. |
| `run` | `(pipeline: Pipeline, *, workspace: str \| Path, run_id: str \| None, resume: bool) -> PipelineResult` | Abstract method that executes the pipeline and returns a `PipelineResult`. Custom exceptions propagate. |

### `LocalExecutor`

```python
LocalExecutor(concurrency: int = 1) -> LocalExecutor
```

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `concurrency` | `int` | `1` | Maximum concurrent ready steps. Must be an exact integer from `1` through `64`. |

Returns a `LocalExecutor` instance. Raises `ValueError("Local concurrency must be an integer between 1 and 64")` for invalid values. Inherits `ExecutionAdapter.plan` and implements `ExecutionAdapter.run` with the local workspace runner.
