---
title: Pipelines, steps and compute
description: Reference for Pipeline, Step, PipelineResult, file exports, ArtifactLimits, Compute, checkpoints and TaskContext.
---

Use this page to look up pipeline construction, planning, execution, retries, file exports, compute requests, checkpoints and task context. Every name below is public, and signatures match the runtime objects in `mivern_forge`.

## `Pipeline`

Import `Pipeline` from `mivern_forge`. A `Pipeline` compiles a directed acyclic graph of steps and runs or resumes it against a local workspace.

```python
from mivern_forge import Pipeline, Step


def add(a: int, b: int) -> int:
    return a + b


total = Step("total", add, inputs={"a": 2, "b": 3}, cache="reuse")
pipeline = Pipeline("demo", [total])
result = pipeline.run(".forge")
print(result["total"].value)
```

```python
Pipeline(
    name: str,
    steps: Sequence[Step],
    *,
    base_dir: str | Path | None = None,
    concurrency: int = 1,
    registry: OperationRegistry | None = None,
    document: Mapping[str, JsonValue] | None = None,
) -> Pipeline
```

| Parameter or return | Type | Default | Meaning |
| --- | --- | --- | --- |
| `name` | `str` | Required | Nonempty pipeline identifier checked during compilation. |
| `steps` | `Sequence[Step]` | Required | Steps in the pipeline graph with unique step names. |
| `base_dir` | `str \| Path \| None` | `None` | Base directory for resolving relative resource and declaration paths. Defaults to the current working directory at construction. |
| `concurrency` | `int` | `1` | Maximum ready steps to run concurrently, as an exact integer from `1` through `64`. |
| `registry` | `OperationRegistry \| None` | `None` | Optional registry for registered operations (`OperationRegistry` and `Operation` are internal). |
| `document` | `Mapping[str, JsonValue] \| None` | `None` | Optional declaration deep-copied and retained for export and remote placement. |
| Returns | `Pipeline` | | Uncompiled pipeline instance. |

Construction validates `concurrency` and raises `ValueError` outside `1` through `64`. Compilation raises `ValueError` for invalid or duplicate step names, references outside the pipeline, cycles, unsupported ports or conflicting operation identities, and raises Pydantic `ValidationError` for invalid schema parameters.

### `Pipeline.plan`

Compiles the graph, validates inputs and compute placement without running steps, and returns a `CompiledPlan`.

```python
Pipeline.plan(
    workspace: str | Path = ".forge",
    *,
    profile: ModalProfile | VastProfile | None = None,
) -> CompiledPlan
```

| Parameter or return | Type | Default | Meaning |
| --- | --- | --- | --- |
| `workspace` | `str \| Path` | `".forge"` | Local workspace directory for state and artifacts. |
| `profile` | `ModalProfile \| VastProfile \| None` | `None` | Checks steps with a compute request against this [profile](https://docs.mivern.ai/forge/reference/python/pipelines#compute-profiles) offline without contacting the provider. |
| Returns | `CompiledPlan` | | Public attributes are `steps: tuple[PlannedStep, ...]`, `snapshot: dict[str, Any]`, `key: str` and `default_run_id: str`. |

Planning runs adapter binding and validation and may read local sources, model inventories and referenced artifacts. It raises `ValueError`, Pydantic `ValidationError` or `OSError` on compilation or file errors. For the CLI reuse preview, see [`forge plan`](https://docs.mivern.ai/forge/reference/cli/plan).

### `Pipeline.preview_carry`

Returns a [CarryPreview](https://docs.mivern.ai/forge/reference/python/pipelines#carrypreview-and-carriedstep)
for the mapping of step names to source run IDs. It verifies local files and leaves provider files
unchecked. It raises `ValueError` if the requested results cannot be carried.

```python
Pipeline.preview_carry(
    carry: Mapping[str, str],
    *,
    workspace: str | Path = ".forge",
    profile: ModalProfile | VastProfile | None = None,
) -> CarryPreview
```

### `Pipeline.run`

Executes or resumes the pipeline in `workspace` and returns a `PipelineResult`.

```python
Pipeline.run(
    workspace: str | Path = ".forge",
    *,
    concurrency: int | None = None,
    run_id: str | None = None,
    resume: bool = False,
    profile: ModalProfile | VastProfile | None = None,
    carry: Mapping[str, str] | None = None,
    confirm: str | None = None,
    reason: str | None = None,
    prune_work: bool = False,
) -> PipelineResult
```

| Parameter or return | Type | Default | Meaning |
| --- | --- | --- | --- |
| `workspace` | `str \| Path` | `".forge"` | Local workspace directory for state and artifacts. |
| `concurrency` | `int \| None` | `None` | Maximum ready steps to run concurrently for this call (`1` through `64`). `None` uses the pipeline setting. |
| `run_id` | `str \| None` | `None` | Logical run name within the workspace. `None` or `""` selects the plan's default run ID. |
| `resume` | `bool` | `False` | Permits resuming a `failed`, `cancelled` or `cancelling` run. |
| `profile` | `ModalProfile \| VastProfile \| None` | `None` | Sends steps with a compute request to the provider named by this [profile](https://docs.mivern.ai/forge/reference/python/pipelines#compute-profiles), which incurs provider charges. |
| `carry` | `Mapping[str, str] \| None` | `None` | Maps steps to source run IDs in this workspace. Only pass it for a new run. |
| `confirm` | `str \| None` | `None` | Accepts the carry shown by `Pipeline.preview_carry`. Raises `CarryNotConfirmed` if the code is absent or stale. |
| `reason` | `str \| None` | `None` | Required with a matching code. Explains why the carried results still apply. |
| `prune_work` | `bool` | `False` | Deletes each step's working copy (`work/<attempt-id>/`) once Forge checks its saved result. Failed or unfinished steps keep their working copies, and a deletion error prints one message on stderr without failing the run. See [Save disk space during a run](https://docs.mivern.ai/forge/reference/cli/run#save-disk-space-during-a-run). |
| Returns | `PipelineResult` | | Run summary and verified step outputs. Cooperative local cancellation returns `status == "cancelled"`. |

Raises `ValueError` for invalid run IDs, plan mismatches, missing resume state or invalid inputs. Raises `ReplayRefused` or `UnsettledStep` (subclasses of `ValueError`) when an incomplete step requires explicit approval. Raises `RuntimeError` when `profile` is passed without the matching `modal` or `vast` extra or required provider keys. Raises `KeyboardInterrupt` on Ctrl-C and leaves remote provider jobs running. In-process step failures propagate their original exception, while compute step failures raise `ValueError` with the recorded failure message.

To resume a carried run, pass its `run_id` and `resume=True`. Forge reads the choice from the
saved plan.

### `CarryPreview` and `CarriedStep`

Import both types from `mivern_forge`. Print a `CarryPreview` to see the proposed carry and its
confirmation `code: str`. Its `steps: tuple[CarriedStep, ...]` lists results in plan order. Its
`parts: tuple[CarriedStepParts, ...]` lists the steps with `each`, and the JSON leaves it out if it is
empty.

Each `CarriedStep` gives the planned `step` and the original `run_id` and `made_by_step`.
`accepted_at` gives the saved time when available. `read_by` names the downstream step that
required this carry if you left this step out of the mapping. `changed` lists the changed identity
parts and `change_details` describes them when provenance is available. `untraced_files` lists
files the original key did not cover. `problems` and `warnings` describe limits in what Forge
could trace in the planned code. `files` is `"verified"` for local files or
`"unchecked_remote"` for provider files.

### `CarriedStepParts` and `CarriedGroup`

Import both types from `mivern_forge`. A `CarriedStepParts` describes the results that the parts of
a step with `each` can take. `read_by`, `problems`, `warnings` and `files` mean the same as for a
`CarriedStep`.

| Field of `CarriedStepParts` | Type | Meaning |
| --- | --- | --- |
| `step`, `run_id` | `str` | The step, and the run that you named. |
| `saved_parts` | `int` | The length of the list in that run. |
| `taken` | `int` | How many values take a result. If the new list is not known yet, how many of the saved parts can be taken. |
| `values` | `int \| None` | The length of the new list. `None` if a step still has to make it, or if the list is at a provider. |
| `parts_to_run` | `int \| None` | How many different values run, or `None` if the new list is not known. |
| `list_from` | `str \| None` | The step that makes the list, or `None` for a list in the pipeline. |
| `damaged` | `tuple[str, ...]` | One line for each part that the preview leaves out because its files failed a check. It names at most 10. |
| `may_still_run` | `int` | How many parts of the earlier run have a provider job without a known end. If the new list is known, only parts with a value in it count. |
| `groups` | `tuple[CarriedGroup, ...]` | The results, grouped by the code and environment that made them. |
| `planned_key` | `str` | Identifies the step in the new plan without its list. |

`results` holds the attempt of each result, and `running_values` the values that `may_still_run`
counts. The JSON leaves out both.

A `CarriedGroup` has the number of `parts`, the number of `runs` that made them, and the newest of
those runs as `run_id`. `first_accepted_at` and `last_accepted_at` give the time span. `changed`,
`change_details` and `untraced_files` mean the same as for a `CarriedStep`.

`CarryNotConfirmed` is a `ValueError` with a `preview: CarryPreview` attribute. Its message
includes the printable preview. Forge starts no steps before it raises the exception.

### `Pipeline.retry`

Approves one more attempt of `step` in an existing run, including when `replay_safe` is `False`, and resumes the remaining steps.

```python
Pipeline.retry(
    step: Step | str,
    workspace: str | Path = ".forge",
    *,
    concurrency: int | None = None,
    run_id: str | None = None,
    confirmed: bool = False,
    profile: ModalProfile | VastProfile | None = None,
    checkpoint: str | None = None,
    part: int | None = None,
    prune_work: bool = False,
) -> PipelineResult
```

| Parameter or return | Type | Default | Meaning |
| --- | --- | --- | --- |
| `step` | `Step \| str` | Required | Step object or step name in the pipeline to approve for one replacement attempt. |
| `workspace` | `str \| Path` | `".forge"` | Local workspace directory for state and artifacts. |
| `concurrency` | `int \| None` | `None` | Maximum ready steps to run concurrently for this call (`1` through `64`). `None` uses the pipeline setting. |
| `run_id` | `str \| None` | `None` | Logical run name within the workspace. `None` or `""` selects the plan's default run ID. |
| `confirmed` | `bool` | `False` | Confirms repeating a step whose earlier attempt ended without usable output files or whose provider job Forge cannot find. |
| `profile` | `ModalProfile \| VastProfile \| None` | `None` | [Profile](https://docs.mivern.ai/forge/reference/python/pipelines#compute-profiles) for steps with a compute request. Required if the run started with one. |
| `checkpoint` | `str \| None` | `None` | Folder of a [checkpoint](https://docs.mivern.ai/forge/reference/python/pipelines#checkpoints-of-a-step) relative to the step's file location. `None` picks the newest verified checkpoint. A step with `each` takes one only together with `part`. |
| `part` | `int \| None` | `None` | Position in the list of a step with `each`, starting at `0`. Approves only that part, which runs first. `None` approves every part without a result. |
| `prune_work` | `bool` | `False` | Works as in `Pipeline.run`. |
| Returns | `PipelineResult` | | Run summary and verified step outputs. Cooperative local cancellation returns `status == "cancelled"`. |

Forge verifies held results before reusing them, rejects unusable ones and runs `step` and its prerequisites first. Raises `UnsettledStep` when an earlier attempt of `step` ended without usable files or a missing provider job and `confirmed` is `False`. Raises `ReplayRefused` when another step needs its own approval. Raises `ValueError` for a missing workspace or run, a changed plan, an unknown step or part, a step or part that already holds a verified result, a still-running earlier process, an unavailable artifact store or an invalid `checkpoint`. Raises `RuntimeError` when `profile` is passed without the matching `modal` or `vast` extra or required provider keys. In-process step failures propagate their original exception, while compute step failures raise `ValueError`.

### Compute profiles

Import `load_profile` from `mivern_forge`. Reads and validates a [Modal](https://docs.mivern.ai/forge/reference/yaml-schema#modal-compute-profile) or [Vast.ai](https://docs.mivern.ai/forge/reference/yaml-schema#vastai-compute-profile) profile YAML file without importing the provider SDK.

```python
load_profile(path: str | Path) -> ModalProfile | VastProfile
```

| Parameter or return | Type | Default | Meaning |
| --- | --- | --- | --- |
| `path` | `str \| Path` | Required | Path to the profile YAML file. |
| Returns | `ModalProfile \| VastProfile` | | Validated profile passed to `Pipeline.plan`, `Pipeline.run` or `Pipeline.retry`. |

Raises `ValueError` for an unreadable file, invalid YAML or an invalid profile field. `Pipeline.run` and `Pipeline.retry` require the matching `modal` or `vast` extra (and keys for Vast.ai and R2) and raise `RuntimeError` without them, while `Pipeline.plan` runs offline without the extra. A `KeyboardInterrupt` leaves remote steps running; call `Pipeline.run` with the same `run_id`, `resume=True` and `profile` to follow them again.

```python
from mivern_forge import load_profile

profile = load_profile("modal.yaml")
result = pipeline.run("runs", profile=profile)
```

### `Pipeline.to_document`

Exports the pipeline as an explicit `mivern.forge/v1` declaration dictionary.

```python
Pipeline.to_document() -> dict[str, JsonValue]
```

| Parameter or return | Type | Default | Meaning |
| --- | --- | --- | --- |
| Returns | `dict[str, JsonValue]` | | Declaration dictionary accepted by `load_pipeline_document`. |

Raises `ValueError` for closures, decorated functions, local functions, changed definitions or defaults, unsupported values, ambiguous reserved strings or mappings, references outside the pipeline, unexportable adapters, inconsistent original declarations or a registered operation without an explicit registry factory.

### Load a pipeline file

Import `load_pipeline` and `load_pipeline_document` from `mivern_forge.config`. Both load a `mivern.forge/v1` declaration, import explicitly named trusted Python code and construct adapters without running step bodies.

```python
load_pipeline(path: str | Path) -> Pipeline
load_pipeline_document(raw: object, *, base_dir: str | Path) -> Pipeline
```

| Function and parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `load_pipeline(path)` | `str \| Path` | Required | Path to a [YAML pipeline file](https://docs.mivern.ai/forge/reference/yaml-schema). Relative paths resolve against the file's parent directory. |
| `load_pipeline_document(raw, *, base_dir)` | `object`, `str \| Path` | Required | Parsed declaration mapping, such as the output of `Pipeline.to_document`, with relative paths resolved against `base_dir`. |
| Returns | `Pipeline` | | Uncompiled pipeline ready for `.plan()`, `.run()` or `.retry()`. |

Both raise `ValueError` or Pydantic `ValidationError` for invalid declarations, duplicate YAML keys or unresolvable references, and `OSError` when a referenced file cannot be read.

## `Step`

Import `Step` from `mivern_forge`. A `Step` binds one Python callable, adapter method or registered operation with its inputs, ordering dependencies, cache policy, limits and compute request.

```python
from mivern_forge import Compute, Step


def train(epochs: int) -> dict[str, int]:
    return {"epochs": epochs}


fit = Step(
    "fit",
    train,
    inputs={"epochs": 3},
    replay_safe=True,
    compute=Compute(gpus=1, device_type="t4", max_duration="30m"),
)
```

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
    each: Mapping[str, object] = {},
    max_failed_parts: int | None = None,
) -> Step
```

Each `{}` default allocates a fresh dictionary per `Step`.

| Parameter or return | Type | Default | Meaning |
| --- | --- | --- | --- |
| `name` | `str` | Required | Step name matching `[A-Za-z][A-Za-z0-9_.-]*` when compiled. |
| `operation` | `Callable[..., object] \| Operation` | Required | Source-backed Python function, bound method, class method or registered operation. Decorated functions work when the decorator uses `functools.wraps`. Forge refuses async functions; call `asyncio.run` inside a plain function. |
| `inputs` | `Mapping[str, object]` | `{}` | Map of argument or port names to literals, `StepOutput`, a list or tuple of `StepOutput` with one result type, immutable artifact references or dataset declarations. For a list of step outputs, callables receive a `list` in order and accept `list[...]`, `Sequence[...]`, `Collection[...]`, `Iterable[...]` or no annotation. Forge refuses `tuple[...]` and `list[Path] \| None`. Registered operations cannot take a list of step outputs. |
| `needs` | `Sequence[Step]` | `()` | Ordering-only upstream step dependencies. |
| `params` | `Mapping[str, JsonValue]` | `{}` | Literal parameters for registered operations only. |
| `cache` | `Literal["reuse", "never"] \| None` | `None` | Shared cache policy. `None` inherits the operation default. |
| `code_dependencies` | `Sequence[Path]` | `()` | Extra files counted as whole files for [code identity](https://docs.mivern.ai/forge/concepts/identity). Resolved from the current directory at construction. |
| `packages` | `Sequence[str]` | `()` | Distribution names that the step needs. Forge checks them while planning. It does not check them for a remote step, so the container image must have them. Every installed package counts toward environment identity. |
| `replay_safe` | `bool` | `False` | Permits automatic replay after a failed or incomplete attempt. Combines with an adapter method's own flag via logical OR. |
| `limits` | `ArtifactLimits \| None` | `None` | Size and file-count limits for a file, directory, model or table output. Omitted fields use the output type's defaults. |
| `compute` | `Compute \| None` | `None` | Optional compute request run in a separate local process or at a profile provider. `None` runs the step in the Forge process. |
| `each` | `Mapping[str, object]` | `{}` | Runs the step once for each value of a list. Maps one argument name to a list, or to the `StepOutput` of an earlier step that returns a list or uses `each`. After another `each` step, each part receives the matching part's saved result. Requires a callable step with `replay_safe=True`. A downstream step receives a list with one result per value in the same order. |
| `max_failed_parts` | `int \| None` | `None` | Maximum number of different failed parts (`1` through `10,000`, default `10` when `None`) before Forge starts no more parts and stops running ones. Refused on steps without `each`. Does not change plan keys, result keys, or default run IDs, so raising it lets you resume or retry the same run. On Modal and Vast.ai each failed part has cost money, so a high limit can cost more. |
| Returns | `Step` | | Step definition for `Pipeline`. |

Forge keeps dictionary entry order in `inputs` and `each`, counts that order for reuse, and sorts `set` and `frozenset` values.

Construction or compilation raises `ValueError` for missing or changed source files, positional-only parameters, `*args`, `**kwargs`, unsupported types, invalid annotations, a needed type imported only under `if TYPE_CHECKING:`, a parameter that cannot accept the upstream step's return type, untraced held objects, missing distributions in `packages`, `limits` on a step without a file, directory, model or table output, or `max_failed_parts` outside `1` through `10,000` or on a step without `each`. Raises `TypeError` for missing or unexpected callable argument names, `OSError` for unreadable file paths and Pydantic `ValidationError` for invalid schema parameters.

### `Step.output` and `Step.outputs`

| Member | Type | Behavior and errors |
| --- | --- | --- |
| `Step.output` | `StepOutput` | Returns the single output reference (`StepOutput(step=..., port="result")` for callables). Raises `ValueError` unless the step has exactly one output port. |
| `Step.outputs` | `dict[str, StepOutput]` | Maps output port names to `StepOutput` references. Unknown keys raise `KeyError`. |

## `PipelineResult`

Import `PipelineResult` from `mivern_forge`. A frozen record returned by `Pipeline.run` and `Pipeline.retry` that holds the run identity, final status and verified outputs.

```python
PipelineResult(
    run_id: str,
    plan_key: str,
    status: str,
    outputs: Mapping[str, StepResult],
) -> PipelineResult
```

| Member | Type or signature | Behavior and errors |
| --- | --- | --- |
| `run_id` | `str` | Logical run ID. |
| `plan_key` | `str` | Compiled plan SHA-256 digest. |
| `status` | `str` | Run status (`"succeeded"` or `"cancelled"`). |
| `outputs` | `Mapping[str, StepResult]` | Verified step results keyed by step name. |
| `__getitem__` | `(step: Step \| str) -> StepResult` | Looks up a step result via `result[step]` or `result["name"]`. Raises `KeyError` if absent. |
| `as_dict` | `() -> dict[str, JsonValue]` | Serializes `run_id`, `plan_key`, `status` and output `ArtifactRef` mappings without decoding payloads. Raises `ValueError` if canonical JSON exceeds 1 MiB. |

### `StepResult` and `ArtifactValue`

`PipelineResult[step]` returns a frozen `StepResult` with an `ArtifactValue` for each output port.

| Type | Member | Type | Behavior and errors |
| --- | --- | --- | --- |
| `StepResult` | `outputs` | `Mapping[str, ArtifactValue]` | Output values keyed by port name. Unknown keys raise `KeyError`. |
| `StepResult` | `path` | `Path` | Single output payload directory. Raises `ValueError` unless the step has exactly one output. |
| `StepResult` | `value` | `object` | Single decoded output value. Raises `ValueError` unless the step has exactly one output. |
| `StepResult` | `ref` | `ArtifactRef` | Single immutable artifact reference. Raises `ValueError` unless the step has exactly one output. |
| `ArtifactValue` | `ref` | `ArtifactRef` | Immutable reference with attributes `artifact_id`, `manifest_sha256`, `kind`, `contract` and `path`. |
| `ArtifactValue` | `path` | `Path` | Verifies the manifest and payload bytes and returns the `payload/` directory, downloading a remote output first when no verified local copy exists. Raises `ValueError` if files are missing or corrupt. |
| `ArtifactValue` | `value` | `object` | Verifies and decodes JSON values, `pandas.DataFrame`, `DatasetInput`, `Evaluation`, `FileExport`, `DirectoryExport` or `ModelExport`. Raises `ValueError` without downloading for application-owned contracts, and `ValueError` for missing or corrupt payloads. |

## `FileExport` and `DirectoryExport`

Import `FileExport` and `DirectoryExport` from `mivern_forge`. Both wrap a closed file or directory produced under `current_task_context().workdir` for verified publication, and wrap the verified store path when received downstream.

```python
from pathlib import Path
from mivern_forge import FileExport, current_task_context


def write_notes() -> FileExport:
    target = current_task_context().workdir / "notes.txt"
    target.write_text("ready\n", encoding="utf-8")
    return FileExport(target)


def read_notes(notes: Path) -> str:
    return notes.read_text(encoding="utf-8")
```

```python
FileExport(path: Path) -> FileExport
DirectoryExport(path: Path) -> DirectoryExport
```

| Parameter or return | Type | Default | Meaning |
| --- | --- | --- | --- |
| `path` | `Path` | Required | When returned by a step, a closed file or directory inside the task work directory. When received downstream, the verified file or directory in the artifact store. |
| Returns | `FileExport` or `DirectoryExport` | | Frozen export wrapper. |

Annotate the producing step's return type with `FileExport` or `DirectoryExport` alone, as with `ModelExport`, `TableExport`, `Evaluation` and `pandas.DataFrame`. Planning raises `ValueError` for wrapped forms such as `FileExport | None` or `list[FileExport]`, and a step without an export return annotation fails if its result is or holds an export. A downstream parameter annotated `Path` receives the path directly, while one annotated with the export class or left unannotated receives the export object. Stored files are read-only, and Forge rechecks inputs after the step returns and fails the step if they changed. Publication raises `ValueError` for missing paths, file names with a backslash, symlinks, paths outside the work directory, empty directories, nonordinary files or outputs over their limits.

## `ArtifactLimits`

Import `ArtifactLimits` from `mivern_forge`. Configures publication size and file-count bounds for a step returning `FileExport`, `DirectoryExport`, `ModelExport` or `TableExport`.

```python
ArtifactLimits(*, max_bytes: int = 536870912, max_files: int = 4096) -> ArtifactLimits
```

| Parameter or return | Type | Default | Meaning |
| --- | --- | --- | --- |
| `max_bytes` | `int` | `536870912` (512 MiB) | Positive integer cap on total output file bytes. For a table, an omitted value means 8 GiB, and `table.json` counts. |
| `max_files` | `int` | `4096` | Positive integer cap on output files. A directory, model or table may hold up to twice this many filesystem entries. For a table, `table.json` counts. |
| Returns | `ArtifactLimits` | | Frozen limits configuration passed to `Step(..., limits=...)`. |

Invalid values raise Pydantic `ValidationError`. Limits do not change plan keys or task keys. See [Raise a limit](https://docs.mivern.ai/forge/reference/limits#raise-a-limit).

## `Compute`

Import `Compute` from `mivern_forge`. Requests a separate local process or a remote provider job for a step.

```python
Compute(
    *,
    nodes: int = 1,
    gpus: int = 0,
    device_type: str | None = None,
    precision: str | None = None,
    cpu: float | None = None,
    memory: int | None = None,
    local_disk: int | None = None,
    max_duration: float | str | None = None,
    image: str | LockedImage | None = None,
) -> Compute
```

| Parameter or return | Type | Default | Meaning |
| --- | --- | --- | --- |
| `nodes` | `int` | `1` | Number of machines that run the step together. More than `1` needs a Modal profile, a Python function step and a full node of GPUs (`4` for `a10`, `8` for any other Modal GPU except `rtx-pro-6000`). Modal allows up to `32`; local and Vast.ai support `1` node only. Every other parameter is for one node. |
| `gpus` | `int` | `0` | Nonnegative NVIDIA GPU count. Local placement allows `0` through `8`; Modal allows up to `4` for `a10` and `8` for other allowed GPUs; Vast.ai requires `1` or more. |
| `device_type` | `str \| None` | `None` | GPU model or `"cpu"`. Local recognizes `t4`, `a10`, `a10g`, `a100-40gb`, `a100-80gb`, `l4`, `l40`, `l40s`, `h100`, `h200`, `b200`, `b300`, `rtx-pro-6000`, `rtx-3090`, `rtx-4090` and `cpu`. Modal allows `t4`, `l4`, `a10`, `l40s`, `a100-40gb`, `a100-80gb`, `h100`, `h200`, `b200`, `b300`, `rtx-pro-6000` and `cpu`. Vast.ai allows `t4`, `l4`, `a10`, `l40s`, `a100-40gb`, `a100-80gb`, `h100`, `h200`, `b200`, `rtx-pro-6000`, `rtx-3090` and `rtx-4090`. Required on Modal GPU steps, all Vast.ai steps, and local hosts with multiple GPU models. |
| `precision` | `str \| None` | `None` | Passed in `FORGE_PRECISION` without modifying step code. Allowed values are `fp32` and `fp64` on CPU, `fp32` and `fp16` on `t4`, and `fp32`, `fp16`, `bf16` and `tf32` on other recognized GPUs. |
| `cpu` | `float \| None` | `None` | Positive CPU core count. Checked as a lower limit during local planning (not enforced or reserved locally) and sent to the provider with a profile. |
| `memory` | `int \| None` | `None` | Positive memory size in MiB. Checked as a lower limit locally and sent to the provider with a profile. |
| `local_disk` | `int \| None` | `None` | Positive free disk space in GiB. Checked as a lower limit locally and sent to the provider with a profile (defaults to `32` GiB on Vast.ai). |
| `max_duration` | `float \| str \| None` | `None` | Positive wall-clock limit in seconds or text such as `"30m"` or `"4h"`. Required for Modal (`> 30s`) and Vast.ai (`> 5m`) steps. Waiting for GPUs does not count against it. |
| `image` | `str \| LockedImage \| None` | `None` | Digest-pinned registry image or a `LockedImage` on Modal. Overrides the profile image and requires a profile. |
| Returns | `Compute` | | Frozen compute request passed to `Step(..., compute=...)`. |

Unknown fields, wrong types, invalid duration text and unpinned registry images raise Pydantic `ValidationError`. Unsupported device, resource or profile combinations raise `ValueError` during planning. See [Compute requests](https://docs.mivern.ai/forge/reference/limits#compute-requests).

## `LockedImage`

Import `LockedImage` from `mivern_forge`. Pass it to `Compute(image=...)` for a Modal step.

```python
LockedImage(
    *,
    project: str,
    python: Literal["3.11", "3.12", "3.13", "3.14"],
    extras: tuple[str, ...] = (),
    groups: tuple[str, ...] = (),
) -> LockedImage
```

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `project` | `str` | Required | uv project directory. A relative path uses the pipeline's base directory. |
| `python` | `Literal["3.11", "3.12", "3.13", "3.14"]` | Required | Python minor version of the pinned Linux image. |
| `extras` | `tuple[str, ...]` | `()` | Named optional dependencies to include. |
| `groups` | `tuple[str, ...]` | `()` | Named dependency groups to include. Forge installs no dependency groups by default. |

See [Build a Modal image from a uv lock file](https://docs.mivern.ai/forge/guides/build-a-modal-image).

## Checkpoints of a step

Import `complete_checkpoint` from `mivern_forge`. Steps with a compute request receive two environment variables for checkpointing.

| Variable | Meaning |
| --- | --- |
| `FORGE_CHECKPOINT_DIR` | Empty directory on local disk. Write each checkpoint into a new subfolder inside it. |
| `FORGE_RESUME_DIR` | Read-only directory holding the verified checkpoint to resume from. Unset when starting fresh. |

### `complete_checkpoint`

Hashes all regular files in `folder` and writes `checkpoint.json` atomically so Forge saves the checkpoint in the background.

```python
complete_checkpoint(folder: str | Path) -> None
```

| Parameter or return | Type | Default | Meaning |
| --- | --- | --- | --- |
| `folder` | `str \| Path` | Required | New subfolder directly inside `FORGE_CHECKPOINT_DIR` after every process has finished writing to it. |
| Returns | `None` | | Writes `checkpoint.json` last so Forge can save the checkpoint while your code continues. |

Call `complete_checkpoint` in one process of each node, after every process has written its files. On several nodes, the folder has the same name on each of them, and it can be empty or missing on a node that has no files. Raises `FileNotFoundError` if `folder` does not exist on a single node, `ValueError` if it has no files on a single node or contains a symlink or other special file, and `FileExistsError` if `checkpoint.json` already exists. A checkpoint that Forge cannot save never fails the step; details appear in the step log.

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

A trainer can also write `checkpoint.json` directly under a temporary name and rename it into place with this schema:

```json
{"api_version": "mivern.checkpoint/v1", "files": [{"path": "state.json", "size_bytes": 11, "sha256": "<digest>"}]}
```

See [Save and resume checkpoints](https://docs.mivern.ai/forge/guides/checkpoints) and [Checkpoints](https://docs.mivern.ai/forge/reference/limits#checkpoints).

## Task context

Import `current_task_context` from `mivern_forge`. Returns the `TaskContext` of the currently executing step callable or adapter method.

```python
current_task_context() -> TaskContext
```

| Parameter or return | Type | Default | Meaning |
| --- | --- | --- | --- |
| Returns | `TaskContext` | | Active task context with the public members listed below. |

Raises `ValueError` when called outside an executing Forge task.

| Member | Type or signature | Meaning |
| --- | --- | --- |
| `workdir` | `Path` | Private scratch directory for the current attempt (`<workspace>/work/<attempt-id>/`, its folder `step/` for a local compute step, or a scratch directory on a remote worker). |
| `limits` | `ArtifactLimits` | Active publication limits for a file, directory, model or table output. |
| `remote` | `bool` | `True` when the step runs on a remote worker, `False` locally. |
| `log` | `(message: str) -> None` | Records a task log message in local SQLite for in-process steps or in `log.txt` for compute workers. |
| `check_cancelled` | `() -> None` | In a step without `compute`, raises `PipelineCancelled` (a `ValueError`) when the run is cancelled. Let it propagate out of the step. It does nothing in a compute step, because Forge stops that process itself. |

```python
from mivern_forge import ModelExport, current_task_context


def export_model() -> ModelExport:
    context = current_task_context()
    context.check_cancelled()
    output_dir = context.workdir / "export"
    output_dir.mkdir()
    (output_dir / "config.json").write_text('{"dim": 384}', encoding="utf-8")
    context.log("Exported model files")
    return ModelExport(output_dir)
```

## Recovery exceptions

Import `ReplayRefused` and `UnsettledStep` from `mivern_forge`. Both inherit from `ValueError` and carry the run and step that blocked automatic continuation.

```python
ReplayRefused(run_id: str, step: str, message: str) -> ReplayRefused
UnsettledStep(run_id: str, step: str, message: str) -> UnsettledStep
```

| Exception | Attributes | When raised |
| --- | --- | --- |
| `ReplayRefused` | `run_id: str`, `step: str` | Raised by `Pipeline.run(..., resume=True)` or `Pipeline.retry` when a step with `replay_safe=False` started before and has no usable result. Call `Pipeline.retry` for that step to approve one replacement attempt. |
| `UnsettledStep` | `run_id: str`, `step: str`, `part: int \| None` | Raised by `Pipeline.run` or `Pipeline.retry(..., confirmed=False)` when a step's prior attempt ended without usable output files or Forge cannot find its provider job. Restore the files or pass `confirmed=True` to `Pipeline.retry`. `part` is the position of the part of a step with `each`, or `None` for a whole step. |

Read [Workspace, evaluation and publishing](https://docs.mivern.ai/forge/reference/python/workspace) next to inspect saved runs, compare evaluations and publish releases.
