---
title: Pipelines, steps and compute
description: Reference for Pipeline, Step, PipelineResult, file exports, ArtifactLimits, Compute, checkpoints and TaskContext.
---

## `Pipeline`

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

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `name` | `str` | Required | Pipeline identifier. Must be nonempty when compiled. |
| `steps` | `Sequence[Step]` | Required | Steps in the pipeline graph. Every step name must be unique. |
| `base_dir` | `str \| Path \| None` | `None` | Base directory for resolving relative resource and declaration paths. Defaults to the current working directory at construction. |
| `concurrency` | `int` | `1` | Maximum ready steps to run concurrently. Use an exact integer from `1` through `64`. |
| `registry` | `OperationRegistry \| None` | `None` | Optional registry for registered operations. `OperationRegistry` and `Operation` are internal. |
| `document` | `Mapping[str, JsonValue] \| None` | `None` | Optional declaration deep-copied and retained for export and remote placement. |

Returns a `Pipeline` instance. Construction validates `concurrency` without compiling the pipeline. Compilation raises `ValueError` for invalid or duplicate step names, references outside the pipeline, cycles, unsupported ports, or conflicting operation identities, and raises Pydantic `ValidationError` for invalid schema parameters.

### `Pipeline.plan`

```python
Pipeline.plan(
    workspace: str | Path = ".forge",
    *,
    profile: ModalProfile | None = None,
) -> CompiledPlan
```

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `workspace` | `str \| Path` | `".forge"` | Local workspace directory for state and artifacts. |
| `profile` | `ModalProfile \| None` | `None` | Checks the steps with a compute request against this [profile](https://docs.mivern.ai/forge/reference/python/pipelines#compute-profiles) instead of this machine. Asks no provider. |

Returns `CompiledPlan` with attributes `steps: tuple[PlannedStep, ...]`, `snapshot: dict[str, Any]`, `key: str`, and `default_run_id: str`. Planning runs adapter binding and validation and may read local sources, model inventories, and referenced artifacts. Raises `ValueError`, Pydantic `ValidationError`, or `OSError` on compilation or file errors.

The [CLI reuse preview](https://docs.mivern.ai/forge/reference/cli/plan#local-reuse-preview) is additional CLI output.
`Pipeline.plan()` returns the compiled plan.

### `Pipeline.run`

```python
Pipeline.run(
    workspace: str | Path = ".forge",
    *,
    concurrency: int | None = None,
    run_id: str | None = None,
    resume: bool = False,
    profile: ModalProfile | None = None,
) -> PipelineResult
```

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `workspace` | `str \| Path` | `".forge"` | Local workspace directory for state and artifacts. |
| `concurrency` | `int \| None` | `None` | Maximum ready steps to run concurrently for this call. Use an exact integer from `1` through `64`. `None` uses the pipeline setting. |
| `run_id` | `str \| None` | `None` | Logical run name within the workspace. `None` or `""` selects the plan's default run ID. |
| `resume` | `bool` | `False` | Explicitly permits resuming a `failed`, `cancelled`, or `cancelling` local run. |
| `profile` | `ModalProfile \| None` | `None` | Runs the steps with a compute request at the provider of this [profile](https://docs.mivern.ai/forge/reference/python/pipelines#compute-profiles), which costs money. |

Returns `PipelineResult`. Cooperative local cancellation returns a `PipelineResult` with `status == "cancelled"`. Raises `ValueError` for invalid run IDs, plan mismatches, missing resume state or disallowed replays. Operation failures propagate their original exception.

### `Pipeline.retry`

```python
Pipeline.retry(
    step: Step | str,
    workspace: str | Path = ".forge",
    *,
    concurrency: int | None = None,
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
| `concurrency` | `int \| None` | `None` | Maximum ready steps to run concurrently for this call. Use an exact integer from `1` through `64`. `None` uses the pipeline setting. |
| `run_id` | `str \| None` | `None` | Logical run name within the workspace. `None` or `""` selects the plan's default run ID. |
| `confirmed` | `bool` | `False` | Confirms repeating a step that finished without usable output files, or whose job Forge cannot find at the provider. When `False`, Forge raises `UnsettledStep` instead of repeating that step. |
| `checkpoint` | `str \| None` | `None` | Folder of the [checkpoint](https://docs.mivern.ai/forge/reference/python/pipelines#checkpoints-of-a-step) to resume from, relative to the file location of the step. `None` takes the newest one that passes its check. |
| `profile` | `ModalProfile \| None` | `None` | [Profile](https://docs.mivern.ai/forge/reference/python/pipelines#compute-profiles) for the steps with a compute request. Pass one if the run started with one. |

Returns `PipelineResult`. Approves one more attempt of `step` in an existing local run, including when `replay_safe` is `False`, and resumes the remaining steps. Results that the run already holds stay accepted. Forge runs `step` and the steps it needs first. Another step that needs approval stops the run afterward with `mivern_forge.ReplayRefused` (a `ValueError`) and needs its own `Pipeline.retry` call.

Raises `mivern_forge.UnsettledStep` (a `ValueError`) when an earlier attempt of `step` finished without usable files and `confirmed` is `False`. Restore the files, or call `Pipeline.retry` again with `confirmed=True` so Forge repeats the work and ignores the earlier attempt. Raises `ValueError` for a missing workspace or run, a changed plan, an unknown step, a step that already has a verified result, an earlier process that can still be alive, an unavailable artifact store, or a `checkpoint` that is not the path of a checkpoint folder or belongs to a step without a compute request. Cooperative local cancellation returns a `PipelineResult` with `status == "cancelled"`. Operation failures propagate their original exception.

### Compute profiles

`load_profile(path)` in `mivern_forge` reads a [profile file](https://docs.mivern.ai/forge/reference/cli/run#run-steps-at-a-provider) and returns a `ModalProfile`. It raises `ValueError` for invalid YAML or an invalid field.

```python
from mivern_forge import load_profile

result = pipeline.run("runs", profile=load_profile("modal.yaml"))
```

`Pipeline.run` and `Pipeline.retry` need the `modal` extra and raise `RuntimeError` without it. `Pipeline.plan` does not need it.

A `KeyboardInterrupt` leaves the steps at the provider running. Call `Pipeline.run` with the same `run_id`, `resume=True` and a profile to follow them again. Forge prints messages about these steps to stderr.

### `Pipeline.to_document`

```python
Pipeline.to_document() -> dict[str, JsonValue]
```

Takes no parameters and returns an explicit `mivern.forge/v1` declaration dictionary. Requires inspectable, public, reconstructable Python references, literal defaults, and declarable inputs. Raises `ValueError` for closures, decorated functions, local functions, changed definitions or defaults, unsupported values, ambiguous reserved strings or mappings, references outside the pipeline, unexportable adapters, inconsistent original declarations, or a registered operation without an explicit registry factory in a stored document.

### Load a pipeline file

Import `load_pipeline` and `load_pipeline_document` from `mivern_forge.config`.

```python
load_pipeline(path: str | Path) -> Pipeline
load_pipeline_document(raw: object, *, base_dir: str | Path) -> Pipeline
```

`load_pipeline` reads a [YAML pipeline file](https://docs.mivern.ai/forge/reference/yaml-schema). `load_pipeline_document` takes the same declaration as a mapping, such as the result of `Pipeline.to_document`, and resolves relative paths against `base_dir`. Both import the Python code that the declaration names, and neither runs a step. Both raise `ValueError` for an invalid declaration.

## `Step`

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
| `operation` | `Callable[..., object] \| Operation` | Required | Source-backed Python function, bound method, class method, or registered operation. [Decorated functions](https://docs.mivern.ai/forge/concepts/identity#decorated-functions-and-class-methods) work if the decorator uses `functools.wraps`. |
| `inputs` | `Mapping[str, object]` | `{}` | Map of argument or port names to literals, `StepOutput`, immutable artifact references, or dataset declarations. |
| `needs` | `Sequence[Step]` | `()` | Ordering-only upstream step dependencies. |
| `params` | `Mapping[str, JsonValue]` | `{}` | Literal parameters for registered operations only. |
| `cache` | `Literal["reuse", "never"] \| None` | `None` | Shared cache policy. `None` inherits the operation default. |
| `code_dependencies` | `Sequence[Path]` | `()` | Files that count for the code identity in addition to those that [Forge finds by itself](https://docs.mivern.ai/forge/concepts/identity#callable-code-identity). Resolved from the current directory at construction. |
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

### `Step.output` and `Step.outputs`

| Member | Type | Behavior and errors |
| --- | --- | --- |
| `Step.output` | `StepOutput` | Returns the single output reference (`StepOutput(step=..., port="result")` for callables). Raises `ValueError("Select a named output for a multi-output operation")` unless the step has exactly one output port. |
| `Step.outputs` | `dict[str, StepOutput]` | Maps output port names to `StepOutput` references. Unknown keys raise `KeyError`. |

## `PipelineResult`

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

### `StepResult` and `ArtifactValue`

`PipelineResult[step]` returns a frozen `StepResult` with an `ArtifactValue` for each output port.

| Type | Member | Type | Behavior and errors |
| --- | --- | --- | --- |
| `StepResult` | `outputs` | `Mapping[str, ArtifactValue]` | Output values keyed by port name. Unknown keys raise `KeyError`. |
| `StepResult` | `path` | `Path` | Single output payload directory. Raises `ValueError("Select a named result for a multi-output operation")` unless exactly one output exists. |
| `StepResult` | `value` | `object` | Single decoded output value. Same single-output `ValueError` rule. |
| `StepResult` | `ref` | `ArtifactRef` | Single immutable artifact reference. Same single-output `ValueError` rule. |
| `ArtifactValue` | `ref` | `ArtifactRef` | Immutable reference (`artifact_id`, `manifest_sha256`, `kind`, `contract`, `path`). |
| `ArtifactValue` | `path` | `Path` | Verifies manifest and payload bytes and returns the `payload/` directory. Downloads an output of a step that ran at a provider of a [profile](https://docs.mivern.ai/forge/reference/python/pipelines#compute-profiles) first. Raises `ValueError` if missing or corrupt. |
| `ArtifactValue` | `value` | `object` | Verifies and decodes via the matching codec (JSON value, `pandas.DataFrame`, `DatasetInput`, `ModelExport`, `FileExport`, or `DirectoryExport`). Raises `ValueError("Use path/ref for an application-owned artifact contract")` for application-owned contracts and `ValueError` on corrupt or missing payloads. |

## `FileExport` and `DirectoryExport`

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

## `ArtifactLimits`

```python
ArtifactLimits(*, max_bytes: int = 512 * 1024**2, max_files: int = 4096) -> ArtifactLimits
```

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `max_bytes` | `int` | `536870912` (512 MiB) | Largest total size of the output's files. Must be a positive integer. |
| `max_files` | `int` | `4096` | Largest number of files. Must be a positive integer. A directory or model may hold twice this many filesystem entries. |

Pass it as `Step(..., limits=...)`. Invalid values raise Pydantic `ValidationError`. Limits do not change plan keys or task keys. See [Limits](https://docs.mivern.ai/forge/reference/limits#raise-a-limit).

## `Compute`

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
    image: str | None = None,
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
| `image` | `str \| None` | `None` | Container image pinned by digest, which replaces the image of the [profile](https://docs.mivern.ai/forge/reference/cli/run#run-steps-at-a-provider). A step with an image needs a profile. |

Pass it as `Step(..., compute=...)`. Unknown fields and wrong types raise Pydantic `ValidationError`. See [Run a step on a GPU or with a time limit](https://docs.mivern.ai/forge/guides/local-compute) and [Limits](https://docs.mivern.ai/forge/reference/limits#compute-requests).

## Checkpoints of a step

A step with a compute request can save checkpoints while it runs. If an attempt fails, the next one resumes from the newest good checkpoint. The rules are the same on this machine and at a provider.

| Variable | Meaning |
| --- | --- |
| `FORGE_CHECKPOINT_DIR` | Empty folder on local disk. Write each checkpoint to a new folder in it. |
| `FORGE_RESUME_DIR` | Read-only files of the checkpoint to resume from. Not set when there is none, so the step then starts from the beginning. |

### `complete_checkpoint`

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

A checkpoint that Forge cannot save never fails the step. The log of the step says what happened to each one. See [Save and resume checkpoints](https://docs.mivern.ai/forge/guides/checkpoints) and [Limits](https://docs.mivern.ai/forge/reference/limits#checkpoints).

## Task context

Import `current_task_context` from `mivern_forge` inside a step callable or adapter method to access the running task's scratch directory, logging, and cooperative cancellation check.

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
| `check_cancelled` | `() -> None` | Raises `PipelineCancelled`, a `ValueError`, when a cancellation is recorded for the run. Let it leave the step. |

Callables that produce a `ModelExport`, `DirectoryExport` or `TableExport` create a child directory under `current_task_context().workdir` and return the annotated export:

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
