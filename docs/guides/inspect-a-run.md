---
title: Inspect a run and its artifacts
description: Query saved runs from the CLI or Workspace, explain cache decisions and verify artifact integrity.
---

Use this guide to inspect saved local runs, explain why a step ran, and verify its output files.

## Prerequisites

- Install the base Forge package by following [Installation](https://docs.mivern.ai/forge/getting-started/install).
- Run the commands below from `examples/how-to/inspect-a-run` with your virtual environment active.

## Step 1. Read verified results in Python

Open [`examples/how-to/inspect-a-run/inspect_run.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/inspect-a-run/inspect_run.py):

[`examples/how-to/inspect-a-run/inspect_run.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/inspect-a-run/inspect_run.py)
```python
import json
from pathlib import Path

from mivern_forge import Pipeline, PipelineResult, Step


def summarize() -> dict[str, int]:
    return {"rows": 3}


def show_result(result: PipelineResult) -> None:
    summary = result["summary"]
    print(f"{result.run_id} {result.status}")
    print(json.dumps(summary.value, sort_keys=True))
    print(summary.path.name)
    print(json.dumps(result.as_dict(), sort_keys=True))


def main() -> None:
    step = Step("summary", summarize)
    pipeline = Pipeline("inspect-output", [step], base_dir=Path(__file__).parent)
    show_result(pipeline.run("inspect-runs", run_id="first"))


if __name__ == "__main__":
    main()
```

`PipelineResult` accepts either a step name (`result["summary"]`) or a `Step` object (`result[step]`). On a single-output `StepResult`, `summary.value` verifies and decodes a built-in codec payload. Local `.value` decodes only built-in codecs. `summary.path` verifies and returns the `payload` directory. `result.as_dict()` serializes the run ID, plan key, status, and output references rather than payload contents, and Forge caps its canonical JSON at 1 MiB.

Run `inspect_run.py` from `examples/how-to/inspect-a-run`:

```bash
python inspect_run.py
```

The script prints these first three lines on stdout:

```text
first succeeded
{"rows": 3}
payload
```

The script prints `result.as_dict()` on the fourth line as JSON containing the run ID, plan key, status, and port reference for `summary`.

## Step 2. Map CLI JSON references to workspace files

Open [`examples/how-to/inspect-a-run/inspect.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/inspect-a-run/inspect.yaml):

[`examples/how-to/inspect-a-run/inspect.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/inspect-a-run/inspect.yaml)
```yaml
apiVersion: mivern.forge/v1
kind: Pipeline
name: inspect-output
steps:
  summary:
    operation: {python: ./inspect_run.py:summarize}
```

Run the pipeline from the CLI:

```bash
forge run inspect.yaml --workspace cli-runs --run-id first
```

Once the run starts, use these commands from another terminal or after it exits.

```bash
forge runs --workspace cli-runs
forge status first --workspace cli-runs
forge show first --workspace cli-runs
forge logs first --workspace cli-runs --step summary
```

`forge runs` lists the most recently registered runs first. `forge status`
displays `interrupted` if the controller stopped while the run was still active,
and `invalid` if a later check found changed or missing files. To inspect the same state
from Python, open the workspace by path.

```python
from mivern_forge import Workspace

workspace = Workspace("cli-runs")
run = workspace.run("first")
summary = run.steps["summary"]
print(run.status, summary.status)
if summary.result is not None:
    print(summary.result.outputs["result"].path)
```

Use `forge show first --workspace cli-runs --json` to get the full saved record
as JSON. Read `steps.summary.result.outputs.result.path` from that record
and prefix it with `cli-runs/artifacts/` to locate the files on disk. If
`steps.summary.result.store` is set, the files are in another artifact store. Prefix
the path with that folder instead. Use `forge show --all` to print the full path in text.

The default store and the workspace hold these files:

- `cli-runs/artifacts/<path>/artifact.json` holds the manifest with contract `mivern.forge.json/v1`, producer metadata, payload file digests, and lineage.
- `cli-runs/artifacts/<path>/payload/value.json` holds the JSON payload `{"rows": 3}`.
- `cli-runs/control.sqlite` stores run and task state, and `cli-runs/controller.lock` guards local controller access.
- `cli-runs/work/<attempt-id>/` holds the step's working directory, where `<attempt-id>` matches the attempt folder inside `outputs.summary.result.path`.

## Step 3. Preview and explain reuse

Preview what Forge can reuse for a second run, then give the run its own ID.

```bash
forge plan inspect.yaml --workspace cli-runs
forge run inspect.yaml --workspace cli-runs --run-id second
forge explain second summary --workspace cli-runs
```

For this example, the preview shows `summary` as `runs` because its policy
defaults to `cache: never`. The explanation compares `second` with `first`
and shows the same result key and the policy that caused Forge to run the step.
Use `--against RUN` to select a different comparison run, or `--json` to read
the full comparison in a script.

The [reuse preview](https://docs.mivern.ai/forge/reference/cli/plan#local-reuse-preview) also reports when
a cached result fails verification or a step must wait for a producer's output
before Forge can compute its key.

## Step 4. Verify tamper detection on a modified payload

Reading `payload/value.json` directly from the raw CLI JSON path performs no manifest or digest verification. Reading through `StepResult.path` or `StepResult.value` verifies the manifest and payload bytes against the recorded size and SHA-256 digest.

Run the tamper check from `examples/how-to/inspect-a-run` in a fresh temporary workspace so each invocation produces the same digest-mismatch error:

```bash
python -c '
from pathlib import Path
from tempfile import TemporaryDirectory
from inspect_run import show_result, summarize
from mivern_forge import Pipeline, Step

step = Step("summary", summarize)
with TemporaryDirectory() as workspace:
    result = Pipeline("inspect-output", [step], base_dir=Path.cwd()).run(workspace)
    (result[step].path / "value.json").write_text("0")
    show_result(result)
'
```

The command exits with status `1` and ends with an error of this form:

```text
ValueError: Unverified artifact at attempts/<attempt-id>/result: Artifact payload digest/size mismatch: value.json
```

If a committed payload file in an existing workspace is modified and you rerun the same `run_id`, Forge invalidates the unverified owned output. Because callable steps default to `replay_safe=False`, Forge then raises `ValueError: Step summary: No verified output. This step does not permit replay without explicit approval` (and the CLI prints a second line naming `forge retry`). Leave files under `artifacts/` unmodified. Run `forge retry` (or call `Pipeline.retry`) to repeat the step in the same run, or start a run with a new `run_id` or a fresh workspace to start over.

See [common errors](https://docs.mivern.ai/forge/troubleshooting#inspect-a-run-and-its-artifacts-errors).

## Limits

See [Limits](https://docs.mivern.ai/forge/reference/limits) for all artifact, codec, and result size bounds.

## Related pages

- [Artifacts](https://docs.mivern.ai/forge/concepts/artifacts)
- [CLI reference](https://docs.mivern.ai/forge/reference/cli)
- [Python API reference](https://docs.mivern.ai/forge/reference/python)
- [Limits](https://docs.mivern.ai/forge/reference/limits)
