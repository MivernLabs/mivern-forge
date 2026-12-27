---
title: Inspect a run and its artifacts
description: Query saved runs from the CLI or Workspace, explain cache decisions and verify artifact integrity.
---

After a run finishes or fails, you want to read saved outputs, learn why a step reran, and confirm files were not modified. Forge provides CLI commands and `Workspace` for all three.

## Read verified results in Python

From your [copy of the repository](https://docs.mivern.ai/forge/getting-started/install#get-the-examples), copy `examples/how-to/inspect-a-run` to a working folder and run every command below from there.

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

Run the script:

```bash
python inspect_run.py
```

Output (fourth line shortened):

```text
first succeeded
{"rows": 3}
payload
{"outputs": {"summary": {"result": {"artifact_id": "b8e4817d...", "contract": "mivern.forge.json/v1", "kind": "value", ...}}}, "plan_key": "96ea6f1f...", "run_id": "first", "status": "succeeded"}
```

`summary.value` checks the saved files and decodes built-in types (JSON, DataFrame, Evaluation, and file or model exports). `summary.path` checks the files and returns the `payload` folder. `result.as_dict()` returns output references capped at 1 MiB.

## Inspect saved runs from the CLI and `Workspace`

[`examples/how-to/inspect-a-run/inspect.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/inspect-a-run/inspect.yaml)
```yaml
apiVersion: mivern.forge/v1
kind: Pipeline
name: inspect-output
steps:
  summary:
    operation: {python: ./inspect_run.py:summarize}
```

Run the pipeline, then inspect the workspace:

```bash
forge run inspect.yaml --workspace cli-runs --run-id first
forge runs --workspace cli-runs
forge status first --workspace cli-runs
forge show first --workspace cli-runs
forge logs first --workspace cli-runs --step summary
```

Here is what `forge runs`, `forge show`, and `forge logs` print (timestamps and IDs vary):

```text
RUN ID  PIPELINE        STATUS       UPDATED
first   inspect-output  ✓ succeeded  today 19:47
```

```text
Run first  ✓ succeeded
Pipeline  inspect-output
Started   today 19:47, last change today 19:47

  STEP     STATUS       TIME   WHERE
  summary  ✓ succeeded  0.01s  this machine

→ forge show first --all --workspace cli-runs
  Also shows result paths, keys and saved code.
```

```text
2	2026-12-26T00:47:54.431180+00:00	summary	started	a910648b4ca44f70a4fec960cd289d30
3	2026-12-26T00:47:54.439924+00:00	summary	succeeded	a910648b4ca44f70a4fec960cd289d30
```

Add `--all` to `forge show` for artifact paths and provenance, or `--json` for machine-readable output. To query the same workspace from Python without loading the pipeline:

```python
from mivern_forge import Workspace

workspace = Workspace("cli-runs")
run = workspace.run("first")
summary = run.steps["summary"]
print(run.status, summary.status)
```

## Open a saved output

Use `forge get` to read a saved result from the CLI example workspace:

```bash
forge get first summary --workspace cli-runs --json
```

```json
{"rows": 3}
```

Use [`forge get --to PATH`](https://docs.mivern.ai/forge/reference/cli/get) to copy a saved result to a new path. From Python, call `Workspace("cli-runs").result("first", "summary")` and read its `.value` or `.path`. Forge verifies the saved files in both cases.

## Explain why a step ran

Preview reuse before starting a second run, then ask why `summary` ran:

```bash
forge plan inspect.yaml --workspace cli-runs
forge run inspect.yaml --workspace cli-runs --run-id second
forge explain second summary --workspace cli-runs
```

```text
second  summary  succeeded
The step uses cache="never".
The result key is the same as in run first.
```

Pass `--against RUN` to compare against a specific earlier run, or `--json` for scripts. See [Identity](https://docs.mivern.ai/forge/concepts/identity) for what triggers a rerun.

## Verify tamper detection

Opening `payload/value.json` directly skips hash checks. Reading through `.path` or `.value` verifies every file against its recorded SHA-256 digest.

Test this in a temporary workspace:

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

The command exits with code 1 and ends with (attempt ID varies):

```text
ValueError: Unverified artifact at attempts/fdd5e8d9b8a74cd794e39e3011b16649/result: Artifact payload digest/size mismatch: value.json
```

Never edit files under `artifacts/`. If a saved file is modified, repeat the step with `forge retry` or start a new run ID. See [Artifacts](https://docs.mivern.ai/forge/concepts/artifacts) and [Troubleshoot Forge](https://docs.mivern.ai/forge/troubleshooting) for more details.
