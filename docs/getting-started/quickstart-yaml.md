---
title: Quickstart with YAML
description: Declare a two-step YAML pipeline, inspect its plan with forge plan and reuse cached outputs with forge run.
---

In this guide, you declare the same two-step `(2 + 3) * 2` pipeline in YAML, inspect its compiled plan with `forge plan`, and run it twice with `forge run` to see shared cache reuse from the command line.

This quickstart requires only the base Forge installation from [Installation](https://docs.mivern.ai/forge/getting-started/install).

## Step 1. Inspect the YAML pipeline

The example uses [`examples/getting-started/quickstart_steps.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/getting-started/quickstart_steps.py) from the Python quickstart and defines the graph in [`examples/getting-started/quickstart.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/getting-started/quickstart.yaml):

[`examples/getting-started/quickstart.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/getting-started/quickstart.yaml)
```yaml
apiVersion: mivern.forge/v1
kind: Pipeline
name: quickstart
steps:
  sum:
    operation: {python: ./quickstart_steps.py:add}
    inputs: {left: 2, right: 3}
    cache: reuse
    replay_safe: true
  doubled:
    operation: {python: ./quickstart_steps.py:double}
    inputs: {value: step://sum/result}
    cache: reuse
    replay_safe: true
```

Key parts of this file:

- `apiVersion: mivern.forge/v1` and `kind: Pipeline` identify the Forge authoring schema.
- `operation: {python: ./quickstart_steps.py:add}` points to a public Python function relative to the YAML file.
- `inputs: {value: step://sum/result}` connects the default output port (`result`) of `sum` to the `value` parameter of `double`.
- `cache: reuse` lets runs in the same workspace share verified outputs, and `replay_safe: true` allows replay after a failed attempt.

## Step 2. Inspect the compiled plan

Loading a pipeline imports the Python files it references and runs their module-level code. Plan or run only YAML and Python files you trust.

From the Forge package root with your virtual environment active, change into `examples/getting-started` and inspect the plan:

```bash
cd examples/getting-started
forge plan quickstart.yaml --workspace yaml-runs | python -m json.tool
```

What each argument and flag changes:

- `quickstart.yaml` chooses the YAML pipeline file to compile.
- `--workspace yaml-runs` selects `yaml-runs` and adds a reuse preview. Local planning leaves a missing workspace absent.
- `-m json.tool` runs Python's built-in JSON formatter so the single-line JSON output prints across indented lines.

`forge plan` compiles the graph and writes one sorted JSON line to stdout without running any step bodies. In the output, `steps` lists `sum` and `doubled` along with their `inputs`, `needs` (`doubled` depends on `sum`), `cache` policy, and step identities.
The `reuse_preview` field shows whether a new run would reuse saved results.

Your exact plan and operation identifiers depend on your Python version, system, installed packages, and source files. See [Identity](https://docs.mivern.ai/forge/concepts/identity) and [CLI reference](https://docs.mivern.ai/forge/reference/cli) for the full plan JSON schema and identity rules.

## Step 3. Run the pipeline and reuse outputs

From `examples/getting-started`, run the pipeline under run ID `first`:

```bash
forge run quickstart.yaml --workspace yaml-runs --run-id first
```

What each argument and flag changes:

- `quickstart.yaml` chooses the YAML pipeline file to run.
- `--workspace yaml-runs` stores run state and outputs in `yaml-runs` instead of the default `.forge` workspace.
- `--run-id first` names this run `first` inside the workspace instead of using Forge's default generated run ID.

`forge run` prints the start and end of each step on stderr, alongside the Python output from the steps:

```text
Running add
Running double
```

On stdout, Forge shows the path of the final `doubled` result. In a pipe or when you pass `--json`, it prints a JSON line with `"run_id": "first"`, `"status": "succeeded"`, and output references under `"outputs"`.

Now run the same pipeline under a second run ID in the same workspace:

```bash
forge run quickstart.yaml --workspace yaml-runs --run-id second
```

What each flag changes:

- `--workspace yaml-runs` points at the same workspace so Forge can check cached outputs from `first`.
- `--run-id second` starts a new run named `second` instead of reattaching to `first`.

Stderr reports that Forge reused both steps from `first`. The `doubled` result path matches the first run.

See [CLI reference](https://docs.mivern.ai/forge/reference/cli) for the full run output schema and [Reuse and recovery](https://docs.mivern.ai/forge/concepts/reuse-and-recovery) for how shared caching works.

## Step 4. Read the output value

To read the result for `doubled`, open `payload/value.json` under the result path in the terminal summary. If you pass `--json`, open `yaml-runs/artifacts/<path>/payload/value.json`, using `outputs.doubled.result.path` for `<path>`. The file contains `10`.

See [Artifacts](https://docs.mivern.ai/forge/concepts/artifacts) and [Inspect a run and its artifacts](https://docs.mivern.ai/forge/guides/inspect-a-run) for the artifact reference fields, integrity verification, and how CLI paths differ from Python's `.path` property.

## Next steps

Follow [Train and evaluate a model](https://docs.mivern.ai/forge/getting-started/first-ml-pipeline) to build a training and evaluation pipeline with dataset bindings and Sentence Transformers, or read [YAML schema reference](https://docs.mivern.ai/forge/reference/yaml-schema) and [CLI reference](https://docs.mivern.ai/forge/reference/cli).
