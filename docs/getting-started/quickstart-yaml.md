# Quickstart with YAML

In this guide, you declare the same two-step `(2 + 3) * 2` pipeline in YAML, inspect its compiled plan with `forge plan`, and run it twice with `forge run` to see shared cache reuse from the command line.

This quickstart requires only the base Forge installation from [Installation](installation.md).

## Step 1. Inspect the YAML pipeline

The example uses [`examples/getting-started/quickstart_steps.py`](../../examples/getting-started/quickstart_steps.py) from the Python quickstart and defines the graph in [`examples/getting-started/quickstart.yaml`](../../examples/getting-started/quickstart.yaml):

```yaml title="examples/getting-started/quickstart.yaml"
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

Your exact plan and operation identifiers depend on your Python version, system, installed packages, and source files. See [Identity](../concepts/identity.md) and [CLI reference](../reference/cli.md) for the full plan JSON schema and identity rules.

## Step 3. Run the pipeline and reuse outputs

From `examples/getting-started`, run the pipeline under run ID `first`:

```bash
forge run quickstart.yaml --workspace yaml-runs --run-id first
```

What each argument and flag changes:

- `quickstart.yaml` chooses the YAML pipeline file to run.
- `--workspace yaml-runs` stores run state and outputs in `yaml-runs` instead of the default `.forge` workspace.
- `--run-id first` names this run `first` inside the workspace instead of using Forge's default generated run ID.

`forge run` prints one JSON line to stdout and redirects Python `print` output from steps to stderr. On stderr, you see:

```text
Running add
Running double
```

On stdout, Forge prints JSON with `"run_id": "first"`, `"status": "succeeded"`, and output references under `"outputs"`.

Now run the same pipeline under a second run ID in the same workspace:

```bash
forge run quickstart.yaml --workspace yaml-runs --run-id second
```

What each flag changes:

- `--workspace yaml-runs` points at the same workspace so Forge can check cached outputs from `first`.
- `--run-id second` starts a new run named `second` instead of reattaching to `first`.

Stderr is empty because neither function runs. On stdout, `"status"` is `"succeeded"`, `"run_id"` changes to `"second"`, and `outputs.doubled.result.path` matches the first run because Forge reused the verified outputs.

See [CLI reference](../reference/cli.md) for the full run output schema and [Reuse and recovery](../concepts/reuse-and-recovery.md) for how shared caching works.

## Step 4. Read the output value

`forge run` prints output references rather than decoded values. To read the result for `doubled`, take the value of `outputs.doubled.result.path` from the stdout JSON and open `yaml-runs/artifacts/<path>/payload/value.json`. That file contains `10`.

See [Artifacts](../concepts/artifacts.md) and [Inspect a run and its artifacts](../how-to/inspect-a-run.md) for the artifact reference fields, integrity verification, and how CLI paths differ from Python's `.path` property.

## Next steps

Follow [Train and evaluate a model](tutorial-train-and-evaluate.md) to build a training and evaluation pipeline with dataset bindings and Sentence Transformers, or read [YAML schema reference](../reference/yaml-schema.md) and [CLI reference](../reference/cli.md).
