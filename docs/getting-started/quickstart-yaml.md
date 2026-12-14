# Quickstart with YAML

In this guide, you declare the same two-step `(2 + 3) * 2` pipeline in YAML, inspect its compiled plan with `forge plan`, and run it twice with `forge run` to see shared cache reuse from the command line.

This quickstart requires only the base Forge installation from [Installation](installation.md).

## Step 1. Inspect the YAML pipeline

The example uses the same [`examples/getting-started/quickstart_steps.py`](../../examples/getting-started/quickstart_steps.py) module as the Python quickstart and declares the graph in [`examples/getting-started/quickstart.yaml`](../../examples/getting-started/quickstart.yaml):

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
- `inputs: {value: step://sum/result}` connects the single default output port (`result`) of step `sum` to the `value` parameter of `double`.
- `cache: reuse` enables shared caching across runs in the workspace, and `replay_safe: true` allows replay after a failed attempt.

## Step 2. Inspect the compiled plan

Loading a pipeline imports the Python files it references, which runs their module-level code. Plan or run only YAML and Python you trust.

From the Forge package root, with your virtual environment active, change to `examples/getting-started` and run `forge plan` piped to `python -m json.tool`:

```bash
cd examples/getting-started
forge plan quickstart.yaml --workspace yaml-runs | python -m json.tool
```

`forge plan` compiles the graph, hashes the source files and environment, and writes one sorted JSON line to stdout without running any step bodies or creating the `yaml-runs` workspace.

Example output (trimmed to the key fields):

```json
{
    "apiVersion": "mivern.pipeline/v1",
    "plan_key": "dfc078471b5259af5704d0ec1653b67bf9cc9e26363f759749045b59bbc2e765",
    "run_id": "run-dfc078471b5259af5704d0ec",
    "steps": {
        "doubled": {
            "cache": "reuse",
            "inputs": {
                "value": "step://sum/result"
            },
            "needs": ["sum"],
            "operation": {
                "code_sha256": "d578810c...",
                "environment_sha256": "640b7534...",
                "operation": "python.2f803be717836e28e827d46c@1"
            }
        },
        "sum": {
            "cache": "reuse",
            "inputs": {},
            "needs": [],
            "operation": {
                "code_sha256": "d578810c...",
                "environment_sha256": "640b7534...",
                "operation": "python.4482ea0ae0ce3742ddbdc195@1"
            }
        }
    }
}
```

Your exact digests depend on your Python version, installed package versions, the Forge source revision, and the step file bytes, while the JSON fields stay the same:

- `apiVersion` shows `mivern.pipeline/v1`, which is Forge's internal compiled plan format (authoring YAML files always use `mivern.forge/v1`).
- `plan_key` is the SHA-256 digest of the compiled semantic plan.
- `run_id` is the default run ID Forge would use if you omit `--run-id` (`run-` plus the first 24 hex characters of `plan_key`).
- `steps` lists each compiled step with its `operation` identity, semantic `params`, `inputs`, `needs`, and `cache` policy. See the [CLI reference](../reference/cli.md) for the full plan schema.

## Step 3. Run the pipeline and reuse the outputs

From `examples/getting-started`, run the pipeline with `--run-id first`:

```bash
forge run quickstart.yaml --workspace yaml-runs --run-id first
```

Forge prints one JSON line to stdout and redirects Python-level output (such as `print`) to stderr while it runs. Subprocesses and native libraries can still write to stdout. On stderr, you see:

```text
Running add
Running double
```

Example output on stdout (trimmed):

```json
{
    "outputs": {
        "doubled": {
            "result": {
                "artifact_id": "d3ce894b38cd0d897e3949db069fc3910dce132d8cbd712329d8342e11bb24fe",
                "path": "attempts/8f87aa5dbe824d93bd99b8afb4ba20b5/result"
            }
        }
    },
    "plan_key": "dfc078471b5259af5704d0ec1653b67bf9cc9e26363f759749045b59bbc2e765",
    "run_id": "first",
    "status": "succeeded"
}
```

From the same directory, run the same pipeline under `--run-id second`:

```bash
forge run quickstart.yaml --workspace yaml-runs --run-id second
```

Stderr is empty because neither function runs. Compare `status`, `run_id`, `plan_key`, and `outputs.doubled.result.artifact_id` against the first run.

Example output on stdout (trimmed):

```json
{
    "outputs": {
        "doubled": {
            "result": {
                "artifact_id": "d3ce894b38cd0d897e3949db069fc3910dce132d8cbd712329d8342e11bb24fe",
                "path": "attempts/8f87aa5dbe824d93bd99b8afb4ba20b5/result"
            }
        }
    },
    "plan_key": "dfc078471b5259af5704d0ec1653b67bf9cc9e26363f759749045b59bbc2e765",
    "run_id": "second",
    "status": "succeeded"
}
```

`status` is `"succeeded"`, `run_id` changes to `"second"`, and `plan_key` and `artifact_id` match the first run because Forge reused the verified outputs. See the [CLI reference](../reference/cli.md) for the full run output schema.

## Step 4. Read the output value on disk

The CLI outputs artifact references rather than decoded values. Each output port includes five fields:

- `artifact_id` and `manifest_sha256`, which are equal SHA-256 digests of the artifact manifest.
- `kind` (`value`) and `contract` (`mivern.forge.json/v1`), which identify the stored format.
- `path`, which is relative to `<workspace>/artifacts/` and points to the parent directory of `payload/`.

To read the serialized JSON value for `doubled`, open `yaml-runs/artifacts/<outputs.doubled.result.path>/payload/value.json`. Using the path from the run above, the file contains `10`.

Notice the difference from the Python API. In Python, `result[doubled].path` points directly to the `payload/` directory, while the CLI `path` points one directory above `payload/` relative to `artifacts/`.

## Next steps

Follow [Train and evaluate a model](tutorial-train-and-evaluate.md) to build a training and evaluation pipeline with dataset bindings and Sentence Transformers, or read the [YAML schema reference](../reference/yaml-schema.md) and [CLI reference](../reference/cli.md).
