---
title: Quickstart with YAML
description: Declare a two-step YAML pipeline, inspect its plan with forge plan and reuse cached outputs with forge run.
---

You can also write a pipeline as a YAML file. The `forge` command then plans it, runs it and shows what it reused.

This page uses the same two steps as the [Python quickstart](https://docs.mivern.ai/forge/getting-started/quickstart-python). You need its `quickstart_steps.py` and the base package from [Install Forge](https://docs.mivern.ai/forge/getting-started/install).

## Write the pipeline file

Save `quickstart.yaml` in the same folder as `quickstart_steps.py`:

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

- `operation: {python: ./quickstart_steps.py:add}` names a function in a Python file. The path starts at the YAML file.
- `step://sum/result` is the result of the step `sum`.
- `cache: reuse` lets a later run take the saved result.
- `replay_safe: true` says that the function may run twice without harm.

## Plan it

Forge imports the Python files that a pipeline names. Plan and run only files that you trust.

```bash
forge plan quickstart.yaml --workspace yaml-runs | python -m json.tool
```

`forge plan` checks the pipeline and runs none of its steps. It prints one JSON object. The part `reuse_preview` says what a run would do (shortened here):

```json
{
    "plan_key": "91d2f810944b0c78a6361b37b08ba7ca5fa9432b8597a2327b48ca32f59808bf",
    "reuse_preview": {
        "doubled": {"status": "depends", "reason": "upstream_runs", "upstream": ["sum"]},
        "sum": {"status": "runs", "reason": "no_saved_result"}
    }
}
```

`sum` would run, because no result is saved yet. `doubled` depends on what `sum` returns. Your keys will differ, because they also cover your Python version and packages.

## Run the pipeline twice

```bash
forge run quickstart.yaml --workspace yaml-runs --run-id first
```

Your times and the long ID in the path will differ:

```text
forge: 19:46:57 Run first of pipeline quickstart, 2 steps
forge: 19:46:57 · sum      started   in this process
Running add
forge: 19:46:57 ✓ sum      done      in 0.02s
forge: 19:46:57 · doubled  started   in this process
Running double
forge: 19:46:57 ✓ doubled  done      in 0.02s
forge: 19:46:57 ✓ Run first succeeded in 0.06s, 2 steps done

Results of the last steps
  doubled  result  yaml-runs/artifacts/attempts/5e660aa836c043eb8fdb419ef98a116d/result
```

Now start a second run in the same workspace:

```bash
forge run quickstart.yaml --workspace yaml-runs --run-id second
```

```text
forge: 19:46:59 Run second of pipeline quickstart, 2 steps
forge: 19:46:59 ✓ sum      reused    from run first
forge: 19:46:59 ✓ doubled  reused    from run first
forge: 19:46:59 ✓ Run second succeeded in 0.01s, 2 steps reused

Results of the last steps
  doubled  result  yaml-runs/artifacts/attempts/5e660aa836c043eb8fdb419ef98a116d/result
```

Neither function ran. Both runs point to the same saved result.

In a script, add `--json`. Forge then prints one JSON line with the status and the outputs.

## Read the saved value

The value is in the file `payload/value.json` of the folder that `forge run` printed:

```bash
cat yaml-runs/artifacts/attempts/<attempt-id>/result/payload/value.json
```

The file contains `10`. [Inspect a run and its artifacts](https://docs.mivern.ai/forge/guides/inspect-a-run) shows how to read results from Python, where Forge checks the files first.

## Try several values with `--set`

Pass `--set STEP.inputs.NAME=VALUE` to run the same YAML file with another literal input value without editing the file. This loop runs `quickstart.yaml` with three values of `left`:

```bash
for left in 2 5 10; do
  forge run quickstart.yaml --workspace yaml-runs --run-id "left-$left" --set "sum.inputs.left=$left"
done
forge runs --workspace yaml-runs
```

Each value creates its own run in `yaml-runs` (`left-2` reuses the saved result of `first` if it is already in the workspace, while `left-5` and `left-10` run with the new inputs; timestamps vary):

```text
RUN ID   PIPELINE    STATUS       UPDATED
left-10  quickstart  ✓ succeeded  today 03:55
left-5   quickstart  ✓ succeeded  today 03:55
left-2   quickstart  ✓ succeeded  today 03:55
```

Values are read as JSON (`0.01`, `1e-4`, `true`, `null`, `[1, 2]`, `{"a": 1}`), and plain text that is not JSON stays a string. A loop over `--set` starts one run per value. For a sweep inside a single run where downstream steps read all parts together, use [`each`](https://docs.mivern.ai/forge/guides/run-a-step-for-each-file) instead.

## Next steps

Train and evaluate a small model in the [first ML pipeline](https://docs.mivern.ai/forge/getting-started/first-ml-pipeline). The [YAML schema](https://docs.mivern.ai/forge/reference/yaml-schema) lists every field, and the [CLI reference](https://docs.mivern.ai/forge/reference/cli) every command.
