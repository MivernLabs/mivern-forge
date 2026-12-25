# Run independent steps in parallel

Use this guide when a local pipeline has independent branches that share an ordering prerequisite and feed a join step. It shows how to wire ordering with `needs`, join outputs with `Step.output` or `step://` references, and set local concurrency in Python and YAML.

## Prerequisites

- Install the base Forge package by following [Installation](../getting-started/installation.md).
- Run the commands below from `examples/how-to/run-parallel-steps` with your virtual environment active.

## Step 1. Build and run the Python pipeline

Open [`examples/how-to/run-parallel-steps/branches.py`](../../examples/how-to/run-parallel-steps/branches.py):

```python title="examples/how-to/run-parallel-steps/branches.py"
from pathlib import Path

from mivern_forge import Pipeline, Step
from mivern_forge.adapters.execution import LocalExecutor


def prepare() -> str:
    return "ready"


def count_words(text: str) -> int:
    return len(text.split())


def count_letters(text: str) -> int:
    return sum(character.isalpha() for character in text)


def summarize(words: int, letters: int) -> dict[str, int]:
    return {"words": words, "letters": letters}


def main() -> None:
    ready = Step("ready", prepare)
    text = "Forge runs steps"
    words = Step("words", count_words, inputs={"text": text}, needs=[ready])
    letters = Step("letters", count_letters, inputs={"text": text}, needs=[ready])
    summary = Step("summary", summarize, inputs={"words": words.output, "letters": letters.output})

    pipeline = Pipeline(
        "parallel-counts",
        [ready, words, letters, summary],
        base_dir=Path(__file__).parent,
        executor=LocalExecutor(concurrency=2),
    )
    print(pipeline.run("branch-runs")[summary].value)


if __name__ == "__main__":
    main()
```

Each part of `main()` sets up one boundary of the graph:

1. `needs=[ready]` orders both `words` and `letters` after `ready` without passing data between them.
2. `inputs={"words": words.output, "letters": letters.output}` passes each branch's single return port to `summary`. For a multi-output step, select a named port with `Step.outputs[port]`.
3. `executor=LocalExecutor(concurrency=2)` schedules ready steps in a local thread pool so up to two ready steps run at once. `LocalExecutor(concurrency=1)` is the default and runs steps one at a time. `concurrency` accepts exact integers from `1` through `64`.

Run the Python script from `examples/how-to/run-parallel-steps`:

```bash
python branches.py
```

The script prints the joined dictionary:

```text
{'letters': 14, 'words': 3}
```

## Step 2. Plan and run the YAML pipeline

Open [`examples/how-to/run-parallel-steps/branches.yaml`](../../examples/how-to/run-parallel-steps/branches.yaml):

```yaml title="examples/how-to/run-parallel-steps/branches.yaml"
apiVersion: mivern.forge/v1
kind: Pipeline
name: parallel-counts
executor: {type: local, concurrency: 2}
steps:
  ready:
    operation: {python: ./branches.py:prepare}
  words:
    operation: {python: ./branches.py:count_words}
    inputs: {text: Forge runs steps}
    needs: [ready]
  letters:
    operation: {python: ./branches.py:count_letters}
    inputs: {text: Forge runs steps}
    needs: [ready]
  summary:
    operation: {python: ./branches.py:summarize}
    inputs: {words: step://words/result, letters: step://letters/result}
```

Inspect the compiled dependency graph before executing:

```bash
forge plan branches.yaml --workspace yaml-runs
```

In the printed JSON plan, both `words` and `letters` list `["ready"]` in `needs`. The `summary` step lists `["letters", "words"]` in `needs` and maps `words` to `step://words/result` and `letters` to `step://letters/result`.

Run the YAML pipeline:

```bash
forge run branches.yaml --workspace yaml-runs
```

After `ready` verifies, both `words` and `letters` become ready, so up to two ready steps run at once. Forge releases `summary` only after both branch outputs verify. `forge run` shows the final path in the terminal summary. To get the path relative to the artifact store, pass `--json` and set `RESULT_PATH` to `outputs.summary.result.path` and read `yaml-runs/artifacts/<path>/payload/value.json` to inspect `{"letters": 14, "words": 3}`:

```bash
cat "yaml-runs/artifacts/$RESULT_PATH/payload/value.json"
```

## Common errors

Try each edit below in a fresh copy of `examples/how-to/run-parallel-steps`, or undo the edit before trying the next one. Each invalid edit causes `forge plan branches.yaml` to exit with status `1` and print no JSON on stdout.

### Concurrency below 1

Setting `concurrency: 0` fails Pydantic validation on `executor.concurrency` with `Input should be greater than or equal to 1`. Set `concurrency` to an exact integer from `1` through `64`.

### Concurrency above 64

Setting `concurrency: 65` prints `forge: Local concurrency must be an integer between 1 and 64` on stderr. Lower `concurrency` to `64` or less.

### Unknown step output port

Changing `step://words/result` to `step://words/unknown` prints `forge: Unknown step output: step://words/unknown` on stderr. Reference an output port declared by that step, such as `result` for a Python callable.

### Dependency cycle

Changing `needs: [ready]` on `words` to `needs: [summary]` prints `forge: Pipeline has a dependency cycle` on stderr. Remove the cycle so step dependencies form a directed acyclic graph.

### Missing required argument in YAML

Removing `letters: step://letters/result` from `summary.inputs` causes `forge plan` to exit with status `1`. Stderr includes:

```text
forge: Step summary cannot run. TypeError: missing a required argument: 'letters'
```

Supply every required parameter declared by the step function.

## Limits

With a Modal profile, a step with a compute request uses one concurrency slot
while Forge follows its job. See [Limits](../reference/limits.md) for execution
and platform bounds.

## Related pages

- [Pipelines, steps, and runs](../concepts/pipelines-steps-runs.md)
- [YAML schema reference](../reference/yaml-schema.md)
- [Limits](../reference/limits.md)
