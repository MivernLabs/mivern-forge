---
title: Run independent steps in parallel
description: Order branches with needs, join outputs downstream and run ready local steps concurrently.
---

Use this guide when a local pipeline has independent branches that share an ordering prerequisite and feed a join step. It shows how to wire ordering with `needs`, join outputs with `Step.output` or `step://` references, and set local concurrency in Python and YAML.

## Prerequisites

- Install the base Forge package by following [Installation](https://docs.mivern.ai/forge/getting-started/install).
- Run the commands below from `examples/how-to/run-parallel-steps` with your virtual environment active.

## Step 1. Build and run the Python pipeline

Open [`examples/how-to/run-parallel-steps/branches.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/run-parallel-steps/branches.py):

[`examples/how-to/run-parallel-steps/branches.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/run-parallel-steps/branches.py)
```python
from pathlib import Path

from mivern_forge import Pipeline, Step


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
        concurrency=2,
    )
    print(pipeline.run("branch-runs")[summary].value)


if __name__ == "__main__":
    main()
```

Each part of `main()` sets up one boundary of the graph:

1. `needs=[ready]` orders both `words` and `letters` after `ready` without passing data between them.
2. `inputs={"words": words.output, "letters": letters.output}` passes each branch's single return port to `summary`. For a multi-output step, select a named port with `Step.outputs[port]`.
3. `concurrency=2` lets up to two ready steps run at once in a local thread pool. The default is `1`. Use an exact integer from `1` through `64`.

Run the Python script from `examples/how-to/run-parallel-steps`:

```bash
python branches.py
```

The script prints the joined dictionary:

```text
{'letters': 14, 'words': 3}
```

## Step 2. Plan and run the YAML pipeline

Open [`examples/how-to/run-parallel-steps/branches.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/run-parallel-steps/branches.yaml):

[`examples/how-to/run-parallel-steps/branches.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/run-parallel-steps/branches.yaml)
```yaml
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

See [common errors](https://docs.mivern.ai/forge/troubleshooting#run-independent-steps-in-parallel-errors).

## Limits

With a Modal profile, a step with a compute request uses one concurrency slot
while Forge follows its job. See [Limits](https://docs.mivern.ai/forge/reference/limits) for execution
and platform bounds.

## Related pages

- [Pipelines, steps, and runs](https://docs.mivern.ai/forge/concepts/pipelines-steps-runs)
- [YAML schema reference](https://docs.mivern.ai/forge/reference/yaml-schema)
- [Limits](https://docs.mivern.ai/forge/reference/limits)
