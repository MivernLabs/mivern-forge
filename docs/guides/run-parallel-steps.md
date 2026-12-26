---
title: Run independent steps in parallel
description: Order branches with needs, join outputs downstream and run ready local steps concurrently.
---

By default, Forge runs one step at a time. When two branches do not depend on each other, set `concurrency` above `1` so ready steps run together and feed a downstream join step.

## Run parallel branches in Python

From your [copy of the repository](https://docs.mivern.ai/forge/getting-started/install#get-the-examples), copy `examples/how-to/run-parallel-steps` to a working folder and run every command below from there.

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

Run the script:

```bash
python branches.py
```

```text
{'letters': 14, 'words': 3}
```

## Run the same graph in YAML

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

Plan first, then run:

```bash
forge plan branches.yaml --workspace yaml-runs
forge run branches.yaml --workspace yaml-runs --run-id first
```

Output shows `letters` and `words` starting together after `ready` finishes (timestamps and path vary):

```text
forge: 19:46:41 Run first of pipeline parallel-counts, 4 steps
forge: 19:46:41 · ready    started   in this process
forge: 19:46:41 ✓ ready    done      in 0.02s
forge: 19:46:41 · letters  started   in this process
forge: 19:46:41 · words    started   in this process
forge: 19:46:41 ✓ words    done      in 0.05s
forge: 19:46:41 ✓ letters  done      in 0.06s
forge: 19:46:41 · summary  started   in this process
forge: 19:46:41 ✓ summary  done      in 0.01s
forge: 19:46:41 ✓ Run first succeeded in 0.14s, 4 steps done

Results of the last steps
  summary  result  yaml-runs/artifacts/attempts/0161b91a93814be494561e5dc04e1265/result
→ forge show first --workspace yaml-runs
```

`summary` waits until both branches finish and verify.

## Join outputs from many branches

When several steps do the same work, the step that joins them can take all their results as one input. Pass a list of step outputs. If you want one step to run once for every file in a list, see [Run a step for each file](https://docs.mivern.ai/forge/guides/run-a-step-for-each-file).

Save this script as `join.py`:

```python
from pathlib import Path

from mivern_forge import Pipeline, Step


def count_words(text: str) -> int:
    return len(text.split())


def total(counts: list[int]) -> int:
    return sum(counts)


def main() -> None:
    texts = ["Forge runs steps", "Steps save results", "One step reads them all"]
    counts = [
        Step(f"count-{index}", count_words, inputs={"text": text})
        for index, text in enumerate(texts)
    ]
    summary = Step("total", total, inputs={"counts": [step.output for step in counts]})

    pipeline = Pipeline(
        "join-counts",
        [*counts, summary],
        base_dir=Path(__file__).parent,
        concurrency=3,
    )
    print(pipeline.run("join-runs")[summary].value)


if __name__ == "__main__":
    main()
```

Run the script:

```bash
python join.py
```

```text
11
```

In YAML, pass a list of `step://` references for the input:

```yaml
inputs: {counts: [step://count-0/result, step://count-1/result, step://count-2/result]}
```

Rules for a list of step outputs:

- Your function receives a `list` in the order you wrote. The same output may appear twice. An empty list arrives as an empty list.
- Every entry must be a step output with the same result type, such as all files or all JSON values. Mixing literals or different result types fails when Forge plans the pipeline.
- Annotate the parameter as `list[int]` or `list[Path]`, or leave it unannotated. `Sequence`, `Collection` and `Iterable` work too. Forge refuses `tuple[...]` and `list[Path] | None`.
- The order and the number of entries count for the result key. Changing either makes the step run again.
- Forge checks each entry before the step runs. If one is damaged, the error names the step that made it, and Forge marks only that result as damaged. Messages, `forge plan` and `forge explain` count entries from 0, such as `counts.0`.

## Choices and limits

- Use `needs` to order steps without passing data.
- Use `Step.output` (or `step://STEP/result` in YAML) to pass data between steps.
- `concurrency` accepts an integer from 1 through 64 and defaults to 1.
- In-process steps share a local thread pool. Each step with a `compute` request holds one concurrency slot while Forge follows it.

For dependency cycles or port errors, see [Troubleshoot Forge](https://docs.mivern.ai/forge/troubleshooting) and [Limits](https://docs.mivern.ai/forge/reference/limits). Next, see [Run a step on a local GPU](https://docs.mivern.ai/forge/guides/local-compute) to isolate heavy steps in their own process.
