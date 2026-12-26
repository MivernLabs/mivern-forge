---
title: Write a custom adapter
description: Wrap a Python library in an Adapter subclass with validated settings, identity hashing and YAML support.
---

When several pipelines call the same configured library, copying wrapper functions leads to drift and late config errors. Subclass `Adapter` once to validate settings up front, include them in step identity, and expose the methods in both Python and YAML.

## Subclass `Adapter`

From your [copy of the repository](https://docs.mivern.ai/forge/getting-started/install#get-the-examples), copy `examples/how-to/wrap-a-library` to a working folder and run every command below from there.

[`examples/how-to/wrap-a-library/averages.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/wrap-a-library/averages.py)
```python
from statistics import fmean

from pydantic import JsonValue

from mivern_forge import Adapter


class Averages(Adapter):
    cache = "reuse"
    replay_safe = True

    def __init__(self, *, digits: int) -> None:
        if type(digits) is not int or not 0 <= digits <= 8:
            raise ValueError("digits must be an integer from 0 through 8")
        self.digits = digits

    def configuration(self) -> dict[str, JsonValue]:
        return {"digits": self.digits}

    def mean(self, values: list[float]) -> float:
        if not values:
            raise ValueError("mean requires at least one value")
        return round(fmean(values), self.digits)
```

Validate settings in `__init__` so invalid values fail during construction or YAML load. Return every setting that affects results from `configuration()` so Forge includes it in the step hash. Set `cache = "reuse"` and `replay_safe = True` only when the wrapped methods are deterministic and safe to repeat.

## Run the adapter from Python

[`examples/how-to/wrap-a-library/wrap.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/wrap-a-library/wrap.py)
```python
from averages import Averages

from mivern_forge import Pipeline, Step


def main() -> None:
    adapter = Averages(digits=2)
    mean = Step("mean", adapter.mean, inputs={"values": [1, 1, 5]})
    result = Pipeline("configured-average", [mean]).run("adapter-runs", run_id="first")
    print(result[mean].value)


if __name__ == "__main__":
    main()
```

```bash
python wrap.py
```

```text
2.33
```

## Run the adapter from YAML

[`examples/how-to/wrap-a-library/wrap.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/wrap-a-library/wrap.yaml)
```yaml
apiVersion: mivern.forge/v1
kind: Pipeline
name: configured-average
adapters:
  averages:
    python: ./averages.py:Averages
    config: {digits: 2}
steps:
  mean:
    operation: averages.mean
    inputs: {values: [1, 1, 5]}
```

```bash
forge run wrap.yaml --workspace yaml-runs --run-id first
```

Output (timestamps and path vary):

```text
forge: 19:48:13 Run first of pipeline configured-average, 1 step
forge: 19:48:13 · mean  started   in this process
forge: 19:48:13 ✓ mean  done      in 0.01s
forge: 19:48:13 ✓ Run first succeeded in 0.02s, 1 step done

Results of the last steps
  mean  result  yaml-runs/artifacts/attempts/3d8c58ca5c744e0293137c64ef889863/result
→ forge show first --workspace yaml-runs
```

In YAML, `python` names the adapter class (explicit Python references are trusted imports), and `config` passes keyword arguments to `__init__`. Steps then call methods as `averages.mean`.

## Optional hooks

| Hook | When to use it |
| --- | --- |
| `packages` | Name third-party libraries. Planning fails if one is missing. Forge does not check them for a remote step on Modal or Vast.ai. |
| `bind(...)` | Resolve local paths without putting machine paths into step identity. |
| `requirements(...)` | Declare dataset role checks for `DatasetBinding`. |
| `declaration()` | Needed for `to_document()`, and for steps with `compute` when you create the adapter in Python. |

See the [adapters API reference](https://docs.mivern.ai/forge/reference/python/adapters) for hook signatures, [Identity](https://docs.mivern.ai/forge/concepts/identity) for how `configuration()` affects caching, and [Troubleshoot Forge](https://docs.mivern.ai/forge/troubleshooting) for errors.
