# Wrap a library in an adapter

Use this guide when you want to wrap a Python library in a reusable Forge `Adapter` with validated configuration, callable identity hashing, and default cache and replay policies. This guide covers adapters for your own operations. For a trainer, see [Train an embedding model](train-an-embedding-model.md).

## Prerequisites

- Install the base Forge package by following [Installation](../getting-started/installation.md). The example uses Python's standard-library `statistics.fmean`.
- Run the commands below from `examples/how-to/wrap-a-library` with your virtual environment active.

## Step 1. Subclass `Adapter`

Open [`examples/how-to/wrap-a-library/averages.py`](../../examples/how-to/wrap-a-library/averages.py):

```python title="examples/how-to/wrap-a-library/averages.py"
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

Implement these pieces on your `Adapter` subclass:

1. Validate constructor arguments in `__init__` so invalid settings fail when Python creates the adapter or when Forge loads the YAML.
2. Return every behavior-affecting setting from `configuration()`. Forge hashes this dictionary into callable identity.
3. Set `cache = "reuse"` and `replay_safe = True` on the class when the wrapped methods are deterministic and safe to retry.
4. Write source-backed public methods with keyword-compatible parameters and supported Forge value codecs.

For more advanced adapters, [`Adapter`](../reference/python-api.md#adapter) exposes four optional hooks:

- Set `packages` when wrapping a third-party library. Forge then refuses to plan a step when one of these packages is not installed.
- Override `bind(method, arguments, base_dir)` to resolve external inputs before execution and keep placement out of semantic identity.
- Override `requirements(method, arguments)` to declare consumer dataset requirements for `DatasetBinding` without reading data.
- Implement `declaration()` returning exact `python` and `config` fields if you export a Python pipeline that uses the custom adapter to a document. Hand-authored YAML supplies those fields directly.

## Step 2. Call the adapter from Python

Open [`examples/how-to/wrap-a-library/wrap.py`](../../examples/how-to/wrap-a-library/wrap.py):

```python title="examples/how-to/wrap-a-library/wrap.py"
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

Run `wrap.py` from `examples/how-to/wrap-a-library`:

```bash
python wrap.py
```

The script prints the rounded mean:

```text
2.33
```

## Step 3. Declare and run the adapter from YAML

Open [`examples/how-to/wrap-a-library/wrap.yaml`](../../examples/how-to/wrap-a-library/wrap.yaml):

```yaml title="examples/how-to/wrap-a-library/wrap.yaml"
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

Under `adapters.averages`, `python` points to `./averages.py:Averages` and `config` passes `{digits: 2}` as keyword arguments to `Averages.__init__`. Explicit Python references in YAML are trusted imports. The step references the method as `operation: averages.mean`.

Run the YAML pipeline:

```bash
forge run wrap.yaml --workspace yaml-runs
```

Forge publishes `2.33` as the `mean` result payload in `yaml-runs/artifacts/`.

## Common errors

Try each edit below in a fresh copy of `examples/how-to/wrap-a-library`, or undo the edit before trying the next one.

### Invalid adapter configuration when loading YAML

Changing `digits: 2` to `digits: 9` in `wrap.yaml` causes Forge to reject the adapter while loading the YAML. Running `forge plan wrap.yaml` exits with status `1`. Stderr includes:

```text
forge: digits must be an integer from 0 through 8
```

Pass an integer from `0` through `8` in `adapters.averages.config`.

### Empty input list during execution

Changing `values: [1, 1, 5]` to `values: []` in `wrap.yaml` and running `forge run wrap.yaml --workspace empty-runs` exits with status `1`. Stderr includes:

```text
forge: Step mean failed. ValueError: mean requires at least one value
```

Provide at least one numeric value in `inputs.values`.

## Limits

See [Limits](../reference/limits.md) for all codec, dataset, and execution bounds.

## Related pages

- [Adapters and execution](../concepts/adapters-and-executors.md)
- [Identity](../concepts/identity.md)
- [YAML schema reference](../reference/yaml-schema.md)
- [Python API reference](../reference/python-api.md)
- [Limits](../reference/limits.md)
