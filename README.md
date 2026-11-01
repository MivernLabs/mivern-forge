# Mivern Forge

Build dataset and machine-learning workflows from Python functions, reusable
adapters, or YAML. Forge connects dependent tasks, stores their outputs as verified
artifacts, and records execution so you can inspect results and reuse completed work.

Use it for a small local data pipeline or place a complete workflow on Modal with
executor-owned storage. Your application supplies its data rules, model behavior
and evaluation criteria; Forge handles the execution graph and artifact lifecycle.

## Install

Forge requires **Python 3.11 or later**. From a checkout of this package:

```bash
uv venv .venv
uv pip install --python .venv/bin/python .
source .venv/bin/activate
forge --help
```

These instructions install the local package; they do not assume a published PyPI
release. The base installation needs only Pydantic and PyYAML. Add integrations as
needed, using the same environment:

```bash
uv pip install --python .venv/bin/python '.[pandas]'
uv pip install --python .venv/bin/python '.[sentence-transformers]'
uv pip install --python .venv/bin/python '.[modal]'
```

The Pandas extra includes Arrow. The Sentence Transformers extra includes the
dataset and training dependencies; it does not download a model or dataset.

## A complete Python pipeline

Save this as `core.py` in your working directory:

```python
from pathlib import Path

from mivern_forge import Pipeline, Step


def add(left: int, right: int) -> int:
    return left + right


def double(value: int) -> int:
    return value * 2


def make_pipeline() -> Pipeline:
    summed = Step(
        "sum", add, inputs={"left": 2, "right": 3}, cache="reuse", replay_safe=True
    )
    doubled = Step(
        "doubled",
        double,
        inputs={"value": summed.output},
        cache="reuse",
        replay_safe=True,
    )
    return Pipeline("standalone-core", [summed, doubled], base_dir=Path(__file__).parent)


if __name__ == "__main__":
    result = make_pipeline().run("./core-runs", run_id="first")
    print(result["doubled"].value)  # 10
    print(result["doubled"].path)
```

Run `python core.py`. Forge saves the intermediate and final outputs under
`core-runs`. Repeating the unchanged run verifies and reuses its completed outputs.
Functions need an inspectable source file, so save the example rather than pasting
it into an interactive shell.

Steps point directly to functions or adapter methods. Output references establish
dependencies; `needs` adds ordering dependencies. Independent local branches can
run concurrently when you configure `LocalExecutor(concurrency=...)`.

## The same pipeline in YAML

Keep `core.py` and save this beside it as `core.yaml`:

```yaml
apiVersion: mivern.forge/v1
kind: Pipeline
name: standalone-core
steps:
  sum:
    operation: {python: ./core.py:add}
    inputs: {left: 2, right: 3}
    cache: reuse
    replay_safe: true
  doubled:
    operation: {python: ./core.py:double}
    inputs: {value: step://sum/result}
    cache: reuse
    replay_safe: true
```

```bash
forge plan core.yaml --workspace ./yaml-runs
forge run core.yaml --workspace ./yaml-runs --run-id first
```

The CLI imports the declared functions without running their Python main block.
Python and YAML use the same execution engine. YAML loads explicit Python
references, so treat pipeline files as trusted code. A YAML-only project is possible
when installed adapters already provide the behavior you need.

## Datasets, training and execution

- **Datasets:** `PandasAdapter` provides tabular operations; sharded Parquet access
  supports bounded batches. `DatasetBinding` declares fields, splits and optional
  preparation at a consumer boundary. Applications retain control of labels,
  leakage checks, filtering and eligibility rules.
- **Training:** `SentenceTransformersAdapter` consumes a dataset binding and a
  `TrainingRequest`. Model initialization is explicitly pinned and staged. Other
  trainers can be ordinary functions or application-owned adapters.
- **Execution:** local execution is the default. Modal placement hosts a complete
  serial graph on a fixed CPU allocation with its mounted Volume v1 artifact store.
  GPU and mixed per-step placement are not currently supported. Modal configuration
  alone grants no launch authority; the CLI requires `--allow-modal`.

See the [documentation index](docs/README.md), the
[complete standalone examples](examples/standalone/), and the
[dataset → MiniLM → evaluation example](examples/learning/minilm-composed/README.md).

## Outputs, reuse and recovery

Artifacts contain manifests, content digests, contracts, producer identities and
lineage. Forge checks their files before reuse; a saved path alone is not evidence
of a successful task. Mark deterministic work `replay_safe=True` and opt into reuse
only when its behavior supports that policy. Training normally uses `cache="never"`
and remains non-replay-safe.

Keep the same workspace, source, configuration and run ID to reattach to a run.
Changed code or plan identity requires a new run ID. `resume=True` does not restore
a trainer's optimizer state: native checkpoint decoding and explicit recovery belong
to the training integration. An interrupted claimed invocation without terminal
evidence remains unresolved and is not automatically dispatched again.

Local control state uses POSIX files, locks and SQLite on Linux or macOS. Modal
control state stays container-local; artifact storage belongs to its executor and
is accessed on the mounted worker. A remote artifact reference does not make its
files available locally. Cancellation is cooperative, and a request to stop is not
proof that execution has stopped.

Bounded local and live Modal exercises are recorded under
[validation](docs/validation/). They establish the behaviors tested, not production
capacity, exactly-once execution, numerical checkpoint equivalence or model quality.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for package-local development, testing and
installed-wheel acceptance checks.

## License

Mivern Forge is licensed under the [Apache License 2.0](LICENSE). Third-party
dependencies and separately supplied datasets and model weights retain their own
licenses.
