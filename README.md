# Mivern Forge

Build dataset and machine-learning workflows from Python functions, reusable
adapters, or YAML. Forge connects dependent tasks, stores their outputs as verified
artifacts, and records execution so you can inspect results and reuse completed work.

Run a pipeline locally or place individual CPU or GPU steps on Modal. Your
application supplies its data rules, model behavior and evaluation criteria.
Forge runs the graph and manages its artifacts.

## Install

Forge requires Python 3.11 or later and [uv](https://docs.astral.sh/uv/).

```bash
uv venv --python 3.11 .venv
source .venv/bin/activate
uv pip install "mivern-forge @ git+https://github.com/MivernLabs/mivern-forge"
forge --help
```

The base installation depends directly on only Pydantic and PyYAML. Add the
`hub`, `pandas`, `sentence-transformers` or `modal` extra when you need it. The
[installation guide](https://docs.mivern.ai/forge/getting-started/install) covers
the extras and supported platforms, and the
[getting started docs](https://docs.mivern.ai/forge) walk through a first
pipeline, a YAML pipeline and a small training run.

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
run concurrently when you set `concurrency` on `Pipeline`, `Pipeline.run` or
`Pipeline.retry`.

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

- `HubAdapter` fetches pinned model and dataset files as verified
  artifacts. See [Fetch files from Hugging Face Hub](https://docs.mivern.ai/forge/guides/fetch-from-the-hub).
- **Datasets:** `PandasAdapter` provides tabular operations; sharded Parquet access
  supports bounded batches. `DatasetBinding` declares fields, splits and optional
  preparation at a consumer boundary. Applications retain control of labels,
  leakage checks, filtering and eligibility rules.
- **Training:** `SentenceTransformersAdapter` consumes a dataset binding and a
  `TrainingRequest`. The model is a pinned local directory or the output of an earlier
  step, such as a Hub fetch. Training can save checkpoints and resume from them. Other
  trainers can be ordinary functions or application-owned adapters.
- **Execution:** Forge runs pipelines locally by default. To place steps with
  `compute` on Modal, run with `--profile FILE --allow-modal`. See
  [Run a step on a Modal GPU](https://docs.mivern.ai/forge/guides/run-on-modal).

See the [documentation index](https://docs.mivern.ai/forge), the
[complete standalone examples](https://github.com/MivernLabs/mivern-forge/blob/main/examples/standalone/README.md), and the
[dataset → MiniLM → evaluation example](https://github.com/MivernLabs/mivern-forge/blob/main/examples/learning/minilm-composed/README.md).

## Outputs, reuse and recovery

Artifacts contain manifests, content digests, contracts, producer identities and
lineage. Forge checks their files before reuse; a saved path alone is not evidence
of a successful task. Mark deterministic work `replay_safe=True` and opt into reuse
only when its behavior supports that policy. Training normally uses `cache="never"`
and remains non-replay-safe.

Keep the same workspace, source, configuration and run ID to reattach to a run.
Changed code or plan identity requires a new run ID. `resume=True` does not restore
a trainer's optimizer state: native checkpoint decoding and explicit recovery belong
to the training integration.

Forge keeps control state in the local workspace on Linux or macOS using POSIX
files, locks and SQLite. Modal steps keep their output files on a version 2 Volume.
When Python code reads a remote output through `.path` or `.value`, Forge downloads
and verifies the files. A cancellation request records the intent to stop. Forge
checks that the job has ended before it reports the final status.

Bounded local and live Modal exercises are recorded under
[validation](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/README.md). They establish the behaviors tested, not production
capacity, exactly-once execution, numerical checkpoint equivalence or model quality.

## Contributing

See [CONTRIBUTING.md](https://github.com/MivernLabs/mivern-forge/blob/main/CONTRIBUTING.md) for package-local development, testing and
installed-wheel acceptance checks.

## License

Mivern Forge is licensed under the [Apache License 2.0](https://github.com/MivernLabs/mivern-forge/blob/main/LICENSE). Third-party
dependencies and separately supplied datasets and model weights retain their own
licenses.
