# Fit and evaluate a custom model

This guide describes internal modules in `mivern_forge.pipeline` and
`mivern_forge.resources.learning`. The [Python API reference](https://docs.mivern.ai/forge/reference/python)
lists the public API. To train with your own code through the public
API, return a [`ModelExport` from a step](https://docs.mivern.ai/forge/guides/files-and-models) and score the model
in a plain step, as the [tutorial](https://docs.mivern.ai/forge/getting-started/first-ml-pipeline) does.

Use this guide when you want to connect a custom Python trainer and evaluator to versioned `Model`, `TrainingRecipe`, and `EvaluationProtocol` resources instead of `SentenceTransformersAdapter`. It shows how to build typed learning `Operation` objects, verify pinned local initialization bytes, and publish a coverage-checked `EvaluationReport`.

## Prerequisites

- Install the base Forge package by following [Installation](https://docs.mivern.ai/forge/getting-started/install). This standard-library CPU example needs no optional ML extras.
- Run the commands below from `examples/learning/custom-fit` with your virtual environment active.

## Step 1. Declare the model, recipe, and protocol resources

Create three YAML resource definitions alongside [`examples/learning/custom-fit/initial.txt`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/learning/custom-fit/initial.txt), which stores the starting value `0`.

[`examples/learning/custom-fit/model.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/learning/custom-fit/model.yaml) pins the initialization file and its SHA-256 digest:

[`examples/learning/custom-fit/model.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/learning/custom-fit/model.yaml)
```yaml
apiVersion: mivern.forge.learning/v1
kind: Model
name: Constant initialization
adapter: example.constant_loader@1
source:
  id: authored-initialization
  sha256: 9a271f2a916b0b6ee6cecb2426f0b3206ef074578be55d9bc94f6f3fe3ab86aa
capability: example.constant/v1
inputs:
  initialization:
    path: initial.txt
    sha256: 9a271f2a916b0b6ee6cecb2426f0b3206ef074578be55d9bc94f6f3fe3ab86aa
config: {}
```

[`examples/learning/custom-fit/recipe.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/learning/custom-fit/recipe.yaml) declares the trainer adapter, dataset contract, model capability, and update fraction:

[`examples/learning/custom-fit/recipe.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/learning/custom-fit/recipe.yaml)
```yaml
apiVersion: mivern.forge.learning/v1
kind: TrainingRecipe
name: One update toward the mean
adapter: example.train_constant@1
dataset_contract: mivern.forge.json/v1
model_capability: example.constant/v1
config: {fraction: 0.5}
```

[`examples/learning/custom-fit/protocol.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/learning/custom-fit/protocol.yaml) declares the evaluator adapter, benchmark contract, model capability, `mae` metric definition, and required scope `all`:

[`examples/learning/custom-fit/protocol.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/learning/custom-fit/protocol.yaml)
```yaml
apiVersion: mivern.forge.learning/v1
kind: EvaluationProtocol
name: Constant predictor held-out error
adapter: example.evaluate_constant@1
benchmark_contract: mivern.forge.json/v1
model_capability: example.constant/v1
metrics:
  - id: mae
    definition: example.mae/v1
    unit: scalar
    direction: minimize
    aggregation: mean absolute error across the held-out targets
required_scopes: [all]
config: {}
```

The model port's contract (`example.constant_model/v1`) defines the artifact file format. The `capability` string (`example.constant/v1`) identifies the interface that the trainer and evaluator agree on.

## Step 2. Write the training and evaluation callbacks

[`examples/learning/custom-fit/training.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/learning/custom-fit/training.py) defines the shared ports, validates the custom model artifact, and fits the constant predictor. The excerpts below show the port declarations, validator, and trainer:

[`examples/learning/custom-fit/training.py` (excerpt)](https://github.com/MivernLabs/mivern-forge/blob/main/examples/learning/custom-fit/training.py)
```python
CAPABILITY = "example.constant/v1"
TARGETS = Port(kind="value", contract="mivern.forge.json/v1")
MODEL = Port(kind="model", contract="example.constant_model/v1")
```

[`examples/learning/custom-fit/training.py` (excerpt)](https://github.com/MivernLabs/mivern-forge/blob/main/examples/learning/custom-fit/training.py)
```python
def validate_model(root: Path, manifest: ArtifactManifest) -> None:
    if {file.path for file in manifest.payloads} != {"prediction.txt"}:
        raise ValueError("Constant model requires prediction.txt")
    read_prediction(root)


def train(
    context: TaskContext, model: BoundResource[ModelResource], recipe: BoundResource[TrainingRecipe]
) -> ArtifactDraft:
    initial = float(model.input("initialization").payload)
    fraction = TypeAdapter(float).validate_python(recipe.spec.config["fraction"], strict=True)
    targets = read_targets(context.inputs["dataset"])
    prediction = initial + fraction * (fmean(targets) - initial)

    destination = context.workdir / "model"
    destination.mkdir()
    (destination / "prediction.txt").write_text(f"{prediction}\n", encoding="utf-8")
    return ArtifactDraft(
        kind=MODEL.kind,
        contract=MODEL.contract,
        files={"prediction.txt": "text/plain"},
    )
```

Read the full module in [`examples/learning/custom-fit/training.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/learning/custom-fit/training.py).

The trainer writes its files under `context.workdir / "model"`. Forge publishes each output
from the work directory entry with the same name as the output port, so this directory name
must match the `model` port. If `train` writes to `context.workdir / "export"` instead,
`python fit.py` exits with status `1` and prints `ValueError: Invalid artifact payload: prediction.txt`.

[`examples/learning/custom-fit/scoring.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/learning/custom-fit/scoring.py) scores the fitted prediction against the held-out targets and returns an `EvaluationReport`:

[`examples/learning/custom-fit/scoring.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/learning/custom-fit/scoring.py)
```python
from statistics import fmean

from training import read_prediction, read_targets

from mivern_forge.pipeline.learning import Coverage, EvaluationReport, ScopedMetric
from mivern_forge.pipeline.operations import TaskContext
from mivern_forge.resources.learning import BoundResource, EvaluationProtocol


def evaluate(context: TaskContext, protocol: BoundResource[EvaluationProtocol]) -> EvaluationReport:
    prediction = read_prediction(context.inputs["model"])
    targets = read_targets(context.inputs["benchmark"])
    errors = [abs(prediction - target) for target in targets]
    return EvaluationReport(
        model=context.input_refs["model"].identity(),
        benchmark=context.input_refs["benchmark"].identity(),
        protocol_key=protocol.key,
        protocol_snapshot=protocol.snapshot(),
        metrics=protocol.spec.metrics,
        values=(
            ScopedMetric(
                metric="mae",
                scope="all",
                value=fmean(errors),
                coverage=Coverage(expected=len(targets), observed=len(errors), status="evaluated"),
            ),
        ),
    )
```

## Step 3. Register contracts and construct the operations

[`examples/learning/custom-fit/learning_ops.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/learning/custom-fit/learning_ops.py) registers the custom model validator and built-in learning contracts, hashes code and environment identities, and builds both operations:

[`examples/learning/custom-fit/learning_ops.py` (excerpt)](https://github.com/MivernLabs/mivern-forge/blob/main/examples/learning/custom-fit/learning_ops.py)
```python
def learning_operations(root: Path) -> tuple[Operation, Operation, OperationRegistry]:
    contracts = ContractRegistry()
    contracts.register(training.MODEL.contract, training.validate_model)
    register_learning_contracts(contracts)
    env = environment_identity("mivern-forge", "pydantic", "pyyaml")
    trainer = make_training_operation(
        name="example.train_constant@1",
        dataset=training.TARGETS,
        model=training.MODEL,
        model_capability=training.CAPABILITY,
        train=training.train,
        code_sha256=code_identity(root / "training.py"),
        environment_sha256=env,
    )
    evaluator = make_evaluation_operation(
        name="example.evaluate_constant@1",
        model=training.MODEL,
        benchmark=training.TARGETS,
        model_capability=training.CAPABILITY,
        evaluate=scoring.evaluate,
        code_sha256=code_identity(root / "training.py", root / "scoring.py"),
        environment_sha256=env,
    )
    return trainer, evaluator, OperationRegistry(contracts)
```

Read the full module in [`examples/learning/custom-fit/learning_ops.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/learning/custom-fit/learning_ops.py).

## Step 4. Wire and run the pipeline

[`examples/learning/custom-fit/fit.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/learning/custom-fit/fit.py) connects `dataset`, `model`, and `benchmark` ports through `inputs`, passes the three resource paths through `params`, and supplies `registry` to `Pipeline`:

[`examples/learning/custom-fit/fit.py` (excerpt)](https://github.com/MivernLabs/mivern-forge/blob/main/examples/learning/custom-fit/fit.py)
```python
def main() -> None:
    root = Path(__file__).parent
    trainer, evaluator, registry = learning_operations(root)
    train_rows = Step("train_rows", targets, inputs={"values": [2, 4, 6]})
    benchmark = Step("benchmark", targets, inputs={"values": [2, 4]})
    fitted = Step(
        "fit",
        trainer,
        inputs={"dataset": train_rows.output},
        params={"model": "model.yaml", "recipe": "recipe.yaml"},
    )
    scored = Step(
        "score",
        evaluator,
        inputs={"model": fitted.output, "benchmark": benchmark.output},
        params={"protocol": "protocol.yaml"},
    )
    pipeline = Pipeline(
        "fit-a-constant",
        [train_rows, benchmark, fitted, scored],
        base_dir=root,
        registry=registry,
    )
    result = pipeline.run("fit-runs")
    report = EvaluationReport.model_validate_json(
        (result[scored].path / "report.json").read_bytes()
    )
    print(report.model_dump_json())
```

Read the full script in [`examples/learning/custom-fit/fit.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/learning/custom-fit/fit.py).

Run `fit.py` from `examples/learning/custom-fit`:

```bash
python fit.py
```

The trainer starts at `0` and moves halfway toward the mean of `[2, 4, 6]`, writing `2.0` to `prediction.txt`. The evaluator scores `[2, 4]` and writes `report.json` under the `report` port, which `fit.py` also prints on stdout.

Inspect the verified results in `fit-runs/artifacts/attempts/`:

- `report.json` and stdout contain `values[0]` with metric `mae`, scope `all`, value `1.0`, and coverage `{"expected":2,"observed":2,"status":"evaluated","reason":null}`, plus `model.contract` set to `example.constant_model/v1`.
- The `model` port payload contains `prediction.txt` with `2.0`.
- The model manifest records the accepted recipe config `{"fraction": 0.5}` at `provenance["mivern.forge.training/v1"]["recipe_snapshot"]["config"]`.

## Common errors

Neither error below publishes a new report. Try each one in a fresh copy of
`examples/learning/custom-fit`, or undo the edit before you try the next one.

### Local initialization digest mismatch

Changing `initial.txt` from `0` to `1` without updating `model.yaml` causes `python fit.py` to exit with status `1` and print `ValueError: Local input digest mismatch: initialization`. Restore `initial.txt`, or update `inputs.initialization.sha256` in `model.yaml` to the SHA-256 digest of the new file bytes.

### Missing metric or scope pair in the report

Changing `required_scopes: [all]` in `protocol.yaml` to `required_scopes: [all, extra]` causes `python fit.py` to exit with status `1` and print a Pydantic validation message containing `Value error, Report requires exactly every declared metric/scope pair`. Return one `ScopedMetric` for every declared metric and scope pair.

## Limits

- Learning resource YAML files default to a 64 KiB size limit.
- `ModelResource` allows up to 64 declared local inputs, and `make_training_operation` defaults to 64 KiB per local input.
- Forge caps `EvaluationReport` JSON at 1 MiB.
- Every declared metric and scope pair requires an entry in `EvaluationReport.values`.
- `Coverage.status` accepts `evaluated`, `failed`, `omitted` and `unknown`. Every status other than `evaluated` needs a `reason`. An `evaluated` entry needs a `reason` when it observed fewer items than it expected.
- Forge verifies the declared local input bytes, report structure, and identities. Your application defines the model format validator, scoring math, and coverage population.
- Operations built by `make_training_operation` and `make_evaluation_operation` default to `cache="never"` and `replay_safe=False`.

## Related pages

- [Learning bindings](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/internals/learning-operations.md)
- [Artifacts](https://docs.mivern.ai/forge/concepts/artifacts)
- [Identity](https://docs.mivern.ai/forge/concepts/identity)
- [Limits](https://docs.mivern.ai/forge/reference/limits)
