# Forge documentation

New to Forge? Start with the [introduction](getting-started/introduction.md), then
follow [installation](getting-started/installation.md) and the quickstarts. The
[concepts](concepts/pipelines-steps-runs.md) explain how runs, reuse and recovery work,
and the [reference](reference/python-api.md) lists every class, YAML field and CLI flag.

## How-to guides

Each guide solves one task and runs from the files in `examples/how-to/`.
To train with your own code, publish the model files from a step and score them in
another step, as the [tutorial](getting-started/tutorial-train-and-evaluate.md) does.

- [Publish files from a step](how-to/publish-step-files.md)
- [Pass files between steps](how-to/pass-files-between-steps.md)
- [Run independent steps in parallel](how-to/run-parallel-steps.md)
- [Run a step on a GPU or with a time limit](how-to/request-compute.md)
- [Save and resume checkpoints](how-to/save-checkpoints.md)
- [Run a step on a Modal GPU](how-to/run-a-step-on-modal.md)
- [Bind a dataset to a consumer](how-to/bind-a-dataset.md)
- [Resume a failed or interrupted local run](how-to/resume-a-run.md)
- [Inspect a run and its artifacts](how-to/inspect-a-run.md)
- [Wrap a library in an adapter](how-to/wrap-a-library.md)
- [Run a pipeline on Modal](how-to/run-on-modal.md)

## Design specifications

These pages are specifications. Local state, identity version 2 and local compute are built. Each
statement says whether it is done, planned or proposed.

- [Execution guarantees](design/guarantees.md) defines completed work, the faults Forge
  covers and one test per guarantee.
- [Compute contract](design/compute-contract.md) lists the fields and operations of a compute
  adapter, covers local compute, and maps each item to Modal and SkyPilot.
- [State and receipt format](design/state-format.md) defines what Forge saves about runs, what a
  worker writes when it finishes, and the calls that read saved runs.
- [Identity version 2](design/identity.md) defines when a step runs again and when Forge reuses a
  saved result.

## Internals

These guides predate the user docs above. They record Forge's design, contracts and
validation history in more depth, and some describe modules that the reference does not
list. Prefer the user docs when the two differ. Commands in these guides use the package
checkout as their working directory unless stated otherwise.

- [Standalone installation and complete examples](forge-standalone.md): install a
  distribution in a separate project and run without application dependencies.
- [Writing pipelines](forge-pipelines.md): functions, adapters, dependencies,
  parallel branches and the YAML interface.
- [Dataset bindings](forge-dataset-bindings.md): fields, splits, consumer-side
  preparation, runtime metadata and bounded sharded input access.
- [Learning bindings](forge-learning.md): independent model, recipe and evaluation
  resources, training provenance and explicit metric coverage.
- [Fit and evaluate a custom model](forge-custom-learning.md): a runnable example of
  the learning bindings with a custom trainer and evaluator.
- [Modal configuration](forge-modal-configuration.md): whole-pipeline CPU placement,
  mounted storage, explicit launch authority and ownership after disconnection.
- [Modal adapter internals](forge-modal.md): transport boundaries, provider journals,
  worker receipts and the limits of stop and persistence evidence.
- [Mounted pipeline hosting](forge-provider-pipelines.md): plan, execute and verify
  inside a mounted worker, with exact preparation and output evidence.
- [Typed invocations](forge-invocations.md): submission ownership, reconciliation,
  cancellation, logs and the explicitly driven local provider.
- [Registered operation tasks](forge-operation-tasks.md): the lower-level typed
  bridge between operations and invocation providers.

## Examples

- [Standalone Python and YAML](../examples/standalone/): base-only arithmetic and a
  dataset-to-model workflow.
- [MiniLM smoke](../examples/learning/minilm-smoke/README.md): a separately pinned
  pretrained model, sixteen authored pairs and two CPU optimization steps.
- [Dataset construction, training and evaluation](../examples/learning/minilm-composed/README.md):
  reconcile two source schemas, train and evaluate on a separate benchmark.
- [Interrupted worker and explicit recovery](../examples/execution/modal-recovery/README.md):
  a disposable integer workflow, with no model or dataset download.

The package also contains lower-level examples for
[artifact operations](../examples/number_pipeline.py),
[dataset resources](../examples/dataset_pipeline.py),
[queued invocations](../examples/dataset_invocation.py) and
[learning/report contracts](../examples/learning_pipeline.py).

## Validation records

These records preserve the scope, implementation and limits of completed exercises.
Recorded commands and paths describe the checkout at execution time; they are not
current installation instructions. JSON receipts retain their historical bytes.

- [Package colocation and copy-out checks](validation/forge-package-colocation.md).
- [Installed-package isolation](validation/forge-standalone-validation.json).
- [Initial MiniLM Modal validation](validation/forge-minilm-modal-validation.md) and
  [smoke completion](validation/forge-minilm-modal-completion.md).
- [Connected MiniLM local validation](validation/forge-composed-minilm-validation.md)
  and [live Modal validation](validation/forge-composed-minilm-modal-validation.md).
- [Interruption/recovery protocol](validation/forge-modal-recovery-validation.md) and
  [completed live exercise](validation/forge-modal-recovery-live-validation.md).
- [Modal Volume and restart probe](validation/forge-modal-volume-probe.md).
- [First GPU run with a compute profile](validation/forge-modal-gpu-run.md).

Tiny authored data and bounded live tests do not establish production capacity or
scientific model quality. The examples declare their own resource, storage and
dependency requirements; running a live example requires a separate authorized
allocation and the necessary provider access.

## Development

[Contributing](../CONTRIBUTING.md) covers package-local checks and distribution acceptance.
