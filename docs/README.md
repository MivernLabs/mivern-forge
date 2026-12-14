# Forge documentation

New to Forge? Start with the [introduction](getting-started/introduction.md), then
follow [installation](getting-started/installation.md) and the quickstarts. The
[concepts](concepts/pipelines-steps-runs.md) explain how runs, reuse and recovery work,
and the [reference](reference/python-api.md) lists every class, YAML field and CLI flag.

The guides below describe Forge's design and contracts in more depth. Commands in
these guides use the package checkout as their working directory unless stated
otherwise.

## Use Forge

- [Standalone installation and complete examples](forge-standalone.md): install a
  distribution in a separate project and run without application dependencies.
- [Writing pipelines](forge-pipelines.md): functions, adapters, dependencies,
  parallel branches and the YAML interface.
- [Dataset bindings](forge-dataset-bindings.md): fields, splits, consumer-side
  preparation, runtime metadata and bounded sharded input access.
- [Modal configuration](forge-modal-configuration.md): whole-pipeline CPU placement,
  mounted storage, explicit launch authority and ownership after disconnection.

## Extend and integrate

- [Learning bindings](forge-learning.md): independent model, recipe and evaluation
  resources, training provenance and explicit metric coverage.
- [Typed invocations](forge-invocations.md): submission ownership, reconciliation,
  cancellation, logs and the explicitly driven local provider.
- [Registered operation tasks](forge-operation-tasks.md): the lower-level typed
  bridge between operations and invocation providers.
- [Mounted pipeline hosting](forge-provider-pipelines.md): plan, execute and verify
  inside a mounted worker, with exact preparation and output evidence.
- [Modal adapter internals](forge-modal.md): transport boundaries, provider journals,
  worker receipts and the limits of stop and persistence evidence.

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

Tiny authored data and bounded live tests do not establish production capacity or
scientific model quality. The examples declare their own resource, storage and
dependency requirements; running a live example requires a separate authorized
allocation and the necessary provider access.

## Development

[Contributing](../CONTRIBUTING.md) covers package-local checks and distribution acceptance.
