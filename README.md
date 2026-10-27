# Mivern Forge

Forge is the reusable framework for dataset building, model training, evaluation,
publishing and compute/storage execution. The current package contains independent
dataset resources and bounded local input resolution, immutable artifact
manifests, registered typed operations, static pipeline planning, and a serial local
runner with verified reuse and SQLite state. Typed invocation controllers and an
explicitly driven local provider add durable submission ownership, reconciliation,
bounded logs and cooperative cancellation.
Typed operation tasks connect registered parameter schemas, resource bindings and
artifact references to that invocation layer through the existing local runner.
It requires Python 3.11+, Pydantic and PyYAML. It does not require a model, retrieval
schema, ML library or provider SDK.

An optional Modal adapter adds journal-backed ownership, mounted operation workers
and bounded receipt collection. It is validated offline; all public live transport
methods are disabled. See `docs/forge-modal.md` in the repository. The
`mivern-forge[modal]` extra pins the separately installed SDK boundary.

Independent model, training-recipe and evaluation-protocol bindings now connect
injected trainers and evaluators to ordinary registered operations. Typed reports
retain metric definitions, model/data identities and explicit coverage. The
authored learning example exercises these interfaces without fitting a model:

```bash
python packages/mivern-forge/examples/learning_pipeline.py /tmp/forge-learning-example
```

See `docs/forge-learning.md` for resource pins, training lineage and benchmark-only
use. Authorized remote execution, real trainer/evaluator integration, checkpoint
compatibility and publishing remain subsequent work. Existing
embedding trainers and Harmonics source/admission logic remain application
adapters. See the repository's `docs/mivern-forge.md` for the scope and migration
map; the pipeline extraction does not complete the framework.

Install the local package with `pip install ./packages/mivern-forge`, or install its
wheel. The root Mivern Embed project consumes it as a local workspace dependency.
Run the authored numeric example from the repository root:

```bash
python packages/mivern-forge/examples/number_pipeline.py /tmp/forge-number-example
```

Repeat the command to reuse the verified output. The example writes the integer 7
as JSON; it registers its contract and operation explicitly. Applications own their
operation registry and domain validation. Forge never imports operations named by
arbitrary YAML.

The dataset example resolves a pinned local recipe, validates three authored rows,
multiplies their values by two and publishes a verified dataset artifact:

```bash
python packages/mivern-forge/examples/dataset_pipeline.py /tmp/forge-dataset-example
```

Repeat it to reuse the prepared dataset. No model configuration, training library
or provider is involved. `mivern_forge.resources.dataset` also exposes the resource
loader and resolver directly, so resource use does not require a pipeline. Its
`mivern.resources/v1` schema, semantic encoding and `dataset-` keys preserve Embed's
original contract. It is a local, per-input byte-bounded resolver, not an acquisition
service or a resolver for arbitrary model and benchmark resources.

The invocation example uses the generic task bridge to prepare a dataset and feed
its artifact to a separate report operation:

```bash
python packages/mivern-forge/examples/dataset_invocation.py /tmp/forge-invocation-example
```

Repeating it reattaches to the same invocation. An explicit new invocation can
reuse the same prepared artifact:

```bash
python packages/mivern-forge/examples/dataset_invocation.py /tmp/forge-invocation-example --invocation-id 22222222222222222222222222222222
```

Submission/status/reconciliation do not run workers. `QueuedLocalProvider.run()`
does so synchronously, without a daemon or background process. Deadlines and
cancellation are cooperative and reach checks inside registered operations.
A claimed execution without terminal evidence becomes
unknown and cannot rerun automatically. Invocation state is local POSIX metadata,
separate from the pipeline's artifact/cache identities. This is the invocation
lifecycle with a typed operation envelope. See `docs/forge-operation-tasks.md` for the task
identity, resource binding and verification contract.

The mounted Modal Volume v1 adapter accepts an injected `commit()`/`reload()`
object; it does not create resources or import the Modal SDK. Controllers use local
POSIX storage and locking on Linux or macOS. Shared controllers, cross-machine
fencing, funded scheduling and trainer checkpoint restoration are outside this
package's current capabilities.

Existing `mivern.artifact/v1` and `mivern.pipeline/v1` formats, SQLite schema version
1 and workspace paths remain unchanged. Embed's former import paths re-export the
same objects. Extraction does not migrate unfinished runs whose operation source
fingerprints changed: strict plan and producer identity checks still apply.
