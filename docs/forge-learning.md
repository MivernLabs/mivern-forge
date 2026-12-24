# Model, training and evaluation bindings

Forge provides independent model, training-recipe and evaluation-protocol resources,
plus operation factories that connect application adapters to the existing runner
and typed invocation interface. The core imports no ML library, Embed code or
provider SDK. No production model training or paid execution is added by this slice.

The interfaces live in
[`resources.learning`](../src/mivern_forge/resources/learning.py)
and [`pipeline.learning`](../src/mivern_forge/pipeline/learning.py).
They use the existing artifact store, contract registry, `OperationTaskAdapter`
and provider interfaces; there is no separate trainer runtime or scheduler.

## Independent resources

The new resource schema is `mivern.forge.learning/v1`. Existing dataset resources
retain `mivern.resources/v1`, their keys, encoding and compatibility imports.

| Resource | Declares | Does not require |
| --- | --- | --- |
| `ModelResource` | Model adapter, capability, declared source content pin, named local input digests and configuration | A dataset, training recipe or benchmark |
| `TrainingRecipe` | Trainer adapter, required dataset contract, model capability and adapter-owned configuration | Dataset acquisition or evaluation |
| `EvaluationProtocol` | Evaluator adapter, benchmark contract, model capability, metric definitions, scopes and configuration | A training recipe or training history |

Loaders read bounded YAML definitions without opening model inputs or contacting
sources. `resolve_model` checks each named local input's bytes against its digest;
the caller supplies the per-input byte limit. This in-memory resolver supports
bounded fixtures, not arbitrary remote model acquisition. The maximum named-input
count is 64. Definitions default to a 64 KiB limit.

The source `ContentPin` records declared identity and SHA-256. It does not establish
that an upstream source was acquired or that local files came from that source.
Only the named local input bodies are verified here. Rights, architecture/loading
semantics and source provenance remain application responsibilities.

Bound resources capture independent `model-`, `recipe-` and `protocol-` keys.
Display names and local placement do not affect those keys. Adapter identities,
configuration, capabilities, declared source pins and model input digests do.
Recipe and protocol contents are captured directly; there is no forced Git revision
format. Nonfinite configuration values and ambiguous duplicate YAML keys reject.

## Registered operations

`make_training_operation` returns an ordinary `Operation` consuming `dataset` and
producing `model`. `TrainingParameters` supplies model/recipe definition paths.
The factory checks recipe adapter and dataset compatibility, plus the declared
model capability. A capability names an inference interface; the model port's
contract separately describes the serialized model format.

Execution resolves resources again and checks them against the accepted semantic
snapshot before calling the injected trainer. The trainer receives `TaskContext`
and the bound model/recipe, writes to its private `model` directory and returns an
`ArtifactDraft`. Application contract validators check the actual model format.
The wrapper preserves the adapter's licences, metadata and provenance, and reserves
`provenance["mivern.forge.training/v1"]` for typed dataset identity, model/recipe
keys and snapshots, and capability. The runner supplies producer pins and lineage.

Training defaults to `cache="never"` and is not automatically replay-safe. Completed
tasks in the same logical run retain the existing reuse rules. A new invocation
alone does not authorize replay of unresolved work. Checkpoint interpretation and
resume compatibility are not implemented by this factory.

`pipeline.checkpoints.make_training_resume_operation` adds an explicit resume
operation with `dataset` and `checkpoint` inputs. `TrainingCheckpointBinding`
combines the training provenance with a logical `TrainerIdentity` (fresh operation,
code and environment pins). It must match the current resources and dataset before
the callback runs. The recipe continues to name its fresh trainer; the resume
operation has its own name and implementation identity. Callback input-reference
changes and reserved resume provenance reject before publication. The result
retains `mivern.forge.resume/v1` with the selected checkpoint identity and binding.

Applications own checkpoint contracts, state decoding and compatibility checks.
Forge supplies no automatic discovery, retry or native-state conversion. Resume
defaults to `cache="never"`, remains non-replay-safe, and requires a new explicitly
submitted operation. The [Embed scratch bridge](https://github.com/MivernLabs/mivern-embed/blob/main/docs/forge-embed-learning.md#explicit-scratch-checkpoint-recovery)
provides a concrete import and resume consumer.

`make_evaluation_operation` consumes `model` and `benchmark` and produces a generic
`evaluation_report` artifact with contract `mivern.evaluation_report/v1`. Only a
protocol definition path is required. An externally published model can be evaluated
when it satisfies the registered application model contract; Forge does not require
that its training ran through Forge or that it carries training provenance.

The evaluator owns model loading, scoring and population semantics. It returns a
typed `EvaluationReport`. The wrapper checks exact input identities, protocol key
and snapshot, and metric definitions before writing its bounded `report/report.json`.
Applications explicitly call `register_learning_contracts` to register the report
validator. Duplicate registration rejects rather than replacing another validator.

## Reports and coverage

Every metric declares a versioned definition, unit, direction and aggregation.
Every declared metric/scope pair needs an entry. The report retains the model and
benchmark artifact identities and full semantic protocol snapshot.

`Coverage` records expected and observed counts plus one of `evaluated`, `failed`,
`omitted` or `unknown`. Evaluated values must be finite and have observations;
partial evaluated coverage needs a reason. Non-evaluated entries require a reason
and no numeric score. Missing pairs, duplicates, undeclared scopes/metrics and
contradictory counts reject. A task exception fails the operation; a typed report
can instead record explicitly failed or omitted scopes.

These checks establish structural consistency, not the truth of adapter-reported
population counts or scoring semantics. A complete report does not imply a quality
threshold, release acceptance or statistical significance. Domain validation and
any acceptance decision remain explicit application operations.

## Authored consumer

```bash
python examples/learning_pipeline.py /tmp/forge-learning-example
```

The [example](../examples/learning_pipeline.py) prepares the
existing three authored training rows and a separate two-row benchmark. Its fixture
trainer reads a tiny pinned initialization and constructs scalar arithmetic
parameters by applying a declared recipe. It performs no optimization, model fit,
embedding inference or scientific experiment.

The resulting fixture maps `x` to `2x+1`. Evaluation checks the two authored
benchmark values against that rule and reports mean absolute error `0.0` with
coverage `2/2`. This is expected fixture behavior, not model-quality evidence.
Repeating the command reattaches and verifies committed artifacts. Changing a
resource requires a new accepted invocation/plan; it cannot rewrite old ownership.

The consumer uses the existing typed task bridge and queued local provider.
Benchmark-only tests publish an external fixture model and evaluate it without
constructing a training task. Model, recipe and protocol definitions can change
independently. Real Embed trainers, retrieval protocols, checkpoints and model
formats remain in Embed. The [Embed adapters](https://github.com/MivernLabs/mivern-embed/blob/main/docs/forge-embed-learning.md) now connect
explicit prepared artifacts to those existing trainers and the retrieval evaluator;
they preserve the narrower scope and validation qualifications documented there.

See [operation tasks](forge-operation-tasks.md), [invocations](forge-invocations.md)
and [Forge scope](https://github.com/MivernLabs/mivern-embed/blob/main/docs/mivern-forge.md).

## Publish native checkpoints from a registered operation

Pass `checkpoint_limits=CheckpointLimits(...)` when you construct a `LocalRunner`
to give each operation attempt a publisher at `TaskContext.checkpoints`. The
publisher is `None` when the runner has no checkpoint limits. The trainer freezes
a coherent native snapshot and publishes an `ArtifactDraft` from its staging
directory with `context.checkpoints.publish(draft, source)`.

Each attempt owns its checkpoint generation paths. `CheckpointLimits` bounds the
generation count, total payload bytes per attempt, files per generation and manifest
bytes. The defaults allow 16 generations, 8 GiB of payloads per attempt, and
4,096 files and a 4 MiB manifest per generation. The publisher reserves the
generation and payload bytes before writing. A publication failure stops that
publisher and leaves earlier artifacts available for verification.

The runner's artifact store writes and syncs the payloads first. It then writes
the completion manifest and verifies the artifact. The publisher returns a
`CheckpointPublication` with the exact reference and its source store.
[Checkpoint publisher](../src/mivern_forge/pipeline/checkpoint_publication.py).

The application owns the native state format, checkpoint selection and decoding.
Pass a selected, verified checkpoint into the recovery operation. The runner's
resume option does not restore native trainer state. Callable steps with a compute
request can use the [checkpoint file protocol](how-to/save-checkpoints.md).

## Validation

The integrated Forge/pipeline subset passed 454 tests, including 123 new resource,
operation and consumer cases. Scoped strict mypy passed for all six new Python
files; Ruff, document links and fixture pins passed. The Forge wheel built offline
and its exact implementations ran the authored consumer in a clean installation
with Embed, ML/provider imports and networking blocked. Independent static reviews
found no remaining issues after fixes.

Checks ran on Python 3.12.13; Python 3.11 received grammar validation only. These
are bounded local framework checks, not full-repository CI, production training,
model quality or live provider evidence.
