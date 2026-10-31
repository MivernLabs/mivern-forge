# Mivern Forge

Forge is the reusable framework package for dataset building, model training,
evaluation and artifact/task execution. Its initial package separation from Embed
is complete. The current package contains independent
dataset resources and bounded local input resolution, immutable artifact
manifests, registered typed operations, static pipeline planning, and a local DAG
runner with verified reuse and SQLite state. Typed invocation controllers and an
explicitly driven local provider add durable submission ownership, reconciliation,
bounded logs and cooperative cancellation.
Typed operation tasks connect registered parameter schemas, resource bindings and
artifact references to that invocation layer through the existing local runner.
It requires Python 3.11+, Pydantic and PyYAML. It does not require a model, retrieval
schema, ML library or provider SDK.

Start with the [standalone installation and complete Python/YAML examples](https://github.com/MivernLabs/mivern-embed/blob/main/docs/forge-standalone.md).
Build a distribution from this repository, then install its actual wheel into your
own environment; publication to PyPI is not assumed:

```bash
uv build --no-sources --package mivern-forge --out-dir /absolute/dist
cd /absolute/your-work-directory
uv venv .venv
uv pip install --python .venv/bin/python /absolute/dist/mivern_forge-0.1.0-py3-none-any.whl
.venv/bin/forge --help
```

Add `[pandas]`, `[sentence-transformers]` or `[modal]` to the quoted wheel path for
the corresponding optional integration. The training extra includes Pandas/Arrow
and the native training dependencies; model acquisition remains explicit. The
guide includes a complete base-only file and matching YAML, plus the installed-user
learning fixture and remote-placement requirements.

The public Python API is `from mivern_forge import Pipeline, Step`: steps take
ordinary functions or reusable adapter methods directly. The standalone
`forge run pipeline.yaml` CLI resolves explicitly declared adapters and Python
references into the same engine. Dataset, training and execution adapters retain
distinct interfaces. Local execution defaults to serial and supports bounded
parallel branches. See [Writing Forge pipelines](../../docs/forge-pipelines.md)
for complete Python and YAML usage, dependencies and compatibility boundaries.

Dataset bindings add field/split requirements, runtime metadata resolvers and inline
preparation through ordinary runner steps. Sharded Parquet inputs retain bounded
batch access, while training requests vary the recipe without rewriting adapters.
See [Dataset bindings](../../docs/forge-dataset-bindings.md). Modal execution of
authored documents supports a built-in YAML profile and executor-owned mounted
storage, with no user-written controller factory. `--allow-modal` authorizes its
exact launch configuration; YAML itself grants no spending authority. See
[Modal configuration](../../docs/forge-modal-configuration.md).

For a small pretrained-model exercise, the standalone
[MiniLM smoke pipeline](../../examples/learning/minilm-smoke/README.md) reads 16
authored paraphrase pairs and fine-tunes a separately pinned public MiniLM for two
CPU steps. Its public YAML/CLI path has also completed a bounded live Modal CPU
smoke on Volume v1, including model publication and two finite, unit-normalized
384-dimensional embeddings. A separate fresh-mounted worker verified output body
hashes, contracts, producer identities and lineage. See the
[completion evidence](../../docs/forge-minilm-modal-completion.md). It uses the
built-in adapters and does not use Embed's developing model or datasets.

An optional Modal adapter adds journal-backed ownership, mounted operation workers
and bounded receipt collection, with a whole-pipeline mounted host. The public
YAML/CLI CPU path has bounded live evidence; the low-level operation paths retain
offline fixtures. Public live transport methods deny access unless a trusted
application admits the exact action. See `docs/forge-modal.md` in the repository. The
`mivern-forge[modal]` extra pins the separately installed SDK boundary.

Independent model, training-recipe and evaluation-protocol bindings now connect
injected trainers and evaluators to ordinary registered operations. Typed reports
retain metric definitions, model/data identities and explicit coverage. The
authored learning example exercises these interfaces without fitting a model:

```bash
python packages/mivern-forge/examples/learning_pipeline.py /tmp/forge-learning-example
```

See `docs/forge-learning.md` for resource pins, training lineage and benchmark-only
use. Embed adapters connect prepared artifacts to its existing trainers and retrieval
evaluator, including explicit scratch checkpoint import and resume. State decoding,
embedding algorithms and Harmonics source/admission logic remain in Embed. See
`docs/forge-embed-learning.md` for the supported boundary and
`docs/forge-local-workflow.md` for its config-driven local workflow. That workflow
has bounded real CPU optimization, inference and explicit recovery evidence;
it is not production training or model-quality evidence.

Separation is complete for this implemented boundary. Broader provider validation,
live mounted-checkpoint/recovery validation, GPU or mixed placement, additional
storage/providers and generic publishing require separate scope; the earlier framework
proposals are not closure requirements.
See `docs/mivern-forge.md` for current ownership and the Python import migration.

The root Mivern Embed project consumes Forge as a local workspace dependency;
standalone installations use the distribution described above.
Run the authored numeric example from the repository root:

```bash
python packages/mivern-forge/examples/number_pipeline.py /tmp/forge-number-example
```

Repeat the command to reuse the verified output. The example writes the integer 7
as JSON; it registers its contract and operation explicitly. Applications own their
operation registry and domain validation. The low-level registered-operation
format remains registry-bound; the new authoring YAML imports only explicitly
declared Python references and adapter factories.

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
fencing and funded scheduling are outside this package's current capabilities.
Forge binds explicit checkpoint resume operations; application adapters own native
trainer-state validation and restoration.

The old Embed Python shims have been removed. This is a breaking Python import
change; maintained consumers import Forge directly:

| Removed import | Canonical import |
| --- | --- |
| `mivern_embed.pipeline.*` | `mivern_forge.pipeline.*` |
| `mivern_embed.resources.dataset` | `mivern_forge.resources.dataset` |
| `mivern_embed.storage.modal_volume` | `mivern_forge.storage.modal_volume` |
| `mivern_embed.execution.job_records.InvocationRecord` | `mivern_forge.execution.invocations.InvocationRecord` |

Existing `mivern.artifact/v1`, `mivern.pipeline/v1` and `mivern.resources/v1`
formats, canonical manifest bytes, SQLite schema version 1 and workspace paths are
preserved. Code changes can change plan/task keys: a changed plan cannot reuse an
old run ID. No historical or unfinished-run migration is supplied. Resume an old
plan with its original pinned implementation, or start a new run for changed code.
