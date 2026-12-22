# Writing Forge pipelines

Forge has two authoring interfaces over the same planner, artifact store and runner:
Python uses functions and adapter methods; YAML resolves explicitly named code and
adapters. Python callers do not construct `PipelineSpec` or manually register
ordinary functions. The existing `mivern.pipeline/v1` registered-operation format
remains supported by its original low-level APIs.

## A Python pipeline

This complete file reads two existing CSV files and runs a custom transformation.
Install the local package with its optional dataframe integration:

```bash
uv pip install '.[pandas]'
```

```python
# pipeline.py
import pandas as pd

from mivern_forge import Pipeline, Step
from mivern_forge.adapters.datasets import PandasAdapter
from mivern_forge.adapters.execution import LocalExecutor


def merge(left: pd.DataFrame, right: pd.DataFrame) -> pd.DataFrame:
    return pd.concat([left, right], ignore_index=True).drop_duplicates()


tables = PandasAdapter()
left = Step("left", tables.read_csv, inputs={"path": "left.csv"})
right = Step("right", tables.read_csv, inputs={"path": "right.csv"})
merged = Step("merged", merge, inputs={"left": left.output, "right": right.output})
pipeline = Pipeline("merged-data", [left, right, merged])

if __name__ == "__main__":
    result = pipeline.run(workspace="./runs", executor=LocalExecutor(concurrency=2))
    print(result[merged].value)
    print(result[merged].path)
```

Run it with `python pipeline.py`. The two readers can overlap; merging waits for
both. Values passed between steps are persisted and verified before consumption.
`result[step].value` reloads the supported Python value after verification;
`.path` is the verified payload directory and `.ref` its immutable artifact reference.
Registered operations with several outputs use `step.outputs["port"]` and
`result[step].outputs["port"]` explicitly.

Ordinary functions need no decorator or adapter base class. Return annotations
select the persistence codec: JSON-compatible values (including `None`), Pandas
DataFrames, or `ModelExport`, `FileExport` or `DirectoryExport` from a private task
directory. Arbitrary Python objects are rejected, never pickled. JSON values are
limited to 1 MiB. DataFrame Parquet persistence preserves the index. Models and
directories are bounded to 4,096 ordinary files, 8,192 entries and 512 MiB unless the
step raises its `limits`; custom serialization contracts remain available through
registered operations.

## A YAML-only pipeline

When all behaviors are available from adapters, the project needs only a YAML
configuration plus its input data. This version uses the Pandas adapter's reusable
concatenation method instead of the custom deduplication function above:

```yaml
apiVersion: mivern.forge/v1
kind: Pipeline
name: merged-data
executor:
  type: local
  concurrency: 2
adapters:
  tables:
    type: pandas
    config:
      max_source_bytes: 1048576
steps:
  left:
    operation: tables.read_csv
    inputs: {path: left.csv}
  right:
    operation: tables.read_csv
    inputs: {path: right.csv}
  merged:
    operation: tables.concat
    inputs:
      left: step://left/result
      right: step://right/result
```

```bash
forge plan pipeline.yaml --workspace ./runs
forge run pipeline.yaml --workspace ./runs --run-id first
forge run pipeline.yaml --workspace ./runs --run-id second
```

`python -m mivern_forge` offers the same commands when the console entry point is
not installed in an existing environment. Planning creates no workspace or worker;
it imports declared code and reads bound local resources. Run prints JSON references
to stdout; operation output goes to stderr. Adapter source paths and code dependencies
are resolved against the YAML file's directory, independently of the CLI's working
directory. The Pandas reader hashes bounded ordinary CSV/Parquet bytes during
planning and checks the exact bytes again before parsing. Its default source bound
is 1 MiB, configurable up to 64 MiB; this is a local reader, not a full-corpus loader.

For an application function, replace an operation declaration with:

```yaml
operation:
  python: ./operations.py:merge
```

The referenced file defines a normal function. Installed `package.module:function`
references work too. A custom adapter uses `python: ./adapters.py:MyDatasetAdapter`
in its adapter declaration instead of a built-in `type`, plus constructor `config`.
Only explicitly referenced public objects are resolved; no package installation or
repository scanning occurs. These are trusted Python imports, not a code sandbox.

Declared local helper modules imported at module scope are loaded from current
source bytes, with temporary import state restored afterward. After an edit to a function
that a step uses, load the pipeline again. Import sibling helpers
at module scope; lazy sibling imports inside function bodies do not receive a
temporary project search path, and `code_dependencies` does not change that.
If you edit a sibling helper and load the pipeline again in one Python process, list the
helper in `code_dependencies`. Undeclared imports retain Python's normal caching. Forge follows the imports of a step into
your own source and covers every installed package
([Identity](concepts/identity.md#callable-code-identity)). Plain functions should take behavior
configuration as arguments instead of relying on mutable global state.

Applications integrating lower-level registered operations can supply their own
registry factory explicitly. For example, if your installed application package
defines `weather.operations.make_registry`:

```yaml
registry: weather.operations:make_registry
```

Those steps use their registered operation names, artifact `inputs` and typed
`params`, preserving application contracts. This is an application-owned example,
not a built-in Forge registry. Ordinary functions and adapter calls do not require
this lower-level registration interface.

## Dependencies and parallel branches

`inputs={"value": producer.output}` creates a data dependency. For ordering without
passing a value, use `needs=[producer]`; YAML uses `needs: [producer_name]`.
A step starts only after all data and ordering predecessors have completed and their
outputs have passed verification. Input references and explicit `needs` can form a
DAG; declaration order need not be topological. Missing predecessors and cycles fail
before state is created.

`LocalExecutor(concurrency=N)` runs at most N eligible tasks on threads, where N is
1–64. The default is one. This supports overlapping I/O and native library work;
it does not promise Python CPU speedup. Avoid oversubscribing trainers' own threads
or running several large models together on a laptop. Failure prevents new tasks,
requests cooperative cancellation of active peers, and joins active workers before
reporting terminal state. Noncooperative functions must finish before return.

`DatasetAdapter`, `TrainingAdapter` and `ExecutionAdapter` have distinct roles.
Dataset integrations expose their representation and reusable operations; training
integrations expose a model capability and training behavior; execution adapters
run the graph. Shared adapter binding metadata does not impose one universal dataset,
training and provider method signature. Graph execution is separate from the existing
`InvocationProvider` submission/status/reconciliation ownership protocol.

Concrete integrations live in separate modules within each adapter family:

```text
adapters/
  base.py                          # Shared binding metadata and dataset/training contracts
  datasets/
    pandas.py                      # PandasAdapter
    parquet.py                     # ParquetAdapter with exact source pins
  training/
    sentence_transformers.py       # SentenceTransformersAdapter
  execution/
    base.py                        # ExecutionAdapter
    local.py                       # LocalExecutor
    modal.py                       # ModalExecutor and controller-backed client
```

Each new integration gets its own implementation module and nearby helpers, rather
than another class appended to one family-wide file. Family `__init__.py` files
expose the public imports used above; they contain no adapter implementation.

## Modal and the public pipeline interface

Local execution is the default. Modal placement supports a built-in inline profile
with a digest-pinned image, existing Volume, mounted paths, CPU/memory limits and
absolute deadline. See [a complete one-file declaration](forge-modal-configuration.md).
Run it with `forge run pipeline.yaml --allow-modal`; remote planning needs the same
authorization when it launches a worker. YAML alone grants no launch authority.

Custom application factories remain available for additional admission policies:

```yaml
executor:
  type: modal
  python: my_application.execution:open_executor
  config: {profile: ./reviewed-modal-profile.yaml}
```

The factory returns `ModalExecutor(ModalPipelineClient(...), base_dir=...)`, binding
the existing invocation controller/provider, durable phase workspaces, fixed reviewed
image/code, existing Volume v1, original absolute deadline and application spending
admission. In this custom-factory form, the profile path is application-owned
configuration. A YAML declaration alone grants no network or spending authority;
there is no environment enable flag, implicit Volume creation or automatic upload.

The built-in path needs no user-written factory or worker entrypoint; the custom
form imports only its trusted executor factory. Both forward the exact
normalized authored document without importing the document's operation/adapter
code, binding source bodies or constructing local mounted paths. The fixed worker
admits the document and compiles its code inside the mounted namespace. Its loader
uses `load_pipeline_document(data, base_dir=..., execution_override=LocalExecutor())`
to avoid constructing a submission factory recursively; the original full document
remains bound in the outer invocation. Explicit plan, execute and verify invocations
reuse the existing guarded claim/log/receipt lifecycle and artifact verification.

Controller factories must provide a separate durable workspace for each deterministic
phase invocation and retain the same provider, worker identity and deadline on reentry.
Unknown or failed phases never authorize automatic replacement work. Polling is bounded;
deadline cancellation is a request, not evidence of shutdown. Successful remote results
contain references whose `.path` and `.value` cannot be opened on the laptop.

Python pipelines use `pipeline.to_document()` automatically for remote placement.
This exports public module-level functions, built-in adapter constructor settings
and explicit custom adapter declarations; it never pickles closures or live clients.
The worker still needs those exact code references in its reviewed image. A loaded
document cannot silently ignore later edits to its local graph: export checks that
the graph still matches its declaration. `load_pipeline_document(...)` also supports
programmatically constructed documents without an intermediate YAML file.

This hosts an entire graph in one admitted allocation, not per-step CPU/GPU placement.
Resources and application code must already be staged/packaged at the admitted locations.
Live production validation remains pending; no compute allocation is implied. See
[mounted pipeline execution](forge-provider-pipelines.md) and
[dataset bindings](forge-dataset-bindings.md) for the execution/storage boundary.

## Local model training

The optional `SentenceTransformersAdapter` is a training integration, not one
adapter per training operation. From the package checkout, install
`uv pip install '.[sentence-transformers]'` and
supply a materialized local Sentence Transformers inference directory:

```python
from mivern_forge.adapters.training import SentenceTransformersAdapter

trainer = SentenceTransformersAdapter(model="./models/minilm", device="cpu")
trained = Step(
    "trained",
    trainer.fine_tune,
    inputs={
        "dataset": merged.output,
        "query_column": "query",
        "document_column": "document",
        "epochs": 1.0,
        "batch_size": 16,
    },
)
pipeline = Pipeline("fine-tune", [left, right, merged, trained])
```

In YAML, declare `type: sentence_transformers` with the same constructor `config`,
then call `trainer.fine_tune`. Local model placement is relative to the YAML directory.
Initial support requires bounded local native model files (64 files, 256 MiB;
metadata files at most 1 MiB), rejects external loader overrides, and stages the
verified initialization into the attempt. It does not download Hub models or restore
optimizer state. Trainer work stays private; exported inference files become the
model artifact. Training defaults to no shared cache and no automatic replay;
dataset adapter operations can reuse verified outputs. Ordinary functions likewise
default to no shared cache; explicit `Step(cache="reuse", replay_safe=True)` is a
caller assertion about that function's semantics.

The reusable `train(TrainingRequest(...))` entry point additionally supports
objective-dependent dataset requirements, consumer field bindings, runtime mapping
and preparation. See [Dataset bindings](forge-dataset-bindings.md) for paired Python
and YAML declarations; `fine_tune()` retains its pair-only behavior.

## Application configuration and execution boundaries

Applications own their model, data and training settings. Pass behavior-changing
settings as step inputs or adapter configuration, and declare execution placement
separately through the executor. Existing application configuration files are not
automatically Forge pipelines: a caller or adapter must explicitly interpret them.

This interface lowers into the established registered-operation engine and retains
artifact manifests, the saved state, strict plan checks, explicit resume
and verified reuse. A changed plan requires a new run ID. An unfinished run of an older
Forge [cannot go on](concepts/pipelines-steps-runs.md#upgrade-a-workspace) if it has callable steps. Local concurrency defaults to one in existing
callers, including mounted workers. The public Modal executor composes application
admission; it does not bypass it. Worker-loss recovery still uses explicit selected
checkpoint import/resume, not transparent reconstruction of discarded worker SQLite.

Adapter module organization changed after this interface's initial introduction.
The public family imports above are retained. Runs from before that change require their
original implementation, so use a new run ID for the reorganized adapters.

For an optional external integration using application-owned data policies, see
[the bounded Harmonics build](https://github.com/MivernLabs/mivern-embed/blob/main/docs/forge-harmonics-build.md). It merges existing pinned
Python and SQL samples while preserving their rights, positive relationships,
heldout groups and explicit training hold.

## Validation recorded for this interface

The initial 2026-10-28 public-interface checks included 733 offline regression cases across the API,
existing Forge boundaries and Embed dispatch/CLI integration, plus one explicitly
opted-in real CPU Sentence Transformers test. The latter creates a tiny local BERT
model, performs one optimization step, exports/reloads it, and repeats training
through the public pipeline into a verified model artifact. This proves bounded
integration, not MiniLM quality, numerical resume equivalence or production capacity.
No model weights were downloaded and no provider calls were made.

The complete Forge source and four new test modules pass strict scoped mypy
(43 files; optional third-party ML/Pandas imports remain checker boundaries), Ruff
and Python 3.11 grammar checks. An offline-built wheel ran a YAML-only Pandas DAG
outside the checkout with Embed, model libraries, provider imports and network
blocked, then reused the exact output references on a second run. Existing
artifact/state/resource fixtures and pre-existing unrelated work were preserved.

The subsequent dataset-binding and authored-Modal integration checks passed 920
Forge and selected legacy integration tests, with two opt-in tests skipped in that
run. A separately enabled real CPU test also passed the new hard-negative and
triplet request paths. Strict scoped mypy passed all 64 selected source/test files;
Ruff, Python 3.11 grammar and documentation link checks passed. An extracted wheel
ran preparation, runtime field resolution and validation outside the checkout,
retaining physical columns and reusing verified outputs with Embed, ML/provider
imports and network blocked. Repository-wide test collection exceeded the unchanged
512 MiB guard, so it is not a completed full-suite result. Live Modal execution and
production capacity remain unvalidated.
