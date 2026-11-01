# Dataset bindings and reusable training workflows

Dataset construction and training-time preparation use the same Forge operations.
An input binding selects the source, maps fields to the consumer's roles, optionally
prepares the data, and validates the prepared result. It does not relabel the source
artifact or require a separately released dataset project.

The [connected MiniLM example](../examples/learning/minilm-composed/README.md)
uses one YAML file to map two different CSV schemas before merging, fine-tune the
model through the existing adapter, and score a separate benchmark with an ordinary
Python function. Its [validation record](validation/forge-composed-minilm-validation.md)
distinguishes local checks from separately authorized remote execution.

## Python and YAML

This Python declaration reads an existing CSV and prepares an input view for a
Sentence Transformers trainer. The CSV contains `question` and `answer` columns;
`models/minilm` must already be a supported local inference export.

```python
from mivern_forge import DatasetBinding, Pipeline, Step
from mivern_forge.adapters.datasets import PandasAdapter
from mivern_forge.adapters.training import SentenceTransformersAdapter, TrainingRequest

tables = PandasAdapter()
trainer = SentenceTransformersAdapter(model="./models/minilm", device="cpu")
source = Step("source", tables.read_csv, inputs={"path": "./pairs.csv"})
training = Step(
    "training",
    trainer.train,
    inputs={
        "request": TrainingRequest(
            dataset=DatasetBinding(
                source.output,
                fields={"query": "question", "positive": "answer"},
            ),
            recipe={"objective": "mnrl", "epochs": 1.0, "batch_size": 16},
        )
    },
)
result = Pipeline("training", [source, training]).run(".forge")
print(result[training].ref)
```

The corresponding YAML uses the same binding and compilation path:

```yaml
apiVersion: mivern.forge/v1
kind: Pipeline
name: training
adapters:
  tables:
    type: pandas
  trainer:
    type: sentence_transformers
    config: {model: ./models/minilm, device: cpu}
steps:
  source:
    operation: tables.read_csv
    inputs: {path: ./pairs.csv}
  training:
    operation: trainer.train
    inputs:
      request:
        dataset:
          from: step://source/result
          fields: {query: question, positive: answer}
        recipe: {objective: mnrl, epochs: 1.0, batch_size: 16}
```

Run it with `forge run pipeline.yaml`; `forge plan pipeline.yaml` shows the lowered
stages. An already compatible dataset uses canonical `query` and `positive` fields,
so it needs no `fields` mapping. A source-only `{from: ...}` binding is accepted
inside a training request. Ordinary JSON objects are not globally reinterpreted as
dataset bindings.

`load_pipeline_document(mapping, base_dir=...)` accepts the same declaration without
writing a YAML file. Conversely, `pipeline.to_document()` exports a Python graph
as explicit code references and JSON configuration, without compiling or reading
its source datasets. Remote export supports public module-level callables and
declared adapter factories, not arbitrary closures or pickled instance state.
Built-in adapters supply their constructor settings; custom adapters implement
`declaration()` returning an explicit `python` factory and `config` mapping.
Referenced code still must be packaged, pinned and admitted in the worker image;
exporting a document does not upload files or grant execution authority.
Callable signature defaults must be reproducible literals. Computed or modified
defaults are rejected during export; pass runtime values explicitly through step
inputs instead. Changed local executor settings are also detected rather than
silently replaced by a previously loaded document.

The recipe supports `mnrl`, `mnrl_hard_negatives` and `triplet`. The latter two
require a nonempty scalar-text `negative` field as well. This first training
integration explicitly rejects unsupported negative representations; it does not
silently select one candidate from a list. Hyperparameters include epochs, batch
size, maximum steps, learning rate, warmup ratio and seed. The existing pair-only
`fine_tune()` API remains available. Neither API restores optimizer state
automatically or changes Embed's explicit checkpoint import/resume contracts.

## Preparation within a consumer

Add ordinary functions or adapter methods under `prepare`. For example, if
`attach_negatives(dataset, pool)` is an application function producing a DataFrame
or closed `TableExport`, the dataset binding can contain:

```yaml
from: step://source/result
prepare:
  - operation: {python: ./preparation.py:attach_negatives}
    inputs:
      pool:
        from: step://pool/result
        fields: {query: question, negative: wrong_answer}
    input_name: dataset
fields: {query: question, positive: answer, negative: negative}
```

Python uses `Preparation(attach_negatives, inputs={"pool": ...})` in
`DatasetBinding(..., prepare=[...])`. The primary dataset is supplied using
`input_name`, which defaults to `dataset`; additional inputs cannot overwrite it.
Nested dataset bindings work for auxiliary inputs, too.

Preparation lowers into named steps such as `training.dataset.prepare.0`. These
use the existing runner for dependencies, attempts, cooperative cancellation,
publication and verified reuse. Row/value changes create identifiable artifacts.
Field selection/renaming is a lazy consumer view and leaves the source unchanged.
Internal artifacts are not a requirement to publish or maintain a separate dataset
project. The same preparation function can instead be a standalone dataset-building
step and its output can be consumed by immutable artifact reference.

Functions retain conservative cache/replay defaults. Set `cache: reuse` and
`replay_safe: true` only when asserting those properties for the function. Forge
does not infer determinism from arbitrary Python.

## Columns resolved during execution

Python can generate YAML or construct a pipeline before execution. A different
case is choosing fields after an upstream dataset's schema exists. Declare an
explicit resolver for that case:

```yaml
from: step://source/result
fields:
  resolve:
    python: ./columns.py:choose_fields
    inputs: {policy: step://policy/result}
    input_name: info
```

`choose_fields(info: DatasetDescription, policy: ...)` receives measured columns,
row count and shard count, not the row bodies. It returns a string mapping such as
`{"query": "question", "positive": "answer"}`. The equivalent Python form is
`DatasetBinding(source.output, fields=Resolve(choose_fields, inputs={...}))`.
An existing JSON mapping task output can also be supplied directly as `fields`.

The resolver and metadata stage appear in the plan. Its mapping is an immutable
JSON artifact consumed by validation and training, so it participates in normal
task identity. It does not mutate accepted parameters after a task key is computed
or generate new graph nodes during execution. Ordinary tasks can request metadata
through `DatasetMetadata(source.output)` or YAML `{metadata_of: step://source/result}`.
Decisions needing row contents belong in explicit data-reading preparation.

## Contracts and evidence

Storage codec, physical columns, semantic role declarations and consumer requirements
are distinct. Existing artifact contract checks remain exact; there is no implicit
contract inheritance or automatic converter search.

`DatasetRequirement` declares roles with `RoleRequirement` constraints: `text`,
`text_list`, `id`, `number` or `nonnull`. Requirements may additionally request
specific split values or disjoint groups across splits. Explicit policies use
`split` and `group` fields, with an exact index limited to one million unique groups.
Application-specific contamination and positive/candidate-pool rules remain with
the application; field names cannot prove negative quality or data eligibility.

Unknown upstream schemas defer checks until the output exists. The generated
validation stage checks the complete prepared input before the dependent trainer
runs. Extra physical fields remain available for integrity checks, then unused
fields are reported and the consumer view is projected. Source identities, resolved
mappings, preparation code/settings and validation evidence remain in task lineage
and provenance. Failed validation does not produce a successful model artifact.

Checks cover the declared constraints, not arbitrary semantic correctness. A schema
or nonempty string check does not certify label quality, rights or absence of leakage.

## Sharded data and execution-owned storage

`DatasetInput` is a reader resolved inside the executor. `scan()` yields bounded
Arrow record batches; `describe()` exposes footer-derived schema/counts. An explicit
`to_pandas()` conversion is bounded to 100,000 rows and 64 MiB by default. A function
annotated with `DataFrame` requests that bounded materialization when given a table
binding; a function accepting `DatasetInput` can keep scanning batches.

`TableExport` points to closed private Parquet shards beneath the task work directory.
The new `mivern.forge.table/v1` contract inventories every shard plus a canonical
`table.json` descriptor, verifies schema consistency and retains deterministic shard
order. Existing `dataframe/v1` artifacts, manifest/state schemas and historical
fixtures are not rewritten.

The `parquet` dataset adapter reads explicitly pinned shards:

```yaml
adapters:
  tables: {type: parquet}
steps:
  source:
    operation: tables.read_shards
    inputs:
      files:
        - path: ./shards/0000.parquet
          sha256: REPLACE_WITH_THE_ACTUAL_64_CHARACTER_SHA256
          size_bytes: 12345
```

Supply the actual digest and exact size. Binding these pins does not open, stat or
read source files. Execution copies bounded chunks and checks the declared size and
digest before publication. In contrast, the existing small Pandas reader pins its
bounded bytes during local planning. Named sources require explicit acquisition or
staging and immutable pins; a dataset name alone is not a reusable identity.

Current table ceilings are 4,096 files, 8,192 directory entries and 8 GiB payload per
artifact, with 1 MiB descriptor/footer limits. These are admission bounds, not a
claim that arbitrary source data or a full Harmonics build fits the allocation.
Training stages an HF dataset in its private task directory; streaming table access
does not eliminate trainer disk/RAM requirements.

Local execution owns local readers and stores. Modal execution owns its mounted
Volume, readers, commit/reload and guarded publication together. The laptop receives
verified remote references; accessing their `.path` or `.value` locally is rejected.
See [authored Modal pipelines](forge-pipelines.md#modal-and-the-public-pipeline-interface).

## Validation and limits

The 2026-10-28 integration run passed 920 Forge and selected legacy tests, with two
opt-in tests skipped. A separately enabled tiny local CPU test passed actual
hard-negative and triplet training, safe model export and inference reload without
downloads. An extracted wheel exercised YAML preparation, runtime mappings,
validation and verified reuse outside the checkout with Embed, ML/provider imports
and network blocked. Strict scoped typing passed 64 source/test files.

Repository-wide collection exceeded the 512 MiB process guard and remains
incomplete. These checks do not establish model quality, large-dataset capacity,
numerical checkpoint equivalence or live Modal behavior. Remote execution still
requires a trusted built-in profile or application factory, admitted packaged code, mounted resources
and an explicitly authorized allocation.
