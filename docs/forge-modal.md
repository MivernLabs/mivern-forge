# Forge Modal adapter

Forge now has an optional Modal adapter around the existing typed invocation and
registered-operation interfaces. The public YAML/CLI whole-pipeline CPU path on
Volume v1 has [bounded live validation](validation/forge-minilm-modal-completion.md); low-level
registered-operation paths retain offline fixtures.
**Network access is denied without a trusted application admission callback**.
There is no environment enable flag or new compute allocation. See the
[mounted pipeline application](forge-provider-pipelines.md) for the implemented
plan/execute/verify path and explicit spending/ownership boundary.

The public `Pipeline`/`Step` frontend composes this boundary through a built-in YAML
profile or an explicit trusted controller/application factory. The built-in CLI
supplies exact launch admission only with `--allow-modal`; it needs no user-written
worker entrypoint. See [the complete configuration](forge-modal-configuration.md). Authored
documents compile inside the admitted worker; the laptop does not import operation
code or read mounted dataset bodies. The live MiniLM smoke validates this small
CPU integration, without establishing production capacity or permission to spend. See
[public pipeline execution](forge-pipelines.md#modal-and-the-public-pipeline-interface).

The base Forge installation still needs only Pydantic and PyYAML. The optional
`mivern-forge[modal]` extra pins Modal 1.5.5 because the transport uses that SDK's
private shared-loop and raw RPC interfaces. Importing the provider, contracts or
mounted worker does not import Modal. Initial framework package separation is
complete; broader live provider validation is a separate scope. Existing Embed
executors and the legacy CPU-job controller remain application paths. The latter retains
its fixed six-call/720-second policy; it is not another public Forge provider contract.

## Components

- [`ModalProfile`](../src/mivern_forge/execution/modal_profile.py)
  binds fixed image, existing Volume, limits, namespaces and code allowlists without
  granting launch authority.
- [`ConfiguredModalExecutor`](../src/mivern_forge/adapters/execution/configured_modal.py)
  binds fresh caller authorization to an exact document/run. Its built-in application
  persists selection before constructing phase controllers.
- [`run_profiled_pipeline`](../src/mivern_forge/execution/modal_entrypoint.py)
  checks fixed configuration, binding, deadline and active Modal context before using
  the existing guarded host. It uploads no laptop source or dataset bodies.
- [`AuthoredPipelineAdapter`](../src/mivern_forge/execution/authored.py)
  admits the full frontend document and compiles it inside the mounted worker.
  Original document, placement, logical run and packaged code identity remain bound
  across plan/execute/verify. Pure receipt validation does not load application code
  or claim laptop-side payload verification.
- [`ModalExecutor`](../src/mivern_forge/adapters/execution/modal.py)
  composes durable phase controllers supplied by a trusted application factory.
  It returns remote references after the separate verification phase; it does not
  construct SDK clients or make a mounted Volume accessible as a local directory.

- [`ModalInvocationProvider`](../src/mivern_forge/execution/modal.py)
  implements the existing `InvocationProvider` protocol. Its bounded local POSIX
  journal owns submission intent, one stable accepted handle, a permanent dispatch
  claim, app/Volume/call identities, observed worker receipts and final quiet evidence.
- [`ModalSdkTransport`](../src/mivern_forge/execution/_modal_sdk.py)
  composes the actual SDK image, existing Volume and function locally. Public
  submission, reads, inspection, cancellation and stopping require action-specific
  admission and absolute deadlines. The default remains disabled. Transport routines
  have offline protobuf/SDK fixtures.
- [`run_mounted_task`](../src/mivern_forge/execution/modal_worker.py)
  receives an injected registry, operation schema and application admission
  callback. It uses `OperationTaskAdapter`, `LocalRunner` and the mounted artifact
  store. SQLite, locks and scratch state stay in a container-local temporary
  directory; artifacts and bounded control records stay on the Volume.

This is one invocation per owned application, one fixed application entrypoint,
one fixed image and an existing Volume **v1**. The configuration specifies CPU,
memory, execution/startup limits and an explicit environment. Composition uses
`create_if_missing=False`, function retries zero, one container and no warm pool.
Those settings do not eliminate SDK transport retries or provider preemption.

## Placement and application ownership

`ModalBinding` freezes the worker key, application-supplied image/entrypoint
identities, resource limits and `MountedWorkspace`. The latter declares disjoint
resource, artifact and receipt roots beneath one canonical mount path. Image and
entrypoint identities are trusted application configuration; Forge does not
independently attest an image's contents.

The application supplies an importable module-level function that calls
`run_mounted_task` with its fixed binding, operation registry, parameter model and
`ModalMountedVolumeIO`. Its required `admit_request` callback validates paths and
other application-specific assumptions inside the parameters. The generic worker
checks the request's base directory and canonical mounted roots after reload.

Inputs and resources must already be present in that namespace. Parameters and
artifact references are preserved exactly. Relative resource parameters are
useful; absolute paths require the same admitted placement remotely. Preparing a
task against an unrelated laptop directory does not make it portable. There is
no automatic upload, path rewriting, dataset acquisition or bulk artifact download.

## Submission, uncertainty and completion

The provider durably records the original intent and accepts a stable journal
handle before entering transport submission. A permanent launch claim precedes
app creation; the app and resolved Volume identities are recorded before spawn,
and the returned call identity is recorded afterward. These callbacks are
synchronous and close when submission exits. Repeating an existing invocation
only reattaches; missing responses never authorize another dispatch.

An app can exist before its ID reaches the journal, and a spawn response can be
lost after acceptance. Such invocations remain unknown. This adapter does not
discover apps globally or infer ownership from a name. Further work requires
explicit reconciliation of the retained evidence.

The worker commits an immutable started record before execution. A prior started
record without terminal evidence blocks reexecution. A shared in-memory latch
stops mounted mutations and commits after persistence uncertainty, including a
partial artifact-publication failure; Forge performs no final flush. Modal's runtime
may still automatically commit the Volume during input teardown. Partial or
unannounced files do not become accepted checkpoints. This is
conservative single-owner reentry protection. Volume v1 does not provide the
distributed fencing needed to promise exactly-once execution across containers.

The worker verifies the task through the existing runner and artifact store before
writing a typed terminal receipt. It does not claim that its app has stopped.
The provider reads that fixed receipt path, validates its complete accepted handle,
exact intent/binding and typed result, and requires separate evidence that the
owned app is **STOPPED with zero tasks** before returning a terminal invocation
outcome. STOPPING, absent lifecycle
or unknown app evidence is insufficient. Explicit cancellation is recorded before
requesting call cancellation or app stop; acknowledgment alone is insufficient.

The provider does not use `FunctionCall.get()` for completion. This avoids treating
an arbitrary worker timeout exception as a pending call or accepting unbounded
result/blob deserialization. Small control reads request at most the configured
cap plus one byte, reject oversized or unexpected ranges and reject blob replies.
Logs are bounded, immutable, sequenced control records; collection uses a bounded
page rather than unrestricted app stdout.

Raw RPCs specify timeouts and `retry=None`. Shared-loop hydration and locking have
cooperative timeout guards. These are **not hard process deadlines or guaranteed
network memory limits**. Public SDK composition does not hydrate, build an image
or establish that a Volume exists or is accessible.

<a id="evidence-and-remaining-work"></a>

## Evidence and live execution limits

Local fixtures exercise real operation planning, execution, publication and a
second artifact-consuming operation on an authored mounted filesystem. Separate
SDK fixtures exercise actual installed-SDK function composition and raw protobuf
contracts using injected clients. These checks establish neither live provider
recovery nor production capacity.

Receipt ownership is checked locally. Artifact hashes, validators and runner
lineage are checked by the worker before its receipt; their remote execution is
worker evidence. A controller receipt does not prove that large remote payloads
remain intact afterward. Downstream operations reverify their inputs in the
mounted store. No corpus, model or checkpoint bodies are downloaded for this
adapter's local validation.

The completed live slice used the public YAML/CLI path with 16 authored pairs,
two CPU optimizer steps, model publication and two finite, unit-normalized
384-dimensional embeddings. A separate fresh-mounted worker verified every output
body hash, contract, producer identity and lineage. All three plan/execute/verify
apps reached exact STOPPED state 5 with zero tasks. Reattachment without
`--allow-modal` returned identical references and created no new phase invocations.
Temporary sample Volume payloads (274,871,362 bytes) and the registry Secret were
removed after quiet evidence. See the [completion report](validation/forge-minilm-modal-completion.md)
for the retained run evidence.

This validates a bounded whole-pipeline CPU path on Volume v1, not production
capacity, scientific quality, live checkpoint recovery, GPU or mixed placement, or
every low-level operation path. Further live slices need an agreed budget, explicit
image/resource admission and existing-volume verification. Local learning,
evaluation reports and explicit checkpoint-resume bindings already exist; Embed
owns their model/trainer semantics. Guarded mounted checkpoint publication retains
offline integration fixtures. Broader staging and portable storage remain separately
scoped and do not block package separation. See [operation tasks](forge-operation-tasks.md),
[invocation lifecycle](forge-invocations.md), [Embed learning](https://github.com/MivernLabs/mivern-embed/blob/main/docs/forge-embed-learning.md)
and the [current Forge boundary](https://github.com/MivernLabs/mivern-embed/blob/main/docs/mivern-forge.md#current-implemented-boundary).

Historical adapter-slice validation passed 331 Forge/pipeline tests, including
115 new adapter cases, scoped strict typing on all eight new Python files, Ruff
and document-link checks.
Both wheels built offline. A clean Forge-only wheel installation imported the
adapter core with provider/domain/ML imports and networking blocked, and ran the
existing authored dataset-to-report consumer. Runtime checks used Python 3.12.13;
Python 3.11 received grammar validation only. Broader collection including the
Torch-based checkpoint tests exceeded the 512 MiB laptop guard; this is not a
full-repository test-suite result.
