# Typed invocation execution

Forge's `execution` package supplies a provider-neutral invocation lifecycle and
an actual queued local provider. It preserves the existing pipeline runner as the
owner of operation execution, artifact publication, cache selection and reuse.
The [typed local operation task bridge](forge-operation-tasks.md) builds on it.
The optional [Modal adapter](forge-modal.md) is implemented and validated offline;
its public transport denies access without explicit application admission. See
[whole-pipeline hosting](forge-provider-pipelines.md) for the mounted integration. Live validation and broader remote
resource/storage admission require separate scope.

## Local dataset example

From the package checkout root, with Forge installed in the active environment:

```bash
python examples/dataset_invocation.py /tmp/forge-invocation-example
```

The example queues registered dataset preparation, explicitly runs its worker,
then passes the verified artifact to a registered report operation through the
same task/provider API. Repeat it to reattach without another execution. To create
distinct invocations after the previous ones end:

```bash
python examples/dataset_invocation.py /tmp/forge-invocation-example --invocation-id 22222222222222222222222222222222
```

Those invocations run their workers once but reuse the original verified artifacts.
Invocation IDs control delivery and execution ownership; pipeline semantic keys
control artifact reuse. The example only reattaches the latest invocation. Its
task requests bind the registered operation identities, typed parameters, resource
snapshots and input artifacts. The consumer verifies artifact bytes even when
successful invocation receipts already exist.

The worker uses the [existing dataset registry](../examples/dataset_pipeline.py)
and `LocalRunner`; it does not duplicate data transformation or artifact logic.
The task bridge forwards cancellation/deadline checks into operation contexts.
This remains cooperative: an operation that never checks cannot be forcibly
interrupted. This is a tiny authored example, not a production dataset build.

## Contracts and lifecycle

Request and result schemas subclass `InvocationRecord`: strict, frozen Pydantic
models with `job_id` and `invocation_id`. Applications add their own validated
fields. Import `InvocationRecord` from `mivern_forge.execution.invocations`.
The old `mivern_embed.execution.job_records` shim has been removed in the
[breaking Python import migration](https://github.com/MivernLabs/mivern-embed/blob/main/docs/mivern-forge.md#python-import-migration-and-identities).
Existing serialized record shapes and identities are preserved, as are artifact,
resource and pipeline schemas and SQLite schema version 1. Strict code/plan
identity checks remain: changed plans need new run IDs, with no historical or
unfinished-run migration. Forge imports neither Embed nor an ML library or provider SDK.

`InvocationController` binds a job workspace, provider, request/result schemas and
fixed worker key. Its interface is:

- `submit(request, deadline=...)` persists the request digest, worker identity and
  original absolute deadline before asking the provider to accept work. Identical
  duplicate submission reattaches; changed content or deadline rejects.
- `status(invocation_id=None)` reads recorded state only, returning `None` when
  absent. With no ID it selects the latest invocation.
- `reconcile()` asks the provider about the latest exact owned invocation and
  persists validated evidence. It never executes a worker or retries submission.
- `cancel()` requests cooperative cancellation; a request is not proof of stopping.
- `result()` returns a concrete typed result only from successful quiescent
  evidence. Consumers still verify referenced artifacts through their adapters.
- `logs(after=0, limit=100)` reads a bounded, validated page for the latest handle.

`QueuedLocalProvider` accepts an injected `worker(request, context)` callable and
the same schema/worker identity. Only `run(handle)` invokes it, synchronously in
the caller's process. No daemon, subprocess or background scheduler is started.
The worker context provides `log(message)` and `check_cancelled()`.

## Ownership and interruption

The controller persists intent before acceptance and records the exact provider
handle when available. A lost response can be reconciled by the original identity
and request digest. A different invocation cannot follow an unresolved predecessor
in the job's controller workspace. There is no automatic retry or replacement.
Provider acceptance callbacks are synchronous on the submitting thread and close
when submission returns or raises; delayed callbacks cannot rewrite later history.

The local provider retains an immutable queue intent and exclusive execution claim,
with an execution lock inode that is never removed. Missing terminal evidence
after claimed execution yields `unknown`, including after the process disappears;
it does not make the invocation runnable again. Terminal receipts are not reported
as quiescent while that execution lock remains held.

Queued cancellation can prevent execution. Running cancellation requires worker
acknowledgement through cooperative checks; returning after the deadline or
swallowing a cancellation check does not produce success. A blocking worker that
never checks cannot be forcibly stopped by this provider. An external process/job
deadline is a responsibility of a future adapter, not a capability supplied here.

Metadata uses atomic publication and file/directory synchronization on local POSIX
storage. A persistence failure latches that controller/provider instance and blocks
further mutations; it does not write an uncertainty marker afterward. Fresh
instances must inspect retained intent/claims/receipts; the in-memory latch is not
a durable cross-process guarantee. Metadata/log bounds are not filesystem quotas.
Historical invocations are bounded by record size and count. There is no shared
controller backend, cross-machine fencing, billing service or funded scheduler.

This slice changes no legacy Modal deadline, image policy or scientific protocol.
Its local fixtures and offline installation checks do not establish remote recovery,
production capacity or training correctness.

<a id="invocation-slice-validation"></a>

## Historical invocation slice validation

Before shim removal, the initial invocation slice passed 320 focused tests covering
invocation ownership, interruption, dataset consumption, existing pipelines and
affected Embed provider paths. Strict typing, Ruff lint/format and local documentation links passed.
Both workspace wheels built offline. A clean Forge-only environment executed and
reattached the dataset invocation, then reused its artifact in a new invocation,
with Embed/ML/provider imports and network access blocked. Installing Embed afterward
preserved the shared identity class. Tests ran on Python 3.12; Python 3.11 received
grammar validation only. These are targeted checks, not a full-repository CI result.
The subsequent registered-operation bridge is documented separately.
