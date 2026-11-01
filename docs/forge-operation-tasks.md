# Registered operation tasks

Forge's local task bridge connects registered operations to the
[typed invocation lifecycle](forge-invocations.md). Providers accept the same
request/result protocol for dataset preparation, reporting or another registered
operation. They do not need methods named after individual application jobs.

The bridge uses a single-step in-memory `LocalRunner` plan. The runner continues
to own task keys, attempts, cache selection, replay permission, contract validation
and artifact publication. There is no second implementation of those behaviors.
This slice is local execution; a remote transport and portable storage are separate
work.

## Typed preparation and execution

An application constructs `OperationTaskAdapter` with one registered operation,
its concrete Pydantic parameter model, an explicit registry and a local runner.
The adapter exposes its specialized `request_model`, `worker`, `worker_key`,
`prepare` and `verify_result`. They compose directly with
`QueuedLocalProvider` and `InvocationController`.

`prepare` validates parameters through the registered model, binds resources using
the operation's binder and verifies the exact named artifact inputs. It returns
`TaskInvocation[P]`, containing a `TaskSpec[P]`, a logical pipeline run ID and an
explicit resume choice. `TaskSpec` retains:

- Versioned operation name, code/environment identities and declared ports.
- Original schema-validated parameters and the bound semantic resource snapshot.
- Named immutable artifact references and the selected cache policy.

The worker revalidates this evidence against its registry and rebinds resources.
The runner checks the accepted plan key against its actual compilation before
creating task state. A caller's earlier precheck alone cannot authorize changed
parameters or resources encountered during planning.

The operation still owns validation during execution. For example, the authored
dataset operation checks its resolved recipe against `TaskContext.semantic_parameters`.
Rebinding at task admission does not make mutable external resources immutable.

`TaskResult` carries invocation identity, logical run ID, semantic task key and the
complete committed output set. `verify_result` verifies those bindings, input and
output bytes, declared ports, producer and lineage. A successful delivery receipt
does not excuse checking artifacts before reuse.

## Identity and placement

The semantic task key preserves the existing runner formula: operation identity,
bound semantic parameters and named input artifact identities. Invocation IDs,
run IDs, artifact placement paths and the local parameter base directory do not
enter that key. Delivery identity and artifact reuse therefore remain distinct.

The invocation retains an absolute base directory so that original parameters can
be rebound consistently. Binders need not accept their own normalized output as
input. The base directory, runner workspace and filesystem store are local
placement, not a portable remote storage contract or a multi-user sandbox.
Any placement-dependent value that affects results belongs in bound semantics.

Cache selection and explicit pipeline resume retain the runner's existing rules.
A new invocation is not permission to replay an unresolved local execution claim
or a non-replayable failed operation. Funded operations remain rejected on this
path; no automatic retries, allocation or training-checkpoint restoration are added.

## Offline example

```bash
python examples/dataset_invocation.py /tmp/forge-operation-example
```

The example prepares three authored number rows through one registered operation,
then passes its `ArtifactRef` to a different registered report operation. The report
contains three rows, total 12, minimum 2 and maximum 6. Both operations use the
same generic provider API. Repeat the command to reattach; use a new
`--invocation-id` after completion to demonstrate verified artifact reuse.
Use a fresh workspace for this migrated example. Earlier example invocation
records retain their old worker/request identities and are not migrated; strict
ownership checks continue to reject incompatible records.

Operation logs reach both pipeline events and the bounded invocation log stream.
Cooperative cancellation/deadline checks reach `TaskContext.check_cancelled`,
including checks inside operations. Operations that never check remain
non-interruptible in this synchronous provider. Partial or cancelled work may
leave committed artifacts; that does not establish successful invocation delivery.

The example needs no Embed, model, retrieval or provider SDK imports. It is a tiny
framework consumer, not a production dataset build or model-quality experiment.

## Validation

The integrated change passed 376 focused tests, including typed task rejection
cases, cancellation, partial-output handling, existing pipeline identities and
Embed's checkpoint consumer. Scoped strict typing, Ruff lint/format and document
links passed. Independent static reviews found no remaining issues.

Both workspace wheels built offline. A clean Forge-only installation prepared the
dataset and report, reattached without execution, and reused both artifacts under
new invocation identities with domain/ML/provider imports and networking blocked.
Embed's compatibility identity remained the same class after installation.
Runtime checks used Python 3.12.13; Python 3.11 received grammar validation only.
These are bounded local checks, not full-repository CI or remote recovery evidence.

The subsequent [optional Modal adapter](forge-modal.md) delivers the same typed
envelope against an explicitly mounted Volume workspace. Its public live transport
is disabled; offline SDK and worker fixtures are distinct from production execution.
