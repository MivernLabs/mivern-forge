# Mounted pipeline hosting

Forge can host a complete serial pipeline in one fixed mounted worker. Planning,
resource binding, input validation, execution and output verification happen where
the artifact bodies are readable. The laptop retains invocation ownership and
bounded receipts. The registered-operation bridge has authored offline fixtures.
The public authored-pipeline path also has [bounded live validation records](validation/forge-composed-minilm-modal-validation.md); these do not establish production capacity.

This is whole-pipeline placement. Preparation, training and evaluation share the
same CPU allocation, image, deadline and failure domain. Mixed per-step CPU/GPU
placement is separate work. Existing local CLI commands and defaults are unchanged.

## Plan, execute and verify

[`PipelineTaskAdapter`](../src/mivern_forge/execution/pipelines.py)
accepts an explicit registry and operation allowlist. A `PipelineInvocation` contains
one of three actions:

1. `PlanPipeline(document=...)` compiles the original `PipelineSpec` inside the
   mounted worker. `PreparedPipeline` records its semantic plan key and a separate
   admission digest covering the exact original document, placement, registry,
   operation policies, worker implementation and checkpoint allocations.
2. `ExecutePipeline(document=..., expected=prepared)` repeats binding and validation,
   rejects any changed admission evidence, then calls the existing `LocalRunner`.
   The result includes every step's actual task key and complete output references.
3. `VerifyPipeline(document=..., expected=prepared, execution=executed)` reads those
   exact artifact bodies again and applies the runner's shared producer, contract
   and lineage verifier. It does not execute operations or fabricate SQLite state.

Each action is a separate explicit invocation. Remote planning consumes worker
resources too. Controller-side `validate_receipt(request, result)` performs structural
and identity checks without reading remote resources or bodies. Such a receipt is
worker evidence, rather than a claim that the laptop verified the bodies itself.

Documents contain at most 64 steps. The pipeline host requires a 1 MiB control
allocation, limits action/result payloads to 960 KiB, and limits serialized bindings
to 32 KiB. The remaining control space is reserved for invocation and receipt
metadata. Planning checks complete execute/verify follow-up requests and result
variants before returning acceptance, including their repeated semantic snapshots.
Preparation rejects output declarations that cannot fit a complete step announcement.
Returned output references retain their native runner UUID/port paths; this protocol
does not admit relocating completed output directories. Generic artifact identity and
relocatable external-input semantics remain unchanged.
Completed-step announcements use bounded invocation logs and are committed before
downstream work begins. Oversized evidence fails rather than truncating an output
set. The existing semantic task-key formula and artifact formats remain unchanged;
changed implementation hashes still reject old unfinished plans.

## Checkpoint durability and explicit recovery

`LocalRunner(checkpoint_limits=...)` supplies an attempt-scoped checkpoint publisher
through `TaskContext.checkpoints`. An application freezes its coherent native
checkpoint and publishes through the runner's exact guarded mounted artifact store.
Native snapshot formats, coherent save boundaries and recovery decoding remain
application-owned.

The publication order is payload commit, completion-manifest commit, exact-reference
verification, then a committed `checkpoint_snapshot` announcement. Each attempt owns
disjoint generation paths. Fixed `CheckpointLimits` bound generation count, aggregate
payload bytes, files per generation and manifest bytes. The Embed application uses
ceilings of 16 snapshots, 8 GiB of payloads, 4,096 files and a 4 MiB manifest per
generation; applications can allocate less. Capacity is reserved before mounted
publication and is not refunded after uncertainty. A committed artifact without a
committed announcement is an unselected orphan; recovery never scans for a latest
checkpoint.

SQLite, locks and scratch data remain in a private container-local directory. Losing
that directory does not provide transparent pipeline resume or a durable shared
cache. Accepted completed-step references and checkpoint announcements can support
a new, explicit recovery pipeline. Native PyTorch state remains application-owned;
authored opaque fixtures establish ordering rather than numerical resume equivalence.

The shared worker latch prevents subsequent Forge mutations, explicit commits and
terminal publication after mounted persistence uncertainty. Modal's runtime may
perform its own automatic Volume commits; this wrapper cannot suppress those. Such
an automatic flush can retain partial/unannounced files, which do not become accepted
checkpoints. Live teardown/reentry and provider durability need separately authorized
validation. There is no exactly-once execution or distributed fencing claim.

## Validation boundary

The implementation uses authored mounted-state fixtures with separate writer,
durable backing and fresh reader directories, plus injected SDK/protobuf evidence.
Those fixtures authorize no live work or spending. A separate live exercise needs
an exact reviewed profile/image, existing Volume evidence, separately allocated
planning/execution/setup/retained-storage costs, an absolute deadline and an owned
cleanup plan. It must not reuse unrelated experiment allocations.

Current-slice verification on 2026-10-27 passed 886 selected offline tests and the
separately enabled real CPU workflow. The latter includes actual optimizer updates,
independent inference, checkpoint import/resume and numerical resume/scorer checks;
it completed in 10.40 seconds with sampled peak process-tree RSS of 585,777,152 bytes
and 2,935,808 output bytes, within its 120-second/1-GiB/64-MiB guard. Ordinary checks
used the unchanged 120-second/512-MiB guard. These are selected regression results,
not a full-repository or live-provider result.

All 22 changed Python files passed strict typing in two bounded groups, Ruff lint
and formatting. Embed typing used the existing narrow external-ML import exclusions;
Forge's 17-file group used strict defaults. Runtime checks used Python 3.12.13;
Python 3.11 received grammar validation. The Forge wheel built offline and ran six
plan/execute/verify actions with verified reuse from a separate installation while
Embed, ML/provider imports and networking were blocked. Independent static reviews
closed the publication, pipeline, SDK and application findings before final checks.

## Application integrations

The [Embed mounted learning application](https://github.com/MivernLabs/mivern-embed/blob/main/docs/embed-mounted-pipelines.md) supplies one fixed registry, native checkpoint format and resource-admission policy. It lives with Embed rather than in this package.
