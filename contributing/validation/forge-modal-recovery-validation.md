# Interrupted Modal worker: validation protocol

Status: offline acceptance complete. The subsequent
[live cancellation and explicit recovery exercise](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-recovery-live-validation.md)
also completed; its separate record covers owner approval, observed behavior and cleanup.

The [connected MiniLM validation](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-composed-minilm-modal-validation.md)
established the successful dataset-to-training-to-evaluation path and recorded
reattachment to completed work. This exercise covers worker loss and explicit
recovery. It uses a [tiny integer fixture](https://github.com/MivernLabs/mivern-forge/blob/e045bfe14d7f65c853578399c4bb771e919169a9/examples/execution/modal-recovery/README.md)
and existing public controller APIs. It changes no framework interface and does
not train or download a model, acquire a dataset, or touch Harmonics/Resonance work.

## Offline acceptance

Use the real authored compiler, mounted worker, local invocation journals and
provider through `open_profiled_executor`. Replace only the provider network
transport and Volume commit/reload boundary with authored, bounded fixtures.

The acceptance case must establish:

1. Planning succeeds. Execution commits source value `7` and its complete
   `pipeline_step_completed` record, then commits `recovery_wait_entered 7`.
2. Kill the actual local worker subprocess at that durable marker and reap it.
   There is no terminal receipt and no completion/output for the waiting task.
3. Destroy the writer mount and reconstruct it from committed backing. Reopen
   controllers/providers from their original workspace, document, deadline and
   run ID with launch authority absent. Reattachment never submits another job.
4. Missing/unknown lifecycle evidence cannot produce success or cancellation.
   Exact STOPPED/zero-task evidence without a terminal receipt remains UNKNOWN.
5. Explicit cancellation plus exact shutdown evidence closes the original
   invocation as cancelled. `result()` remains unavailable; the original run
   never becomes succeeded.
6. Select the exact source reference from the retained completion record. A new
   recovery pipeline consumes it and returns `8`; fresh verification checks its
   body and exact source lineage. No source or waiting task is replayed.
7. Corrupting the selected source body causes recovery admission/planning to fail
   before the recovery function runs. Visibility of a file is not publication.

This proves joined orchestration behavior under actual local process loss and
authored persistence/lifecycle evidence. It does not establish Modal cancellation
timing, remote teardown persistence, capacity or numerical optimizer-state resume.
The generic Sentence Transformers adapter still does not restore optimizer state;
the example selects a completed upstream artifact rather than a training checkpoint.
Producer-quiescence admission is enforced by this exercise's coordinating sequence.
An arbitrary independent pipeline accepting an `ArtifactRef` does not infer or
enforce the lifecycle of the invocation that originally published it.

The guarded focused run passed **95 tests**, including both intact and corrupted
selected-artifact cases and the existing application, client, authored-host and
provider regressions. It completed in 14.47 seconds with 219,987,968 bytes peak
process-tree RSS. Strict scoped mypy passed the changed test and fixture function
files in 5.91 seconds with 395,624,448 bytes peak RSS. Both commands exited zero
under unchanged 120-second/512 MiB guards. Ruff lint/format, Python 3.11 grammar,
profile schema, local documentation links and diff whitespace checks passed.
The [machine-readable record](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-recovery-result.json) retains commands,
guard measurements and source hashes. This is focused evidence, not a new full
repository-suite result.

Independent review found a race in the authored Volume fixture's concurrent
commit/read path. A shared sibling lock now protects the complete copied snapshot
and committed-message reads; the final successful run includes that fix. The
worker is killed and reaped before its private temporary control directory is
removed. Final read-only review reported no remaining actionable findings.
This preparation changed no framework runtime source and performed no image build
or pull, model/data download, or provider submission.

## Prepared live allocation and limits

The previous USD 1 allocations were closed. A **new USD 1 total manual allocation**
was proposed for private publication of the small fixture image layer, at most five
CPU worker apps, retained task storage, bounded collection and cleanup. The owner
subsequently approved it; the [live result](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-recovery-live-result.json)
records execution and closure. The prepared limits below were retained. The manual
allocation is not a hard provider dollar ceiling; capture current account/rate
evidence and reconcile delayed metering separately.

- One fresh immutable image in the existing private registry package. Its parent
  is the already pinned connected-validation image; no dependency installation.
  Since Docker cleanup removed local parent layers, cap any parent/image pull at
  2 GiB received and 8 GiB additional local disk use, with at least 2 GiB free.
  If those bounds cannot be honored, stop and revise image preparation.
- Use only the exact existing Volume `vo-TqNYpopjmzjYd4jOidm4f9`, name
  `mivern-harmonics-cpu-probe`, environment `main`, version 1. Verify identity;
  do not create a Volume or change unrelated contents.
- Fresh disjoint `/resources/<task>/`, `/artifacts/<task>/` and
  `/receipts/<task>/` roots. At most one tiny marker file creates the resource
  directory; no model/data staging. Prove namespaces absent before writing.
- At most five apps: original plan, interrupted execute, recovery plan, recovery
  execute and fresh recovery verification. One CPU and 512 MiB per app, 180-second
  function limit, 120-second startup limit and 300-second setup/RPC allowance.
  The waiting operation independently limits itself to 90 seconds in this case.
- Freeze original and recovery documents, distinct run IDs, controller workspace,
  image/code identities and one unchanged absolute deadline before their first
  respective submissions. No automatic correction attempt or replacement host.
- At most 32 immutable logs per phase, the existing 1 MiB control-record bound,
  4 MiB total collected metadata and 16 MiB task-specific retained Volume bytes.
  Stop on an exceeded bound; never truncate identity evidence to fit it.

## Exact live sequence

1. Verify account/rates, package privacy, immutable image, source bytes, exact
   existing Volume and absent task namespaces. Record the new allocation and
   deadline. Keep credentials out of image layers, YAML, Git and public receipts.
2. Plan the fixture remotely through the public profiled executor. Persist the
   accepted preparation and original controller/provider ownership.
3. Submit its exact execute action once. Collect bounded immutable logs until the
   source completion and waiting-entry marker are both durable. If they are not
   observed within the bound, stop/reconcile owned work; do not launch a replacement.
4. Request cancellation of that controller. The existing transport targets the
   recorded call with container termination and stops only the recorded app.
   Collect exact lifecycle/inventory observations until that app is present,
   STOPPED and has zero tasks. A request/acknowledgment alone is insufficient.
5. Reconstruct the executor with the exact original selection and `allow_launch=False`.
   Reconcile and inspect status/logs. Check no new phase/dispatch or app was
   created; no successful result or waiting output is accepted. A cancelled worker
   receipt may exist if cancellation unwinds cooperatively; absence must not be
   synthesized into success. If shutdown evidence remains unavailable, do not recover.
6. After exact producer quiescence, freeze the recovery declaration with the exact
   selected source reference. Submit its new plan/execute/verify phases. Verify
   result `8`, complete output set, exact producer/task pins and original source
   identity in lineage. Keep the original invocation cancelled; never rewrite it.
7. Verify every owned app is STOPPED/zero tasks. Collect only bounded evidence,
   remove only this task's exact resource/artifact/receipt prefixes and temporary
   registry Secret, and verify absence. Remove only attributable local images and
   build-cache records. Preserve pre-existing containers, Volumes and data.

Advanced control uses `executor.client.controller_factory(request)` from
`open_profiled_executor`. The exact request ID is the first 32 hexadecimal digits
of `digest(action.model_dump(mode="json"))`, matching `ModalPipelineClient`.
Use the controller's public `status`, `reconcile`, `logs`, `cancel` and `result`;
the Modal provider's `owned_invocation` projects validated persisted app/call
ownership. Do not parse private journals to invent a dispatch entitlement.

The live boundary supports explicit cancellation, not an assertion of host-crash
semantics. Actual abrupt process loss is exercised offline; record whether live
cancellation produced a terminal worker receipt instead of claiming otherwise.
SDK-managed background/teardown Volume commits can expose orphan bytes. Require
the selected published manifest and fresh body verification even after shutdown.

Final evidence must include all invocations/apps and exact shutdown, absence of
redispatch, original cancelled status, selected source reference, recovery result
and lineage, collected-byte totals, cleanup and delayed billing qualifications.
Only after that run may live failure/recovery be described as validated.
