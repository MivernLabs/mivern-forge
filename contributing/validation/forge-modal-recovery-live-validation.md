# Live Modal interruption and explicit recovery

Completed 2026-11-01 UTC under a newly approved **USD 1 total manual allocation**.
The disposable [integer fixture](https://github.com/MivernLabs/mivern-forge/blob/e045bfe14d7f65c853578399c4bb771e919169a9/examples/execution/modal-recovery/README.md)
completed the live cancellation, reattachment and explicit recovery exercise.
The [machine-readable result](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-recovery-live-result.json) records
requests, accepted plans, apps, artifacts, verification, bounds and cleanup.

This closes the agreed bounded framework validation exercise after the successful
[connected MiniLM workflow](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-composed-minilm-modal-validation.md). It does not
make every production capability complete. No framework runtime changes were
needed, and this exercise performed no training or model/dataset acquisition.

## Observed behavior

The first graph published integer `7`, committed its complete step record, then
committed `recovery_wait_entered 7` inside a 90-second waiting operation. Both
operations used `cache: never` and were non-replay-safe.

The coordinator then cancelled only the recorded call/container and stopped its
owned app. Separate live observations established that exact app was present,
STOPPED and had zero tasks. The original invocation became **cancelled**, with
**no terminal worker receipt and no waiting-task output**. Cancellation was not
interpreted as a successful pipeline result.

A reconstructed executor used the original YAML, run ID, controller workspace and
absolute deadline, with launch authority absent. It reported the same cancelled
invocation. Both phase journals remained byte-identical; no new invocation or app
was created. This was reattachment to recorded state, not a new artifact-body read.

Only after exact producer shutdown was verified, a new frozen recovery declaration
selected the exact source `ArtifactRef` from its committed completion log. A new
run consumed it and returned **`8`**. It did not rerun the source or waiting task.

A separate fresh worker then verified the complete recovery output set, selected
input body, contracts, task/producer identities, output-port placement and lineage.
Bounded local collection independently checked both value-file and manifest
hashes: the source contained `7`, the recovery contained `8`, and the recovery
manifest's lineage was exactly the selected source identity. The original
invocation remained cancelled.

Fresh verification digest:

```text
a3fcb8b10da71616bd6181244fa34338f8a0aaef7534c4f056af2e028c5a3948
```

This is live **explicit cancellation and upstream-artifact recovery**. Actual
abrupt local process loss and corrupt-input rejection were separately exercised
by the [95-test offline preparation](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-recovery-validation.md). This
does not establish uncontrolled remote host-crash behavior or optimizer-state
restoration. Producer-quiescence gating belongs to the coordinating recovery
sequence; an arbitrary independent pipeline does not infer it from a reference.

## Execution and bounds

Exactly five unique owned apps were launched, with no replacement or correction
worker. All finished STOPPED with zero tasks:

- Original plan: `ap-eMAN1uCZyrCKyXuN5sCw4z` — succeeded.
- Interrupted execute: `ap-d4N5tSDln7QO9folnqeQDi` — cancelled without a terminal receipt.
- Recovery plan: `ap-kNH4EhAakenY0ZbWRplz6i` — succeeded.
- Recovery execute: `ap-2e6wcdYChPm0Bui9d8JrLi` — succeeded.
- Fresh verification: `ap-HE7t8zi0Qqi27GyjkmJfsr` — succeeded.

Each requested one CPU and 512 MiB, with 180-second function, 120-second startup
and 300-second setup/RPC limits. The unchanged absolute deadline was
`2026-11-01T04:35:24.788871Z`. Original planning took 35.41 client wall seconds;
execution through cancellation/shutdown took 11.86 seconds; the three recovery
phases together took 55.38 seconds. These are not remote peak-memory or billable
compute measurements. SDK transport retries remain separate from application
dispatch ownership.

The new private image was:

```text
ghcr.io/mivernlabs/forge-minilm-smoke@sha256:99a3003382e2692dd510651e75abfa046d2ef4a72f2b1b6eaa540ffc1ca9abbf
```

It added only the 40-line function fixture to the previously pinned runtime.
Its 59 installed Forge Python source files and the fixture hash matched the
reviewed checkout inside a network-disabled container. Package privacy was
verified before and after publication. This binds declared executed image/code;
it is not independent remote source attestation. Inherited ML dependencies were
present but unused.

Two local orchestration issues were corrected before any worker launched:
isolated Docker configuration needed explicit buildx discovery, and an architecture
warning contaminated captured source-hash JSON. The second check reused the
already built image with explicit `linux/amd64`. No worker retry resulted.
Host received-byte counters across all image-preparation attempts totalled
14,182,400 bytes, within the 2 GiB transfer ceiling. Those counters include other
host traffic and are not exact registry attribution. The large existing runtime
layers were reused; no large model or dataset was fetched.

Only a **22-byte marker** was uploaded to the exact existing Volume
`vo-TqNYpopjmzjYd4jOidm4f9`, name `mivern-harmonics-cpu-probe`, environment `main`,
version 1. Task namespaces were checked before overwrite-disabled staging.
The explicit bounded collector returned **14,732 bytes** of controls, logs,
manifests and integer payloads. Retained operational JSON totalled 251,202 bytes,
including duplicate local records. These counts do not measure all SDK/control
polling or network transport bytes.

## Cleanup and qualifications

After fresh exact shutdown checks, cleanup removed only:

```text
/resources/forge-modal-recovery-20261101-01/
/artifacts/forge-modal-recovery-20261101-01/
/receipts/forge-modal-recovery-20261101-01/
```

All three were verified absent. Removed file bytes totalled **42,143**: 22 resource
bytes, 1,373 artifact bytes and 40,748 receipt/log bytes. Only two artifact manifests
existed: the source and recovered result. References in this record are now
**historical**, because the temporary payloads were intentionally removed.

The temporary registry Secret was deleted and absence verified. Its credential
delivery file had been removed immediately after Secret creation; values were
not written into Git, YAML, image layers or public evidence. The token itself
was not revoked. The immutable private registry image remains execution evidence.

Local cleanup removed the task image's two tags and ten specifically attributable
build-cache records. Existing containers, Docker Volumes and unrelated cache
records were preserved. There was no global prune, forced removal or deletion
of unrelated remote data. Pre-existing working-tree changes remained untouched.

Current-month billed and metered totals still reported zero immediately afterward,
while the account breakdown already showed USD 0.00066278 for ephemeral apps.
Billing was delayed and internally incomplete. Neither zero totals nor that partial
line item establishes a settled attributable task cost or free execution. The
USD 1 allocation was manual, not a hard provider ceiling, and is now closed.

Independent read-only evidence review reconciled all five ownership records,
bindings/deadline, markers, missing terminal evidence, unchanged reattachment,
manifest/payload hashes, lineage, fresh verification and remote cleanup without
actionable findings. Docker cleanup was separately checked through exact local
receipts. No additional full repository test suite or scientific evaluation is
claimed by this live continuation.
