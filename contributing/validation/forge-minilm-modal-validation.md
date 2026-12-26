# MiniLM Modal validation

This is the initial attempt record. The subsequent
[completion record](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-minilm-modal-completion.md) documents successful remote
training, inference, fresh verification and final cleanup. The failures, bounds
and measurements below describe the earlier attempts and remain historical.

Recorded 2026-10-30. The owner requested a separate small MiniLM exercise and then
authorized preparing the real Modal run. The developing Embed model, its data and
its experiment directories are outside this task.

## Initial result

The dedicated Linux amd64 CPU image builds and passes the complete training and
inference graph locally with networking disabled. Its Forge implementation digest
matches the submitting environment. The [machine-readable preflight](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-minilm-modal-preflight.json)
records image/source hashes, dependency versions, inference evidence and account
checks. The local image ID is **not** a registry manifest digest.

Private GHCR images were published and a temporary named Modal registry Secret
was used for their pulls. The first real planning app exposed a missing idempotency header in Forge's raw
Modal SDK RPC boundary. It failed on the initial Volume reload, before any
operation or training. Exact owned STOPPED/zero-task evidence was collected and
the original invocation was explicitly cancelled. There was no automatic retry.

The SDK boundary now supplies the installed SDK's first-attempt metadata while
retaining one RPC, `retry=None` and its explicit timeout. An actual SDK-wrapper
regression reproduced the server's rejection before the fix; 147 focused tests
and strict typing passed afterward. A corrected image was published privately
and one new attempt used the unchanged allocation and original absolute deadline.
It passed the RPC reload, then failed the mounted workspace canonical-path guard
before planning, operation execution or a worker receipt. The error does not
identify the offending path or its resolved target; do not assume the redirect
is safe or weaken the guard. No further apps were launched.

## Execution and allocation

This smoke task has a **USD 1 total limit**, including provider setup, failures,
storage and transfers. The owner's current go-ahead defines the task; historical
Harmonics package allocations are not reused. Account checks returned USD
58.53 billed and USD 93.43679852 metered month-to-date, with no listed apps.
That leaves USD 41.47 against the previously authorized USD 100 cash ceiling,
before any unreported commitments. No remaining credit entitlement is assumed.

The account's rate API returned USD 0.04730 per physical-core-hour, USD 0.00800
per GiB-hour, USD 0.09 per GiB-month of Volume storage and USD 0.04 per GiB of
egress. Three phases at two cores, 4 GiB and 420 seconds each project to
USD 0.04431 in CPU/memory. The difference from the USD 1 task limit covers setup,
failure and cleanup; it is not permission to run additional experiments. Prices
and billing lag do not provide a provider-enforced dollar ceiling. See
[Modal pricing](https://modal.com/pricing).

Intended launch bounds:

- One logical smoke run: remote planning, execution and verification, at most
  three sequential applications, plus the explicitly cancelled first planning
  app described above: at most four apps in this validation. No automatic retries
  or replacement of an ambiguous invocation.
- Two physical cores, 4 GiB memory, 300-second execution and 120-second startup
  limits per phase; no GPU, warm containers or deployed service.
- One immutable absolute deadline chosen immediately before launch with enough
  time for all phases. Do not extend it after submission.
- Sixteen authored pairs, batch size four, two optimizer steps. The inference
  step consumes the published model and returns a bounded serving check.
- At most 512 MiB of sample Volume payloads. Upload only the eleven locked model
  files and the authored CSV, under a new sample-specific resource prefix.
- Use the existing probe Volume only through new sample resource/artifact/receipt
  prefixes. Its existing datasets and records are untouched. Controller SQLite
  and locks remain on local POSIX storage.
- After fresh verification and exact owned STOPPED/zero-task evidence, collect
  bounded receipts and remove only this task's temporary Volume prefixes. Keep
  their exact inventory for cleanup; do not scan for or select another checkpoint
  or model. The private images are retained as executed-code evidence; GitHub currently
  charges neither storage nor bandwidth for its container registry. See
  [GitHub Packages billing](https://docs.github.com/en/billing/concepts/product-billing/github-packages).

## Image and source preparation

The [Dockerfile](https://github.com/MivernLabs/mivern-forge/blob/e045bfe14d7f65c853578399c4bb771e919169a9/examples/learning/minilm-smoke/modal/Dockerfile) starts from a
digest-pinned Python 3.12 Linux amd64 image. Its sibling Dockerfile-specific ignore
file positively selects only Forge package source, the hashed dependency lock and
the inference helper. It excludes credentials, experiments, initialization and
training artifacts from the build context.

The separate CPU lock uses Torch 2.7.1+cpu; exporting the monorepo's Linux lock
would select CUDA packages. Top-level runtime versions are explicit and every
downloaded dependency is hashed. Pandas is pinned to non-yanked 3.0.3 because the
installed laptop 3.0.4 release was subsequently yanked for reported datetime
segfaults; this changes only the new image, not the repository environment. Its
core dependency requirements match 3.0.4. `pip check` passed inside the image.

From the repository root:

```bash
docker buildx build --platform linux/amd64 --load \
  -t mivern-forge-minilm-smoke:validation \
  -f examples/learning/minilm-smoke/modal/Dockerfile .
```

Build preparation used an isolated temporary resolver cache; the resolver needed
to unpack the CPU wheel and completed within 1.5 GiB temporary disk and 512 MiB
process-memory guards. The initial 512 MiB temporary-disk attempt was stopped,
then its task-owned cache was removed after the successful resolution. No user
caches or unrelated Docker images were pruned.

Both live images' local IDs and registry digests are in the live-result JSON;
the preflight JSON retains the earlier local-test image as historical evidence.
Before publication, inspect the exact source hashes and use a private registry destination. After publication,
use its returned registry manifest digest in YAML; never substitute the Docker
local ID. Modal pulls it through an existing named Secret containing
`REGISTRY_USERNAME` and `REGISTRY_PASSWORD`. YAML stores only that Secret's name
in `executor.profile.registry_secret`; values stay out of YAML, logs and Git.

## Validation completed

The CPU image ran the sample graph through the ordinary local runner inside a
read-only container with network `none`, two CPU allocation, 2 GiB memory limit
and read-only initialization. It completed in 17.80 seconds, performed both
optimizer steps, published the model and ran the new image-owned inference step.
Both embeddings were finite, 384-dimensional and normalized. Learned weights
changed, and same-run reattachment returned identical output references. No Embed
package was installed; Torch reported no CUDA runtime. Client/image Forge source
digests matched exactly.

This is executable image evidence. It does not validate Modal image hydration,
real Volume consistency, provider receipts, quiescence, billing or model quality.
The two subsequent live planning attempts exposed the failures above; they do
not establish working remote training. Both used the
[Modal YAML/CLI path](https://github.com/MivernLabs/mivern-forge/blob/e045bfe14d7f65c853578399c4bb771e919169a9/docs/forge-modal-configuration.md).

## Live outcome and cleanup

The [live result record](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-minilm-modal-result.json) contains both immutable
image digests, app/call/invocation identities, source hashes and shutdown evidence.
The first app was `ap-TQMe5qxDmFCKiiO9i8gbsF`; the corrected app was
`ap-Vxr0089cgqM6K4ESq2jVog`. Both were present, STOPPED (state 5), with zero tasks.
Each invocation was explicitly cancelled only after that evidence. Neither
produced a terminal worker receipt, plan, trained model or inference result.

Exactly 12 initialization/sample files (91,579,971 bytes) were uploaded to the
new resource prefix. After quiescence that prefix was removed; all four
sample-specific artifact/receipt prefixes were already absent. The temporary
registry Secret was deleted. The private image digests remain available as
executed-code evidence; their credential values were never stored in Git.
Existing probe-Volume data and the developing Embed model were untouched.

The post-run account summary still reported USD 58.53 billed and
USD 93.43679852 metered. Billing is delayed: these unchanged totals do not prove
zero task cost or a settled per-task amount. No task apps remained running.

Final offline regression: **1,021 passed, two opt-in tests skipped**, 32.12 seconds;
the 120-second/512-MiB process guard observed 251,363,328 bytes peak and no limit
failure. This includes the actual SDK-wrapper regression for the missing header.
Strict scoped mypy passed all eight changed Python files; Ruff lint/format, Python
3.11 grammar and local documentation links passed. Independent review found no
remaining source objections. The earlier network-disabled CPU image run remains
local evidence, not remote success. The next bounded live diagnostic must first identify which mounted path
redirects and why; execution must retain namespace containment and the reload-time
symlink checks. No additional launch is part of this completed validation attempt.
