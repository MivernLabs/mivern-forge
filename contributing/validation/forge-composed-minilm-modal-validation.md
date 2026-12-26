# Connected MiniLM workflow on Modal

Completed 2026-10-31. The public Forge YAML/CLI path completed **dataset construction,
MiniLM fine-tuning, benchmark evaluation and fresh-worker artifact verification**
on an existing Modal Volume v1. This used the [isolated authored
sample](https://github.com/MivernLabs/mivern-forge/blob/main/examples/learning/minilm-composed/README.md), with no Harmonics data,
Embed registry, Resonance configuration or developing model.

The [machine-readable result](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-composed-minilm-modal-result.json) records
exact inputs, image, accepted plan, invocations, apps, references, report and cleanup.
The [local preparation record](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-composed-minilm-validation.md) and its earlier
pending-allocation status remain historical. A new **USD 1 total allocation** was
approved specifically for this continuation; earlier allocations were not reused.

## Executed workflow

The graph reads eight authored pairs from each of two differently shaped CSVs.
YAML bindings map `question/paraphrase` and `prompt/answer` into `query/positive`
**before** the existing Pandas adapter concatenates them. The existing Sentence
Transformers adapter then trains pinned MiniLM on the sixteen pairs with batch
size four, seed 42, learning rate 0.00002 and two maximum optimizer steps.

An ordinary image-owned Python function reloads the committed inference export and
scores eight separate authored benchmark pairs. Its dataset binding maps
`search/relevant` into the same semantic roles. It rejects strip/casefold exact
text overlap with either training role before inference, preserves every explicit
positive for repeated queries and scores the complete unique benchmark corpus.
This uses existing adapters and the public function interface, without a custom
sample trainer or new framework API.

The private immutable image is:

```text
ghcr.io/mivernlabs/forge-minilm-smoke@sha256:bf603e0b9689a0fe0c1377d268747209e9b840b29ebf60fa104b7c58a680aaa5
```

It was published as the fresh `composed-20261031-01` tag in the **existing private**
`forge-minilm-smoke` package, rather than creating a new package with unverified
visibility. Privacy was checked before and after publication. The local image was
`sha256:d9ac2409c8c103b8c874ae35959a749ead3dcc2171f94c16512909c2b20272cb`;
its 59 Forge source files and scorer matched the reviewed checkout in preparation.
This is executed-image binding, not independent remote source attestation.

Exactly **14 files / 91,580,736 bytes** were staged: three tiny CSVs and eleven
locked initialization files. The exact existing Volume was
`vo-TqNYpopjmzjYd4jOidm4f9` (`mivern-harmonics-cpu-probe`, environment `main`).
Fresh task namespaces were absent before overwrite-disabled staging. Planning
confirmed all three CSV source pins and all eleven model-file pins from that Volume.
No additional model or dataset acquisition was needed.

Run ID: `run-bc07e19307532230d8091905`.
Plan key: `da9dac5b681e1cf7918c0c4143bfc235a4e75bc62c45b04e44bf90d2a83072e6`.
The six authored steps lowered to eleven tasks including explicit dataset checks.
Training retained `cache: never` and its non-replay policy.

- Plan: `ap-CpwHnMUHJMdRgMs9oOOl9a` — succeeded, STOPPED, zero tasks.
- Execute/scoring: `ap-d0vFqrVKDKDsU1GCQYfs97` — succeeded, STOPPED, zero tasks.
- Fresh verification: `ap-xvjHEp0RefbwfON0RPS0Lj` — succeeded, STOPPED, zero tasks.

Each phase requested two physical CPUs and 4 GiB memory, with 300-second function,
120-second startup and 600-second setup/RPC limits. The original absolute deadline
was **2026-10-31T19:11:22.533552Z**, unchanged throughout. Planning took 47.48 client
wall seconds; execution plus fresh verification took 135.81 seconds. These are not
billable CPU times or remote peak-memory measurements. There were exactly three
owned phase apps, no correction attempt and no application redispatch. SDK transport
retries remain a separate boundary.

## Results and persistence evidence

The report recorded sixteen training pairs and all eight benchmark queries,
documents and explicit positive edges. Hit rate at one and first-positive MRR were
both **1.0**, with pessimistic ranking of nonpositive ties. Every query was evaluated
and the exact-text overlap check passed. The report deliberately has no quality gate.
These obvious, tiny authored pairs establish integration, not improvement over the
base model, general retrieval quality or readiness for the developing model.

The trained weight-file SHA differs from the pinned initialization. That is a
serialized-file comparison, not tensor-by-tensor proof or a quality measurement.
The scorer used CPU/local-only loading with `trust_remote_code=False` and
`disable_mmap=True`; it checked finite normalized 384-dimensional embeddings.

Eleven immutable step-completion records match the public references and accepted
operation/code/environment/task identities. Collected manifests also match their
canonical hashes and exact graph input lineage. The separate mounted verification
worker checked complete artifact bodies, contracts, producer identities, ports and
lineage after execution stopped. Its verification digest binds the complete exact
execution mapping. It does not rerun training or evaluation.

Only **57,719 bytes** of controls, logs, manifests and the evaluation report were
downloaded. Model and dataset bodies stayed on the Volume. A new CLI invocation
with the same frozen document, run ID and controller workspace, **without launch
permission**, returned identical references. All three journals stayed byte
unchanged and no new invocation was created. This reattachment returns recorded
verification; it is not another live artifact-body check.

## Cleanup and qualifications

Exact owned STOPPED/zero-task evidence was freshly checked before deleting only:

```text
/resources/forge-minilm-composed-20261031-01/
/artifacts/forge-minilm-composed-20261031-01/
/receipts/forge-minilm-composed-20261031-01/
```

Cleanup removed **183,323,275 bytes**: 91,580,736 resource bytes, 91,617,498 artifact
bytes and 125,041 receipt/log bytes. All three prefixes were checked absent. The
temporary `forge-minilm-composed-pull` Secret was deleted and its absence verified.
Its private credential delivery file was removed immediately after Secret creation;
the token itself was not revoked or written to Git, YAML, image layers or evidence.
The private image and bounded metadata remain execution evidence. Existing Volume
datasets, local initialization and unrelated working-tree changes were untouched.

Output references are now **historical** because their temporary payloads were
intentionally removed after verification. This was not a model or dataset release.

Immediate account readings remained USD 58.54 billed and USD 93.44679852 metered.
Those readings are delayed and account-wide. They do not establish zero cost or
a settled attributable task cost. USD 1 was a manual allocation, not a provider
dollar ceiling; no remaining credit entitlement or further paid attempt is assumed.

The preparation's 139 tests, scoped strict typing, native CPU and network-disabled
Linux checks are separate historical evidence. This continuation required no
runtime code changes and claims no new full-suite run. Final checks reconcile
receipts, source pins, all eleven outputs and logs, verification digest, reattachment
and cleanup, supplemented by JSON, documentation-link and diff checks.

Independent read-only review reconciled the retained receipts, all eleven output
identities and producer pins, verification digest, report, reattachment and cleanup
without actionable findings. That review made no provider calls or test runs.

This establishes the bounded connected CPU/Volume workflow. It does not establish
production capacity, GPU or mixed placement, distributed fencing, scientific model
quality, numerical checkpoint equivalence or live failure/checkpoint recovery.
