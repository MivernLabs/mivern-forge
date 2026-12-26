# Connected MiniLM framework validation

This is the historical local preparation record. The subsequent
[live Modal validation](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-composed-minilm-modal-validation.md) completed all
three phases and cleanup under a separately approved USD 1 allocation.

Prepared 2026-10-31. This task connects two authored dataset sources, explicit YAML
column mappings, a native merge, existing MiniLM fine-tuning and a separate retrieval
benchmark. The [sample](https://github.com/MivernLabs/mivern-forge/blob/main/examples/learning/minilm-composed/README.md) uses the
public Forge YAML interface without Embed operations or the developing model.

The original [MiniLM smoke](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-minilm-modal-completion.md) and bounded
[Harmonics build](https://github.com/MivernLabs/mivern-embed/blob/main/docs/forge-harmonics-modal-validation.md) have separate historical
live results. They do not validate this new graph. Its measured local results are
retained in the [machine-readable record](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-composed-minilm-result.json).

## Scope and current status

Only the isolated sample, scorer, tests and documentation change. No framework
adapter API, source admission rule, Harmonics dataset or Resonance configuration
is changed. The sixteen training rows come from the existing repository-authored
MiniLM fixture, split across two schemas. The eight benchmark rows are separately
authored and exact-text disjoint from both training roles.

Planning and artifact ownership remain with Forge. The evaluator is an ordinary
module-level function consuming the exported model and validated dataset bindings.
It reports full-corpus first-positive MRR and hit rate at one, preserving all
positives for repeated queries, with pessimistic nonpositive tie handling. It does
not infer a quality pass. Its exact-text overlap check is not broader semantic
contamination clearance.

Live publication, staging and submission have **not** been authorized for this
task. The prior USD 1 allocations are closed and are not reused. The proposed
remote acceptance is at most three CPU phases with an exact fourteen-file upload
of 91,580,736 bytes and task-scoped cleanup. Image/Volume/source identities and
fresh deadlines still require a frozen preflight before launch.

## Measured local results

The focused regression selection passed **139 tests**, with three opt-in tests
skipped, in 11.19 guarded seconds at 214,859,776 bytes peak process-tree RSS.
It covers the actual YAML, Pandas merge, field bindings, training dispatch,
evaluation, lineage, replay policy, reattachment, corruption and existing authored
Modal configuration. The evaluator's worked examples check repeated queries,
multiple positives, deduplication and ties, plus pre-inference overlap refusal and
invalid/unnormalized/nonfinite embeddings. There is no new full-suite claim.

Strict mypy passed all three new Python files in 4.23 seconds at 398,671,872 bytes
peak process-tree RSS under a 120-second/512-MiB guard. NumPy annotations were
checked; unrelated existing ML/Arrow/Pandas implementations used scoped skipped
imports. Ruff lint and formatting passed. Independent static review found no
remaining actionable issues. Its exact-initialization verification finding was
fixed before native execution: the test verifies all eleven original locked files
both before and after, without permitting downloads.

The separately enabled native CPU test passed real two-step optimization, inference
reload, all-eight-query scoring, lineage, reattachment and unchanged initialization
with network connections blocked. It took **8.55 guarded seconds**, peaking at
**1,247,870,976 bytes** process-tree RSS under 120-second/2-GiB limits. The test
also verifies the exported weight-file digest differs from initialization; that
does not establish tensor-by-tensor differences or quality improvement. One existing
Sentence Transformers import deprecation warning was reported.

The Linux amd64 image was built locally with RUN networking disabled. An initial
build from the original Python base could not fetch an uncached Torch wheel; no
dependency download succeeded. The final Dockerfile instead reuses the already-local,
private pinned CPU runtime, compares its exact dependency lock, and reinstalls
current Forge without package resolution. The prepared image is:

```text
mivern-forge-minilm-composed:prepared
sha256:d9ac2409c8c103b8c874ae35959a749ead3dcc2171f94c16512909c2b20272cb
```

This is a local image ID, **not a published registry manifest digest**. It totals
1,636,427,057 bytes, sharing the prior CPU runtime and adding 2,043,050 image bytes.
The successful build took 5.25 seconds. Build-cache and physical filesystem usage
are separate from those image-layer sizes.

That exact image ran the complete graph in a network-disabled, read-only-root Linux
container with two CPUs and a 2-GiB memory limit. The installed **59 Forge source
files and scorer matched checkout hashes**; Embed imports were blocked. Training,
publication, scoring, reattachment and unchanged initialization passed. The run
took **16.27 client wall seconds** under the 120-second watchdog. The watchdog's
memory figures measure the Docker client, not container peak memory; only the
container's configured limit is established. Existing warmup-setting deprecation
messages remain unrelated to this sample's behavior.

A fresh network-disabled container then read the artifact store through a read-only
bind mount and verified all **eleven artifacts**, matching manifests and closed
lineage, without executing operations. It took 1.85 seconds. An initial temporary
verification script confused a manifest field with a reference field; correcting
that script required no framework changes or rerun of training. This is local
cross-container persistence evidence, not a Modal Volume durability claim.

Both native runs reported eight fully evaluated queries, eight unique benchmark
documents and eight explicit positive edges, against sixteen training pairs.
Hit rate at one and MRR were both **1.0** on the tiny authored corpus. No baseline
comparison, significance claim or release decision is made.

After retaining bounded metadata, the final two temporary model/output workspaces
were removed: **549,837,687 content bytes**. Their references in the result are
historical and are no longer claimed readable. The original 87-MiB initialization,
prepared shared-layer image and small receipts remain. Earlier rehearsal output
workspaces were also removed. The CSVs use canonical LF bytes so Git text
normalization cannot invalidate staging pins; native, Linux and fresh-reader checks
were rerun after that correction. Unrelated files, older test
environments and Docker objects were not removed. No new model or dataset was
downloaded, image published, files uploaded to Modal or paid application launched.

The next requested allocation is **USD 1 total**, covering private image
publication, exact fourteen-file staging, at most three CPU phases and owned
cleanup. It remains unapproved. Limits are two CPUs/4 GiB, 300-second function,
120-second startup and 600-second setup/RPC allowance per phase, plus an immutable
future absolute deadline. These are not a provider-enforced dollar cap. The actual
Volume and namespace absence must be rechecked before staging. Remote verification
checks complete output bodies; it does not repeat scoring. Failure or uncertain
ownership must be reconciled without redispatch.
