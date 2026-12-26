# MiniLM Modal smoke completion

Recorded 2026-10-30. The public Forge YAML/CLI path completed remote planning,
dataset preparation, two MiniLM optimizer steps, model publication, inference and
fresh-worker artifact verification. This was a separate authored smoke sample;
the developing Embed model, data and experiment directories were untouched.

The [machine-readable record](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-minilm-modal-completion.json) includes exact
invocation, app, image, source, artifact and cleanup evidence. The
[initial attempt record](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-minilm-modal-validation.md) remains historical.

## Executed workflow

The [sample](https://github.com/MivernLabs/mivern-forge/blob/main/examples/learning/minilm-smoke/README.md) used 16 authored pairs,
batch size four, seed 42 and two CPU optimizer steps from pinned
`sentence-transformers/all-MiniLM-L6-v2` initialization. Eleven initialization
files and the CSV were checked against the staged bytes before training.

The final immutable private image was:

```text
ghcr.io/mivernlabs/forge-minilm-smoke@sha256:e39180920d59fd2d7971b1c01ce641c8d4a2942a0f5f965ad29edb53dc02e6e8
```

Its 60-file Forge source inventory matched the client. The final run was
`run-13cd337c3f10092ddfa9b40c`, with plan key
`5f58681890d1cffbe9d42e86e95a13010e1d679abdc11865c42ac68250afed6e`.

| Phase | Exact owned app | Outcome |
| --- | --- | --- |
| Plan | `ap-lPsdRuFRpvcLurIGPuAnMl` | Succeeded; STOPPED, zero tasks |
| Execute | `ap-jFnAC0sNFR980R97kaot5A` | Succeeded; STOPPED, zero tasks |
| Fresh verification | `ap-mqifVCZQKfh7prewRlOjMU` | Succeeded; STOPPED, zero tasks |

Planning took 48.81 seconds; execution plus fresh verification took 69.46 seconds
of client wall time. Each phase used two CPUs, 4 GiB memory, a 300-second function
limit and 120-second startup limit. A fresh 600-second setup/RPC allowance covered
cold registry image setup; the original absolute deadline of each new invocation
was never extended.

Inference reloaded the published model and produced two finite, normalized
384-dimensional embeddings. Norms were approximately 0.9999999999 and
1.0000000264. The serialized trained weight-file SHA differed from initialization;
that comparison does not establish tensor-by-tensor differences or model quality.
The separate verification worker checked complete output bodies, contracts,
producer identities and lineage. A later command without `--allow-modal` returned
identical references with no new phase invocations or apps. That reattachment
reads recorded evidence; it is not another artifact-body verification.

## Fixes established by the attempts

1. Modal Volume v1 exposed `/workspace` as a symlink to the exact owned
   `/__modal/volumes/<volume-id>` root. Forge now admits that root mapping explicitly
   after Volume identity verification, while retaining logical document identity
   and rejecting redirected descendants. Default local canonical-path checks
   remain strict. A real-filesystem aliased mounted lifecycle failed before the
   fix and passed afterward.
2. The first namespace-corrected execution trained and published its model, but a
   surviving safetensors memory map prevented Volume reload after inference.
   The sample consumer now uses the pinned Transformers `disable_mmap=True`
   option. A native Linux CPU reproducer deliberately retained model objects:
   the old helper left one model mapping; the corrected helper left zero and
   returned the same finite normalized embedding shape. The failed invocation
   was explicitly cancelled after exact app quiescence; it was not rerun.
3. A separate cold image startup exceeded its 180-second allowance before the
   SDK app context yielded. Startup failures now persist the SDK's public retained
   app ID when available, through the existing owned callback. No discovery or
   redispatch was added; missing IDs remain unknown. The historical timed-out
   journal was not rewritten. Its exact setup app and builder were manually
   reconciled to STOPPED/zero tasks before the final fresh run.

There were seven additional apps during this continuation, including the
read-only namespace diagnostic and failed attempts, and nine across the complete
smoke task including the two initial apps. These were explicitly bounded debugging
attempts, not automatic retries. SDK teardown/background commits can expose orphan
files; visibility alone never substitutes for accepted artifact evidence.

## Verification and cleanup

The final Forge and legacy pipeline regression selection passed **1,064 tests**,
with two opt-in tests skipped and two existing SDK deprecation warnings. It took
29.49 guarded seconds and peaked at 266,551,296 bytes of process-tree RSS under
the unchanged 120-second/512-MiB guard. Scoped strict mypy passed across all 13
changed Python files, and Ruff lint/format checks passed. An earlier unscoped SDK
mypy attempt exceeded the 512-MiB guard without diagnostics; the existing scoped
strict configuration subsequently passed. Independent reviews found no remaining
actionable issues in the namespace, inference-loading and startup ownership fixes.

Only bounded manifests, logs, receipts and the inference report were collected
locally. Final cleanup first reconfirmed exact STOPPED/zero-task evidence, then
removed **274,871,362 bytes** from the task's explicit sample Volume prefixes and
deleted the temporary registry Secret. Existing Volume datasets were untouched.
The private immutable images remain executed-code evidence. Published artifact
references in the JSON are historical: their sample payloads were intentionally
removed and are no longer claimed readable.

The original **USD 1 total task allocation** covered the initial attempts and this
continuation. Account billed totals moved from USD 58.53 to USD 58.54; the final
metered account total was USD 93.44679852. These are delayed account-wide readings,
not a settled attributable task cost or proof of a provider-enforced dollar cap.
No remaining credit entitlement was assumed and no further work is authorized by
an estimated balance.

This establishes the bounded CPU/Volume v1 workflow. It does not establish model
quality, production dataset capacity, GPU or mixed placement, distributed fencing,
or live checkpoint recovery. See [Modal configuration](https://github.com/MivernLabs/mivern-forge/blob/e045bfe14d7f65c853578399c4bb771e919169a9/docs/forge-modal-configuration.md)
for the supported interface and limits.
