# Running a YAML pipeline on Modal

The built-in Modal executor takes placement from the pipeline YAML. You do not
need to write a controller factory or worker entrypoint. Forge supplies the fixed
entrypoint and uses its existing invocation journal, runner and artifact store.
This path has offline integration coverage and a completed
[bounded MiniLM live validation](validation/forge-minilm-modal-completion.md): remote planning,
two CPU training steps, inference and fresh-worker artifact verification. This
does not establish production capacity, GPU placement or live checkpoint recovery.

A separate [bounded Harmonics dataset run](https://github.com/MivernLabs/mivern-embed/blob/main/docs/forge-harmonics-modal-validation.md)
also completed source planning, native merge, report validation and fresh-worker
artifact verification on an existing Volume. Its real historical samples remain
excluded from training; the run validates framework integration, not data admission.

The [connected MiniLM workflow](validation/forge-composed-minilm-modal-validation.md) also
passed the complete YAML path: map and merge two dataset schemas, fine-tune through
the existing training adapter, evaluate a separate benchmark, and verify all
artifacts from a fresh worker. This is a bounded authored integration fixture,
with no model-quality claim or change to the developing model.

The [MiniLM smoke example](../examples/learning/minilm-smoke/README.md) supplies a
small separate dataset, pinned pretrained initialization, a local YAML and a Modal
placement template for a two-step training exercise. Image preparation, resource
staging and an approved live allocation remain explicit prerequisites.

## Complete pipeline declaration

This example reads two CSVs already staged on an existing Volume and concatenates
them. Replace the image digest, Volume name/ID, environment and deadline with your
reviewed values. The illustrative deadline must still be in the future at launch.

```yaml
apiVersion: mivern.forge/v1
kind: Pipeline
name: merged-dataset
executor:
  type: modal
  deadline: "2026-10-30T18:00:00Z"
  profile:
    image: ghcr.io/your-org/forge-runtime@sha256:0000000000000000000000000000000000000000000000000000000000000000
    volume:
      name: your-existing-dataset-volume
      id: vo-your-existing-volume-id
      environment: main
      version: 1
      mount_path: /workspace
    paths:
      resources: /workspace/resources
      artifacts: /workspace/artifacts
      receipts: /workspace/receipts
      base_dir: /workspace/resources/merge-example
    resources:
      cpu: 2.0
      memory_mb: 4096
      timeout_seconds: 300
      startup_timeout_seconds: 120
      rpc_timeout_seconds: 30.0
adapters:
  tables:
    type: pandas
steps:
  left:
    operation: tables.read_csv
    inputs: {path: left.csv}
  right:
    operation: tables.read_csv
    inputs: {path: right.csv}
  merged:
    operation: tables.concat
    inputs:
      left: step://left/result
      right: step://right/result
```

Install `mivern-forge[modal]` on the submitting machine. The selected Linux amd64
image must already contain Python, pip, the matching Forge implementation and the
operation dependencies, such as `mivern-forge[pandas]` here. Image publication and
resource staging are explicit preparation outside this command. Forge does not
upload laptop sources/data, install application dependencies remotely, create a
Volume or mount that Volume on the laptop.

For a private image, set `executor.profile.registry_secret` to the name of an
existing Modal Secret in the Volume's environment. That Secret supplies
`REGISTRY_USERNAME` and `REGISTRY_PASSWORD` to Modal's registry pull. YAML accepts
only the bounded Secret name, never a credential mapping or token. Secret lookup
and image composition remain behind launch admission; the default public-image
path is unchanged. Image contents can include private application code, so do not
make an image public merely to avoid configuring registry authentication.

```bash
forge run pipeline.yaml --workspace .forge --allow-modal
```

`--allow-modal` is fresh caller authorization for this exact document, profile,
logical run and absolute deadline. YAML, credentials and deserialized records do
not grant launch authority. Remote `forge plan` needs the same flag when it launches
a planning worker. Authority applies to one API call and is never serialized into
an exported document. There is no environment enable flag.

Agree the allocation before launching. The host protocol can start up to three
separate applications: planning, execution and verification. The selected limits
apply to each. Include provider setup and retained storage in the allocation.
The SDK setup allowance also covers image lookup, registry pulling and image
publication before a worker is submitted. It differs from the function's
`startup_timeout_seconds`. The MiniLM image template uses 600 seconds for this
bounded setup/RPC allowance; its CPU, memory and 300-second function limit are
unchanged. The original absolute invocation deadline still applies. A failed
startup records the SDK's exact retained app ID when available, enabling owned
cleanup; a missing ID remains unknown and is never replaced through discovery.

Leave sufficient startup/execution headroom for later phases: Forge will not
extend the deadline or silently shrink the admitted configuration. These limits
are not a price estimator or automatic billing cap.

## Code, resources and storage

The execution phase hosts the whole graph in one CPU allocation; per-step CPU/GPU
placement is not implemented. Known CSV, Parquet and model paths must resolve
beneath `paths.resources`; `base_dir` selects their declaring directory. Built-in
Sentence Transformers execution requires `device: cpu`. Resource, artifact and
receipt roots must be disjoint beneath the mount.

Compilation, resource binding and artifact reads happen inside the worker after
reload. SQLite, locks and scratch stay private to the worker or local controller;
the controller workspace cannot lie under the configured mount. Artifacts,
checkpoints and control records share the executor's guarded mounted persistence.

Custom functions, factories and registry code must already exist in the fixed
image. Declare exact YAML-selected references explicitly, for example:

```yaml
# Additional fields beneath executor.profile:
python_references:
  - my_application.transforms:deduplicate
code_dependencies: []
```

Installed module references are preferred. Explicit `.py` references and helper
files must be absolute image paths outside the Volume mount and appear in the
corresponding allowlists. They must be ordinary, unredirected files at most 1 MiB
each. Preparation, resolvers and nested bindings use the same pre-import checks.
There is no module-prefix discovery or implicit source upload.

The selected image and application code are trusted execution, not a sandbox.
Forge checks known adapter fields; it cannot infer every arbitrary custom string
parameter's meaning. Image/code identities bind declared execution; they are not
independent runtime image attestation. Function configuration carries bounded,
nonsecret profile JSON. That JSON does not authorize laptop network activity.

## Reattachment and completion

The worker recognizes the SDK's mount alias only when it resolves to the exact
configured Volume's canonical physical root. Resource, output and receipt roots
must retain their exact relative placement beneath it; redirects within the same
Volume are rejected too. These checks run after reload and before control-record
access. YAML and accepted-plan identity retain the declared logical paths.

Model consumers must release mounted files and memory maps before returning:
Volume v1 reload refuses open files. The image-owned MiniLM inference example uses
its pinned Transformers loader's `disable_mmap=True` option, keeping the small
model's weights in memory. Training already stages initialization privately. This
is not permission to skip reloads or ignore a persistence error.

Retain the original YAML, absolute deadline, run ID and local workspace. Re-running
reattaches to deterministic phase invocations; a dispatch claim never permits
resubmission. Completed runs can return their recorded, previously verified
references without `--allow-modal`. An unstarted phase needs fresh launch authority.
Unknown execution remains unresolved; the flag does not authorize replacement.
`forge plan` reports the owned logical run ID; passing it to `forge run --run-id`
reuses that accepted planning invocation.

Bounded observation, cancellation, stopping and collection can control exact owned
resources after expiry. They cannot start another app. Advanced recovery can use
the existing controller API through `open_profiled_executor`; no automatic resume
from discarded worker SQLite is supplied. See [invocation ownership](forge-invocations.md).
The [interruption/recovery protocol](validation/forge-modal-recovery-validation.md) and
[completed live exercise](validation/forge-modal-recovery-live-validation.md) cover these
controls with a disposable non-ML job, distinguishing offline process loss from
live explicit cancellation and selected-artifact recovery.

Polling is bounded. A polling-window timeout does not prove work stopped; retain
the workspace and reattach. Cancellation is also a request until the owned app is
STOPPED with zero tasks. Successful delivery requires both validated artifact
publication/verification and separate shutdown evidence.

Results are remote references: `.path` and `.value` cannot be opened on the laptop.
A later worker consumer verifies bodies again. Reading an old verification receipt
does not perform a fresh body verification. Modal SDK 1.5.5 may commit mounted writes
during teardown independently of Forge's uncertainty latch; visible orphan bytes
are not success. Recovery requires selected references, producer quiescence and
fresh verification. See [the provider boundary](forge-modal.md).

## Validation recorded on 2026-10-29

The scoped Forge and legacy integration run passed 1,010 tests, with two opt-in
tests skipped. This includes actual SDK composition without hydration, real local
journals/controllers with a mounted-state fake, separate shutdown evidence,
reattachment without duplicate submission, foreign-resource rejection and expired
launch authority retaining scoped cleanup. Strict scoped mypy passed 64 source/test
files; Ruff and Python 3.11 grammar checks passed.

An offline-built wheel loaded this complete YAML declaration outside the checkout,
matched framework identity across installations and rejected launch without the
flag while SDK, data/ML, Embed and network access were blocked. Repository-wide
collection exceeded the unchanged 512 MiB guard and is not a completed full-suite
result. No live calls, provider image builds, downloads or compute jobs ran.
