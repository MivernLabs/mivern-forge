# Interrupted worker validation

This is a disposable validation fixture, not a trainer or a new framework API.
It uses ordinary Python functions through the public YAML interface. No Embed,
Pandas, Torch, model, dataset or network dependency is imported by the functions.

The [live exercise](../../../docs/validation/forge-modal-recovery-live-validation.md) completed
on 2026-11-01 UTC: cancellation, reattachment without redispatch, explicit recovery
from `7` to `8`, fresh verification and cleanup. Its temporary payloads were removed;
the saved references are historical. The allocation for that run is closed.

The [declaration](pipeline.modal.yaml.example) publishes integer `7`, then enters
a bounded waiting task. Each task is non-replay-safe and uses `cache: never`.
The waiting function commits `recovery_wait_entered 7` through the existing task
logger before waiting. The live exercise must stop the exact owned worker only
after collecting both this marker and the source's complete publication record.

`finish(7)` returns `8` in a **new** explicitly submitted recovery pipeline. Its
input is the exact source `ArtifactRef` selected from the original completion log:

```yaml
steps:
  recovered:
    operation:
      python: /opt/forge-recovery/functions.py:finish
    inputs:
      value:
        artifact:
          # Copy every field from the selected source/result reference.
          artifact_id: REPLACE_WITH_SELECTED_ARTIFACT_ID
          manifest_sha256: REPLACE_WITH_SELECTED_MANIFEST_SHA256
          kind: REPLACE_WITH_RECORDED_KIND
          contract: REPLACE_WITH_RECORDED_CONTRACT
          path: REPLACE_WITH_RECORDED_PATH
    cache: never
    replay_safe: false
```

This replaces the initial document's complete `steps` mapping. Retain the same
image and artifact-store namespace, use a new pipeline name and run ID, and freeze
the complete recovery declaration before submission. Do not select an artifact by
searching directories or by guessing which file looks newest. Planning and the
fresh verification worker must check the selected artifact's bodies and contracts.
The successful recovery result must record that artifact as its input lineage.

The [validation protocol](../../../docs/validation/forge-modal-recovery-validation.md) defines
the required ownership, reattachment, shutdown and cleanup evidence. Polling timeout,
missing receipts and a cancellation response never establish worker shutdown.

## Image preparation

First build `mivern-forge-minilm-runtime:local` using the
[smoke runtime recipe](../../learning/minilm-smoke/README.md#modal-placement).
The [Dockerfile](Dockerfile) uses that public-buildable parent, installs the current
Forge package without dependency resolution, and adds only this fixture's
`functions.py`. It acquires no model or data. The inherited image contains ML
dependencies, but this workflow does not import or use them.

From the Forge package root:

```bash
docker build --network none --pull=false --platform linux/amd64 \
  -f examples/execution/modal-recovery/Dockerfile \
  -t mivern-forge-recovery:prepared .
```

The Dockerfile-specific allowlist admits only package source, metadata and the
function file. Override `FORGE_RUNTIME_IMAGE` with an explicitly reviewed image
reference when needed. Publish the resulting image to your own registry and select
its immutable digest before live submission. This recipe does not establish that
a build or live run completed. Remove task-owned local images/cache when finished.

No paid execution or image publication is authorized by this example. Earlier
validation allocations are closed; obtain a new task allocation before proceeding.
