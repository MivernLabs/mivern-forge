# Validation records

These records preserve the scope, implementation and limits of completed exercises.
Recorded commands and paths describe the checkout at execution time; they are not
current installation instructions. JSON receipts retain their historical bytes.

- [Package colocation and copy-out checks](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-package-colocation.md).
- [Installed-package isolation](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-standalone-validation.md) and [its JSON receipt](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-standalone-validation.json).
- [Initial MiniLM Modal validation](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-minilm-modal-validation.md) and
  [smoke completion](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-minilm-modal-completion.md).
- [Connected MiniLM local validation](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-composed-minilm-validation.md)
  and [live Modal validation](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-composed-minilm-modal-validation.md).
- [Interruption/recovery protocol](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-recovery-validation.md) and
  [completed live exercise](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-recovery-live-validation.md).
- [Modal Volume and restart probe](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-volume-probe.md)
  and [Modal cluster probe](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-cluster-probe.md).
- [Training on two Modal nodes](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-nodes-run.md),
  [Modal Secrets in a step](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-secrets-run.md) and
  [Modal images from uv.lock](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-locked-image-run.md).
- [First GPU run with a compute profile](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-gpu-run.md),
  [training, stopping and resuming a small Qwen model](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-qwen-run.md),
  [training Qwen and publishing it to the Hub](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-qwen-publish-run.md), and
  [training an embedding model on a GPU](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-embedding-gpu-run.md).
- [Steps on rented Vast.ai machines](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-vast-live-run.md).

Tiny authored data and bounded live tests do not establish production capacity or
scientific model quality. The examples declare their own resource, storage and
dependency requirements; running a live example requires a separate authorized
allocation and the necessary provider access.
