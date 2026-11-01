# MiniLM fine-tuning smoke test

This is a separate integration exercise: 16 authored everyday paraphrase pairs,
two CPU optimizer steps, and a new inference export. It uses no Embed registry,
Harmonics data, Resonance configuration, existing experiment or developing model.
It measures whether the pipeline trains and publishes a usable model, not model
quality. It has no benchmark or release gate.

The workflow is entirely in [pipeline.yaml](pipeline.yaml):

```text
data/train.csv → tables.read_csv → trainer.train → verified model artifact
```

The dataset binding maps `question` to the trainer's `query` role and `paraphrase`
to `positive`. The existing Sentence Transformers adapter owns dataset conversion,
the multiple-negatives ranking loss, optimization and safetensors export. There
is no sample-specific trainer. Change the recipe in YAML to change training inputs.

## Local run

From the Forge package root (the directory containing `pyproject.toml`), create
an environment and install `pip install '.[sentence-transformers]'`. Install the
appropriate CPU Torch distribution for your platform before running this example.
Use an isolated environment rather than upgrading an existing project environment.

First prepare this sample's initialization. Training accepts an ordinary local
model directory, not a Hugging Face model name that downloads implicitly:

```bash
python \
  examples/learning/minilm-smoke/prepare_model.py --download
```

This explicitly permits a public download even though `uv --offline` prevents
dependency resolution from using the network. The helper fetches only the 11 files
in [model.lock.json](model.lock.json), totaling 91,578,415 bytes (87.3 MiB), into
this sample's ignored `model/`. It checks each size and SHA-256. Initialization is
[`sentence-transformers/all-MiniLM-L6-v2`](https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2/tree/1110a243fdf4706b3f48f1d95db1a4f5529b4d41),
revision `1110a243fdf4706b3f48f1d95db1a4f5529b4d41`, whose model card declares
Apache-2.0. The downloaded upstream README is retained. No pickle weights,
repository Python, ONNX or TensorFlow variants are acquired.

Without `--download`, the helper only verifies an existing directory. It never
overwrites one. A failed download retains its partial destination; inspect and
remove that sample-owned directory explicitly before trying again. Its 120-second
deadline is cooperative, with at most a 20-second timeout per blocking network
operation. No provider resources are created.

Run the YAML with an isolated workspace and stable run ID:

```bash
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 HF_DATASETS_OFFLINE=1 \
TOKENIZERS_PARALLELISM=false OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 \
forge run \
  examples/learning/minilm-smoke/pipeline.yaml \
  --workspace examples/learning/minilm-smoke/.forge --run-id minilm-smoke-001 \
  > examples/learning/minilm-smoke/result.json
```

The JSON result identifies the committed `training/result` model artifact.
Its path is relative to the workspace's artifact store. The original initialization
is unchanged. Keep about 512 MiB of free disk for this small exercise; training also
needs substantially more RAM than reading the CSV. See measured validation below.
Downloads and generated outputs are ignored by Git.

Re-running the same command reattaches to that run and verifies its artifacts.
Training is non-replayable with `cache: never`: a different run ID starts a new
training task. Changed code, configuration or data requires a new run ID. This is
not automatic restoration of optimizer state from a checkpoint.

## Modal placement

[pipeline.modal.yaml.example](pipeline.modal.yaml.example) retains the training graph
and adds an image-owned inference check after publication, with separate CPU placement.
Copy it to `pipeline.modal.yaml` and replace its
deliberate placeholders with reviewed values:

1. An existing Volume v1 name and exact ID, with this sample's `data/train.csv`
   and verified `model/` staged under `/resources/minilm-smoke` on that Volume.
   Do not upload its local `.forge` workspace or mount SQLite on the Volume.
2. A digest-pinned Linux amd64 image containing the matching Forge source,
   CPU dependencies and `/opt/forge-smoke/inference.py`. The
   [Dockerfile](modal/Dockerfile) and separate hashed CPU dependency lock build it
   without Embed or the developing model. For private images, set
   `executor.profile.registry_secret` to an existing Modal Secret name; never put
   registry credentials in YAML. Record the published registry manifest digest.
3. A future absolute UTC deadline and an explicitly agreed compute/storage
   allocation. The template uses two CPUs, 4 GiB RAM, 300-second execution and
   120-second startup limits **per phase**. The separate 600-second setup/RPC
   allowance accommodates cold image pulls and publication; it does not extend
   the absolute deadline or function runtime. Planning, execution and verification
   can each start a separate application. These limits are not a billing cap.

Build the Linux amd64 runtime from the Forge package root:

```bash
docker build --platform linux/amd64 \
  -f examples/learning/minilm-smoke/modal/Dockerfile \
  -t mivern-forge-minilm-runtime:local .
```

This first build downloads the pinned public Python base and hashed CPU packages;
it does not download a model or dataset. Allow adequate disk space for the ML
runtime. The build context contains only package source, metadata, the dependency
lock and the inference helper. The local tag also supplies the parent runtime for
the composed and recovery examples. Publish the reviewed result to your own
registry and use its immutable digest in the Modal declaration.

Resources, artifacts and receipts use sample-specific paths. The worker reads the
model directly from the mounted resource tree; the laptop never treats a Modal
Volume path as locally readable. After staging and allocation review, launch is:

```bash
forge run \
  examples/learning/minilm-smoke/pipeline.modal.yaml \
  --workspace examples/learning/minilm-smoke/.forge-modal \
  --run-id minilm-modal-001 --allow-modal
```

The template cannot run unchanged and grants no launch permission. `--allow-modal`
is required for hosted work. Keep the exact YAML, deadline, run ID and controller
workspace for reattachment. A polling timeout is not proof that work stopped.
Remote results are references, not locally accessible model directories. See
[Modal configuration](../../../docs/forge-modal-configuration.md) for lifecycle,
ownership and recovery limits.

## Validation

The ordinary tests run the real YAML, CSV/Arrow conversion, role binding,
publication, lineage checks, reattachment and corrupt-artifact refusal, with the
ML boundary injected. Those tests do not establish that MiniLM optimization works.
The scoped preparation, sample, trainer and Modal-configuration regression run
passed 90 tests, with two opt-in ML tests skipped. Strict scoped typing and Ruff
checks passed for the three new Python files.

The historical opt-in integration test required the exact pinned pretrained model.
It denied network connections, ran the two optimizer steps on CPU, reloaded the
committed export, and checked finite normalized 384-dimensional embeddings, changed
learned weights, reattachment and unchanged initialization. The test receipts below
record that monorepo validation; they are not an additional command needed to run
this example.

The Linux CPU image also passed training, publication, inference and reattachment
with networking disabled. On 2026-10-30 the real Modal YAML/CLI path passed remote
planning, two CPU optimizer steps, model publication, finite normalized
384-dimensional inference and fresh-worker artifact verification. Reattachment
without launch permission returned identical references and started no new apps.
All owned apps were confirmed stopped with zero tasks; sample Volume payloads and
the temporary registry Secret were removed. The references are historical after
that cleanup. See the
[completion record](../../../docs/validation/forge-minilm-modal-completion.md) for exact
identities, fixes, allocation and qualifications, and the
[initial record](../../../docs/validation/forge-minilm-modal-validation.md) for earlier
failures. The image-owned helper uses the existing YAML Python-function interface.

On 2026-10-29 the real pinned MiniLM test passed locally with network connections
blocked: two optimizer steps, inference reload, changed learned weights, verified
lineage, unchanged initialization and same-run reattachment. The guarded command
took 8.35 seconds, peaked at 1,099,022,336 bytes of process-tree RSS (1.02 GiB),
and used at most 366,409,196 bytes (349.4 MiB) across the prepared model and test
workspace. Limits were 120 seconds, 2 GiB RAM and 512 MiB disk. These are laptop
smoke measurements, not Modal capacity or quality evidence.
