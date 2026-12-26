# MiniLM fine-tuning smoke test

This is a separate integration exercise: 16 authored everyday paraphrase pairs,
two CPU optimizer steps, and a new inference export. It uses no Embed registry,
Harmonics data, Resonance configuration, existing experiment or developing model.
It measures whether the pipeline trains and publishes a usable model, not model
quality. It has no benchmark or release gate.

The workflow is entirely in [pipeline.yaml](https://github.com/MivernLabs/mivern-forge/blob/main/examples/learning/minilm-smoke/pipeline.yaml):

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
in [model.lock.json](https://github.com/MivernLabs/mivern-forge/blob/main/examples/learning/minilm-smoke/model.lock.json), totaling 91,578,415 bytes (87.3 MiB), into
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

## Validation

The ordinary tests run the real YAML, CSV/Arrow conversion, role binding,
publication, lineage checks, reattachment and corrupt-artifact refusal, with the
ML boundary injected. Those tests do not establish that MiniLM optimization works.
The historical preparation, sample, trainer and serial Modal regression run
passed 90 tests, with two opt-in ML tests skipped. Strict scoped typing and Ruff
checks passed for the three new Python files.

The historical opt-in integration test required the exact pinned pretrained model.
It denied network connections, ran the two optimizer steps on CPU, reloaded the
committed export, and checked finite normalized 384-dimensional embeddings, changed
learned weights, reattachment and unchanged initialization. The test receipts below
record that monorepo validation; they are not an additional command needed to run
this example.

The Linux CPU image also passed training, publication, inference and reattachment
with networking disabled. The retired serial Modal executor passed remote
planning, two CPU optimizer steps, model publication, finite normalized
384-dimensional inference and fresh-worker artifact verification. Reattachment
without launch permission returned identical references and started no new apps.
All owned apps were confirmed stopped with zero tasks; sample Volume payloads and
the temporary registry Secret were removed. The references are historical after
that cleanup. See the
[completion record](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-minilm-modal-completion.md) for exact
identities, fixes, allocation and qualifications, and the
[initial record](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-minilm-modal-validation.md) for earlier
failures.

The pinned MiniLM test passed locally with network connections
blocked: two optimizer steps, inference reload, changed learned weights, verified
lineage, unchanged initialization and same-run reattachment. The guarded command
took 8.35 seconds, peaked at 1,099,022,336 bytes of process-tree RSS (1.02 GiB),
and used at most 366,409,196 bytes (349.4 MiB) across the prepared model and test
workspace. Limits were 120 seconds, 2 GiB RAM and 512 MiB disk. These are laptop
smoke measurements, not Modal capacity or quality evidence.
