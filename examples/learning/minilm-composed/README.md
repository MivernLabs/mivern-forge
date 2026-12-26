# Dataset construction, MiniLM training and benchmark evaluation

This isolated framework exercise connects the existing Pandas and Sentence
Transformers adapters through one [YAML pipeline](https://github.com/MivernLabs/mivern-forge/blob/main/examples/learning/minilm-composed/pipeline.yaml). It uses sixteen
repository-authored training pairs and eight separate authored benchmark pairs.
It uses no Harmonics samples, Resonance configuration, Embed registry or experiment.
Two optimizer steps demonstrate integration, not a useful fine-tuned model or a
model-quality improvement.

The graph reads two CSVs, maps their different columns, merges sixteen pairs,
trains MiniLM, then evaluates the committed inference export against all eight
benchmark documents. The benchmark CSV is a separate branch and is never a
training input. The scorer receives the merged training data only to reject exact
text overlap before loading the model.

## What belongs in configuration

`first.csv` uses `question/paraphrase`; `second.csv` uses `prompt/answer`.
The two input bindings to `tables.concat` map those names to `query/positive`.
The original source artifacts keep their columns. This happens before concatenation,
so Pandas does not invent empty columns when the physical schemas differ.

Change CSV paths, column mappings and optimizer settings in YAML. The same
`tables.read_csv`, `tables.concat` and `trainer.train` methods handle both sources
and the configured recipe without adapter edits. An invalid role or null/non-text
value fails input validation before optimization.

[evaluate.py](https://github.com/MivernLabs/mivern-forge/blob/main/examples/learning/minilm-composed/evaluate.py) is an ordinary function plugged into the graph with
`operation: {python: ./evaluate.py:evaluate}`. It receives verified executor-local
`ModelExport` and `DatasetInput` values. It is sample evaluation policy, rather than
a second training engine or a new framework adapter. Its JSON result uses Forge's
ordinary JSON artifact contract; model, benchmark and training evidence are retained
in lineage.

The scorer allows at most 64 rows per input and 4,096 UTF-8 bytes per text. It
preserves every explicit positive for repeated queries, scores the entire unique
benchmark corpus, and reports first-positive MRR and hit rate at one. Nonpositive
documents tied with the best positive rank ahead of it. Hit rate at one is not
multi-positive recall. Coverage and metric definitions are explicit; no quality
threshold or release decision is inferred. The overlap check is strip/casefold
exact text matching across both roles, not a semantic contamination audit.

## Run locally

Run commands from the Forge package root (the directory containing
`pyproject.toml`). In an isolated environment, install
`pip install '.[sentence-transformers]'` and the appropriate CPU Torch distribution.

The [existing initialization lock](https://github.com/MivernLabs/mivern-forge/blob/main/examples/learning/minilm-smoke/model.lock.json) pins eleven
files from `sentence-transformers/all-MiniLM-L6-v2`, totaling 91,578,415 bytes.
Reuse a verified local copy by setting `adapters.trainer.config.model` to its
absolute path. Without an existing copy, this explicit preparation command is
the only download step:

```bash
python \
  examples/learning/minilm-smoke/prepare_model.py \
  --destination examples/learning/minilm-composed/model --download
```

Omit `--download` to verify an existing destination only. The helper does not
overwrite destinations. The source model card's Apache-2.0 declaration and pinned
upstream README remain with initialization. No model is downloaded by planning,
training or scoring.

From the Forge package root:

```bash
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 HF_DATASETS_OFFLINE=1 \
TOKENIZERS_PARALLELISM=false OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 \
forge run \
  examples/learning/minilm-composed/pipeline.yaml \
  --workspace examples/learning/minilm-composed/.forge \
  --run-id minilm-composed-001 \
  > examples/learning/minilm-composed/result.json
```

The result identifies `training/result` and `evaluation/result` artifacts. Local
payload paths are relative to `.forge/artifacts`; the report is the evaluation
artifact's `value.json`. Repeating the command with unchanged code, data, YAML,
workspace and run ID verifies and reattaches without another optimizer call.
A new run ID trains again; training remains non-replayable with `cache: never`.
Changed plan identities require a new run ID. Corrupt artifacts fail verification.
Because evaluation explicitly declares replay safety, local reattachment can rebuild
a corrupt report from verified inputs. A corrupt model cannot trigger retraining:
training's non-replay policy rejects that recovery.

## Validation

The [live Modal result](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-composed-minilm-modal-validation.md)
covered planning, this entire graph and fresh-worker artifact verification with
the retired serial Modal executor. Reattachment started no new apps. All three
apps stopped, and the exercise removed the task payloads and temporary registry Secret. References are historical
after that cleanup. The tiny benchmark's 1.0 hit rate/MRR is integration evidence,
not a model-quality or improvement claim.

See the [validation record](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-composed-minilm-validation.md)
for the local checks. Ordinary tests use the actual YAML,
Pandas, dataset-role validation, merge, artifact publication and lineage with an
injected training/inference boundary. They do not establish native optimization.
The historical opt-in real test required the exact existing MiniLM initialization.
Its monorepo test command is retained in the linked validation record rather than
being a prerequisite for running this package example.

The native test blocks network, runs two optimizer steps, reloads and scores the
saved model, checks lineage and changed weight-file bytes, reattaches, and verifies
unchanged initialization. A different weight-file digest alone does not prove
parameter-by-parameter changes or learning quality. No test here establishes
production capacity, live recovery, numerical checkpoint equivalence or suitability
for the developing embedding model.
