# Mivern Forge

## Package boundaries

- Forge owns reusable resources, artifacts, pipeline planning, local state,
  storage and execution contracts. Keep consuming applications and their models,
  retrieval policy and telemetry outside those contracts. The base install uses
  Pydantic and PyYAML.
- Forge's Python layout takes precedence over the portable-library pack's paths.
  The public facade is `src/mivern_forge/__init__.py`. Group adapters by kind under
  `src/mivern_forge/adapters/`. Expose optional dataset, ML and provider
  integrations as extras in `pyproject.toml` and import them lazily.
- Use `mivern_forge.Pipeline` and `Step` for callable authoring. Keep
  `mivern.forge/v1` declarations and registry wiring behind the YAML loader and
  compiler. Explicit Python references in YAML are trusted imports. Keep dataset and
  training adapters distinct. Compute profiles decide where a step runs.
- Use `forge plan <pipeline.yaml>` and `forge run <pipeline.yaml>` for native
  pipelines. Hosted Modal planning and execution require `--allow-modal` and
  task authorization for that exact workload.
- Preserve resource, code, plan and artifact identity. A changed plan key needs
  a new run ID. Reproduce old runs with their original pinned implementation.
  Keep historical compatibility fixtures intact. Verify artifacts before reuse
  and distinguish partial from completed outputs. Keep native checkpoint
  decoding with its integration. Match storage to the executor's persistence
  and ownership model.

## Package checks

- Work from this package directory. Follow `CONTRIBUTING.md` for its uv
  environment, Python 3.11 minimum and standalone acceptance checks. For changed
  runtime modules, run strict mypy with the relevant integration dependencies
  and stubs. Use Ruff for lint, import sorting and formatting at 100 columns.
- Keep current guides in `docs/`, runnable examples in `examples/`, standalone
  coverage in `tests/`, and original receipts in `contributing/validation/`. Installed
  wheel checks and live model or provider acceptance run by explicit opt-in.

```sh
python -m pytest -q tests/<target>
ruff check <changed-python-paths>
ruff format --check <changed-python-paths>
mypy --strict <changed-source-paths>
```

Commit completed, validated work unless requested otherwise.
