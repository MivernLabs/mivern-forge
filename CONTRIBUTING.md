# Contributing to Mivern Forge

Fork and clone the repository, make a branch, and open a pull request against `main`. For a larger change, open an issue first.

Work from the repository root. Forge's base runtime depends only on Pydantic and PyYAML. Keep optional dataset, training, Hub and provider integrations lazy and independent of consuming applications.

## Development environment

Forge supports Python 3.11 and later on macOS and Linux. Run the standalone development checks on Python 3.11 with [uv](https://docs.astral.sh/uv/):

```bash
uv venv --python 3.11 .venv
uv pip install --exclude-newer '7 days' --python .venv/bin/python \
  -e '.[hub,modal,sentence-transformers,vast]' pytest ruff mypy types-PyYAML pandas-stubs \
  types-protobuf markdown-it-py
source .venv/bin/activate
MODAL_CONFIG_PATH=/dev/null python -m pytest -q tests
ruff check src tests examples
ruff format --check src tests examples
mypy --strict tests
```

The `--exclude-newer '7 days'` flag restricts package resolution to releases at least seven days old. Each extra exercises a distinct integration test layer:

- `hub` tests pinned fetches and publishing against a local loopback Hub server.
- `pandas` provides Pandas, PyArrow and NumPy for dataset adapters, sharded table artifacts and offline MiniLM examples.
- `sentence-transformers` includes `pandas`. Offline MiniLM tests need it installed so planning passes, even when training is replaced by a stand-in.
- `modal` tests per-step Modal placement against native SDK payloads, local fixtures and fake transports. Always set `MODAL_CONFIG_PATH=/dev/null` during tests.
- `vast` provides `boto3`, which tests file storage in Cloudflare R2 against a local loopback server.

CI also installs `pytest-xdist` and the pinned example dependencies. The command below adds the datatrove, Ray Data, TRL and Trackio dependencies to the local test environment.

```bash
uv pip install --exclude-newer '7 days' --python .venv/bin/python \
  'datatrove==0.11.0' 'orjson==3.13.0' 'regex==2026.12.10' 'tokenizers==0.23.3' \
  'ray[data]==2.61.0' 'trl==1.20.0' 'peft==0.22.0' 'trackio==0.46.0'
```

Ray leaves session folders with logs in `/tmp/ray` after each run of the Ray Data tests.

Leave opt-in model, Hub and distribution environment variables unset for ordinary test runs. Set `MIVERN_FORGE_LIVE_HUB=1` to run the live public Hub test, which fetches two files at a fixed commit within a 10 MB cap. To verify that the README pipeline and local doc links run with base dependencies only, install Forge without extras and run `python -m pytest -q tests/test_package_layout.py`.

Type-check any modified runtime modules with `mypy --strict` in an environment that has the matching optional dependencies and type stubs installed.

## Documentation site

The public [Forge documentation](https://docs.mivern.ai/forge) syncs from `docs/` on `main`. Each public page needs `title` and `description` YAML frontmatter, no `#` H1 heading, and an entry in its folder's `meta.json`. Use full `https://docs.mivern.ai/forge/...` URLs between public pages and `https://github.com/MivernLabs/mivern-forge/blob/main/...` URLs for repository files. Place a GitHub link to any quoted example file on the line directly above its code fence.

Run the documentation checks before handing off a change:

```bash
MODAL_CONFIG_PATH=/dev/null python -m pytest -q tests/test_docs.py tests/test_docs_snippets.py tests/test_package_layout.py
```

See the [maintainer documentation](contributing/README.md) for architecture specifications, validation records and the release checklist.

## Distribution acceptance

Build the wheel and source distribution outside the repository checkout:

```bash
uv build --no-sources --out-dir /absolute/dist
```

Install the built wheel into a separate virtual environment outside the checkout, without editable sources or system site packages, and run the base wheel checks:

```bash
MIVERN_FORGE_BASE_PYTHON=/absolute/base-env/bin/python \
MODAL_CONFIG_PATH=/dev/null python -m pytest -q tests/test_distribution.py
```

The base environment must contain only Forge and its base dependencies. The test suite blocks optional and application imports, disables network sockets, exercises Python and YAML runs, verifies reuse, and rejects tampered artifacts.

Real MiniLM wheel acceptance is opt-in through `MIVERN_FORGE_LEARNING_PYTHON` and `MIVERN_FORGE_MINILM_MODEL`. See [standalone validation](contributing/validation/forge-standalone-validation.md#installed-package-validation) for preparation steps and bounds.

## Change boundaries

Keep changes focused and add regression tests for integrity, identity or recovery fixes. Preserve resource, code, plan and artifact identity checks, and never refresh historical fixtures to hide a regression. Verify outputs before reuse, keep native checkpoint decoding in its integration, and match worker and storage contracts to the placement's persistence and ownership guarantees.

Keep current user docs in `docs/`, runnable examples in `examples/`, standalone tests in `tests/`, and maintainer specs and validation receipts in `contributing/`. Preserve original JSON receipt bytes under `contributing/validation/`. A bounded fixture or smoke test does not establish production capacity or model quality.
