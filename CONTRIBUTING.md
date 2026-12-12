# Contributing to Mivern Forge

Work from this package directory. Forge's base runtime is independent of Embed,
Pandas, model libraries and provider SDKs. Keep optional integrations lazy and
preserve that boundary when adding behavior.

## Development environment

Use Python 3.11 or later and [uv](https://docs.astral.sh/uv/):

```bash
uv venv .venv
uv pip install --python .venv/bin/python -e . pytest ruff mypy types-PyYAML
source .venv/bin/activate
python -m pytest -q tests
ruff check src tests examples
ruff format --check src tests examples
mypy --strict tests
```

These install commands may access the package index. Install optional extras only
for the integrations you are working on. Do not acquire a model or launch a paid
provider job as part of an ordinary test run. The package tests exercise a copied
checkout's README pipeline, local documentation links and standalone declarations.
Embed-specific integration tests remain in the application repository. Most
Forge unit tests also still live in Embed as `tests/test_forge_*.py` and run
there against this submodule. [Issue #1](https://github.com/MivernLabs/mivern-forge/issues/1)
tracks moving them here.

The typing command above checks the package-owned acceptance tests. Type-check
changed runtime modules with strict mypy in the relevant integration environment;
optional runtime annotations need their dependencies and available stubs. The base
development install is not a complete typing environment for every ML/provider
module. Do not suppress whole integrations merely to make an incomplete environment
appear clean.

## Distribution acceptance

Build from this directory, with outputs outside the checkout:

```bash
uv build --no-sources --out-dir /absolute/dist
```

Install the resulting wheel into a separate environment, without editable sources
or system site packages. To enable the base installed-wheel checks:

```bash
MIVERN_FORGE_BASE_PYTHON=/absolute/base-env/bin/python \
python -m pytest -q tests/test_distribution.py
```

The selected base environment must contain only Forge and its base dependencies.
It must live outside the source checkout. The tests block Embed imports and socket
connections, exercise Python and YAML, verify completed-run reuse and reject corrupt
outputs. They do not create environments or install dependencies.

Real MiniLM acceptance is separately opt-in through
`MIVERN_FORGE_LEARNING_PYTHON` and `MIVERN_FORGE_MINILM_MODEL`. See
[standalone validation](docs/forge-standalone.md#installed-package-validation) for
preparation and resource bounds. The normal package test command skips these
external-environment checks when their variables are absent.

## Change boundaries

Keep changes focused and add behavioral regressions for integrity or recovery
fixes. Preserve strict resource, code, plan and artifact identity checks; do not
refresh historical fixtures to make a changed implementation accept an old run.
Validate outputs before reuse and keep native training-state decoding in its
integration. Executor-owned storage must respect the executor's actual persistence
and ownership guarantees.

Current user guides belong in `docs/`, complete runnable examples in `examples/`,
and standalone tests in `tests/`. Historical validation records belong in
`docs/validation/`: retain measured scope and original JSON receipt bytes. A bounded
fixture or smoke test does not prove production capacity or model quality.
