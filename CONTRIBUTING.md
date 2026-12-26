# Contributing to Mivern Forge

Work from this package directory. Forge's base runtime is independent of Embed,
Pandas, model libraries and provider SDKs. Keep optional integrations lazy and
preserve that boundary when adding behavior.

## Development environment

Forge supports Python 3.11 and later. Run the standalone development checks
on Python 3.11 with [uv](https://docs.astral.sh/uv/).

```bash
uv venv --python 3.11 .venv
uv pip install --exclude-newer '7 days' --python .venv/bin/python \
  -e '.[hub,modal,sentence-transformers]' pytest ruff mypy types-PyYAML pandas-stubs \
  types-protobuf markdown-it-py
source .venv/bin/activate
MODAL_CONFIG_PATH=/dev/null python -m pytest -q tests
ruff check src tests examples
ruff format --check src tests examples
mypy --strict tests
```

The install uses package releases that are at least seven days old. The `hub`
extra provides the client for tests that fetch pinned files from a loopback
Hub server. The `pandas` extra provides Pandas, PyArrow and NumPy for dataset
adapters, table artifacts and the offline MiniLM examples. The `modal` extra
provides the SDK for the per-step Modal adapter tests. Those tests use native SDK payloads,
local fixtures and fake transports. The stub packages let strict mypy check the
Pandas and Modal test code.

The `sentence-transformers` extra includes `pandas`. The MiniLM example tests
need it even though they replace training with a fake. The adapter refuses
to plan when one of its learning packages is not installed. The
real learning runtime runs only in the opt-in checks.

Leave the model, Hub and distribution opt-in variables unset for an ordinary
test run. Set `MIVERN_FORGE_LIVE_HUB=1` to enable the public Hub test. It fetches
two files at a fixed commit and caps the selection at 10 MB. To check the
copied README pipeline and local documentation links with only the base
dependencies, install Forge without extras and run
`python -m pytest -q tests/test_package_layout.py`. Embed-specific integration
tests live in the Embed repository.

The typing command above checks the standalone tests. Type-check changed
runtime modules with strict mypy in the relevant integration environment.
Optional runtime annotations require the corresponding dependencies and stubs.
Keep those integrations visible to the type checker.

## Documentation site

The [Forge documentation](https://docs.mivern.ai/forge) comes from `docs/` on
`main`. Each page needs a title and description in frontmatter and an entry in
its folder's `meta.json`. Use full site URLs for public pages and GitHub URLs
for repository files. Put a GitHub link to each quoted example file on the line
above the code fence.

Run the docs checks before handing off a change. CI runs them with the rest of
the suite.

```bash
MODAL_CONFIG_PATH=/dev/null python -m pytest -q tests/test_docs.py tests/test_docs_snippets.py tests/test_package_layout.py
```

See the [maintainer documentation](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/README.md)
for specifications, validation records and the release guide.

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
[standalone validation](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-standalone-validation.md#installed-package-validation) for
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
`contributing/validation/`: retain measured scope and original JSON receipt bytes. A bounded
fixture or smoke test does not prove production capacity or model quality.
