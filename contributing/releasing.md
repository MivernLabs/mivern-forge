# Releasing Forge

Forge 0.1.0 currently installs from GitHub and has no release on PyPI yet. Follow this checklist before tagging a release, publishing to PyPI or verifying a documentation update.

## Pre-release checks

1. Start from a clean checkout on `main` and confirm CI passes on Python 3.11 and 3.12.
2. Check the version, dependencies, extras and project URLs in [`pyproject.toml`](../pyproject.toml).
3. Move user-visible entries in [`CHANGELOG.md`](../CHANGELOG.md) from `Unreleased` into the new version heading with the release date.

## Build and verify distributions

Build the wheel and source distribution outside the checkout:

```bash
uv build --no-sources --out-dir /absolute/dist
```

Check the built archives before publishing:

- Confirm the source distribution excludes `contributing/` and any local scratch files.
- Run the [distribution acceptance checks](../CONTRIBUTING.md#distribution-acceptance) against the built wheel in a separate base environment.
- Install both the wheel and the source distribution into fresh environments and verify `forge --version` and `forge --help`.

## Tag and publish

Once Forge is ready for a tagged or PyPI release, create the release tag from the verified commit, publish the inspected archives, and verify installing the published release in a clean environment.

## Documentation sync

Pushes to `main` that touch `docs/**` run [`.github/workflows/docs-dispatch.yml`](../.github/workflows/docs-dispatch.yml) and tell the `mivern-ai` repository to sync. Without `DOCS_DISPATCH_TOKEN`, the run is green but sends nothing. Check its log. Then check that the `Sync product docs` run in `mivern-ai` succeeded and that the pages at [docs.mivern.ai/forge](https://docs.mivern.ai/forge) changed.
