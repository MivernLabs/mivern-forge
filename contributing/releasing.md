# Releasing Forge

Run the [distribution acceptance checks](https://github.com/MivernLabs/mivern-forge/blob/main/CONTRIBUTING.md#distribution-acceptance) on the wheel from a clean checkout.

Forge 0.1.0 installs from GitHub. Before publishing a release tag or a PyPI release, check the version in `pyproject.toml` and verify the wheel and source distribution. After publication, verify that both artifacts install in a fresh environment.

A docs change on `main` dispatches the Forge sync to the website when `DOCS_DISPATCH_TOKEN` is configured. Check the website workflow and the resulting [Forge documentation](https://docs.mivern.ai/forge).
