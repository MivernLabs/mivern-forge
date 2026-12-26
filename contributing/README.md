# Maintainer documentation

These files hold specifications, release procedures, internal module notes and historical validation receipts for Forge maintainers. They stay outside `docs/` and out of the source distribution.

- [Design specifications](design/README.md) document execution guarantees, compute placement contracts, identity version 2 and persisted workspace state formats.
- [Release guide](releasing.md) covers wheel and source-distribution checks, version tagging, PyPI readiness and syncing `docs/` to `docs.mivern.ai`.
- [Learning bindings](internals/learning-operations.md) and [Fit and evaluate a custom model](internals/custom-learning-example.md) document internal learning modules still used by Mivern Embed.
- [Validation records](validation/README.md) store measured scope and immutable JSON receipts from local and live Modal exercises.

See [CONTRIBUTING.md](../CONTRIBUTING.md) for local environment setup, test commands and distribution acceptance checks.
