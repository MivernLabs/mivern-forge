# Standalone package colocation

On 2026-11-01, Forge's current guides, standalone examples and framework validation
records moved under the package directory. Application-owned Harmonics, Resonance
and Embed integration material stayed with the application. This is a file-layout
and documentation change, with no runtime framework API or persisted-schema change.

## Checks performed

- A copy of only the package subtree built a source distribution and wheel offline,
  outside the monorepo. The source distribution contains the README, contributor
  guide, source, documentation, examples and package-owned acceptance tests.
- The wheel installed noneditably into a fresh external base-only environment:
  Forge, Pydantic, PyYAML and their four supporting distributions. No Embed, Pandas,
  Torch or Modal dependency was installed.
- The installed-wheel acceptance exercised complete Python and YAML execution,
  CLI entry points, verified outputs, completed-run reattachment, corrupt-output
  rejection and denied Modal launch without authority. The real-training acceptance
  remained disabled.
- A separate copy-out test ran the README's exact Python and YAML code with Embed,
  optional ML/provider imports and socket connections blocked. Planning created no
  controller workspace. Package-local Markdown links stayed inside the copied tree.
- The initial affected-example selection passed 77 tests with five opt-in skips.
  The installed-wheel, boundary and integration selection passed 33 tests with one
  native-training skip. These selections overlap; their counts are not additive.
  Both ran under 120-second/512-MiB guards, peaking below 227 MB process-tree RSS.
  After import-order cleanup, the affected scorer/inference and package checks
  passed 37 tests with one native-training skip.
- Package-owned tests passed the existing repository-scoped strict mypy check
  targeting Python 3.12. The new copy-out test also passed strict checking without
  repository configuration. Checking both tests without that configuration requires
  the `types-PyYAML` prerequisite listed in CONTRIBUTING; it was absent from the
  development environment and offline cache, so that standalone typing run was not
  completed. A Python 3.11 target attempt stopped at an installed NumPy stub's
  newer syntax. All package Python files separately passed Python 3.11 grammar
  validation, and Ruff targets Python 3.11.
- Ruff lint and formatting passed for package source, examples and tests. Three
  moved example files needed import ordering under package-local discovery; their
  non-import ASTs are unchanged. No training or inference behavior was altered.
- All eight moved historical JSON receipts remained byte-identical. Dataset files,
  YAML declarations, model pins and dependency locks were preserved. Historical
  Markdown links were repaired without claiming the old commands ran again.
- Independent static review checked ownership, source preservation, package paths,
  Docker contexts and documentation. Stale evidence links and a base-environment
  contributor typing command were corrected.

Docker recipes now take the package checkout as their build context, and composed
examples use an explicitly buildable smoke-runtime parent. These revised recipes
received static checks, not new image builds or live executions. No model/data
acquisition, Docker build, provider launch or publication occurred in this task.

This establishes the tested package layout and entry points. It does not publish a
PyPI release, choose a source-code license, or establish production capacity or
scientific model quality.
