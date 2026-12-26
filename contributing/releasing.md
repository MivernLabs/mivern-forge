# Releasing Forge

Forge 0.1.0 installs from GitHub and has no release on PyPI yet. A version tag starts the [release workflow](../.github/workflows/release.yml). It builds the package, installs it on Linux with Python 3.11 to 3.14 and on macOS with 3.11 and 3.14, and waits for the maintainer's approval before the upload.

## Set up PyPI once

PyPI accepts the workflow through [trusted publishing](https://docs.pypi.org/trusted-publishers/), so no PyPI token exists in the repository.

1. Sign in to PyPI and open [Publishing](https://pypi.org/manage/account/publishing/).
2. Add a pending publisher for GitHub with the project name `mivern-forge`, the owner `MivernLabs`, the repository `mivern-forge`, the workflow `release.yml` and the environment `pypi`.

A pending publisher [does not reserve the name](https://docs.pypi.org/trusted-publishers/creating-a-project-through-oidc/). The first upload does.

The GitHub environment `pypi` has to exist with the maintainer as required reviewer, and has to accept only tags that start with `v`. Turn off the bypass for administrators. GitHub creates a missing environment without any protection.

## Prepare a version

1. Set the version in [`pyproject.toml`](../pyproject.toml), and check the dependencies, extras and URLs.
2. Move the entries of [`CHANGELOG.md`](../CHANGELOG.md) from `Unreleased` to a heading such as `## [0.1.0] - 2026-01-31`. The workflow refuses a tag without that heading.
3. Update the version and the install commands in `README.md`, `SECURITY.md` and `docs/`.
4. Merge the pull request, and wait until the checks on `main` have passed.

A pull request that touches the package metadata, the README or the workflow already builds and installs the package. To try it on your own machine, follow the [distribution acceptance checks](../CONTRIBUTING.md#distribution-acceptance).

## Publish

1. Push the tag from the checked commit on `main`:

   ```bash
   git tag v0.1.0 <commit>
   git push origin v0.1.0
   ```

   The workflow refuses a commit whose checks on `main` have not passed.

2. Open the run of the release workflow, check its results, and approve the `pypi` environment. Wait until the `publish` job has succeeded. If GitHub cancels a macOS job because no runner is free, run the failed jobs again.
3. Install `mivern-forge==0.1.0` from PyPI in an empty environment, compare `forge --version` with the tag, and run the README pipeline.
4. Create the GitHub release from the tag, with the changelog entries as its text.
5. Set the version on `main` to the next one with `.dev0`, such as `0.2.0.dev0`. Forge counts its own version as part of a step's identity, and code on `main` must not look like the published package.

PyPI [does not accept the same file name twice](https://docs.pypi.org/publishing/troubleshooting/), even after a deletion. If a published version is broken, [yank](https://docs.pypi.org/project-management/yanking/) it and publish a new one.

## Documentation sync

Pushes to `main` that touch `docs/**` run [`.github/workflows/docs-dispatch.yml`](../.github/workflows/docs-dispatch.yml) and tell the `mivern-ai` repository to sync. Without `DOCS_DISPATCH_TOKEN`, the run is green but sends nothing. Check its log. Then check that the `Sync product docs` run in `mivern-ai` succeeded and that the pages at [docs.mivern.ai/forge](https://docs.mivern.ai/forge) changed.
