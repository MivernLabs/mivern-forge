# Security

## Reporting a vulnerability

Do not open a public GitHub issue for a security vulnerability. Report it through GitHub private vulnerability reporting at:

https://github.com/MivernLabs/mivern-forge/security/advisories/new

Include steps to reproduce the issue, the affected command or Python API, and your Python and operating system versions.

## Supported versions

Forge does not have a tagged release or PyPI package yet. Security fixes are applied to the current `main` branch (version `0.1.0`).

## Scope note

Forge intentionally imports and executes Python step files and YAML-referenced callables as trusted code. Run only pipeline files and step modules that you trust.
