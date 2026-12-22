# Identity

Forge assigns content-based identities to plans, steps, code, environments, and runs. Those identities decide when Forge can safely reuse a verified artifact and when a change requires fresh execution under a new run ID.

## Plan keys

When Forge compiles a local pipeline, it builds a canonical snapshot and hashes it with SHA-256 over sorted, compact, UTF-8, finite JSON. That digest is the `plan_key`.

The compiled snapshot includes:

- The internal compiled API version (`mivern.pipeline/v1`).
- Every step name.
- Each step's operation name, file code digest (`code_sha256`), environment digest (`environment_sha256`), and typed input and output port contracts.
- Bound semantic parameters (for callables, this includes the callable fingerprint, qualified name, defaults, captured nonlocals, adapter configuration, bound literal arguments, and the effective `replay_safe` flag after combining the step and adapter policies).
- Input edges (`step://<step>/<port>`) and immutable input artifact identities (`artifact_id`, `kind`, and `contract`).
- Sorted ordering dependencies (`needs`).
- Each step's effective `cache` policy (`reuse` or `never`).

The compiled snapshot omits:

- The pipeline display `name`.
- YAML comments and key order.
- The `run_id` and local `workspace` path.
- `LocalExecutor` `concurrency`.
- Step `limits`. A limit accepts or refuses a finished output and never changes what the step computes.
- Physical input file paths, unless an operation explicitly records a path in its bound semantic parameters.

A registered operation's `replay_safe` setting is outside its base identity object, while a callable step's effective `replay_safe` flag (after combining the step and adapter policies) is part of its semantic parameters and therefore changes `plan_key`.

## Run IDs

A `run_id` names one logical run inside a workspace.

- If you omit `run_id` (or pass an empty string) on a local run, Forge derives `run-` plus the first 24 hex characters of `plan_key`.
- Explicit run IDs must start with an ASCII letter or digit and may continue with letters, digits, dots, underscores, or hyphens.
- If you pass an existing `run_id` with a pipeline whose `plan_key` changed, Forge refuses to mix plans and raises `ValueError("Run ID already belongs to a different semantic plan; use a new run ID")`.

For built-in Modal profiles, the default logical run ID is `run-` plus the first 24 hex characters of the digest of the pipeline declaration (with its `deadline` removed) combined with the worker base path. The declaration includes any step `limits`, so setting or changing them gives a new default run ID on Modal. A directly constructed `ModalExecutor` without an explicit `run_id` hashes its full exported document and base path instead.

## Task keys

Within a run, each step receives a `task_key` derived from its operation identity, bound semantic parameters, and the actual verified immutable identities of its input artifacts by port. Shared cache lookup (`cache="reuse"`) matches on `task_key`, so two different pipelines in the same workspace can share an identical step output even when their overall `plan_key` differs.

Renaming a callable step changes its `task_key`, because Forge synthesizes the operation name from the step name (`python.<digest>@1`).

## Callable code identity

For Python callables, Forge tracks code changes with two complementary inputs:

1. The **file code digest** (`code_sha256`) hashes the full raw bytes (length-prefixed, deduplicated by resolved path) of the callable's defining file, any bound owner's class and inspectable parent classes, every file listed in `code_dependencies`, and Forge's own core pipeline and dataset modules. Editing comments or unrelated functions in a hashed file changes `code_sha256`.
2. The **callable fingerprint** hashes the selected function's compiled code object, including bytecode, nested constants, names, argument and stack counts, flags, line metadata, and exception table. It excludes the filename.

Forge also records the callable's qualified name, typed defaults, captured nonlocals, and adapter configuration or bound owner instance attributes inside its semantic parameters. Forge does not capture mutable module globals, so pass any value that changes behavior through `inputs`.

Forge does not automatically walk every `import` statement in your project. If a step function calls helper logic in another local `.py` file, list that file in `code_dependencies` so edits to the helper invalidate the step's identity.

In Python, `code_dependencies` accepts `Path` objects resolved from the current working directory during `Step` construction. In YAML, `code_dependencies` strings resolve relative to the YAML file.

## Environment identity

Forge computes `environment_sha256` from the exact Python major, minor, and micro version together with installed distribution versions for `mivern-forge`, `pydantic`, any packages listed in `packages`, adapter packages, and automatic data codec packages.

Because Python bytecode, line metadata, and interpreter versions are part of step identity, identical source code can still produce a different `plan_key` across Python versions or package upgrades.

## Source drift checks

Before executing or planning a Python callable, Forge recompiles the allowed source files and verifies that the loaded function, class methods, properties, and referenced functions still match the files on disk. If you edit a `.py` file inside a long-lived Python session without reloading and rebuilding the pipeline, Forge rejects the stale code with `ValueError`. Run a fresh process or reload the module and reconstruct the `Pipeline` after edits.

## Related pages

- [Pipelines, steps, and runs](pipelines-steps-runs.md)
- [Artifacts](artifacts.md)
- [Reuse and recovery](reuse-and-recovery.md)
