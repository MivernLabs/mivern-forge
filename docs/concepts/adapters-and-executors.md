# Adapters and executors

Forge keeps data I/O, model training, and graph execution in separate adapter categories so each boundary owns its own validation and runtime dependencies.

## Three adapter kinds

- **Dataset adapters** (`PandasAdapter`, `ParquetAdapter`) own source fingerprinting, reading, data representation, and dataset transforms. They load lazily and require the `pandas` extra.
- **Training adapters** (`SentenceTransformersAdapter`) own training recipe validation, local model verification, training execution, and `ModelExport` creation. `SentenceTransformersAdapter` loads lazily and requires the `sentence-transformers` extra.
- **Execution adapters** (`ExecutionAdapter`, `LocalExecutor`, and Modal executors) own where and how a compiled pipeline runs, plus how results are verified and returned.

## Local execution

`LocalExecutor` is the default executor in both Python and YAML.

- By default, `LocalExecutor(concurrency=1)` executes steps serially in dependency order.
- Setting `concurrency` to an integer from `2` through `64` runs ready steps concurrently in a bounded thread pool. Dependent steps always wait for verified upstream artifacts before starting.
- One local controller holds `controller.lock` per workspace to protect `control.sqlite` and artifact publication.
- Local execution requires POSIX file locks (`fcntl` / `flock`), so macOS and Linux are supported and native Windows is not.

## Hosted Modal execution

Forge supports hosted execution on Modal (requiring the `modal` extra) in two YAML forms and through Python executors:

- **Built-in Modal profile** (`executor.type: modal` with `profile` and `deadline`). You declare a pinned container image digest (`@sha256:...`), an existing Modal Volume v1, disjoint mounted paths (`resources`, `artifacts`, `receipts`, and `base_dir` within `resources`), CPU and memory resources, and an absolute timezone-aware `deadline`.
- **Modal factory form** (`executor.type: modal` with `python` and optional `config`). YAML calls a public Python factory that returns a `ModalExecutor`.

Hosted execution enforces explicit launch authority and strict phase separation:

- In the CLI, `--allow-modal` is off by default and gates fresh work for the built-in Modal profile form (one exact combination of declaration, profile, logical run ID, and future deadline). Passing `--allow-modal` with a local executor or custom Modal factory fails with `forge: --allow-modal requires a built-in Modal profile`.
- Custom Modal factories (`executor.python`) own their own submission policy. Forge calls the factory while loading the pipeline, before it checks `--allow-modal`.
- Modal runs plan, execute, and verify as separate phases. Local ownership receipts live under `<workspace>/modal/<job-id>/`.
- A built-in Modal profile runs one serial CPU-only graph on a single worker. There is no GPU field or per-step placement option, and the profile rejects any `SentenceTransformersAdapter` device other than `cpu`.
- Worker SQLite state is temporary and discarded after execution, so Modal rejects `--resume` and `resume=True`.
- Hosted results contain `RemoteArtifactValue` references whose payloads stay on the mounted volume and cannot be read locally via `.path` or `.value`.

## Custom executors in Python versus YAML

Python and YAML differ in how you select executors:

- In **Python**, you can implement a custom subclass of `ExecutionAdapter` (implementing `run(...)` and optionally overriding `plan(...)`). Pass it either to `Pipeline(..., executor=...)` or as a per-call override to `Pipeline.run(..., executor=...)`. Passing `executor` to `Pipeline.run()` overrides only that run and does not change the executor used by `Pipeline.plan()`.
- In **YAML**, `executor.type` supports only `local` and `modal`. You cannot plug in an arbitrary non-Modal custom `ExecutionAdapter` through the YAML `executor` field.

## Related pages

- [Reuse and recovery](reuse-and-recovery.md)
- [Python API reference](../reference/python-api.md)
- [YAML schema reference](../reference/yaml-schema.md)
- [Limits](../reference/limits.md)
