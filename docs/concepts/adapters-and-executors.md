# Adapters and executors

Forge groups adapters by the work they do and the runtime dependencies they need.

## Adapter kinds

- **Dataset adapters** (`PandasAdapter`, `ParquetAdapter`) own source fingerprinting, reading, data representation, and dataset transforms. They load lazily and require the `pandas` extra.
- **Hub adapter** (`HubAdapter`) fetches pinned model and dataset files as verified artifacts. It uses the `hub` extra. See [Fetch files from Hugging Face Hub](../how-to/fetch-from-the-hub.md).
- **Training adapters** (`SentenceTransformersAdapter`) own training recipe validation, model checks, training execution, checkpoints, and `ModelExport` creation. The model comes from an earlier step or from a local directory. `SentenceTransformersAdapter` loads lazily and requires the `sentence-transformers` extra. See [Train an embedding model](../how-to/train-an-embedding-model.md).
- **Execution adapters** (`ExecutionAdapter` and `LocalExecutor`) own where and how a compiled pipeline runs, plus how results are verified and returned.

## Local execution

`LocalExecutor` is the default executor in both Python and YAML.

- By default, `LocalExecutor(concurrency=1)` executes steps serially in dependency order.
- Setting `concurrency` to an integer from `2` through `64` runs ready steps concurrently in a bounded thread pool. Dependent steps always wait for verified upstream artifacts before starting.
- One local controller holds `controller.lock` per workspace to protect `control.sqlite` and artifact publication.
- Local execution requires POSIX file locks (`fcntl` / `flock`), so macOS and Linux are supported and native Windows is not.

## Run steps on Modal

Forge keeps the workspace on the machine that runs the pipeline. With a Modal
compute profile, Forge sends steps with a `compute` request to Modal and runs the
other steps locally. The CLI requires `--profile FILE --allow-modal` to start
Modal work. See [Run a step on a Modal GPU](../how-to/run-a-step-on-modal.md).

## Custom executors in Python versus YAML

Python and YAML differ in how you select executors:

- In **Python**, you can implement a custom subclass of `ExecutionAdapter` (implementing `run(...)` and optionally overriding `plan(...)`). Pass it either to `Pipeline(..., executor=...)` or as a per-call override to `Pipeline.run(..., executor=...)`. Passing `executor` to `Pipeline.run()` overrides only that run and does not change the executor used by `Pipeline.plan()`.
- In **YAML**, `executor.type` supports `local`. Use Python to supply a custom `ExecutionAdapter`.

## Related pages

- [Reuse and recovery](reuse-and-recovery.md)
- [Python API reference](../reference/python-api.md)
- [YAML schema reference](../reference/yaml-schema.md)
- [Limits](../reference/limits.md)
