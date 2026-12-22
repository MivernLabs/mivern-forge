# YAML schema reference

Forge pipelines use the `mivern.forge/v1` YAML authoring schema. Forge loads UTF-8 YAML with PyYAML's safe loader, rejects duplicate mapping keys and nonscalar keys, enforces strict types, and rejects unknown fields.

## Top-level fields

| Field | Type | Default | Allowed values and rules |
| --- | --- | --- | --- |
| `apiVersion` | `str` | Required | Literal `"mivern.forge/v1"`. |
| `kind` | `str` | Required | Literal `"Pipeline"`. |
| `name` | `str` | Required | Nonempty string identifying the pipeline. |
| `adapters` | `dict[str, Adapter]` | `{}` | Map from adapter aliases matching `[A-Za-z][A-Za-z0-9_.-]*` to adapter declarations. |
| `registry` | `str \| null` | `null` | Optional Python reference to a zero-argument factory returning an `OperationRegistry`. |
| `steps` | `dict[str, Step]` | Required | Nonempty map from step names matching `[A-Za-z][A-Za-z0-9_.-]*` to step declarations. |
| `executor` | `Executor` | `{type: "local", concurrency: 1}` | Execution configuration (`local` or `modal`). |

## `adapters.<name>` fields

Each adapter entry must specify exactly one of `type` or `python`.

| Field | Type | Default | Allowed values and rules |
| --- | --- | --- | --- |
| `type` | `str \| null` | `null` | Built-in adapter name (`"pandas"`, `"parquet"`, or `"sentence_transformers"`). Mutually exclusive with `python`. |
| `python` | `str \| null` | `null` | Nonempty Python factory reference. Mutually exclusive with `type`. |
| `config` | `dict[str, JsonValue]` | `{}` | Keyword arguments passed to the adapter constructor or factory. Built-in adapters accept the constructor arguments listed in [Python API reference](python-api.md). Invalid kwargs raise `ValueError`. |

## `steps.<name>` fields

| Field | Type | Default | Allowed values and rules |
| --- | --- | --- | --- |
| `operation` | `str \| {python: str}` | Required | String naming `adapterAlias.publicMethod` or a registered operation name, or object `{python: "<ref>"}` with a nonempty Python reference. An existing adapter alias takes precedence over registry lookup. |
| `inputs` | `dict[str, JsonValue]` | `{}` | Map of argument or port names to values. Callable steps accept literals and special input shapes below. Registered operations accept only artifact references (`step://...` or `{artifact: ...}`) for their declared ports; pass their literal settings under `params`. |
| `needs` | `list[str]` | `[]` | Upstream step names required to finish before this step starts, without passing artifacts. Forward references are allowed. Unknown steps, missing ports, and cycles fail. |
| `params` | `dict[str, JsonValue] \| null` | `null` | Allowed only for registered operations (including an empty map `{}`). Carries literal settings validated against the operation's parameter model. |
| `cache` | `str \| null` | `null` | `"reuse"`, `"never"`, or `null` (inherits the operation default). |
| `replay_safe` | `bool` | `false` | Permits replay for callable steps. An adapter method whose own default is `true` stays `true` even if this field is `false`. Registered operations use their own replay policy. |
| `code_dependencies` | `list[str]` | `[]` | File paths (resolved relative to the YAML file) that count as whole files for the code identity of a callable step. List [what Forge cannot find](../concepts/identity.md#files-that-forge-cannot-find). Forge already follows the imports of the step's file. List an imported sibling only if you edit it and load the pipeline again in one Python process. Does not rewrite a registered operation's supplied identity. |
| `packages` | `list[str]` | `[]` | Distribution names that must be installed to plan a callable step. Every installed package counts for the environment identity, named or not. |
| `limits` | `Limits \| null` | `null` | Publication limits for a callable step that returns a `FileExport`, `DirectoryExport` or `ModelExport`. `null` uses the defaults below. Other steps reject it. |
| `compute` | `Compute \| null` | `null` | Optional local compute request for NVIDIA GPUs, minimum host resources, or a time limit. `null` runs the step inside the Forge process. |

### `steps.<name>.limits`

| Field | Type | Default | Allowed values and rules |
| --- | --- | --- | --- |
| `max_bytes` | `int` | `536870912` (512 MiB) | Positive integer. Largest total size of the output's files. |
| `max_files` | `int` | `4096` | Positive integer. Largest number of files in the output. |

Write plain integers. Forge does not parse size suffixes such as `2GiB`. Limits do not change the plan key. See [Limits](limits.md#raise-a-limit).

### `steps.<name>.compute`

| Field | Type | Default | Allowed values and rules |
| --- | --- | --- | --- |
| `gpus` | `int` | `0` | Integer from `0` through `8`. Number of NVIDIA GPUs. |
| `device_type` | `str \| null` | `null` | One of `t4`, `a10`, `a10g`, `a100-40gb`, `a100-80gb`, `l4`, `l40`, `l40s`, `h100`, `h200`, or `cpu` for a step without GPUs. Omit to use the GPU model on the machine. Required when the machine has more than one GPU model. |
| `precision` | `str \| null` | `null` | Passed to the step in `FORGE_PRECISION`. Allowed values are `fp32` and `fp64` on CPU, `fp32` and `fp16` on `t4`, and `fp32`, `fp16`, `bf16`, and `tf32` on other GPUs. |
| `cpu` | `int \| float \| null` | `null` | Positive lower limit of CPU cores checked during planning. Forge does not limit the step to it or reserve it. |
| `memory` | `int \| null` | `null` | Positive lower limit of memory in MiB checked during planning. Forge does not limit the step to it or reserve it. |
| `local_disk` | `int \| null` | `null` | Positive lower limit of free disk space in GiB checked during planning. Forge does not limit the step to it or reserve it. |
| `max_duration` | `int \| float \| str \| null` | `null` | Positive seconds or duration text such as `30m` or `4h`. `null` sets no limit. Waiting for GPUs does not count against the limit. |

Unknown fields and wrong types fail validation. A registered operation with `compute` works only with a top-level `registry`. See [Run a step on a GPU or with a time limit](../how-to/request-compute.md) and [Limits](limits.md#compute-requests).

## Referencing Python code

Python references appear in `operation: {python: ...}`, `adapters.<name>.python`, `registry`, `prepare[].operation.python`, `fields.resolve.python`, `fields.resolve.operation.python`, and `executor.python`.

Two forms are valid:

- Installed module reference (`installed.module:public_callable`)
- File path reference (`./file.py:public_callable` or `/abs/path/file.py:public_callable`)

Rules for Python references:

- Relative `.py` paths resolve against the YAML file's directory.
- Dotted public attribute paths are allowed after `:`.
- Private attributes (leading `_`), invalid identifiers, missing `:`, and non-`.py` file paths fail.
- Function, factory, and method targets must be callable.
- Loading imports trusted code and constructs adapters without executing step bodies or installing packages.
- Local `.py` files load from raw source bytes rather than cached `.pyc` files. During module import, Forge temporarily prepends the file's directory to `sys.path` and loads declared Python helper modules from fresh bytes. Place sibling imports at module scope. Undeclared imports keep normal Python caching. Forge checks that declared source files do not change during import.

## Referencing step outputs

Use `step://<step>/<port>` as a full input string value to pass an upstream output into a step.

- Both `<step>` and `<port>` must match `[A-Za-z][A-Za-z0-9_.-]*`.
- Python callables expose one output port named `result` (for example, `step://sum/result`).
- A reference to a file or directory output passes a `pathlib.Path` to a parameter annotated `Path`.
- A step reference adds a data dependency automatically.
- Any input string starting with `step:` is parsed as a step reference. Malformed strings, unknown steps, and unknown ports fail.
- Forge does not interpolate `step://` strings inside nested arbitrary JSON objects or lists.

## Special input shapes

### Immutable artifact reference (`{artifact: ...}`)

Pass an existing verified artifact with a one-key wrapper `{artifact: {...}}` containing all five required fields:

| Field | Type | Rules |
| --- | --- | --- |
| `artifact_id` | `str` | Lowercase 64-character hex SHA-256 digest equal to `manifest_sha256`. |
| `manifest_sha256` | `str` | Lowercase 64-character hex SHA-256 digest equal to `artifact_id`. |
| `kind` | `str` | Nonempty artifact category name. |
| `contract` | `str` | Matches `[a-z][a-z0-9_.-]*/v[1-9][0-9]*`. |
| `path` | `str` | Normalized relative POSIX path with no empty, `.`, `..`, or `\` components. |

The selected store verifies the artifact during planning. In dataset contexts, a bare five-field mapping without the `artifact` wrapper is also recognized.

### Dataset metadata (`{metadata_of: ...}`)

Use `{metadata_of: <dataset-source-or-binding>}` as a one-key wrapper to pass a `DatasetDescription` to a step. Its value is decoded in dataset context.

### Dataset binding

| Field | Type | Default | Allowed values and rules |
| --- | --- | --- | --- |
| `from` | `str \| object` | Required | Step output reference (`step://...`) or immutable artifact reference. |
| `fields` | `dict[str, str] \| str \| {resolve: object} \| null` | `null` | Role-to-column mapping, `step://...` reference to a JSON mapping, `{resolve: {...}}`, or `null`. |
| `prepare` | `list[Preparation]` | `[]` | Ordered list of preparation objects. |
| `requirement` | `Requirement \| null` | `null` | Additional dataset validation rules. |

A bare `{from: ...}` mapping is parsed as a dataset binding only in a dataset context (inside `request.dataset` or `metadata_of`). In a general step input, include at least one of `fields`, `prepare`, or `requirement` so Forge does not treat `{from: ...}` as a literal JSON object.

### `prepare[]` items

| Field | Type | Default | Allowed values and rules |
| --- | --- | --- | --- |
| `operation` | `str \| {python: str}` | Required | Callable operation syntax (`adapterAlias.publicMethod` or `{python: ...}`). |
| `inputs` | `dict[str, JsonValue]` | `{}` | Extra inputs using standard input decoding. Cannot include the key named by `input_name`. |
| `input_name` | `str` | `"dataset"` | Nonempty argument name receiving the upstream dataset. |
| `cache` | `str \| null` | `null` | `"reuse"`, `"never"`, or `null`. |
| `replay_safe` | `bool` | `false` | Replay policy for this preparation step. |
| `code_dependencies` | `list[str]` | `[]` | YAML-relative extra source files. |
| `packages` | `list[str]` | `[]` | Distribution names that must be installed. |

### `fields.resolve`

Specify exactly one of `python` or `operation`.

| Field | Type | Default | Allowed values and rules |
| --- | --- | --- | --- |
| `python` | `str \| null` | `null` | Nonempty Python reference. Mutually exclusive with `operation`. |
| `operation` | `str \| {python: str} \| null` | `null` | Callable operation syntax. Mutually exclusive with `python`. |
| `inputs` | `dict[str, JsonValue]` | `{}` | Extra inputs. Cannot include `input_name`. |
| `input_name` | `str` | `"info"` | Nonempty argument name receiving `DatasetDescription`. |
| `cache` | `str \| null` | `null` | `"reuse"`, `"never"`, or `null`. |
| `replay_safe` | `bool` | `false` | Replay policy for this resolver step. |
| `code_dependencies` | `list[str]` | `[]` | YAML-relative extra source files. |
| `packages` | `list[str]` | `[]` | Distribution names that must be installed. |

### `requirement`

| Field | Type | Default | Allowed values and rules |
| --- | --- | --- | --- |
| `roles` | `dict[str, Role]` | Required | Nonempty map from nonblank role names to role objects. |
| `required_splits` | `list[str]` | `[]` | Nonblank distinct split names that must occur. |
| `disjoint_groups` | `bool` | `false` | Require each group to stay in one split. |

Each role object under `requirement.roles.<name>`:

| Field | Type | Default | Allowed values and rules |
| --- | --- | --- | --- |
| `kind` | `str` | `"text"` | `"text"` (nonblank text), `"text_list"` (list of nonblank text), `"id"` (nonblank text or int), `"number"` (finite int or float, excluding bool), or `"nonnull"` (excludes null and nonfinite floats). |
| `min_items` | `int` | `1` | Integer `>= 0`. Applies to `text_list`. |
| `max_items` | `int \| null` | `null` | Integer `>= min_items` or `null`. Applies to `text_list`. |

### Adapter-specific step inputs

- Training adapter `train` takes a single input named `request` with required `dataset` (a `step://...` reference, an explicit `{artifact: ...}` reference, or a dataset binding) and optional `recipe` (`dict[str, JsonValue]`, default `{}`). No other inputs may accompany `request`. See `SentenceTransformersTrainConfig` in [Python API reference](python-api.md) for recipe fields. `fine_tune` instead takes its own named inputs (`dataset`, `query_column`, `document_column`, `epochs`, `batch_size`, `max_steps`).
- Parquet adapter `read_shards` takes `files`, a nonempty list of objects each containing required `path` (`str`), `sha256` (lowercase 64-hex string), and `size_bytes` (`int >= 0`). Files must be distinct canonical files within adapter limits.

## `executor` fields

| Field | Type | Default | Allowed values and rules |
| --- | --- | --- | --- |
| `type` | `str` | `"local"` | `"local"` or `"modal"`. |
| `concurrency` | `int` | `1` | Local only. Exact integer `1` through `64`. Modal rejects even `concurrency: 1`. |
| `python` | `str \| null` | `null` | Modal factory form only. Nonempty Python reference returning `ModalExecutor`. Mutually exclusive with `profile` and `deadline`. Not admitted by CLI `--allow-modal`. |
| `config` | `dict[str, JsonValue]` | `{}` | Modal factory form only. Keyword arguments passed to `executor.python`. |
| `profile` | `ModalProfile \| null` | `null` | Built-in Modal profile object. Required with `deadline` when using built-in Modal. Omit `python` and `config`. |
| `deadline` | `datetime \| str \| null` | `null` | Built-in Modal profile only. Timezone-aware absolute timestamp (YAML datetime or ISO string). New work requires a future timestamp and launch authority. |

### `executor.profile` fields

Canonical JSON of the entire `profile` object must be at most 32 KiB.

| Field | Type | Default | Allowed values and rules |
| --- | --- | --- | --- |
| `image` | `str` | Required | Nonwhitespace image reference ending in `@sha256:` and 64 lowercase hex digits, length `<= 512`. |
| `registry_secret` | `str \| null` | `null` | Optional Modal Secret name, 1 through 64 characters in `[A-Za-z0-9_.-]`. Names matching the excluded Modal App ID pattern fail. |
| `volume` | `object` | Required | See `profile.volume` below. |
| `paths` | `object` | Required | See `profile.paths` below. |
| `resources` | `object` | Required | See `profile.resources` below. |
| `checkpoints` | `object \| null` | `null` | Optional hosted checkpoint publisher bounds for custom task code. See `profile.checkpoints` below. |
| `python_references` | `list[str]` | `[]` | At most 256 unique strings naming explicit installed public modules or absolute image `.py` targets outside the mount. Built-in adapter references are recognized automatically. |
| `code_dependencies` | `list[str]` | `[]` | At most 256 unique strings naming absolute ordinary image files outside the mount (max 1 MiB each). |

#### `profile.volume`

| Field | Type | Default | Allowed values and rules |
| --- | --- | --- | --- |
| `name` | `str` | Required | Matches `[A-Za-z0-9][A-Za-z0-9_.-]{0,63}`. |
| `environment` | `str` | Required | Matches `[A-Za-z0-9][A-Za-z0-9_.-]{0,63}`. |
| `id` | `str` | Required | Matches `vo-[A-Za-z0-9_-]+`. |
| `mount_path` | `str` | Required | Canonical absolute POSIX path. Cannot be `/`, `/root`, or `/tmp`. |
| `version` | `int` | `1` | Must be exact integer `1`. |

#### `profile.paths`

| Field | Type | Default | Allowed values and rules |
| --- | --- | --- | --- |
| `resources` | `str` | Required | Canonical absolute POSIX path strictly below `volume.mount_path`, disjoint from `artifacts` and `receipts`. |
| `artifacts` | `str` | Required | Canonical absolute POSIX path strictly below `volume.mount_path`, disjoint from `resources` and `receipts`. |
| `receipts` | `str` | Required | Canonical absolute POSIX path strictly below `volume.mount_path`, disjoint from `resources` and `artifacts`. |
| `base_dir` | `str` | Required | Canonical absolute POSIX path within `resources` (including `resources` itself). |

#### `profile.resources`

| Field | Type | Default | Allowed values and rules |
| --- | --- | --- | --- |
| `cpu` | `int \| float` | Required | Positive finite number. Built-in profiles are CPU-only. |
| `memory_mb` | `int` | Required | Positive integer. |
| `timeout_seconds` | `int` | Required | Positive integer. |
| `startup_timeout_seconds` | `int` | Required | Positive integer. |
| `rpc_timeout_seconds` | `int \| float` | Required | Positive finite number. |
| `max_control_bytes` | `int` | `1048576` | Must be exact integer `1048576` (1 MiB). |
| `max_log_entries` | `int` | `1000` | Integer from `1` through `1000`. |

#### `profile.checkpoints`

When set, allocates a hosted checkpoint publisher for custom task code. `SentenceTransformersAdapter` does not publish or restore checkpoints.

| Field | Type | Default | Allowed values and rules |
| --- | --- | --- | --- |
| `max_generations` | `int` | `16` | Positive integer. |
| `max_payload_bytes` | `int` | `8589934592` (8 GiB) | Positive integer. |
| `max_files` | `int` | `4096` | Positive integer. |
| `max_manifest_bytes` | `int` | `4194304` (4 MiB) | Positive integer. |
