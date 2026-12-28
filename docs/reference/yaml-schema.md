---
title: YAML schema
description: Reference for mivern.forge/v1 pipeline files and Modal and Vast.ai compute profile YAML files.
---

Use this page to look up every field, type, default and allowed value in a `mivern.forge/v1` pipeline file and a Modal or Vast.ai compute profile file. Forge loads UTF-8 YAML with PyYAML's safe loader, rejects duplicate mapping keys and nonscalar keys, enforces strict types and rejects unknown fields.

## Complete example

This pipeline needs no Python file of your own. To plan it, put a `pairs.csv` with the columns `question` and `answer` beside it, and use a machine with a T4 or a Modal or Vast.ai profile.

```yaml
apiVersion: mivern.forge/v1
kind: Pipeline
name: support-embeddings

# Declare built-in or custom adapters used by step operations.
adapters:
  hub:
    type: hub
  files:
    type: pandas
    config:
      max_source_bytes: 1048576
  trainer:
    type: sentence_transformers
    config:
      device: cuda

# Optional local concurrency setting (1 through 64).
executor:
  type: local
  concurrency: 2

# Steps run in dependency order from step:// inputs and needs.
steps:
  base:
    operation: hub.fetch_model
    inputs:
      repo_id: sentence-transformers/all-MiniLM-L6-v2
      revision: "1110a243fdf4706b3f48f1d95db1a4f5529b4d41"
      include:
        - modules.json
        - "*config*.json"
        - tokenizer.json
        - model.safetensors
        - 1_Pooling/config.json
    limits:
      max_bytes: 104857600
      max_files: 16

  pairs:
    operation: files.read_csv
    inputs:
      path: pairs.csv

  train:
    operation: trainer.train
    cache: reuse
    replay_safe: true
    inputs:
      request:
        model: step://base/result
        dataset:
          from: step://pairs/result
          fields:
            query: question
            positive: answer
          requirement:
            roles:
              query: {kind: text}
              positive: {kind: text}
        recipe:
          objective: mnrl
          batch_size: 8
          max_steps: 20
          save_steps: 10
    limits:
      max_bytes: 104857600
      max_files: 16
    compute:
      gpus: 1
      device_type: t4
      precision: fp16
      max_duration: 30m
```

## Top-level fields

| Field | Type | Default | Allowed values and rules |
| --- | --- | --- | --- |
| `apiVersion` | `str` | Required | Literal `"mivern.forge/v1"`. |
| `kind` | `str` | Required | Literal `"Pipeline"`. |
| `name` | `str` | Required | Nonempty pipeline identifier. |
| `adapters` | `dict[str, Adapter]` | `{}` | Map from adapter aliases matching `[A-Za-z][A-Za-z0-9_.-]*` to adapter declarations. |
| `registry` | `str \| null` | `null` | Optional Python reference to a zero-argument factory returning an `OperationRegistry`. |
| `executor` | `Executor` | `{type: "local", concurrency: 1}` | Local execution settings. |
| `steps` | `dict[str, Step]` | Required | Nonempty map from step names matching `[A-Za-z][A-Za-z0-9_.-]*` to step declarations. |

## `adapters.<name>` fields

Specify exactly one of `type` or `python`.

| Field | Type | Default | Allowed values and rules |
| --- | --- | --- | --- |
| `type` | `str \| null` | `null` | Built-in adapter name: `"files"`, `"hub"`, `"pandas"`, `"parquet"` or `"sentence_transformers"`. Mutually exclusive with `python`. |
| `python` | `str \| null` | `null` | Nonempty Python factory reference. Mutually exclusive with `type`. |
| `config` | `dict[str, JsonValue]` | `{}` | Keyword arguments passed to the adapter constructor or factory. Invalid keyword arguments raise `ValueError`. |

Declare `adapters: {files: {type: files}}` to track one file with `files.read` or a folder with `files.read_folder`. Both take `inputs: {path: ...}` with an absolute path or a path relative to the YAML file, apply the step's `limits` during planning and copying, and pass the saved result through `step://<name>/result`. See [Track local inputs](https://docs.mivern.ai/forge/guides/files-and-models#track-local-inputs).

## `steps.<name>` fields

| Field | Type | Default | Allowed values and rules |
| --- | --- | --- | --- |
| `operation` | `str \| {python: str}` | Required | `adapterAlias.publicMethod`, a registered operation name or `{python: "<ref>"}` with a nonempty Python reference. An existing adapter alias takes precedence over registry lookup. |
| `inputs` | `dict[str, JsonValue]` | `{}` | Map of argument or port names to literals, step references, lists of step references or special input shapes below. Registered operations accept only single artifact references (`step://...` or `{artifact: ...}`); pass their settings in `params`. |
| `each` | `dict[str, list \| str]` | `null` | Runs the step once for each value of a list. Maps one argument name to a list, or to a `step://` reference for an earlier step that returns a list or uses `each`. After another `each` step, each part receives the matching part's saved result. Requires a callable step with `replay_safe: true`. A downstream step receives a list with one result per value in the same order. |
| `max_failed_parts` | `int \| null` | `null` | Different failed parts (`1` through `10,000`, default `10`) that stop the step. Rejected without `each`. Omitted from plan and result keys, so raising it allows `--resume` or `forge retry` on the same run. See [Choose how many parts may fail](https://docs.mivern.ai/forge/guides/run-a-step-for-each-file#choose-how-many-parts-may-fail). |
| `needs` | `list[str]` | `[]` | Upstream step names that must finish first without passing data. Forward references are allowed; unknown names and cycles fail. |
| `params` | `dict[str, JsonValue] \| null` | `null` | Allowed only for registered operations (including `{}`). Validated against the operation's parameter model. |
| `cache` | `str \| null` | `null` | `"reuse"`, `"never"` or `null` (inherits the operation default). |
| `replay_safe` | `bool` | `false` | Permits automatic replay for callable steps. An adapter method whose own default is `true` stays `true` even when this field is `false`. |
| `code_dependencies` | `list[str]` | `[]` | File paths resolved relative to the YAML file that count as whole files toward callable code identity. See [Identity](https://docs.mivern.ai/forge/concepts/identity). |
| `packages` | `list[str]` | `[]` | Distribution names that a callable step needs. Forge checks them while planning. It does not check them for a remote step, so the container image must have them. Every installed distribution counts toward environment identity. |
| `limits` | `Limits \| null` | `null` | Publication limits for a callable returning `FileExport`, `DirectoryExport`, `ModelExport` or `TableExport`. Rejected on other steps. |
| `compute` | `Compute \| null` | `null` | Compute request run in a separate local process, or on Modal or Vast.ai when a profile is supplied. `compute: {}` runs in a separate local CPU process; `null` runs inside the Forge process. |

PyYAML follows YAML 1.1. In an untyped mapping, it reads `1e-5` as text, `1.0e-5` as a number, `12:30:00` as `45000` and `010` as `8`. Quote dates, timestamps and any value you want to keep as text.

To replace an existing literal step input under `steps.<name>.inputs` without editing the file, pass repeatable `--set STEP.inputs.NAME=VALUE` to [`forge plan`](https://docs.mivern.ai/forge/reference/cli/plan) or [`forge run`](https://docs.mivern.ai/forge/reference/cli/run). `--set` cannot change `step://` references, dataset bindings, training requests, `each`, `cache`, `compute`, or adapters. Paths passed with `--set` keep the same relative resolution and file-tracking warnings as in YAML. See [`forge plan`](https://docs.mivern.ai/forge/reference/cli/plan#exit-codes-and-option-rules) for value parsing and [`forge run`](https://docs.mivern.ai/forge/reference/cli/run#exit-codes-and-option-rules) for resume and [`forge retry`](https://docs.mivern.ai/forge/reference/cli/retry) rules.

### `steps.<name>.limits`

| Field | Type | Default | Allowed values and rules |
| --- | --- | --- | --- |
| `max_bytes` | `int` | `536870912` (512 MiB), or `8589934592` (8 GiB) for a table | Positive integer byte cap. Use plain integers without a suffix such as `2GiB`. |
| `max_files` | `int` | `4096` | Positive integer file cap. Directories, models and tables allow up to twice this many filesystem entries. For tables, include `table.json` in both limits. |

Limits do not change the plan key. See [Raise a limit](https://docs.mivern.ai/forge/reference/limits#raise-a-limit).

### `steps.<name>.compute`

| Field | Type | Default | Allowed values and rules |
| --- | --- | --- | --- |
| `nodes` | `int` | `1` | Number of machines that run the step together. More than `1` needs a Modal profile, `gpus: 4` for `a10` or `gpus: 8` for another model except `rtx-pro-6000`, and a Python function step. Modal allows up to `32`; local and Vast.ai support `1` node only. Every other field is for one node. |
| `gpus` | `int` | `0` | Nonnegative integer. Local placement allows `0` through `8`. Modal allows up to `4` for `a10` and `8` for other allowed GPUs. Vast.ai requires `1` or more. |
| `device_type` | `str \| null` | `null` | GPU model or `"cpu"`. Local recognizes `t4`, `a10`, `a10g`, `a100-40gb`, `a100-80gb`, `l4`, `l40`, `l40s`, `h100`, `h200`, `b200`, `b300`, `rtx-pro-6000`, `rtx-3090`, `rtx-4090` and `cpu`. Modal allows `t4`, `l4`, `a10`, `l40s`, `a100-40gb`, `a100-80gb`, `h100`, `h200`, `b200`, `b300`, `rtx-pro-6000` and `cpu`. Vast.ai allows `t4`, `l4`, `a10`, `l40s`, `a100-40gb`, `a100-80gb`, `h100`, `h200`, `b200`, `rtx-pro-6000`, `rtx-3090` and `rtx-4090`. Required on Modal GPU steps, all Vast.ai steps, and local hosts with multiple GPU models. |
| `precision` | `str \| null` | `null` | Passed in `FORGE_PRECISION`. Allowed values are `fp32` and `fp64` on CPU, `fp32` and `fp16` on `t4`, and `fp32`, `fp16`, `bf16` and `tf32` on other recognized GPUs. |
| `cpu` | `int \| float \| null` | `null` | Positive core count. Checked as a lower limit locally (not enforced or reserved), forwarded to Modal (`0.125` to `64` on Modal CPU-only steps), and used as a minimum on Vast.ai offers. |
| `memory` | `int \| null` | `null` | Positive MiB value. Checked as a lower limit locally, forwarded to Modal (`128` to `344064` on Modal CPU-only steps), and used as a minimum on Vast.ai offers. |
| `local_disk` | `int \| null` | `null` | Positive GiB value. Checked as a lower limit locally, forwarded to Modal (at most `3072` GiB), and allocated on Vast.ai (defaults to `32` GiB when omitted). |
| `max_duration` | `int \| float \| str \| null` | `null` | Positive seconds or duration text (`<number>` plus `s`, `m`, `h` or `d`, such as `30m` or `4h`). Required for Modal (`> 30s`) and Vast.ai (`> 5m`) steps. Waiting for GPUs does not count against it. |
| `image` | `str \| mapping \| null` | `null` | Digest-pinned registry image or a [locked image mapping](https://docs.mivern.ai/forge/guides/build-a-modal-image) on Modal. Overrides the profile image and requires a profile. |

A registered operation with `compute` requires a top-level `registry`. See [Compute requests](https://docs.mivern.ai/forge/reference/limits#compute-requests).

## Referencing Python code

Python references appear in `operation: {python: ...}`, `adapters.<name>.python`, `registry`, `prepare[].operation.python`, `fields.resolve.python` and `fields.resolve.operation.python`.

- Installed module reference: `installed.module:public_callable`
- File path reference: `./file.py:public_callable` or `/abs/path/file.py:public_callable`

Relative `.py` paths resolve against the YAML file's directory. Dotted public attribute paths are allowed after `:`, while private attributes (leading `_`), missing `:` and non-`.py` file paths fail. Loading imports named trusted code and constructs adapters without running step bodies. Local `.py` files and declared `code_dependencies` imported at module scope load from source.

A step declared by file path can import Python files from its own folder at the top of the file or inside a function. Because Python keeps one module per name per process, `forge plan` stops and names both files if two steps need different files with the same module name, such as `first/helper.py` and `second/helper.py`. To resolve the conflict, rename one file, or give one step a `compute` block to run it in its own process. If the step function itself comes from one of those conflicting files, list each file in its step's `code_dependencies` instead. Processes that a step starts do not inherit the step's folder on their import path, so install any code they import or add that folder to `PYTHONPATH`.

## Referencing step outputs

Use `step://<step>/<port>` as an input string, or as every item in an input list, to depend on upstream outputs.

- Both `<step>` and `<port>` match `[A-Za-z][A-Za-z0-9_.-]*`.
- Python callables expose one output port named `result` (for example, `step://pairs/result`).
- For a single string input, Forge parses any string starting with `step:` as a step reference.
- Inside an input list, Forge parses any string starting with `step://` as a step reference. Other text, such as `step: stir`, stays literal text.
- If a list contains a step reference, every entry must be a step reference with the same result type. The same output may appear twice, and an empty list passes an empty list.
- Inside a JSON object, `step://` text stays literal text. Inside a nested list, it is an error. Registered operations cannot take a list of step references.

## Special input shapes

### Immutable artifact reference (`{artifact: ...}`)

Pass an existing verified artifact as a one-key mapping `{artifact: {...}}` with all five fields. In dataset contexts (`from`, `metadata_of`, `request.dataset`), a bare five-field mapping without the `artifact` wrapper is also recognized.

| Field | Type | Rules |
| --- | --- | --- |
| `artifact_id` | `str` | Lowercase 64-character hex SHA-256 digest equal to `manifest_sha256`. |
| `manifest_sha256` | `str` | Lowercase 64-character hex SHA-256 digest equal to `artifact_id`. |
| `kind` | `str` | Nonempty artifact category name. |
| `contract` | `str` | Matches `[a-z][a-z0-9_.-]*/v[1-9][0-9]*`. |
| `path` | `str` | Normalized relative POSIX path with no empty, `.`, `..` or `\` components. |

### Dataset metadata (`{metadata_of: ...}`)

Use `{metadata_of: <dataset-source-or-binding>}` as a one-key wrapper to pass a `DatasetDescription` to a step. Its value is decoded in dataset context.

### Dataset binding

| Field | Type | Default | Allowed values and rules |
| --- | --- | --- | --- |
| `from` | `str \| object` | Required | `step://...` reference or immutable artifact reference. |
| `fields` | `dict[str, str] \| str \| {resolve: object} \| null` | `null` | Role-to-column mapping, `step://...` reference to a JSON mapping, `{resolve: {...}}` or `null`. Raw artifact references in `fields` are Python-only. |
| `prepare` | `list[Preparation]` | `[]` | Ordered preparation steps. |
| `requirement` | `Requirement \| null` | `null` | Additional dataset validation rules. |

A bare `{from: ...}` mapping decodes as a dataset binding only in dataset contexts (`request.dataset` and `metadata_of`). In general step inputs, include at least one of `fields`, `prepare` or `requirement` so Forge does not treat `{from: ...}` as a literal JSON object.

### `prepare[]` items

| Field | Type | Default | Allowed values and rules |
| --- | --- | --- | --- |
| `operation` | `str \| {python: str}` | Required | Callable operation syntax (`adapterAlias.publicMethod` or `{python: ...}`). |
| `inputs` | `dict[str, JsonValue]` | `{}` | Extra inputs. Cannot include `input_name`. |
| `input_name` | `str` | `"dataset"` | Nonempty parameter name receiving the upstream dataset. |
| `cache` | `str \| null` | `null` | `"reuse"`, `"never"` or `null`. |
| `replay_safe` | `bool` | `false` | Replay policy for the preparation step. |
| `code_dependencies` | `list[str]` | `[]` | YAML-relative extra source files. |
| `packages` | `list[str]` | `[]` | Required installed distribution names. |

### `fields.resolve`

Specify exactly one of `python` or `operation`.

| Field | Type | Default | Allowed values and rules |
| --- | --- | --- | --- |
| `python` | `str \| null` | `null` | Nonempty Python reference. Mutually exclusive with `operation`. |
| `operation` | `str \| {python: str} \| null` | `null` | Callable operation syntax. Mutually exclusive with `python`. |
| `inputs` | `dict[str, JsonValue]` | `{}` | Extra inputs. Cannot include `input_name`. |
| `input_name` | `str` | `"info"` | Nonempty parameter name receiving `DatasetDescription`. |
| `cache` | `str \| null` | `null` | `"reuse"`, `"never"` or `null`. |
| `replay_safe` | `bool` | `false` | Replay policy for the resolver step. |
| `code_dependencies` | `list[str]` | `[]` | YAML-relative extra source files. |
| `packages` | `list[str]` | `[]` | Required installed distribution names. |

### `requirement`

| Field | Type | Default | Allowed values and rules |
| --- | --- | --- | --- |
| `roles` | `dict[str, Role]` | Required | Nonempty map from nonblank role names to role objects. |
| `required_splits` | `list[str]` | `[]` | Nonblank distinct split names that must appear in the dataset. |
| `disjoint_groups` | `bool` | `false` | Requires each group to appear in at most one split. |

Each role object under `requirement.roles.<name>`:

| Field | Type | Default | Allowed values and rules |
| --- | --- | --- | --- |
| `kind` | `str` | `"text"` | `"text"`, `"text_list"`, `"id"`, `"number"` or `"nonnull"`. |
| `min_items` | `int` | `1` | Integer `>= 0` for `text_list`. |
| `max_items` | `int \| null` | `null` | Integer `>= min_items` or `null` for `text_list`. |

### Adapter-specific step inputs

- `hub.fetch_model` and `hub.fetch_dataset` require `repo_id` and a full 40-character hex `revision`, with optional `include` and `exclude` glob lists.
- `TrainingAdapter.train` (including `sentence_transformers.train`) accepts a single input named `request` with required `dataset` (`step://...`, `{artifact: ...}` or dataset binding), optional `recipe` (`dict[str, JsonValue]`, default `{}`) and optional `model` (`step://...` or `{artifact: ...}`). No other input keys may accompany `request`. `sentence_transformers.fine_tune` instead takes named inputs (`dataset`, `query_column`, `document_column`, `epochs`, `batch_size`, `max_steps`).
- `parquet.read_shards` takes `files`, a nonempty list of objects with `path` (`str`), `sha256` (lowercase 64-hex string) and `size_bytes` (`int >= 0`).

## `executor` fields

| Field | Type | Default | Allowed values and rules |
| --- | --- | --- | --- |
| `type` | `str` | `"local"` | Literal `"local"`. Remote provider names are rejected here; place Modal or Vast.ai steps with `steps.<name>.compute` and `--profile`. |
| `concurrency` | `int` | `1` | Exact integer `1` through `64`. |

## Modal compute profile

Load a Modal compute profile with `load_profile("modal.yaml")` or pass `--profile modal.yaml` to the CLI.

```yaml
provider: modal
volume: forge-runs
environment: main
image: ghcr.io/example/forge-gpu@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
placement:
  region: us-east
preemptible: true
max_queue_time: 1h
```

| Field | Type | Default | Allowed values and rules |
| --- | --- | --- | --- |
| `provider` | `str` | Required | Literal `"modal"`. |
| `volume` | `str` | Required | Existing version 2 Modal Volume name matching `[A-Za-z0-9_.-]{1,64}` (cannot match an `ap-` App ID). |
| `environment` | `str \| null` | `null` | Modal environment name matching `[A-Za-z0-9][A-Za-z0-9_.-]{0,63}` (cannot start with `en-`). |
| `image` | `str \| mapping \| null` | `null` | Digest-pinned Linux amd64 registry image or a [locked image mapping](https://docs.mivern.ai/forge/guides/build-a-modal-image). Required in the profile or step. |
| `registry_secret` | `str \| null` | `null` | Modal Secret name matching `[A-Za-z0-9_.-]{1,64}` (cannot match an `ap-` App ID). |
| `secrets` | `list[str]` | `[]` | Names of Modal Secrets in the profile's environment, each once, with the same name rule as `registry_secret`. Modal gives their variables to every step that runs with the profile. The names do not affect reuse. See [Give a step an API key or token](https://docs.mivern.ai/forge/guides/run-on-modal#give-a-step-an-api-key-or-token). |
| `placement` | `object \| null` | `null` | Optional mapping with `region` (one of `us`, `us-east`, `us-central`, `us-south`, `us-west`, `eu`, `eu-west`, `eu-north`, `eu-south`, `ap`, `ap-northeast`, `ap-southeast`, `ap-south`, `jp`, `kr`, `au`, `in`, `uk`, `ca`, `me`, `sa`, `af`, `mx`) and optional `provider` (`"modal"` or `null`). `instance_type` must be omitted for Modal. |
| `preemptible` | `bool` | `true` | Must be `true` for Modal GPU steps. |
| `max_queue_time` | `int \| float \| str` | `3600.0` (`1h`) | Positive seconds or duration text. `max_queue_time + max_duration + 30s` must stay below `7d`. |

See [Run a step on Modal](https://docs.mivern.ai/forge/guides/run-on-modal) to configure and run a profile.

For both profiles, follow [Build a GPU image from a lock file](https://docs.mivern.ai/forge/guides/build-a-gpu-image) to build and pin the image.

## Vast.ai compute profile

Load a Vast.ai compute profile with `load_profile("vast.yaml")` or pass `--profile vast.yaml` to the CLI. All prices are in USD.

```yaml
provider: vast
max_price_per_hour: 0.35
max_price_per_gb: 0.02
storage:
  kind: r2
  account: "00000000000000000000000000000000"
  bucket: my-forge-files
  root: training
  jurisdiction: default
image: ghcr.io/example/forge-gpu@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
max_queue_time: 20m
datacenter: true
placement:
  region: US
min_cuda: 12.4
preemptible: false
```

| Field | Type | Default | Allowed values and rules |
| --- | --- | --- | --- |
| `provider` | `str` | Required | Literal `"vast"`. |
| `max_price_per_hour` | `float` | Required | Finite number `> 0`. Maximum hourly USD price for GPUs and disk together. |
| `max_price_per_gb` | `float` | Required | Finite number `>= 0`. Maximum USD price per GB of transfer in each direction. |
| `storage` | `object` | Required | Cloudflare R2 location for step inputs, outputs, checkpoints and logs. See fields below. |
| `image` | `str \| null` | `null` | Linux `amd64` container image pinned with `@sha256:` and 64 lowercase hex digits. Required in either the profile or `steps.<name>.compute.image`. Must include `python3` (`>= 3.11`), `pydantic`, `pyyaml`, `boto3` and your step's packages. |
| `max_queue_time` | `int \| float \| str` | `1200.0` (`20m`) | Positive seconds or duration text. `max_queue_time + max_duration + 10m` must be `<= 7d`. |
| `datacenter` | `bool` | `true` | `true` rents verified datacenter machines only. `false` also allows verified machines outside datacenters. Unverified machines are never rented. |
| `placement` | `object \| null` | `null` | Optional mapping with `region` only, set to a 2-letter uppercase country code such as `US`, or a Vast.ai region code (`AF`, `AS`, `EU`, `LC`, `NA`, `OC`). |
| `min_cuda` | `float \| null` | `null` | Finite number `> 0` such as `12.4`. Minimum CUDA version on rented machines. |
| `preemptible` | `bool` | `false` | Must be `false` or omitted. Forge does not use interruptible instances on Vast.ai. |

### `storage` fields

| Field | Type | Default | Allowed values and rules |
| --- | --- | --- | --- |
| `kind` | `str` | Required | Literal `"r2"`. |
| `account` | `str` | Required | 32-character Cloudflare account ID matching `[0-9a-f]{32}`. |
| `bucket` | `str` | Required | Bucket name of 3 to 63 lowercase letters, digits and hyphens, starting and ending with a letter or digit. |
| `root` | `str` | `""` | Optional folder path inside the bucket, with no leading `/`, `.` or `..` segments. |
| `jurisdiction` | `str` | `"default"` | Cloudflare R2 jurisdiction, one of `"default"`, `"eu"`, `"us"` or `"fedramp"`. |

A Vast.ai profile has no `secrets` field. The machine belongs to another person, who could read the values.

See [Run a step on Vast.ai](https://docs.mivern.ai/forge/guides/run-on-vast) to configure keys, check costs and run a profile.
