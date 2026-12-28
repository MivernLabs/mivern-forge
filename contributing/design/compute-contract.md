# Compute contract

This page is a specification. [Local compute](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/compute-contract.md#local-compute), [The wrapper on a
worker](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/compute-contract.md#the-wrapper-on-a-worker) and [Remote steps in a run](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/compute-contract.md#remote-steps-in-a-run) are Done. The
per-step Modal adapter is Done and has replaced the serial worker. Offline tests
use native SDK payloads, and a [live run](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-gpu-run.md)
exercised step placement and output transfer. The remaining work is marked
Planned or Proposed. This page defines what a compute
adapter must provide so that Forge can place one step on a machine, watch it, stop it and collect
its result. It implements the decisions recorded in [issue
#10](https://github.com/MivernLabs/mivern-forge/issues/10) and maps every field and operation to
Modal and to SkyPilot. Local compute has its own section. Writing it against both providers first
keeps the contract from taking Modal's shape.

The local and Modal compute adapters are Done. The SkyPilot adapter is Planned (Q7).
The [execution guarantees](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/guarantees.md) define G1 to G14.

Forge runs on one machine, keeps its state there and submits jobs from there. A worker reads its
inputs, writes files and a receipt into its own attempt directory, and never writes state. The
guarantees page describes that model and defines the terms used here.

## How to read this page

The labels Done, Planned and Proposed, and the places where each decision is recorded, are
explained in [How to read this page](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/guarantees.md#how-to-read-this-page) of the guarantees.
Within a Planned section, field names, record layouts, variable names and defaults are Proposed
unless the row cites a decision.

Forge does not train. A training framework runs inside a step and owns any parallelism inside
that one job. This contract only places the job, tells it its topology and collects its result.

## Forge today

This section is Done.

- A step can have a compute request, `Compute` in Python or `compute` in YAML
  ([records.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/records.py)). Forge runs it through
  [local compute](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/compute-contract.md#local-compute) or through Modal. A separate Modal profile enables offline planning
  ([planning.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/planning.py#L427)).
- A Modal compute profile places each requested step in a detached app with one
  function call. The adapter requests CPU, GPU, memory and disk according to the
  step and records the app ID and call ID as they arrive.
  [Modal submission](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/modal.py#L564-L600).
- Forge uploads local inputs and uses a version 2 Modal Volume for the files of
  the steps it places there. The Volume can also hold outputs passed from one
  step to another. [Input placement](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/runner.py#L989-L1009)
  [Volume resolution](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/modal.py#L190-L207).
- The worker image can be a digest-pinned registry reference
  ([images.py, line 24](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/images.py#L24)).
- A Modal step can use a locked image. Forge selects and hashes the Linux wheels before hosted work, then builds the image after checking step Secrets and before opening an attempt. A build shares its answer within the run and has an hour of its own. The job starts from the returned Modal image ID.
- For Modal, Forge stages the job under `/forge-job` and the bootstrap under `/root`. The image
  supplies `python` and `pip` on `PATH`, Pydantic, PyYAML and the step's dependencies.
  [Modal submission](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/modal.py#L481-L485),
  [Modal registry image requirements](https://modal.com/docs/reference/modal.Image#from_registry).
- On Vast.ai, the image supplies `python3` (3.11 or later) on `PATH`, Pydantic, PyYAML, boto3 and
  the step's dependencies. The supervisor unpacks the job in `forge-job` below `TMPDIR` or `/tmp`.
  The instance request sends the image reference and supervisor command without a registry login.
  [Vast.ai supervisor](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/vast_supervisor.py#L297-L310),
  [Vast.ai instance request](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/vast_client.py#L335-L345).
- The [GPU image guide](https://docs.mivern.ai/forge/guides/build-a-gpu-image) shows how to build
  one image for both providers and pin its digest in a profile.
- A search of `src/` and `pyproject.toml` for `skypilot` finds nothing, so Forge has no SkyPilot
  code or dependency today.

## Contract overview

Planned by the remote adapter defaults in issue #10, which require plan-time capability checks, a
job record under the execution key, status, cancel, reattach and an outer timeout. The operation
names and `lookup` are Proposed. A compute adapter works on one step attempt at a time. Forge
owns the graph and the state. The adapter owns one provider.

| Operation | When it runs | What it returns |
| --- | --- | --- |
| `check(request)` | At plan time, before any spending. | `supported`, or `unsupported` with a reason per field. A feasibility answer, not a promise that capacity exists. |
| `submit(attempt, request)` | After Forge has saved the attempt row (G6). | Each provider ID as the provider returns it. |
| `lookup(execution_key)` | After an ambiguous submit (G7). | Exactly one job, none, or several. |
| `status(job)` | While Forge waits, and when it runs again. | One contract status, plus the raw provider status. |
| `cancel(job)` | On an explicit user cancel, on run failure, and at the deadline (G11). Ctrl-C does not cancel a remote job (G10). Forge saves the reason on the attempt row first. | The status after the request. |
| `reattach(job)` | When Forge runs again (G10). | A handle that supports `status` and `cancel`. |

Every operation is bounded by a timeout and reports `unknown` when the provider does not answer.
The timeout is Planned for Modal. There, only the container list has a time limit, and Forge sets
none on the calls of the SDK. No operation other than `submit` starts work. Before any of them is
used to judge an attempt, Forge applies the order of checks in the guarantees. An accepted result,
or a receipt that Forge can accept, wins.

The adapter also reads and writes one file location for its provider. The Modal operations are
Done and tested with native SDK payloads offline. A version 2 Volume gives Forge a 30-second wait
for late files. [ModalVolume](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/modal.py#L180)
implements these operations. OQ-C3 decides the SkyPilot calls.

| Operation | What it does | Modal |
| --- | --- | --- |
| `list(path)` and `read(path)` | Reads receipts and outcome records from the Forge machine. | `Volume.listdir` and `Volume.read_file` ([Modal Volume reference](https://modal.com/docs/reference/modal.Volume)). |
| `upload(files)` and `download(files)` | Copies files only when a consumer runs in another location. | `Volume.batch_upload` and `Volume.read_file` (same page). |

Reattach works from the machine that holds the workspace. On Modal it also needs the same Modal
workspace and environment. On SkyPilot it needs the same API server.

## What the user writes

Planned by the authoring rule in issue #10. A step says what compute it needs. A separate profile
file says where that compute comes from. With no profile, it comes from the machine that runs
Forge. The same pipeline can then run locally, on Modal or through SkyPilot by changing only the
profile. The step fields and Modal profile file are Done. Python planning accepts the profile
through [`Pipeline.plan`](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/authoring.py#L968) or
[`compile_pipeline_spec`](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/planning.py#L427). The
[profile loader](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/profile.py#L100) checks the YAML and rejects
unknown fields. The `--profile` flag of `forge plan`, `forge run` and `forge retry` is Done
([cli.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/cli.py)). The SkyPilot profile is Planned.

A step in the pipeline:

```yaml
steps:
  train:
    operation: {python: ./steps.py:train}
    inputs: {web: step://clean_web/result}
    compute: {gpus: 1, device_type: h100, max_duration: 4h}
```

The same request in Python is
`Step("train", train, compute=Compute(gpus=1, device_type="h100", max_duration="4h"))`.

Two profiles, each in its own file:

```yaml
# modal.yaml
provider: modal
volume: my-forge-files
environment: main
image: ghcr.io/me/train@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
placement: {region: us-east}
preemptible: true
max_queue_time: 1h
```

```yaml
# skypilot.yaml. Phase 3b adds the file location key (OQ-C3).
provider: skypilot
placement: {provider: aws, region: us-east-1}
image: ghcr.io/me/train@sha256:...
```

The command is `forge run pipeline.yaml --profile modal.yaml --allow-modal`. The existing rule
stands that a hosted Modal run needs `--allow-modal` ([cli.md](https://docs.mivern.ai/forge/reference/cli)). `forge plan` with a
profile asks no provider. Approval flags are optional for planning. If supplied, each flag must
match the profile's provider.

- `gpus` sets `gpus_per_node` in the request below. The other step fields keep the names in that
  table.
- The Modal profile sets `provider`, `volume`, `environment`, `image`, `placement`,
  `preemptible` and `max_queue_time`. The profile's `registry_secret` names the Modal Secret
  for pulling a private image. Its `secrets` names the [Modal Secrets of a step](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/compute-contract.md#modal-secrets-of-a-step).
  A step can override only `image` from those settings.
  ([profile.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/profile.py#L32),
  [records.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/records.py#L174))
- A step with no `compute` runs on the Forge machine, with or without a profile.
- A step with `compute` and no profile also runs on the Forge machine. If that machine cannot meet
  the request, `forge plan` says so and nothing runs. Forge never picks a paid provider on its
  own.

## Local compute

This section is Done, by the authoring rule in issue #10. The Forge machine is a compute target like
any other, and Forge needs no cloud account to use it. Steps without a compute request run in the
Forge process. A step with one goes through the local adapter
([steps.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/steps.py)), and
[test_compute_steps.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_compute_steps.py) covers it.

- The adapter runs each such step under the same wrapper as a remote step, in its own process
  group. Forge can then choose the GPUs the step sees and stop the step at its limit.
- The new process builds the step from a declaration of that one step, and compares its source
  files, packages and parameters with the plan before step code runs
  ([worker.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/worker.py)). A Python step function therefore needs a
  name at the top level of a file, and a registered operation needs YAML with a registry.
- `check` compares the request with the GPUs, CPU, memory and disk that the machine has. A
  request for an `h100` on a machine without one fails at plan time. Forge does not hold the step to
  its CPU, memory and disk floors, and does not reserve them.
- A local step may leave out `device_type`. Forge then uses the GPU it finds, and that model
  enters the result key. A mixed machine needs the field.
- Within one workspace, Forge never gives one GPU to two steps at once. A step waits until enough
  GPUs are free, and uses one of the `concurrency` slots of the run while it waits. Forge does not
  coordinate two workspaces on one machine. To split the GPUs between them, set
  `CUDA_VISIBLE_DEVICES` for each, which the adapter respects.
- Two steps that run at the same time get different values of `FORGE_MAIN_PORT`.
- The step runs in the current Python environment, without an image. The result key of a
  callable step covers the packages installed there. A registered operation keeps its own
  environment digest ([Environment](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/identity.md#environment)). A local result and a result from an
  image have different keys.
- `max_duration` is optional. A step with `image` needs a compute profile
  ([inventory.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/inventory.py#L155)).
- Files stay in the workspace, so nothing is uploaded. The wrapper copies each complete checkpoint
  from the step's work folder to the attempt's folder, so a checkpoint uses its size twice while the
  trainer keeps its own copy.
- The step runs as the same user as Forge and inherits its environment, as local steps do today.
  G13 covers remote workers only.
- One machine with several GPUs works. Several local machines need SkyPilot or a later adapter.

When Forge stops, its local steps stop too. That includes Ctrl-C and a killed Forge process. G10
covers remote jobs only.

1. Forge saves the process group ID on the attempt row before step code runs. The wrapper puts the
   execution key in the step's environment, and child processes inherit it. The wrapper itself does
   not carry the key.
2. The wrapper holds the read end of a pipe, and only Forge holds the write end. When the pipe
   closes, the wrapper kills the step's process group. After every end of a step, also a success, it
   then kills each other process of the same user that carries the key. Plain `torchrun` needs that,
   because it starts each training process in a session of its own. The wrapper saves the receipt or
   the outcome only after that search has found no process any more.
3. If the wrapper died as well, the next Forge looks at each process in the saved group and kills
   those that carry the execution key. The key tells them apart from an unrelated group that got
   the same ID later. This works even when the first process of the group has exited. It then does
   the same search for processes outside the group.
4. If Forge cannot read the environment of a process in that group, the attempt is `unknown`.
   Forge kills nothing, keeps the GPUs reserved, prints the process IDs and does not go on with that
   run.

The next Forge then applies the [order of checks](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/guarantees.md#order-of-checks) to each attempt
that a stopped Forge left. A step that finished keeps its result, also when the next command is a
cancel. A step that failed for its own reason fails its run, so a plain restart does not repeat it.
A step whose receipt names a missing file stays `unknown` with free GPUs. A cancel then ends the
run, because no process is alive.

Forge does not reuse the GPUs, start another attempt or give the run a final status until the old
processes are gone. A process outside the group escapes the search in these cases.

- It was started without the execution key, or runs as another user.
- Forge cannot read its environment. macOS hides the environment of the programs that come with the
  system, such as `/bin/sleep`.
- Its parent started it and ended while Forge listed the processes.
- It belongs to a Forge run inside the step. That run ends its own steps as soon as it has lost its
  Forge process, which can be a moment after the outer step has its receipt.

Forge does not search on Modal and Vast.ai. There, such a process ends with its container or its
machine.

The provider tables below cover Modal and SkyPilot, because those are the two that Forge reaches
over a network.

## Resource request

Planned by Q3 for the identity column, and by the issue #10 scope for nodes, GPUs and storage.
Modal step and profile settings, `nodes` included, are Done in [`Compute`](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/records.py#L153)
and [`ModalProfile`](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/profile.py#L32). SkyPilot
settings are Planned. Durations are written like `30m` or `4h`.

| Field | Meaning | Default | In the result key |
| --- | --- | --- | --- |
| `nodes` | Number of nodes. Every other amount in the request is for one node. Modal takes 1 to 32, and this machine takes 1. | 1 | Yes, through world size. |
| `gpus_per_node` | GPU count on each node. 0 means a CPU step. | 0 | Yes, through world size. |
| `device_type` | The accelerator model from Forge's own vocabulary, such as `h100` or `a100-80gb`, or `cpu`. See "Device type". | `cpu` when `gpus_per_node` is 0. A local GPU step uses the GPU that Forge finds. Required for a remote GPU step. | Yes (Q3). |
| `precision` | The numeric precision the trainer runs, such as `bf16`. Forge passes it to the step as `FORGE_PRECISION`. | None. The step decides. | Yes (Q3). |
| `world_size` | Derived, never set by hand. `nodes * gpus_per_node` for GPU steps, and `nodes` for CPU steps. | Derived | Yes (Q3). |
| `cpu`, `memory` | Floors per node. CPU in cores, memory in MiB. | Provider default | No. |
| `local_disk` | Scratch space per node in GiB. It holds the outputs and checkpoints before upload. | Provider default | No. |
| `provider`, `volume`, `environment` | Profile settings for the compute provider and file location. | Modal and a Volume name are required in the Modal profile. Environment is optional. | No. |
| `image` | A registry digest or, on Modal, a locked uv project. A step can override the profile image. | From the profile. None on local compute. | Yes, by registry digest or locked image identity (G4). |
| `registry_secret` | A Modal Secret name for a private image, set in the profile. | None. | No. |
| `secrets` | Names of Modal Secrets whose variables the step gets, set in the Modal profile. Never a value. | None. | No. |
| `preemptible` | Whether the step accepts capacity the provider can reclaim, set in the profile. | The provider's standard capacity. That is preemptible on Modal and on-demand on SkyPilot. | No. |
| `placement` | Region for Modal. SkyPilot plans also support a cloud provider and instance type. | From the profile | No (Q3). |
| `max_queue_time` | How long the attempt may wait before its first start, set in the profile. | `1h` | No. |
| `max_duration` | How long the attempt may run after its first start, restarts included. | Required for a remote step | No. |
| `inputs` | Exact artifact references the step reads. A list of step outputs has one for each entry, for example `all.0`. | From the step | Yes, through the input identities. |
| `resume_checkpoint` | One verified checkpoint to resume from (G12). `forge retry --checkpoint` sets it. | None. The step then uses the newest good one. | No. It is execution state for the same result. |

Placement also sets the file location of the step's outputs. `forge plan` reports each input that
must be copied from another location first. The report is Done
([cli.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/cli.py)).

A local `FilesAdapter` step publishes a file or directory through the same artifact handoff as
any local callable. A compute consumer receives its verified files at the worker. Planning the
consumer needs no provider call. See [the offline planning test](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_files_adapter.py).

## Device type

The Modal planner's exact device mapping is Done
([modal_limits.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/modal_limits.py#L13)).
`device_type` names the accelerator model. The trainer sees the
model, and precision support differs between models, so the model is what Q3 calls
trainer-visible. Forge keeps its own model vocabulary, and each adapter maps it to provider
names.

- An adapter requests the exact model. Modal "may automatically upgrade a `gpu="H100"` request to
  run on an H200", and `gpu=H100!` avoids that. Modal may also run an `A100` request on an 80 GB
  A100 ([Modal GPUs](https://modal.com/docs/guide/gpu)). The Modal adapter therefore requests
  `H100!` and the sized A100 names. In a [run on Modal](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-gpu-run.md),
  `T4` gave a `Tesla T4` and `A10` gave an `NVIDIA A10`. Live allocation of the other models is
  `unverified`.
- Proposed. A fallback list must keep every Q3 setting. A list that keeps the count and changes
  the model, such as `["H100:8", "A100-80GB:8"]`, yields two result keys, so Forge plans it as two
  separate requests.
- Done. The worker reads the device it received before it runs step code
  ([remote_worker.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/remote_worker.py#L601-L610)). A mismatch is an
  infrastructure failure. The receipt records the device that ran.

## Capability checks

The offline Modal check is Done ([modal_limits.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/modal_limits.py#L91)).
The compiler reports every failing step and field together
([planning.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/planning.py#L332)), and `forge plan` prints each note
on a step. The adapter's Volume check is Done
([ModalVolume._open](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/modal.py#L190)). The SkyPilot checks are Planned.

| Check | Modal | SkyPilot |
| --- | --- | --- |
| Execution time | Require `max_duration` and reject it when it exceeds 24 hours with the finish margin, or is not longer than that margin. Modal allows a function timeout from one second to 24 hours ([Modal timeouts](https://modal.com/docs/guide/timeouts)). | No provider limit on running time ([SkyPilot YAML spec](https://docs.skypilot.ai/en/latest/reference/yaml-spec.html)). The wrapper enforces `max_duration` (G11). |
| Device type | Require an exact model for a GPU step. The Forge names are `t4`, `l4`, `a10`, `l40s`, `a100-40gb`, `a100-80gb`, `h100`, `h200`, `b200`, `b300` and `rtx-pro-6000` ([Modal GPUs](https://modal.com/docs/guide/gpu)). | Map the model to a SkyPilot accelerator name and ask the optimizer whether an enabled cloud offers it. `sky launch` has `--dryrun`, and `sky jobs launch` documents none ([SkyPilot CLI](https://docs.skypilot.ai/en/latest/reference/cli.html)). Calling the optimizer from Python for a managed job is `unverified`. |
| GPUs per node | Reject more than 8 GPUs per container, or more than 4 for A10. Modal lists RTX PRO 6000 without a model-specific count limit. Forge applies its general limit of 8 ([Modal GPUs](https://modal.com/docs/guide/gpu)). | Through the optimizer, as above. |
| Precision | Use Forge's static precision table. It has `fp32`, `fp16`, `bf16` and `tf32` for the Blackwell models ([NVIDIA HGX](https://www.nvidia.com/en-us/data-center/hgx/), [NVIDIA RTX Blackwell](https://www.nvidia.com/content/dam/en-zz/Solutions/design-visualization/quadro-product-literature/pdf/NVIDIA-RTX-Blackwell-PRO-GPU-Architecture-v1_1.pdf#page=15)). | Same table. |
| Attempt length | Reject `max_queue_time` plus `max_duration` and the finish margin of 7 days or more, because a start marker entry can expire after that (G9). | Set in phase 3b with the marker. |
| Replay safety | Accept any step. The plan notes that a preemptible step that is not replay-safe may end as `replay-refused` ([provider_rules.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/provider_rules.py), [Modal preemption](https://modal.com/docs/guide/preemption), G9). | Reject a step that is not replay-safe until phase 3b provides an equal marker. |
| Nodes | Done. Reject more than 32 nodes. Modal also allows at most 256 GPUs per cluster, which 32 nodes with at most 8 GPUs never exceed ([Modal multi-node clusters](https://modal.com/docs/guide/multi-node-clusters)). | Reject `nodes > 1` on Vast.ai, which declares multi-node unsupported ([vast.py at v0.15.0, lines 28 to 31](https://github.com/skypilot-org/skypilot/blob/v0.15.0/sky/clouds/vast.py#L28-L31)). Other clouds go through the optimizer. |
| Partial nodes | Done. Reject a multi-node request that does not use every GPU on each node. "Clustered functions must use the full number of GPUs per node" ([Modal multi-node clusters](https://modal.com/docs/guide/multi-node-clusters)). A full node has 4 A10 GPUs, or 8 of another model ([Modal GPUs](https://modal.com/docs/guide/gpu)). That page gives no count for RTX PRO 6000, so Forge rejects this model on several nodes. | No such rule is documented. |
| CPU-only multi-node | Done. Reject it. "CPU-only clustered functions are not supported" ([Modal multi-node clusters](https://modal.com/docs/guide/multi-node-clusters)). | Allowed. The YAML spec documents `num_nodes` without a GPU requirement ([SkyPilot YAML spec](https://docs.skypilot.ai/en/latest/reference/yaml-spec.html)). |
| CPU and memory | Require at least 0.125 cores and 128 MiB. Without a GPU, allow at most 64 cores and 336 GiB. The upper limits of a GPU step depend on the model, and Forge does not check them. Modal takes memory in MiB ([Modal resources](https://modal.com/docs/guide/resources)). | Convert memory from MiB to GB of 2^30 bytes, rounded up, and add `+` for "at least" ([SkyPilot YAML spec](https://docs.skypilot.ai/en/latest/reference/yaml-spec.html)). |
| Local disk | Reject more than 3.0 TiB. Modal's `ephemeral_disk` has that maximum, and a disk request raises the billed memory at a 20:1 ratio ([Modal resources](https://modal.com/docs/guide/resources)). | Map to `disk_size`, rounded up to whole gigabytes ([SkyPilot YAML spec](https://docs.skypilot.ai/en/latest/reference/yaml-spec.html)). Vast.ai declares `LOCAL_DISK` unsupported ([vast.py, lines 44 to 45](https://github.com/skypilot-org/skypilot/blob/v0.15.0/sky/clouds/vast.py#L44-L45)), which means attached instance storage and not `disk_size` ([cloud.py, lines 61 to 63](https://github.com/skypilot-org/skypilot/blob/v0.15.0/sky/clouds/cloud.py#L61-L63)). |
| Non-preemptible capacity | Reject `preemptible=false` for a GPU step. "The `nonpreemptible` parameter is not supported for GPU Functions" ([Modal preemption](https://modal.com/docs/guide/preemption)). | Accept it as on-demand capacity. `use_spot` defaults to on-demand ([SkyPilot YAML spec](https://docs.skypilot.ai/en/latest/reference/yaml-spec.html)). |
| Placement | Accept one documented container region through `region=`. It adds a price multiplier of 1.15 for broad regions and 1.75 for narrow ones ([Modal region selection](https://modal.com/docs/guide/region-selection)). Reject a pinned instance type or provider other than Modal, because Modal takes no instance type. | Map provider and region to `infra`, and instance type to `instance_type` ([SkyPilot YAML spec](https://docs.skypilot.ai/en/latest/reference/yaml-spec.html)). |
| Container image | Require a digest-pinned registry image or a locked uv project from the step or profile ([images.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/images.py)). | `image_id: docker:<image>` is documented for Azure, AWS, GCP and RunPod only ([SkyPilot YAML spec](https://docs.skypilot.ai/en/latest/reference/yaml-spec.html)). The Vast.ai driver in v0.15.0 reads a Docker image ([vast.py at v0.15.0, lines 205 to 208](https://github.com/skypilot-org/skypilot/blob/v0.15.0/sky/clouds/vast.py#L205-L208)), but Vast.ai image support is `unverified` until a phase 3b run exercises it. Reject an image-based step on any cloud outside the documented list until then. |
| File location | Done. Resolve the named Volume in the profile environment and require version 2 ([modal.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/modal.py#L190)). Version 2 holds at most 262,144 files in one directory, and each file must be under 1 TiB ([Modal Volumes](https://modal.com/docs/guide/volumes)). Planned: the wrapper fails a step whose output exceeds either limit. Forge does not check them yet. | Reject a step whose placement has no file location. OQ-C3 defines them. |
| Worker access | Done in the offline preview and job builder. Check planned workspace paths for steps that will launch and check the finished job for workspace paths and credentials ([remote_job.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/remote_job.py), G13). | Same. Also require the credential settings under "Worker access". |
| Controller survives a closed laptop | Not applicable. | Reject a local API server with consolidation mode forced on, because the controller would then stop with the laptop. A remote API server, or a local API server with the default separate controller, qualifies. Consolidation mode is on by default only for remote API servers ([SkyPilot config](https://docs.skypilot.ai/en/latest/reference/config.html)). |

## Time limits

Planned by the issue #10 defaults for an outer timeout, and by the project rule against unbounded
cost settings. G11 states the promise. Modal planning uses a 30-second finish margin
to leave time to publish final attempt records after step work. The planner applies it to
both the function timeout and the marker lifetime
([`FINISH_MARGIN_SECONDS`](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/modal_limits.py#L8),
[Modal timeouts](https://modal.com/docs/guide/timeouts)). The upload of the outputs counts as part of
`max_duration`, so a step with large files needs a longer one.

- Forge fixes `start_by` and `deadline` at submit. `start_by` is submit time plus
  `max_queue_time`, and `deadline` is `start_by` plus `max_duration`.
- `start_by` applies only to the first start. If that start is late, no restart may run the step
  either (G9).
- The stop time is the earlier of `deadline` and first start plus `max_duration`, minus a finish
  margin for the last upload. All restarts share it.
- At the stop time the wrapper kills the trainer and writes a `timed-out` outcome. It writes no
  receipt.

| Layer | Modal | SkyPilot |
| --- | --- | --- |
| Wrapper | Starts the trainer in its own process group, and kills that group at the stop time. | Same wrapper. |
| Queue | Modal documents no limit on queue time. Its timeout "does not include scheduling time" ([Modal timeouts](https://modal.com/docs/guide/timeouts)). The wrapper runs no step code on a first start after `start_by`. | `job.wait_for_scheduling_timeout`, set from `max_queue_time`, cancels a job that has not started. Recovery does not arm it again ([SkyPilot YAML spec](https://docs.skypilot.ai/en/latest/reference/yaml-spec.html)). |
| Second limit | Done in [submit](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/modal.py#L511). Function `timeout` is the smaller of `max_duration` plus the margin and the time to `deadline`, rounded down to seconds. Each restart gets the full timeout again, and a function can run "a handful of seconds longer" ([Modal timeouts](https://modal.com/docs/guide/timeouts)). | `timeout -k` around the wrapper, set at each start. It ends the wrapper, grace period included, by the stop time plus the margin. If no time is left, the job exits first, because GNU `timeout` reads 0 as no limit ([GNU coreutils](https://www.gnu.org/software/coreutils/manual/html_node/timeout-invocation.html)). |
| Forge | Calls `cancel` at the deadline when it is running. | Same. |

The second limit matters only when the wrapper itself hangs. The two providers differ.

- On Modal the function timeout is fixed at submit. A wrapper that hangs after a restart can let
  the trainer run for up to `max_duration` plus the margin, counted from that restart. Forge
  accepts this and adds no watchdog (the hung-wrapper rule in issue #10). Modal's own overshoot of
  a few seconds comes on top.
- On SkyPilot, `timeout` signals only the wrapper and its own group, so the trainer's group can
  survive it. The job then ends, and SkyPilot releases the machine. That this stops the trainer is
  `unverified`. A phase 3b live test must show, with Forge off, that the wrapper and the trainer
  are both gone by the stop time plus the margin. If they are not, the shell must kill the
  trainer's group itself.

Forge limits step work, not every provider charge. These can still bill after the deadline while
Forge is not running.

- On Modal, a start whose wrapper hangs bills until that start's function timeout.
- On SkyPilot, a recovery provisions a machine, and the wrapper on it then exits at once. The
  wait for capacity has no documented limit.
- On SkyPilot, the jobs controller is SkyPilot's own infrastructure, not a Forge server (default
  9). A separate one bills as "a small on-demand CPU VM or Kubernetes pod" until it stops
  ([SkyPilot managed jobs](https://docs.skypilot.ai/en/latest/examples/managed-jobs.html)).

## Job records

Planned by the issue #10 defaults and by Q4. Field names and layout are Proposed. Forge's own
records are rows in local state. The receipt and the outcome are files in the attempt directory, and
each carries a digest of its own content (G14). The start marker is a provider entry without a
digest. The [state and receipt format](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/state-format.md) defines the tables and files.

| Record | Where | Written by and when | Fields and purpose |
| --- | --- | --- | --- |
| Attempt | State | Forge, before submit. | The execution key, run ID, step name, result key, adapter, whole request, file location with the Volume ID, both time limits and the creation time. |
| Provider IDs | State, on the attempt row | Forge, each one as soon as the provider returns it, before any wait (G6). | Modal app ID, then function call ID. SkyPilot launch request ID, then managed job ID. |
| Start marker | A `modal.Dict` entry on Modal. Set in phase 3b on SkyPilot. | The wrapper, before step code. Only the first start adds it. | Generation ID, start time, function call ID, run ID, step name and result key. It detects a restart (G9), finds a Modal job (G7) and fixes the stop time (G11). |
| Receipt | Attempt directory | The wrapper, last. | One entry per declared output with its artifact identity, sizes and SHA-256 digests, and the device that ran. Forge accepts the result from it (G1). |
| Outcome | Attempt directory | The wrapper, once per generation that ends without a receipt. | One of the outcomes under "Retry classes". |

### Provider job identity

The Modal adapter is Done. Its SDK tests use native response payloads offline.
([submit](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/modal.py#L511),
[lookup](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/modal.py#L620),
[test_modal_compute.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_modal_compute.py))

| Item | Modal | SkyPilot |
| --- | --- | --- |
| Provider IDs | The adapter calls the runner to save the ephemeral app ID before `spawn` and the function call ID as soon as `spawn` returns ([modal.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/modal.py#L588-L600)). | `sky.jobs.launch` returns a request ID, and the result of that request holds the job IDs ([SkyPilot SDK](https://docs.skypilot.ai/en/latest/reference/api.html)). Between the two, Forge resolves the stored request ID first and falls back to the name lookup. |
| Caller-chosen name | The app name is `forge-<execution key>`. The adapter uses the app description to find the marker when it polls a saved call ([modal.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/modal.py#L660-L669)). | The job name, set with `-n` or `name` ([SkyPilot managed jobs](https://docs.skypilot.ai/en/latest/examples/managed-jobs.html)) and derived from the execution key. Name length, characters and uniqueness are `unverified`. |
| Lookup by execution key | Forge reads the start marker. The wrapper put the ID from `modal.current_function_call_id()` in it ([Modal reference](https://modal.com/docs/reference/modal.current_function_call_id)). A job that has not started has no marker, so its step stays unresolved until it starts. | `sky.jobs.queue_v2` with `name_match` ([sdk.py at v0.15.0, lines 346 to 374](https://github.com/skypilot-org/skypilot/blob/v0.15.0/sky/jobs/client/sdk.py#L346-L374)). It matches substrings ([state.py at v0.15.0, line 1932](https://github.com/skypilot-org/skypilot/blob/v0.15.0/sky/jobs/state.py#L1932)), so Forge keeps only exact names. Several exact matches make the step unresolved (G7). |

An app ID without a function call ID is an ambiguous submit. Forge does not stop that app on its
own, because the job may be healthy and only slow to start.

## Status

Planned by the issue #10 defaults. Forge never treats a provider status as completion. Only an
accepted result completes a step (G1). The contract statuses and mappings are Proposed. SkyPilot
states come from `ManagedJobStatus` in
[state.py at v0.15.0, lines 368 to 427](https://github.com/skypilot-org/skypilot/blob/v0.15.0/sky/jobs/state.py#L368-L427).

| Contract status | Modal | SkyPilot |
| --- | --- | --- |
| `queued` | No start marker, and `get(timeout=0)` has no output. Modal documents no status method that separates queued from running ([Modal FunctionCall](https://modal.com/docs/reference/modal.FunctionCall)). | `PENDING`, `STARTING`, and `SUBMITTED`, which v0.15.0 keeps only to read old databases. |
| `running` | A start marker exists, and `get(timeout=0)` has no output. | `RUNNING`, and `WINDING_DOWN`. |
| `restarting` | Not reported. Forge shows `running`. | `RECOVERING`. |
| `cancelling` | Forge requested cancel and the app is not yet stopped with zero tasks. | `CANCELLING`. |
| `exited` | `get` returns a value or raises the step's exception, and the app is stopped with zero tasks. While a task still runs, the status stays `running`. An app that stopped without an output, or whose container failed to start, is `exited` too. `get` can also raise `OutputExpiredError`, because results are kept for 7 days after completion ([Modal job queue](https://modal.com/docs/guide/job-queue)). The call has then ended with an unknown cause. A receipt means success. Otherwise the outcome record gives the class. | `SUCCEEDED` and `FAILED`, classified by the receipt or the outcome record. `FAILED_SETUP` and `FAILED_PRECHECKS`, which can have no outcome record and are deterministic failures, so they count as code-class. `FAILED_NO_RESOURCE`, which is infrastructure-class. `FAILED_CONTROLLER`, which is infrastructure-class and also triggers a check that the cluster was released. |
| `timed_out` | `get` raises `modal.exception.FunctionTimeoutError` ([Modal timeouts](https://modal.com/docs/guide/timeouts)), and the app is stopped with zero tasks. | Not a SkyPilot status. See "Retry classes". |
| `cancelled` | Forge requested cancel and the app has stopped with no containers ([modal.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/modal.py#L645-L650)). | `CANCELLED`. The v0.15.0 source says the cluster "has been cleaned up" in that state. A scheduling timeout also "ends CANCELLED" ([SkyPilot YAML spec](https://docs.skypilot.ai/en/latest/reference/yaml-spec.html)). If Forge did not ask for the cancel, it records no capacity, which is infrastructure-class. |
| `unknown` | The provider did not answer. | The API server did not answer. |

`get(timeout=0)` raises Python's built-in `TimeoutError` when the call has no output yet
(`modal/_functions.py`, lines 269 to 284 and 2430 to 2450 in the 1.7.0 package).
`OutputExpiredError` and `FunctionTimeoutError` subclass `modal.exception.TimeoutError`
([Modal exceptions](https://modal.com/docs/reference/modal.exception)), so `status` handles each
of the three on its own.

Done in the Modal adapter. One container can settle the call while an older one still uploads
its receipt. The adapter waits for zero containers, calls `App.stop()`, and returns `exited` or
`timed_out` once the app is stopped with zero containers. It reads app state
through `App.info(refresh=True)` and lists containers with
`python -P -m modal container list --app-id <id> --json` in the profile environment. The command has
a 10-second timeout. Tests replace the SDK transport and the command.
([modal.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/modal.py#L686-L701),
[test_g11_attempt_limits](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_modal_compute.py#L699))

On SkyPilot, routine status calls pass `refresh=False`, because `refresh=True` restarts a stopped
jobs controller
([sdk.py at v0.15.0, lines 346 to 374](https://github.com/skypilot-org/skypilot/blob/v0.15.0/sky/jobs/client/sdk.py#L346-L374)).
Reattach passes `refresh=True` only when a record shows an active job.

## Cancel and reattach

Planned by the issue #10 defaults and G10.

| Operation | Modal | SkyPilot |
| --- | --- | --- |
| Cancel | Done in the adapter. Call `FunctionCall.cancel(terminate_containers=True)`, then stop the attempt's app ([modal.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/modal.py#L703-L720)). With only the app ID recorded, an explicit cancel still stops the app. Forge reports `cancelled` only after the app shows stopped with zero tasks. | `sky.jobs.cancel(job_ids=[...])`, or by `name`. It returns a request ID ([SkyPilot SDK](https://docs.skypilot.ai/en/latest/reference/api.html)). Forge records that request ID and reports `cancelled` only after `status` shows `CANCELLED`. |
| Reattach | Done in the adapter. `modal.FunctionCall.from_id(call_id)` rebuilds the handle ([Modal FunctionCall](https://modal.com/docs/reference/modal.FunctionCall)). The output stays readable for 7 days after completion ([Modal job queue](https://modal.com/docs/guide/job-queue)). Forge does not depend on that output, because the result is in the receipt. | `sky.jobs.queue_v2` with `job_ids`, and `sky.jobs.tail_logs` by job ID ([SkyPilot SDK](https://docs.skypilot.ai/en/latest/reference/api.html)). The managed-jobs controller keeps the job running without Forge ([SkyPilot managed jobs](https://docs.skypilot.ai/en/latest/examples/managed-jobs.html)). |

## Retry classes

Planned by the issue #10 defaults, which separate infrastructure and code failures. The other
classes and the defaults are Proposed. For local steps the classes, the automatic new attempts and
`forge retry` are Done ([test_step_retry.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_step_retry.py)). Forge reads the
outcome only after the order of checks finds no receipt that it can accept. Any automatic new
attempt also needs a replay-safe step (G8). If a receipt has an unknown version, or fails check 6
under [Receipt](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/state-format.md#receipt) because a file is missing or has the wrong size, the step
is `unknown` and gets no class. Otherwise the first rule that applies gives the class.

- If Forge cancelled the job at its deadline, or the provider reports a timeout, it is `timed-out`.
- If the user cancelled the job, or Forge cancelled it because the run failed, it is `cancelled`.
- If a receipt fails one of checks 2 to 5 under [Receipt](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/state-format.md#receipt), it is
  `receipt-invalid`.
- If there is an outcome record, the newest one gives the class.
- A SkyPilot status that the status table ties to a class keeps that class.
- If the provider no longer holds the call's result, the step is `unknown`.
- If the provider reports success, the step is `unknown` (see the order of checks).
- SkyPilot reports no timeouts. There, it is `timed-out` if its stop time had passed when Forge
  first saw that it ended. Forge cannot tell the two cases apart, so it leaves the choice to the
  user.
- Otherwise it is an infrastructure failure.

| Outcome | Examples | Forge rule |
| --- | --- | --- |
| `infrastructure-failure` | Preemption, node loss, container crash outside step code, provisioning failure, no capacity, a first start after `start_by`, controller failure, wrong device received. | A new attempt, up to `max_infrastructure_retries` for one step in one run, which is 2. A provider restart of the same attempt follows G9. |
| `code-failure` | The step raised an exception, the trainer exited non-zero, setup or prechecks failed, a source file does not match its digest, or the checkpoint that the user named is missing or damaged. | No automatic retry. `max_code_retries` defaults to 0. |
| `timed-out` | Step work reached the stop time, or the second limit ended a hung wrapper. | No automatic retry. |
| `replay-refused` | A provider restarted a step that is not replay-safe. | No automatic retry. |
| `cancelled` | The user cancelled the run, or another step failed it. | No automatic retry. |
| `receipt-invalid` | A receipt names an output that the step did not declare. Forge or its wrapper has a fault. | No automatic retry. |
| `input-corrupt` | An input file does not match its recorded digest. | No automatic retry. Forge marks the producer's result corrupt and fails the run (G3). |

After any of these outcomes the user can approve one more attempt with `forge retry` (G8).

| Provider setting | Modal | SkyPilot |
| --- | --- | --- |
| Code retries off | `retries=0` ([modal.py, line 576](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/modal.py#L576)). | `max_restarts_on_errors` left at its default. User-code failures "are not retried by default" ([SkyPilot managed jobs](https://docs.skypilot.ai/en/latest/examples/managed-jobs.html)). |
| Infrastructure restarts | Cannot be turned off for GPU functions ([Modal preemption](https://modal.com/docs/guide/preemption)). In ephemeral apps, container crashes are retried until a failure rate is exceeded ([Modal retries](https://modal.com/docs/guide/retries)). Whether a preemption restart counts against `retries` is `unverified`. | On by default. `EAGER_NEXT_REGION` is the default strategy. `FAILOVER` restarts in the same region and moves to the next region when the first has no capacity ([SkyPilot YAML spec](https://docs.skypilot.ai/en/latest/reference/yaml-spec.html)). `job_recovery: none` does not stop recovery in v0.15.0 (G9). See OQ-C2. |
| Replay refusal | The wrapper raises an error. With `retries=0`, Modal does not retry the exception. | The wrapper exits non-zero. With `max_restarts_on_errors` at 0, the job ends as `FAILED`. |

## Topology handoff

Done for Modal ([modal.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/modal.py)), and
Planned for SkyPilot by the issue #10 defaults. The adapter reads the provider's topology at run
time and hands it to the job in one shape. A single-node step gets rank 0,
one node and the loopback address, so the provider sources below matter only for multi-node steps.

| Contract value | Meaning | Modal source | SkyPilot source |
| --- | --- | --- | --- |
| `FORGE_NODE_RANK` | This node's rank, 0 to `nodes - 1`. | `modal.Cluster.from_context().container_rank()` ([Modal torch cluster example](https://modal.com/docs/examples/simple_torch_cluster)). | `SKYPILOT_NODE_RANK` ([SkyPilot distributed jobs](https://docs.skypilot.ai/en/latest/running-jobs/distributed-jobs.html)). |
| `FORGE_NUM_NODES` | Node count. | `len(cluster.container_ips())`, as the example derives world size. | `SKYPILOT_NUM_NODES`. |
| `FORGE_PROCS_PER_NODE` | Processes to start per node. The GPU count, or 1 for a CPU step. | From the request. Modal requires all GPUs of the node. | `SKYPILOT_NUM_GPUS_PER_NODE`, or 1 for a CPU step. |
| `FORGE_NODE_ADDRS` | Node addresses in rank order. | `cluster.container_ips()`, "ordered by rank". IPv6 by default ([Modal multi-node clusters](https://modal.com/docs/guide/multi-node-clusters)). | `SKYPILOT_NODE_IPS`, one address per line. |
| `FORGE_MAIN_ADDR` | Rank 0 address. | The first container IP. | The first line of `SKYPILOT_NODE_IPS`. |
| `FORGE_MAIN_PORT` | Rendezvous port. | Chosen by Forge. The example uses 1234. | Chosen by Forge. The example uses 8008. |
| `FORGE_WORLD_SIZE` | `nodes * FORGE_PROCS_PER_NODE`. | Derived. | Derived. |
| `FORGE_PRECISION` | The requested precision, if any. | From the request. | From the request. |

Step code passes these values to its own launcher. For torchrun they are `--nnodes`, `--node-rank`,
`--nproc-per-node`, `--master-addr` and `--master-port`, as in the
[user example](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/train-on-several-machines/train.py).
Forge does not start a launcher itself.

## Multi-node jobs

The rules below are Done for the wrapper on a fake backend
([remote_worker.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/remote_worker.py),
[test_cluster_worker.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_cluster_worker.py)).
The Modal adapter is Done and tested with SDK payloads. With `nodes > 1` it wraps the entry point in
`modal.clustered(size=nodes)` and sets `max_containers=nodes`, because the SDK refuses a value that
is not a multiple of the cluster size. A step on one node sends the same request as before
([test_modal_compute.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_modal_compute.py)). A
[live run](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-nodes-run.md)
trained on two Modal nodes with 4 A10 GPUs each.

Forge refuses several nodes for a step on this machine, for a registered operation and for a training
adapter ([planning.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/planning.py)).
An adapter does not know of the other nodes, so each node would train a model of its own.

Every node runs the wrapper and the step. The provider adapter gives each wrapper the rank, the
addresses, the cluster ID and the container IDs of the start.

- **One generation.** Its ID is a digest of the cluster ID and the container IDs, so the nodes agree
  without a message. A node of an old start works out the old ID and writes only to the old folder.
  Node 0 looks for a receipt, claims the start marker and checks the checkpoint. It then writes
  `cluster.json`, and the other nodes wait for that record before they start the step. A record that
  names another attempt, generation or node does not count.
- **Every node reports.** Another node writes `nodes/<rank>/report.json` when its part ends. Node 0
  writes the receipt only after a success report from each of them. Forge keeps what node 0 returns
  and ignores the return value of the others.
- **One failure ends the attempt.** While the step runs, node 0 looks for reports every 5 seconds,
  and the others look for `outcome.json` and for the next request of node 0. Every node looks once
  more right before it starts the step code, so a node that comes late runs nothing. After the first
  failure, node 0 kills its step and asks the others to end theirs. It then waits until every other
  node has reported, for at most 30 seconds. A healthy node that ends its step for this reports that
  it stopped, which is no failure. An interrupted node counts as an `infrastructure-failure`, and
  node 0 then waits the whole 30 seconds.
- **The earliest failure gives the class.** The clocks of the nodes decide which one that is. There
  is one exception. If the provider interrupted a node, no `code-failure` counts, because a trainer
  that lost its connection to that node ends like one. A lost connection causes no other class, so
  an earlier `input-corrupt` or `timed-out` stays. The message names the nodes without a report,
  which alone changes no class, because the report of a healthy node can come late.

Each wait also ends at the stop time (G11), with one exception. If the step has succeeded on node 0
before the stop time, node 0 waits up to 10 seconds longer for the reports of the others, and at
most a third of the finish margin. One look every 5 seconds needs that much for a node to save its
log and report. On Modal, 20 of the 30 seconds are left, 10 for the outputs and 10 for the receipt.
A step that still runs at the stop time on any node is `timed-out`.

A record that another node waits for is sent until the storage confirms it or the stop time comes.
If the provider interrupts a node during that upload, the node makes up to three more tries. A
report of a `code-failure` that is not saved yet then becomes one of an interruption.

[Checkpoints of several nodes](#checkpoints-of-several-nodes) says how the nodes save a checkpoint.

Modal says that it "will terminate all remaining containers and mark the entire call as failed"
([Modal multi-node clusters](https://modal.com/docs/guide/multi-node-clusters)). One
[live probe](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-cluster-probe.md)
with two nodes and `retries=0` saw that only in part.

- After the container of node 1 was killed, node 0 ended 12 seconds after the kill. Modal then
  started both nodes again with new IDs and the same call ID.
- After an exception on node 1, node 0 went on to its end and the call succeeded. Forge therefore
  decides only from the receipt or the outcome, and never from the success of the call.

The [live run](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-nodes-run.md)
of Forge had the same two faults. After the error on node 1, both nodes ended. The outcome named
node 1. After the kill, Modal started both nodes again within the same call. The step went on from
the checkpoint of both nodes.

These points are `unverified`.

- What a real preemption does. The probe killed a process. Whether Modal interrupts every node or
  only the one that it takes away, and whether node 0 is stopped within the 30 seconds, is not known.
- Whether Modal still restarts the cluster if node 0 has ended the call before that.
- What an exception on node 0 does to the other nodes. Forge counts on `outcome.json` to end them.
- Nodes with other GPUs than A10, and more than two nodes.
- SkyPilot, which documents multi-node recovery only for exit codes.

## Worker access

Planned by the worker access rules in issue #10 and by Q6 as revised. G13 states the promise. It
covers mistakes in step code, not hostile code. The Modal mechanisms are Done, and the SkyPilot ones
are Proposed.

Done in the Modal adapter and tested with native SDK payloads offline. The function mounts the
Volume read-only and uses one container per start. The step writes to local disk. Modal reloads
the mount for the first fetch and again when a fetch follows a foreground upload. It uses a separate SDK
handle for uploads, uploads without overwrite and treats both SDK forms of a duplicate path as
`FileExistsError`.
([function options](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/modal.py#L564-L581),
[Volume uploads](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/modal.py#L287-L308),
[Modal fetch](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/modal.py#L326-L339))

Done. The wrapper lists receipts, checkpoint records and declared input files through its file
store. It retries unanswered input and checkpoint listings at most twice within the step's time
limit. For receipt discovery, a ten-second window limits retries. The wrapper uses a successful
answer even if it arrives after the window closes, including on a late start.
`WorkerFiles.fetch(paths, check)` returns when every named file is readable below the local root,
or raises. The optional callback stops input and checkpoint fetches at the time limit. The wrapper
verifies record and checkpoint digests and reads receipts directly from the store. The step
process verifies its input digests. The same worker tests run against a simulated mount and a
fake that copies requested files to local disk.
([worker file contract](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/remote.py#L240-L262),
[listing retries](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/remote_worker.py#L127-L162),
[test_remote_worker.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_remote_worker.py))

The container imports the Forge package sent with the job. The step process inherits the image
environment with `MODAL_*` variables removed. The wrapper captures step output in `log.txt` and
uploads it before the final record. While the step runs, the wrapper also copies `log.txt` to its
own output, which Modal shows as the log of the app. It adds a first line with the run, step and
attempt, and a last line that says whether the step has a saved result. Tests cover this on a fake
provider, and a [live run](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-nodes-run.md)
showed it on Modal. See the
[worker entry point](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/modal.py#L410-L442),
[log capture](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/local.py#L316), and
[receipt upload](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/remote_worker.py#L746-L762).

A live [probe](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-volume-probe.md) exercised the Volume primitives on a
version 2 Volume. A [run on Modal](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-gpu-run.md) exercised the full adapter
with one CPU step and two GPU steps.

The start marker and the upload both need access to Modal from the container, so the function
cannot set `restrict_modal_access=True`
([Modal restricted access](https://modal.com/docs/guide/restricted-access)). Step code can
therefore reach the rest of the Modal workspace too.

| Rule | Modal | SkyPilot |
| --- | --- | --- |
| The worker cannot reach Forge's state or the run's code snapshot. | Both stay on the Forge machine. The job carries only the step's own source files (G4). | Same. |
| The worker writes only in its attempt directory. | The step writes to local disk, and the wrapper uploads to the attempt directory. | Set in phase 3b, because the file location is open (OQ-C3). |
| The worker cannot change its inputs. | The read-only mount. | Set in phase 3b (OQ-C3). Digest checks apply in every case. |
| The worker reads only its declared inputs. | Not enforced, as issue #10 accepts. The step gets only the declared paths, but the mount shows the whole Volume. A read of another file does not show in the result key. A local step can do the same today. | Set in phase 3b (OQ-C3). |
| Forge sends no Hub token. | Forge never creates a Modal Secret and never puts a token into the job. A user can name a Modal Secret that holds one. See [Modal Secrets of a step](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/compute-contract.md#modal-secrets-of-a-step). Hub publication runs on the Forge machine after it accepts the result. | Never put in `envs` or `secrets`. |
| No provider-wide cloud credentials on the node. | Modal injects an OIDC identity token into function containers ([Modal OIDC](https://modal.com/docs/guide/oidc-integration)). It grants no access to another cloud unless a role there trusts it, and Forge configures no such role. | Not met by default. See below, and OQ-C3. |

### Modal Secrets of a step

Done in the Modal adapter, tested with native SDK payloads offline and in a
[live run](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-secrets-run.md) on one CPU node. Several nodes are `unverified`.
`secrets` in the Modal profile lists names of Modal Secrets. Modal puts their variables into every
container of the function, before the wrapper starts. Forge passes on names only.

For each new attempt, Forge asks Modal for each Secret once. It does so
[before it uploads an input](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/runner.py#L1848-L1849), beside the lookup of the Volume. In SDK 1.7.0,
`Secret.from_name(...).hydrate()` sends `SecretGetOrCreate` without a creation type, and the answer
has the Secret's ID and the names of its variables. It has no field for a value
([check](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/modal.py#L457-L498)). The names come from `_get_keys`, which is private in the SDK. The SDK
has no public call for them. `submit` then passes the names to the SDK, which looks up the IDs.

A Secret that is missing, has no variables or sets a reserved one fails the run like a missing
Volume does. No attempt exists, nothing was uploaded for it, and `--resume` or `forge retry` goes on
once the Secret is right. If Modal does not answer, Forge asks two more times. A Ctrl-C during the
check leaves no attempt either.

A Secret must not replace a variable that Forge, Modal or Python needs. The wrapper cannot undo
that, because the Secret has already changed `PATH` or `PYTHONPATH` when the wrapper starts. The
check therefore compares the names with a [fixed list](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/modal.py#L65) and refuses the Secret.
Exact names cover `LD_*` and `NVIDIA_*`, so a key such as `NVIDIA_API_KEY` stays possible.

The check runs once. Forge does not stop someone who edits the Secret afterwards, so a container
can then get a variable that the check would refuse. The wrapper still sets or removes its own
`FORGE_*` variables and `CUDA_VISIBLE_DEVICES`, and it still removes `MODAL_*`, before it starts the
step. The rest would come from the Secret. In the live run, a container that Modal started again after an
edit got the new value. After the Secret was deleted, Modal could not start a container again, and
Forge stopped the job at its deadline.

The names stay out of the result key, because they do not describe the result. A change of the list
has these effects.

| Case | What happens |
| --- | --- |
| Reuse | A saved result still matches. The step does not run again. |
| `--resume` with finished steps | They keep their results. |
| `--resume` with a job that still runs | Forge follows the job. It keeps the Secrets that it started with, because the function holds their IDs. Forge does not look for them again. |
| A new attempt, automatic or by `forge retry` | It gets the list of the profile that the command loads. It can resume from a checkpoint of an attempt with another list. |
| Recovery, `forge cancel`, `forge logs` and reads from the Volume | They start no container and need no Secret. |

The attempt's saved request has the names, so `forge show` can name what each attempt got. A request
without Secrets has no such field, so its saved form is the same as before.
([test_step_gets_the_secrets](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_modal_compute.py#L1264),
[test_refused_secret_stops_before_the_first_upload](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_modal_compute.py#L1322),
[test_secret_lookup_without_an_answer_starts_no_attempt](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_modal_compute.py#L1371),
[test_ctrl_c_during_the_secret_lookup_leaves_no_attempt](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_modal_compute.py#L1394),
[test_secret_cannot_replace_a_variable_of_the_worker](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_modal_compute.py#L1355),
[test_g4_other_secrets_repeat_no_step](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_remote_steps.py#L566),
[test_request_without_secrets_saves_no_field](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_remote_steps.py#L590),
[test_g10_job_keeps_the_secrets_that_it_started_with](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_remote_steps.py#L601))

Forge writes the environment of a worker into no file. The job request, receipts, outcome records,
provenance and command lines do not have it. Step code can still print a value, put it into an
error message, or write it into an output or a checkpoint. Forge does not look for that.

`HubAdapter` calls the Hub with `token=False` on a worker, so an `HF_TOKEN` from a Secret does not
change what it reads.

Vast.ai profiles refuse the field, because the owner of the machine could read the values.

### Credentials on SkyPilot machines

SkyPilot copies local credentials to its machines. The facts below are read from the v0.15.0
source and docs, and nobody has run them.

- Under `remote_identity: LOCAL_CREDENTIALS`, local cloud credential files are uploaded.
  `NO_UPLOAD` stops that for one cloud, and it keeps credentials off other clouds only as a plain
  value, not inside a list
  ([SkyPilot config](https://docs.skypilot.ai/en/latest/reference/config.html)). `check`
  therefore requires the plain value on every enabled cloud.
- A valid Hugging Face token is uploaded
  ([check.py, lines 919 to 922](https://github.com/skypilot-org/skypilot/blob/v0.15.0/sky/check.py#L919-L922)).
  That breaks the hub token rule, and OQ-C3 must settle it.
- The Vast.ai key is uploaded
  ([vast.py, lines 330 to 331](https://github.com/skypilot-org/skypilot/blob/v0.15.0/sky/clouds/vast.py#L330-L331)),
  and the `vast` settings have no `remote_identity`
  ([schemas.py, lines 2674 to 2686](https://github.com/skypilot-org/skypilot/blob/v0.15.0/sky/utils/schemas.py#L2674-L2686)).
- With `NO_UPLOAD` on AWS and a controller on AWS, jobs on other clouds cannot reach AWS
  resources ([SkyPilot config](https://docs.skypilot.ai/en/latest/reference/config.html)).

A dry run cannot prove that a file is absent. A phase 3b live probe lists the credential files on
a node, and `check` rejects a cloud until that probe passes.

## The wrapper on a worker

This section is Done on a fake backend
([test_remote_worker.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_remote_worker.py)). The Modal adapter calls this
wrapper through its [worker entry point](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/modal.py#L410-L442). It wrote the
receipts and outputs of three steps in a [run on Modal](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-gpu-run.md).

[remote.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/remote.py) has the interfaces between Forge and a
provider. The provider calls the wrapper on every start
([remote_worker.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/remote_worker.py#L184-L219)).
The wrapper follows the steps of
[G9](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/guarantees.md#g9-provider-initiated-restarts-follow-the-replay-rule) and then does this.

1. It checks the GPUs and the SHA-256 of each sent file.
2. It looks for a checkpoint to resume from ([Checkpoints of a step](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/compute-contract.md#checkpoints-of-a-step)) and
   fetches the declared input files.
3. It starts the step in its own process group with the code of the local wrapper. That process
   checks the module names and each input before it loads step code. It checks the inputs again
   after the step. The step process reports missing or unreadable inputs as infrastructure
   failures and changed inputs as corrupt. If storage fails to answer an input fetch, the wrapper
   records an `infrastructure-failure` before it starts the step process.
4. It uploads the output files, then the log, then the receipt alone. It tries the output files and
   the receipt or outcome up to three times each. After an upload without an answer, it compares the
   files that were saved with its own and retries files it could not confirm. Each output round
   lists the saved files once. The wrapper always checks the files after the first unanswered
   upload. It limits later rounds to leave up to ten seconds of the finish margin for the receipt.
   If it cannot confirm the outputs, it reports an `infrastructure-failure`. A log that it cannot
   save fails nothing.
5. It reads the receipt back.

A start that cannot confirm its receipt ends with an error and writes no outcome, because the
receipt can be there. If the provider interrupts the wrapper before that, the wrapper tries to save
an `infrastructure-failure` outcome. It then saves the newest complete checkpoint for at most 10
seconds.

The step process sees these variables and no others.

| Variables | Source |
| --- | --- |
| Those of the container | The provider passes them to the wrapper and leaves out its own credentials. On Modal, they include the variables of the Secrets that the profile names. |
| `PYTHONPATH` | The folders of the sent code, then the sent Forge package, then the value of the image. |
| `CUDA_VISIBLE_DEVICES`, `FORGE_EXECUTION_KEY`, `FORGE_CHECKPOINT_DIR` | The wrapper. |
| `FORGE_RESUME_DIR` | The wrapper, only if there is a checkpoint to resume from. It removes a value that the container has. |
| The variables under [Topology handoff](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/compute-contract.md#topology-handoff) | The wrapper. |

The offline preview and the start of a new run check a remote step's planned values and source
paths when reuse does not supply its result. Parts share a source bundle and the checks of shared
values. The new run looks up reuse in the workspace catalog and verifies result files when it takes
them during execution. A step that waits for another one is refused too, unless a valid result of the
same step exists that its inputs can still match. Values from earlier steps, or a saved result that
fails verification, defer the path check until Forge prepares an attempt. Resumed and retried runs use the job builder's check. The
builder checks workspace paths and known credential values in the completed task and bundle. It
verifies the bundled source bytes against the digests in the plan
([remote_job.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/remote_job.py)).

## Checkpoints of a step

This section is Done for local steps and on a fake backend
([test_checkpoints.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_checkpoints.py)). The Modal adapter's upload order and resume are
Done with a stubbed Modal server and in one [run on
Modal](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-qwen-run.md). G12 states the promise, and [checkpoints.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/checkpoints.py) has the code for both wrappers.

The step gets an empty folder on local disk in `FORGE_CHECKPOINT_DIR`. The trainer gives each save a
new folder there and writes `checkpoint.json` last
([completion manifest](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/state-format.md#checkpoints)).

- The wrapper looks for a new manifest every 0.5 seconds and saves from a thread. The time limit,
  the end of the step and a stopped Forge therefore take effect at once, also during an upload.
- On Modal, each upload runs in a process of its own
  ([modal_upload.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/modal_upload.py)). The Modal SDK cannot stop an
  upload, and all uploads of a process share 100 connections. In a separate process, a checkpoint
  cannot hold up the outputs or the receipt, and the wrapper can end it. An upload that takes more
  than an hour counts as failed. The process uses the credentials of the container. If they do
  not work, the log says that no checkpoint was saved, and the step goes on.
- If several checkpoints are complete when an upload ends, the wrapper saves only the newest. If
  that one can never be saved, for example because its manifest is wrong, it saves the next newest.
- A problem with a checkpoint never fails the step. The wrapper writes it to `log.txt`.
- The wrapper holds hard links to the files of a checkpoint during its save. If the trainer deletes
  the folder then, the save still ends with every file, and the files take disk space until it does.
  A checkpoint that was deleted before the save, or changed during it, gets no record.
- The wrapper tries an upload up to three times. After an upload without an answer, it lists the
  files that are there and sends only the others. It then waits 30 seconds before it starts again.
  If a newer checkpoint is complete after a failed try, the wrapper saves that one instead. A newer
  checkpoint does not end an upload that still runs.
- The wrapper does not reload the Volume for this, because the step can hold files of the mount
  open.
- A trainer that uses a folder name again gets a line in the log, and the first save stays.
- On this machine, the wrapper removes the files of a checkpoint that gets no record. On a Volume
  they stay.

| Ending of the step | What happens to the newest complete checkpoint |
| --- | --- |
| Success | The wrapper starts no other save and ends one that runs. |
| Failure or time limit, remote | The wrapper saves it for at most 10 minutes, and no longer than half of the finish margin after the time limit. The rest is for the log and the outcome. |
| Failure or time limit, local | The wrapper saves it for at most 10 minutes. If Forge stops meanwhile, 5 seconds are left. |
| The provider stops the worker | The wrapper writes the outcome first, and then saves the checkpoint for at most 10 seconds. |
| Forge stops, local | The wrapper saves it for at most 5 seconds. |

A remote start checks the checkpoints within `max_duration`, so the user pays for that time. If the
time limit passes during the check, the attempt is `timed-out`. For a local step, `max_duration`
counts from the start of its process, which is after the check.

A remote start fetches checkpoint records first. It then fetches the payload files of one
candidate at a time, newest first, and stops when a checkpoint passes verification.
`FORGE_RESUME_DIR` points at that checkpoint below the worker file store's local root. On Modal,
this is a read-only folder of the Volume. Local copies are read-only files in the workspace.
([checkpoint selection](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/checkpoints.py#L879-L917),
[checkpoint fetch test](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_checkpoints.py#L328))

### Checkpoints of several nodes

This section is Done on a fake backend
([test_cluster_checkpoints.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_cluster_checkpoints.py),
[test_cluster_savers.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_cluster_savers.py)).
A [live run](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-nodes-run.md)
saved and read such checkpoints on two Modal nodes.

Each node has only its own files of a checkpoint. Forge joins them into one checkpoint, so that every
node can resume from all files. Trainers need that. The `Trainer` of Transformers and
`torch.distributed.checkpoint` stop if a node has only its own files.

The trainer calls `complete_checkpoint` once on every node after a barrier, with the same folder name.
A node without files of the checkpoint calls it too, and its folder can be empty or missing.

1. Node 0 takes its newest complete checkpoint and uploads `saves/<number>.json` with its ID.
2. The other nodes list `saves/` every 5 seconds and answer each request that is new.
3. Every node uploads its files into the same `files/` folder and reads its own copies once more.
4. Every node except node 0 then uploads `parts/<rank>.json`. It lists the files of that node, or it
   says why the node cannot save them.
5. Node 0 joins its list and all parts, and uploads `checkpoint.json` last.

The rules above hold for each node, with these additions.

- Only node 0 of the same start joins the parts. If it ends before that, the checkpoint does not
  count, even if all files are there. The next start uses an older one.
- If a node is gone after its part, the checkpoint still counts. If it is gone before, it does not.
- Two nodes can have a file with one path. If the content is equal, the record has one entry. If it
  differs, there is no record, and the log names the path. The usual causes are
  `save_on_each_node=True` of the `Trainer` and `use_node_local_storage` of DeepSpeed. A node that
  finds the path in the storage with another size says so and ends the save, because no try can
  replace that file.
- Node 0 asks for one checkpoint at a time. A slow upload on one node therefore holds the next save
  back on all nodes, and node 0 then asks for its newest one.
- Node 0 waits for the files of the others only after the storage has confirmed the request. A
  request that the storage does not confirm holds no later one back, because the others answer every
  request that they find, whatever its number is.
- A node that has not completed the requested checkpoint waits for its trainer. If it completes
  another one instead, or its step has ended, it answers with a reason and there is no record.
- A trainer that calls `complete_checkpoint` only on global rank 0 gets no checkpoint. Node 0 looks
  for the files of the others every 5 seconds. If they are missing after six looks and node 0 has
  completed its next checkpoint, the log says once which nodes are missing and that every node has
  to call it. A step that succeeds before that ends without the message.
- Every node except node 0 holds hard links to its two newest complete checkpoints and to the one
  that it saves, because the trainer can delete one before. The links of an older one end when a
  newer one completes. The files of a deleted checkpoint take disk space until its links end. That
  is at most three checkpoints on such a node, and one on node 0. If the checkpoint
  folder is on a file system without hard links or on another one than the folder of the wrapper,
  the log says so. The save then reads the files of the trainer, and a checkpoint that the trainer
  has deleted before that gets no record.
- A folder name that a node uses twice is refused, because two nodes could send different saves. A
  node looks for a second use before the upload, once more before its list or the record, and before
  another try to send its list. One case stays open. The trainer replaces a checkpoint during the save, another node sees only the new
  one, and node 0 has not completed the new one before it writes the record.
- The log of a node has each message once.

After a failure, node 0 sends a last request with its newest checkpoint while it waits for the
reports. A healthy node ends its step at this request. A failed node goes on answering after its
report until it sees `outcome.json`. The outcome therefore comes after the checkpoint.

| Case | How long node 0 waits for the files of another node |
| --- | --- |
| The node failed or stopped, and its upload runs | At most 10 minutes, and no longer than half of the finish margin after the stop time. |
| The node has no report after the 30 seconds, or it has ended | 5 seconds, because its list can show up after its report. Node 0 then also ends an upload of its own. |
| The stop time | Half of the finish margin, which is 15 seconds on Modal. A large checkpoint is often lost. |
| Success | Not at all. A node whose part of the step succeeded has ended, so a later failure on node 0 loses a checkpoint without its files. |
| The provider stops a node | At most 10 seconds after the outcome, and only for a save that has begun. |

At a start, node 0 reads every byte of the checkpoint, and the other nodes compare names and sizes.
Forge compares the result key, which has the number of processes and not the number of nodes. Two
nodes with 4 GPUs can therefore resume from a checkpoint of one node with 8, and the other way round.

These points are `unverified` on Modal.

- Whether an interruption reaches all nodes at the same time. If it does not, the other nodes can end
  a save only until they see the outcome.
- Whether a list can show up after the report of the same node. The Modal pages do not promise an
  order. In the [probe](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-volume-probe.md), every second file came with the first one, from one container.
- What a Volume does with two uploads of one path at the same moment. The content is equal in every
  checkpoint that gets a record, and a resume checks each digest.
- How long node 0 needs to read a checkpoint of hundreds of gigabytes at a start.

## Remote steps in a run

This section is Done on a fake backend
([test_remote_steps.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_remote_steps.py)). `test_run_sends_a_step_to_modal` runs it
with the Modal adapter and a stubbed Modal server
([test_modal_compute.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_modal_compute.py)). A
[run on Modal](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-gpu-run.md) confirmed the path from submit to a local step
that reads the remote outputs. A [run on two nodes](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-nodes-run.md)
confirmed `forge retry`, a cancel and a reconnect. Automatic retries and real preemptions on Modal
are `unverified`.
[targets.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/targets.py) opens the adapter for a profile. Without the
`modal` package, a run with a profile stops with a message before it saves anything.

With a profile, Forge sends each step with a compute request to the provider. The other steps run in
the Forge process.

1. Forge makes sure that the file location has every input
   ([copies.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/copies.py)). An input that is there already stays in
   place, after a check that its files exist. Forge verifies any other input and uploads it to
   `copies/<artifact_id>/`, with `artifact.json` last.
2. One transaction saves the attempt with its adapter, its whole request, its file location and both
   time limits. Forge then submits the job, and saves each provider ID on its own when it
   arrives (G6).
3. Forge follows the job with the [order of checks](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/guarantees.md#order-of-checks)
   ([remote_follow.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/remote_follow.py)). It looks every 0.5 seconds
   at first, and the time between two looks grows to 15 seconds.
4. Forge accepts the result from the receipt and the list of files, without a download. The receipt
   is the last file that a job uploads, so Forge also asks the provider to stop what is left of the
   job. If the provider does not answer, the result counts and Forge names the job.

A step in the Forge process that reads a remote output gets a copy in `copies/<artifact_id>/` of the
workspace's store. Forge checks its digests first. The output of a remote step in Python downloads
when the program reads `path` or `value`.

| Event | What Forge does |
| --- | --- |
| The provider does not answer. | It says so once and keeps trying. It gives up once the deadline has passed and the provider has been silent for 10 minutes. The step is then `unknown`. If only the files do not answer, the deadline and a cancel still count. |
| The provider refuses to answer, for example because a login expired. | It stops following the job and cancels nothing. The step is `unknown`, and the message names the job. The next start of the run follows it again. If the provider refuses only the files, the deadline and a cancel still count. A job that ended then leaves its step `unknown` until Forge can read the files. If the provider refuses an upload or a submit, Forge starts no further step and lets the running jobs finish. A step that already uploads its inputs goes on, and its result counts. |
| The submit gets no answer. | It looks the job up by its execution key for 60 seconds. If it does not find exactly one, the step is `unresolved` (G7). While the files do not answer, it keeps trying, because they can hold the receipt. A connection that breaks before Modal has an app cannot leave a job, so that is an infrastructure failure. |
| Ctrl-C, or the Forge process dies. | The job goes on. After Ctrl-C, Forge prints the command that follows it again and the one that cancels it. |
| Forge starts the run again. | It follows every open job of the run to its end before it starts a step. |
| A step fails for its own reason. | It cancels the other jobs with the reason `run-failed`, also if it finds the failure after a restart. |
| A step is `unresolved` or `unknown`. | It starts no further step and lets the running jobs finish, because they are paid for. If the user approves another step meanwhile, only that step and the steps that it needs run. |
| The user cancels. | It cancels the jobs at the provider and waits until they have ended. If a job still shows as active 10 minutes after the provider took the request, the command fails and names the job. The attempt stays open, and the next cancel sends the request again. |
| The deadline passes. | It cancels the job with the reason `deadline`, and the attempt is `timed-out`. |
| An infrastructure failure of a replay-safe step. | It starts at most 2 new attempts for one step in one run. Failures that it finds after a restart count too. The limit covers what Forge starts by itself. Each `forge run` of the user can start one more attempt, as for local steps. |

A step with `each` sends one job for each different value of its list, and the table applies to each
of these parts. The one difference is a part that fails for its own reason. The other parts go on,
and Forge cancels the running ones only after `max_failed_parts` different parts have failed, 10 by
default. A part whose machine was lost and that starts again by itself does not count. A corrupt input stops
the run at once, because the parts of a step share their inputs. If Forge dies before it recorded the
failure of the step, the next start leaves a part alone that failed for its own reason or has no
automatic attempt left. Only `--resume` starts it again. If the step takes the results of another
step with `each`, a corrupt input belongs to one part. It still stops the run, because Forge has to
make that input again first. This is Done on a fake backend
([test_each_remote.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_each_remote.py)).

A step with `each` after another one with `each` starts when all parts of the first one are done. The
job of each part names one result of the first step, however long the list is. In the same storage it
reads the result in place. Otherwise Forge copies one result for each part.

The job of a step that reads all parts names every one of them in its request. For 10,000 parts,
which is the most that `each` takes, the inputs alone are about 3.4 MB of JSON. Whether Modal
accepts a request of that size is `unverified`.

A run follows only its own jobs. An open job of another run does not stop it. Forge acts on a cancel
request of another run, and a problem there does not stop the active run.

If the Volume was deleted, or created again under the same name, Forge does not read its files as
those of the attempt. The step ends as `unknown`. A cancel still reaches the job, and results that
were in the Volume keep their rows.

## Mapping summary

The sections above hold the sources, the labels and the reason for each open cell.

| Contract item | Modal | SkyPilot |
| --- | --- | --- |
| Inputs | Paths in the read-only mount | Set in phase 3b (OQ-C3) |
| Step source files | Local files added at container start (G4) | Set in phase 3b (OQ-C3) |
| Resume checkpoint | Done. A path in the read-only mount | Set in phase 3b (OQ-C3) |
| Device type | Exact model names such as `H100!` | Accelerator name in `accelerators` |
| GPU count | `gpu="<model>:<count>"`, at most 8 per container | `accelerators: <name>:<count>` |
| Precision | No provider field. Forge's static table | No provider field. Forge's static table |
| Nodes | `@modal.clustered(size=n)`, at most 32 nodes and 256 GPUs, GPU only, every GPU of each node | `num_nodes`, not on Vast.ai |
| CPU and memory | `cpu` in cores, `memory` in MiB | `cpus: <n>+`, `memory: <n>+` in GB |
| Local disk | `ephemeral_disk`, at most 3.0 TiB | `disk_size` in GB |
| Image | Digest-pinned registry image or locked uv project | `image_id: docker:<image>` on documented clouds |
| Placement | `region=` only, no instance type | `infra` and `instance_type` |
| Preemptible capacity | Always preemptible on GPU. `nonpreemptible` for CPU only, billed at 3 times list price for CPU and memory ([Modal preemption](https://modal.com/docs/guide/preemption)) | `use_spot`, on-demand by default |
| Capability check | Static limits from Modal's docs | Per-cloud feature table and the optimizer |
| File location | A version 2 Volume, mounted read-only | Set in phase 3b, because Vast.ai cannot mount object stores (OQ-C3) |
| Provider IDs | App ID, then function call ID | Launch request ID, then managed job ID |
| Start marker | Entry in `forge-start-markers`, keyed by execution key | Set in phase 3b. No equal claim is chosen yet |
| Lookup by execution key | Start marker | `queue_v2` with `name_match` and an exact filter |
| Status | Start marker, app state, active containers and `get(timeout=0)` | `ManagedJobStatus` |
| Cancel | `FunctionCall.cancel(terminate_containers=True)` and app stop | `sky.jobs.cancel` |
| Reattach | `FunctionCall.from_id` | `queue_v2` by job ID |
| Queue limit | None documented. The wrapper refuses a first start after `start_by` | `wait_for_scheduling_timeout` |
| Running limit | Wrapper stop time, then function `timeout` | Wrapper stop time, then `timeout -k` |
| Infrastructure retry | Modal restarts, and Forge applies G9 | SkyPilot recovers, and Forge applies G9 |
| Code retry | `retries=0` | `max_restarts_on_errors` left at 0 |
| Topology handoff | `modal.Cluster.from_context()` | `SKYPILOT_*` variables |
| Storage credentials on the worker | None | Set in phase 3b (OQ-C3) |
| Provider credentials on the node | OIDC token, and access to its own Modal workspace | Uploaded by default. See "Worker access" |
| Receipt and outcome | The wrapper | The wrapper |
| Accepting the result | Forge, in local state | Forge, in local state |
| Hub tokens | Forge sends none. A step gets one only from a Modal Secret that the profile names | Not met yet. SkyPilot uploads a valid Hugging Face token (OQ-C3) |

## Open questions

### OQ-C1. SkyPilot managed jobs or plain clusters

Both options must meet the same five requirements. They are lookup by execution key, cancel,
reattach from the Forge machine, teardown while the laptop is closed, and a limit on cost.

| Option | Effect |
| --- | --- |
| A. Managed jobs (`sky jobs launch`). | Lookup by name, status, cancel and reattach go through the controller, which also tears the cluster down without Forge. Recovery is on by default, and G9 handles it. |
| B. Plain clusters (`sky launch`). | No controller and no automatic recovery. Teardown while the laptop is closed relies on autostop or autodown ([SkyPilot YAML spec](https://docs.skypilot.ai/en/latest/reference/yaml-spec.html)), so the cluster runs until that fires. |

Recommendation. Option A. One documented component meets every requirement, as long as the file
location outlives the machine (OQ-C3).

### OQ-C2. SkyPilot recovery for steps that refuse replay

This question applies once phase 3b has a start marker. Until then `check` rejects such steps. A
step that is not replay-safe refuses every restart (G9), but each SkyPilot recovery still
provisions a cluster first, and Forge cannot turn recovery off.

| Option | Effect |
| --- | --- |
| A. Rely on the wrapper's refusal. | Each recovery costs one provisioning and a short run. The controller may wait for capacity without a limit. |
| B. Allow only on-demand capacity for such steps. | Fewer recoveries, because no spot preemption happens. Costs more per hour. |

Recommendation. Option A. On-demand is already SkyPilot's default, and the user can require it
with `preemptible: false`.

### OQ-C3. File locations and credentials on SkyPilot

To be decided at the start of phase 3b, together with the order of clouds. Vast.ai is the hard
case. SkyPilot cannot mount object stores there
([vast.py, lines 37 to 38](https://github.com/skypilot-org/skypilot/blob/v0.15.0/sky/clouds/vast.py#L37-L38)),
and Forge cannot count on the machine's disk after the machine is gone. SkyPilot volumes work
only on Kubernetes and RunPod
([SkyPilot volumes](https://docs.skypilot.ai/en/latest/reference/volumes.html)).

| Option | Effect |
| --- | --- |
| A. A bucket with a static key. | The wrapper uploads through the storage API, so no mount is needed. G9, G10 and G12 can hold. A long-lived key sits on a third-party host. |
| B. A bucket with a short-lived credential limited to the attempt directory. | As A, with less to lose if the host leaks it. The credential must last until the deadline, and the storage provider must support that scope. |
| C. Start phase 3b on a cloud with persistent storage, and leave Vast.ai for later. | No new credential for files. Vast.ai hosts wait. |
| D. Copy through the Forge machine. | Rejected. The laptop must be on when the job ends, so G10 fails. A restarted job cannot see earlier files, so G9 and G12 fail. |

Recommendation. Option B. The choice must also provide a start marker, for example through a
create that fails when the object exists, and must settle the uploaded credentials listed under
"Worker access".
