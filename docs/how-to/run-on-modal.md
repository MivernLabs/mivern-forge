# Run a pipeline on Modal

Use this guide to verify a pipeline locally, configure Forge's built-in Modal execution profile, check the offline authorization guards, and launch or reattach a hosted run.

## Prerequisites

- Install the base Forge package from [Installation](../getting-started/installation.md).
- Install the `modal` extra from the Forge package root:

```bash
uv pip install --exclude-newer '7 days' --python .venv/bin/python '.[modal]'
```

- Set up your Modal account and token on the submitting machine by following [Modal's getting-started guide](https://modal.com/docs/guide/getting-started). Hosted runs bill that account.
- Prepare an existing Modal Volume v1 in the configured environment.
- Prepare a digest-pinned Linux amd64 container image that already contains Python, pip, the matching Forge version, and your step code and dependencies. For a private image, set `executor.profile.registry_secret` to the name of an existing Modal Secret in the Volume's environment.
- One hosted run can start up to three hosted apps for planning, execution, and verification. The configured resource limits apply to each app separately and are not a billing cap.
- Read [Modal configuration](../forge-modal-configuration.md) for full setup and admission rules.
- Run the offline checks below from `examples/how-to/run-on-modal` with your virtual environment active.

## Step 1. Verify the operation locally

Start with the local pipeline and operation in [`examples/how-to/run-on-modal/summarize.py`](../../examples/how-to/run-on-modal/summarize.py) and [`examples/how-to/run-on-modal/local.yaml`](../../examples/how-to/run-on-modal/local.yaml):

```python title="examples/how-to/run-on-modal/summarize.py"
def total(values: list[int]) -> int:
    return sum(values)
```

```yaml title="examples/how-to/run-on-modal/local.yaml"
apiVersion: mivern.forge/v1
kind: Pipeline
name: modal-sum
steps:
  sum:
    operation: {python: ./summarize.py:total}
    inputs: {values: [2, 3, 5]}
```

Plan and run the local version from `examples/how-to/run-on-modal`:

```bash
forge plan local.yaml --workspace local-runs
forge run local.yaml --workspace local-runs
```

`forge plan` prints a compiled plan with step `sum` and leaves `local-runs` absent. `forge run` publishes the JSON value `10` in the `sum` result.

## Step 2. Configure the Modal profile

Open [`examples/how-to/run-on-modal/modal.yaml`](../../examples/how-to/run-on-modal/modal.yaml):

```yaml title="examples/how-to/run-on-modal/modal.yaml"
apiVersion: mivern.forge/v1
kind: Pipeline
name: modal-sum
executor:
  type: modal
  deadline: "2000-01-01T00:00:00Z"
  profile:
    image: example.invalid/forge@sha256:0000000000000000000000000000000000000000000000000000000000000000
    volume:
      name: existing-forge-volume
      id: vo-replace-me
      environment: main
      version: 1
      mount_path: /forge-volume
    paths:
      resources: /forge-volume/resources
      artifacts: /forge-volume/artifacts
      receipts: /forge-volume/receipts
      base_dir: /forge-volume/resources
    resources:
      cpu: 1
      memory_mb: 1024
      timeout_seconds: 60
      startup_timeout_seconds: 120
      rpc_timeout_seconds: 30
    python_references:
      - /opt/forge-how-to/summarize.py:total
steps:
  sum:
    operation: {python: /opt/forge-how-to/summarize.py:total}
    inputs: {values: [2, 3, 5]}
```

The profile requires disjoint `resources`, `artifacts`, and `receipts` paths below `volume.mount_path`, and `base_dir` must stay inside `paths.resources`. The built-in Modal worker runs one serial CPU graph on a single worker. A compiled Modal pipeline admits at most 64 steps, counting generated dataset steps. Forge caps `executor.profile` canonical JSON at 32 KiB and authored phase requests and results at 960 KiB.

The example sets placeholder image and Volume values and an expired deadline (`2000-01-01T00:00:00Z`) so it never launches accidentally.

## Step 3. Check the offline launch and resume guards

Verify that Forge blocks remote planning and execution when `--allow-modal` is absent:

```bash
forge plan modal.yaml --workspace modal-runs
forge run modal.yaml --workspace modal-runs
```

Both commands exit with status `1`, print nothing on stdout, leave `modal-runs` absent, and print on stderr:

```text
forge: Modal planning and execution launch remote workers. Pass --allow-modal to authorize this exact YAML profile and absolute deadline.
```

Neither command contacts Modal. Forge requires `--allow-modal` to create a run selection or start an unowned phase. Reattaching to a completed phase does not require `--allow-modal`.

Verify that Forge rejects `--resume` for Modal pipelines:

```bash
forge run modal.yaml --workspace modal-runs --resume
```

The CLI exits with status `1`, leaves `modal-runs` absent, and prints on stderr:

```text
forge: Modal resume cannot restore discarded worker SQLite state
```

In Python, calling `Pipeline.run(..., resume=True)` on a Modal executor raises `ValueError`. Worker SQLite state is temporary and discarded when a hosted phase ends.

## Step 4. Launch hosted planning and execution

This was not run on Modal. The commands in this step and Step 5 start hosted workers that bill your Modal account.

Prepare the deployment inputs before running the hosted commands:

1. Replace the placeholder `image`, `volume.name`, `volume.id`, and `volume.environment` fields in `modal.yaml` with your digest-pinned Linux amd64 image and existing Volume v1. For a private image, set `executor.profile.registry_secret` to an existing Modal Secret in that Volume's environment.
2. Set `executor.deadline` to a future timezone-aware timestamp.
3. Place `summarize.py` at `/opt/forge-how-to/summarize.py` inside the image. If you use an installed module reference instead, update both `steps.sum.operation.python` and `profile.python_references` to that exact reference.
4. Stage any input resources under `profile.paths.resources` on the Volume.
5. Choose a local controller workspace (`modal-runs`) outside `volume.mount_path`.

Run hosted planning with `--allow-modal`:

```bash
forge plan modal.yaml --workspace modal-runs --allow-modal
```

Forge launches a hosted planning phase and prints JSON containing the compiled plan and an owned logical `run_id`.

Set `RUN_ID` to the `run_id` value from that JSON output, then run hosted execution:

```bash
RUN_ID="replace-with-planned-run-id"
forge run modal.yaml --workspace modal-runs --run-id "$RUN_ID" --allow-modal
```

Planning, execution, and verification run as separate hosted phases. A completed run prints JSON with `"status": "succeeded"` and remote artifact references.

## Step 5. Reattach after a disconnect

If your local process disconnects during a hosted run, keep the original `modal.yaml`, profile, absolute `deadline`, `RUN_ID`, and local controller workspace (`modal-runs`). Run `forge run` without `--allow-modal`:

```bash
forge run modal.yaml --workspace modal-runs --run-id "$RUN_ID"
```

During reattachment, Forge contacts Modal as needed to reconcile an owned deployment. Reattaching to a completed phase reuses its recorded receipt without `--allow-modal`. Starting a phase that has not yet been owned requires `--allow-modal` and time remaining before the original deadline. Forge refuses to start a replacement app for a claimed phase with unknown ownership even when you pass `--allow-modal`.

## Common errors

If you edit `modal.yaml` to test an error below, work in a fresh copy of `examples/how-to/run-on-modal` or undo the edit before the next check.

### Exceeding step or control payload limits

A compiled Modal pipeline with more than 64 steps, counting generated dataset steps, fails with `Pipeline exceeds its 64-step bound`. An authored phase request or result larger than 960 KiB fails with `Authored pipeline control payload exceeds its 960 KiB bound`. Reduce the step count or store large inputs on the Volume under `profile.paths.resources`.

### Reading remote artifacts locally

Accessing `.path` or `.value` locally on a hosted `RemoteArtifactValue` raises `Remote artifacts require executor-side access or an explicit transfer`. Read remote payloads inside a hosted step or arrange an explicit transfer outside those accessors.

## Limits

See [Limits](../reference/limits.md) for all Modal profile, payload, Volume, and control bounds.

## Related pages

- [Modal configuration](../forge-modal-configuration.md)
- [Adapters and executors](../concepts/adapters-and-executors.md)
- [Reuse and recovery](../concepts/reuse-and-recovery.md)
- [CLI reference](../reference/cli.md)
- [Limits](../reference/limits.md)
