---
title: Reuse and recovery
description: Understand cache policies, replay safety, explicit resume, step retries and cancellation rules.
---

Forge separates cross-run artifact sharing (`cache`) from retry permission (`replay_safe`), and requires explicit confirmation before resuming a failed or cancelled local run.

## Shared caching with `cache`

The shared cache is the set of saved results in a workspace that other runs may take. The `cache` setting controls whether a step takes results from other run IDs and offers its own:

- `cache="reuse"` looks up verified outputs by `task_key` across runs in the same workspace, newest first, and offers new verified outputs to other runs.
- `cache="never"` does neither. Forge still reuses an already verified output that the current `run_id` owns under either policy.
- `cache=None` (the default on `Step`) inherits the operation's default policy.

A `cache="reuse"` step does neither if Forge cannot tell which code it runs. That happens when [the code loads files that Forge cannot find](https://docs.mivern.ai/forge/concepts/identity#files-that-forge-cannot-find) or [a file changed after Python started](https://docs.mivern.ai/forge/concepts/identity#edits-in-a-running-python-session). `forge plan` says why. The run's own verified output still completes the step when you use the same run ID again.

Default `cache` policies by operation type:

| Operation type | Default `cache` |
| --- | --- |
| Plain Python callable | `never` |
| `PandasAdapter` methods | `reuse` |
| `ParquetAdapter` methods | `reuse` |
| `SentenceTransformersAdapter` methods | `never` |
| Generated dataset describe and validate steps | `reuse` |

If the files of a saved result changed or are missing, Forge marks that result as invalid for every run that uses it. `forge status` then shows those steps and their finished runs as `invalid`. Forge tries the next saved result with the same key and runs a fresh attempt if there is none.

Forge does not mark a result when it cannot tell what happened to its files. Examples are a file that it has no permission to read, or a store outside the workspace whose folder is gone, such as an unmounted disk. Other runs skip such a result until its files are back.

The workspace's own `artifacts/` folder is not such a store. If you delete it, its results are missing. If `artifacts` is a link to a folder that is gone, Forge treats it like an unmounted disk.

A run can also hold a result that is not available. If the step permits replay, Forge runs it again or takes a result of another run. The old result stays valid until Forge accepts the new one. A step with `replay_safe=False` does not run again while the store is away, and both `forge run` and `forge retry` fail until the store is available. If the files of its result fail their check in an available store, also when that result came from another run, `forge run` fails and `forge retry` can approve one more attempt.

A plan can have a `cache="reuse"` step and a `cache="never"` step with the same registered operation and parameters. The `cache="reuse"` step then does not take results of other runs, because both steps can share one result inside the run.

## Replay safety with `replay_safe`

`replay_safe` controls whether Forge may execute a fresh attempt for a step after an owned attempt with the same `task_key` failed, stopped on cancellation or interruption, or left corrupt outputs.

Default `replay_safe` policies by operation type:

| Operation type | Default `replay_safe` |
| --- | --- |
| Plain Python callable | `False` |
| `PandasAdapter` methods | `True` |
| `ParquetAdapter` methods | `True` |
| `SentenceTransformersAdapter` methods | `False` |

A plain callable step can opt in with `replay_safe=True`. For adapter methods, Forge combines the adapter's default and the step's setting with logical OR, so an adapter that declares `replay_safe=True` stays replay-safe even if the step leaves `replay_safe=False`. Registered operations always use their own declared `replay_safe` policy.

`cache` and `replay_safe` are independent. Setting `cache="reuse"` does not permit replay after a failed attempt, and setting `replay_safe=True` does not enable cross-run shared caching.

## What happens on a failed step

When a step with a compute request and `replay_safe=True` ends with an infrastructure failure (the machine or a Forge helper process failed, not the step code), Forge starts a new attempt automatically and records a `retrying` event in `forge logs`. Forge allows at most 2 automatic attempts for one step in one run, and this limit has no setting. A failure of the step code, a timeout, or a cancel gets no automatic attempt. A step killed by a signal, for example when it runs out of memory, counts as a failure of the step code.

When a step still fails on a local run, Forge records the run as `failed` in `control.sqlite` and propagates the exception.

If you run the same workspace and `run_id` again without `resume=True` or `--resume`, Forge refuses to continue and raises:

```text
Run needs an explicit pipeline resume
```

When you pass `resume=True` (in Python) or `--resume` (in the CLI), Forge checks the existing local state:

- If the workspace has no `control.sqlite` state file at all, Forge raises `Cannot resume a run without existing local state`.
- If the workspace exists and has `control.sqlite`, but has no run with that ID, Forge raises `Unknown pipeline run: <id>`.
- If the plan changed under that `run_id`, Forge raises `Run ID already belongs to a different semantic plan; use a new run ID`.
- If an older Forge made the run and it has Python function or adapter steps, Forge says so and [names what you can do](https://docs.mivern.ai/forge/concepts/pipelines-steps-runs#upgrade-a-workspace).
- Forge checks the digests of every result that the run already has, before it runs any step.
- For each step that already had an owned attempt, Forge first checks whether that attempt's recorded outputs exist and pass verification.
- If no verified output exists and `replay_safe` is `False`, Forge stops before checking the shared cache and raises:

```text
Step <step>: No verified output. This step does not permit replay without explicit approval
```

On the CLI, Forge prints a second line naming the `forge retry` command for that step.

To continue the same run when repeating the step is safe, run `forge retry RUN STEP` (or call `Pipeline.retry` in Python). That approves one more attempt of that step, keeps the results the run already holds, runs that step and the steps it needs first, and then continues with the remaining steps. Another step that needs approval stops the run afterward with its own message and needs its own `forge retry`. This also holds for a failed step whose input changed because you retried an earlier step. You can also start over with a new `run_id` in the same workspace. (Setting `replay_safe=True` on a callable step changes the `plan_key`, which requires a new `run_id`.) Under a new `run_id`, Forge reuses successful `cache="reuse"` steps from the failed run and runs `cache="never"` steps again.

If `replay_safe` is `True`, Forge can reuse a verified shared cache hit (when `cache="reuse"`) or create a fresh attempt.

## Interrupting a run with Ctrl-C

Pressing Ctrl-C stops the local controller without recording a terminal state, so the run and its unfinished steps stay `running` in `control.sqlite`. `forge status` shows them as `interrupted`, because no controller drives the run. Because the run is not `failed` or `cancelled`, rerunning the same `run_id` does not trigger the `Run needs an explicit pipeline resume` guard. Instead, Forge replays steps that permit replay and fails any other incomplete step with `Step <step>: No verified output. This step does not permit replay without explicit approval`. Run `forge retry RUN STEP` (or call `Pipeline.retry`) to continue the run when repeating that step is safe, or use a new `run_id` to start over.

For a step with a compute request, Ctrl-C also ends the step and the processes it started without help from step code. If Forge was killed before it could clean up, the next `forge run` or `forge retry` in that workspace ends leftover step processes first. A step that had finished before that keeps its result. A step that had failed for its own reason stays failed, and the run needs `--resume` or `forge retry` to try it again. If Forge cannot tell whether a process belongs to the step, the attempt becomes `unknown`, its GPUs stay reserved, Forge prints the process IDs, and neither `forge run` nor `forge retry` goes on until the process stops. If the step had finished but one of its output files is missing, the attempt becomes `unknown` too. The same happens while the artifact store of the attempt is not available. You can restore the file so the run goes on, approve another attempt with `forge retry RUN STEP` (Forge prompts on a terminal, requires `--yes` without a terminal, and raises `UnsettledStep` in Python unless `confirmed=True`), end the run with `forge cancel`, or start over with a new `run_id`. A process that leaves its process group, for example with `setsid`, escapes this cleanup.

## Reattaching to a completed run

Reattaching to a `succeeded` local run does not require `resume=True` or `--resume`. Call `pipeline.run(workspace, run_id=...)` or `forge run` with the same workspace, `run_id`, and semantic plan. Forge checks every owned output on disk and reuses the outputs that verify. If verification fails (for example, after a payload file is corrupted or deleted), Forge can use the shared cache or replay the step when policy allows. Otherwise Forge rejects the reattach, and you can approve one more attempt with `forge retry RUN STEP` or `Pipeline.retry`.

## Cancellation and current limits

`forge cancel RUN` requests a cancellation and waits until the run has ended. Ctrl-C ends the wait and keeps the request. There is no public `Pipeline.cancel()` method.

The process that holds the workspace acts on the requests of every run in it. If no process holds the workspace, `forge cancel` acts on the request itself, for example to end an interrupted run. If every step already has a result, the request came too late and the run becomes `succeeded`. A request on a finished run does nothing.

How a running local step stops depends on whether it has a compute request:

- A step with a compute request and the processes it started end at once on `forge cancel`, a failure of another step in the same run, or `max_duration`, without help from step code. A process that leaves its process group escapes this.
- A step without a compute request stops cooperatively at step boundaries or when step code calls `current_task_context().check_cancelled()`.
- `SentenceTransformersAdapter` checks for cancellation around dataset scans, model staging, and the optimizer call, without forcibly interrupting an in-progress optimizer step.
- When a local run observes cancellation, it records status `cancelled` and returns any earlier verified step outputs. This also holds when the running step fails after the request. The error of the step stays in the events.
- On the command line, a cancelled local run exits with code `3`. In a pipe or with `--json`, stdout holds a JSON result with `"status": "cancelled"`.
- A request for another run waits until the running step ends, because Forge looks for requests between steps.

## Reattach to Modal steps

Run again with the same pipeline, workspace, run ID and profile. Pass `--resume`
and `--allow-modal`. Forge checks the recorded jobs before it starts more work.
If Forge cannot determine whether a job exists, it reports the step as unresolved.
See [Inspect and retry a step](https://docs.mivern.ai/forge/guides/run-on-modal#recover-a-failed-or-unsettled-step-with-forge-retry)
to decide whether to start another attempt.

## Related pages

- [Identity](https://docs.mivern.ai/forge/concepts/identity)
- [Artifacts](https://docs.mivern.ai/forge/concepts/artifacts)
- [CLI reference](https://docs.mivern.ai/forge/reference/cli)
- [Limits](https://docs.mivern.ai/forge/reference/limits)
