# State and receipt format

This page is a specification of what Forge saves about runs, what a worker writes when it finishes,
and the calls that read saved runs. It fills in the formats that the
[execution guarantees](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/guarantees.md) and the [compute contract](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/compute-contract.md) rely on. The
labels and terms are explained in
[How to read this page](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/guarantees.md#how-to-read-this-page) and [Terms](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/guarantees.md#terms).

State version 2, its migration, the rules for writers and the read interface are Done.
`test_forge_state.py` covers them. Receipts and outcomes are Done for local steps with a compute
request, and `test_compute_steps.py` covers them. `forge retry` is Done for local runs, and
`test_step_retry.py` covers it. The wrapper for a remote worker writes the same files, and
`test_remote_worker.py` covers it on a fake backend. The rows of remote attempts are Done on the
same backend, and `test_remote_steps.py` covers them. Modal uses these rows in
the local workspace, as shown in the [live GPU run](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-gpu-run.md).
Checkpoints are Done for local steps and on the fake backend, and
`test_checkpoints.py` covers them.

The two rules behind the page are Done under Q6 in
[issue #9](https://github.com/MivernLabs/mivern-forge/issues/9). State is the workspace's SQLite
file, written by Forge only. Existing workspaces migrate once and stay readable. What is not
built yet is Proposed.

## The parts

| Part | What it is | Written by | Built in |
| --- | --- | --- | --- |
| State | `control.sqlite` in the workspace. | Forge, while it holds the workspace lock. | Version 1 is Done. Version 2 is Done ([state_schema.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/state_schema.py)). |
| Attempt files | Outputs, receipt, outcome, checkpoints and log of one attempt. | The wrapper. | Done for local steps ([local.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/local.py)). The wrapper for remote ones is Done on a fake backend ([remote_worker.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/remote_worker.py)). |
| Read interface | Python calls that return saved runs. The run catalog uses them. | Nobody. It only reads. | Done ([workspace.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/workspace.py)). |

Three version numbers stay separate, so that each can change alone.

| Number | Where | Now | Next |
| --- | --- | --- | --- |
| State version | SQLite `user_version` | 2 ([state_schema.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/state_schema.py)) | None planned |
| Record version | `api_version` in each worker record | `mivern.receipt/v1`, `mivern.outcome/v1`, `mivern.start/v1`, `mivern.saved-checkpoint/v1` ([records.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/records.py)) | None planned |
| Identity version | `identity_version` on each run | 2 ([state.py, line 39](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/state.py#L39)) | None planned |

## State version 1

This section is Done.

- Five tables hold runs, tasks, attempts, the shared cache and events
  ([state_schema.py, line 130](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/state_schema.py#L130)).
- Forge refuses a file with any other version, for reads and for writes
  ([state.py, lines 786 to 794](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/state.py#L786-L794),
  [state_schema.py, lines 230 to 231](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/state_schema.py#L230-L231)).
- The outputs of a step are saved on the task row and with
  `cache="reuse"`, copied to the cache row
  ([state.py, lines 141 to 146](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/state.py#L141-L146)). A cache row
  names no run. Only the attempt ID inside its file paths tells where the result came from.
- The plan snapshot leaves out the pipeline's name
  ([planning.py, line 557](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/planning.py#L557)), so state cannot
  show it.
- After Ctrl-C in a serial local run, the run and its step stay `running`
  ([resume-a-run.md](https://docs.mivern.ai/forge/guides/resume-and-retry)).

## State version 2

Version 2 keeps the file and four of the five tables. `results` replaces the cache and the outputs
on task rows. `locations` says where files live. `run_details` arrives in phase 1 (see below).
Phase 2 adds every column at once, including those that only remote jobs use, so that phase 3a
needs no second migration. Forge checks the allowed values of a column in Python, not in the
database, so a new value needs no migration either.

### `runs`

| Column | Meaning |
| --- | --- |
| `run_id`, `plan_key`, `plan_json`, `status`, `cancel_requested`, `updated_at` | As in version 1. |
| `created_at` | When the run was registered. Empty for a run from version 1, which did not record it. |
| `identity_version` | The identity scheme that made the plan key and the result keys. |

The entry of a callable step in `plan_json` has
[`order`](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/identity.md#order-of-entries). A plan of Forge 0.1 does not have it.

The entry of a step in `plan_json` can have `carried`, if the user
[carries a finished result](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/identity.md#carried-results) into the run. It names what executed, which
can be an earlier run than the one that the user named.

| Field of `carried` | Meaning |
| --- | --- |
| `run_id`, `step`, `attempt_id` | The attempt that made the result, with its run and step. |
| `task_key` | The result key of that attempt. |
| `reason` | Why the user takes the result although the code or packages changed. |

The entry of a step with `each` can have `carried_parts` instead, if parts of it can take results of
an earlier run. It is a list with one record for each earlier code and environment.

| Field of a record in `carried_parts` | Meaning |
| --- | --- |
| `run_id` | The run that the user named. |
| `reason` | Why the user takes the results. |
| `code_sha256`, `environment_sha256` | What the keys of these results were made with. |
| `keeps_order` | Whether these keys cover the order of dictionary entries. |
| `results` | The attempt that made each result, under its result key. |

An older Forge can show such a run. It cannot continue it, because it forms another plan key.

### `tasks`

One row per step of a run.

| Column | Meaning |
| --- | --- |
| `run_id`, `name`, `task_key`, `status` | As in version 1. `task_key` is the result key. For a carried step it is the key of the original result, not the planned one. `status` gains `unresolved` and `unknown`. |
| `attempt_id` | The current attempt. Forge ignores receipts of any other attempt. |
| `result_id` | The accepted result, or nothing. Two equal steps of a run that this version accepts point at the same row (G5). |

A step is complete only when `result_id` points at a result without an invalid mark, whatever
`status` says (G1). A resume first checks the digests of every accepted local result that the run
holds, as today
([runner.py, lines 847 to 873](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/runner.py#L847-L873)). Forge marks
a result that fails, and G3 says whether the step runs again. Only then does Forge dispatch a step
or finish the run. A migrated task that still says `failed` is not complete before that check, so a
cancel cannot turn its run into a success.

When a step gets another result than before, Forge takes the results away from the steps that read
it. Their rows in `results` stay. The runner gives a step its result back if its input is still the
same. A cancel in between therefore cannot end the run as `succeeded` with a result for an old
input.

### `attempts`

`attempt_id` is the execution key. It is already random today
([runner.py, line 2040](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/runner.py#L2040)).

| Column | Meaning |
| --- | --- |
| `attempt_id`, `run_id`, `step`, `task_key`, `status`, `error`, `created_at`, `updated_at` | As in version 1. `status` gains `unresolved` and `unknown`. |
| `cause` | Why the attempt exists. One of `first`, `automatic`, `resume` or `approved`. Only `automatic` counts against the retry limit, for the whole run, and only an approved retry writes `approved`. |
| `inputs_json` | For each input, its artifact reference, its location and the `result_id` it came from. An external input has no `result_id`. Each entry of a list of step outputs is an input of its own, for example `all.0`. |
| `adapter` | `in-process` for a step without a compute request, or the compute adapter's name. |
| `location_id` | Where its files go. |
| `request_json` | The whole compute request, including the fields that stay out of the result key, in `settle_seconds` how long Forge waits for late files, in `reusable` whether other runs may take the result, and in `replaced` which results of the run it replaces because their store is not available. It holds what a later Forge process needs to follow the job and to accept its receipt without the pipeline file. A `resume_checkpoint` in it is a [checkpoint reference](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/state-format.md#checkpoint-reference). |
| `start_by`, `deadline` | The time limits fixed at submit (G11). |
| `provider_ids_json` | A list of entries with a kind, such as `modal-call` or `modal-image`, an ID and a time. An entry never changes once saved (G6). The local adapter saves its process group ID, GPU numbers and port here before step code runs. |
| `observed_json` | The last provider status, as a contract status, and when Forge read it. For display only. |
| `outcome_class` | The class of a failed attempt, under [Retry classes](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/compute-contract.md#retry-classes). Forge sets it even when the worker left no record. |
| `outcome_json` | The worker's outcome record, if there is one. |
| `cancel_reason` | `user`, `deadline` or `run-failed`. Forge saves it before it sends the cancel. |
| `ended_at` | When Forge first saw that the attempt had ended. An `unknown` attempt with this value has no live process, and its receipt names a file that Forge cannot use. An approved attempt sets it to `failed`, and it keeps its error. |

### `results`

One row per accepted result. Forge writes it, the task row and the attempt row in one transaction.

| Column | Meaning |
| --- | --- |
| `result_id` | Row number. |
| `run_id`, `step`, `task_key` | Which run and step it completes, and under which result key. |
| `attempt_id` | The attempt that made it. Empty for a reused or carried result. |
| `origin_id` | For a reused or carried result, the executed result it came from, never another reused one. Empty for an executed result. |
| `location_id` | Where the files are. |
| `outputs_json` | One artifact reference per output, with the fields of today's `ArtifactRef`. Paths are relative to the location. |
| `receipt_json` | The receipt as accepted. Empty for a step that ran in-process. |
| `reusable` | 1 if other runs may take this result (G3). Forge sets it for an executed result of a step with `cache="reuse"`. It stays 0 when the receipt has `untraced_files`, or when Forge could not tell which code the step runs ([Code](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/identity.md#code)). In the second case the step takes no saved result either. |
| `accepted_at` | When Forge accepted it. Empty for a row from version 1. |
| `invalid_at`, `invalid_reason` | Set once, when the files turn out `corrupt` or `missing`. |
| `migrated` | 1 for a row that came from version 1. |

- A unique index on `run_id` and `task_key` covers the rows that are neither invalid nor migrated.
  The database itself then refuses a second new result for one run and key (G2). SQLite supports a
  `UNIQUE` index over part of a table
  ([SQLite partial indexes](https://www.sqlite.org/partialindex.html)).
- Before it adds a row, Forge looks in the same transaction for a valid one with that run and key,
  and the step points at that one instead. A migrated row counts here only if this run executed it
  and its files have just passed the check. A migrated row that was reused from another run
  completes only its own step.
- The invalid mark is the only change a row ever gets. Forge marks the executed result and every
  row that points at it, in one transaction.
- A carried result gets a row like a reused one, with the `task_key` of the original and `reusable`
  0. If the run already has a valid row with that key and the same origin, the step points at it. A
  row with another origin is an error. The transaction that adds the row also checks that the
  original has no invalid mark ([test_carry.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_carry.py)).
  The rows of all carried parts of a step are added in one transaction.
- A reuse lookup takes the newest executed row with that key that is reusable and not invalid. If
  its files fail the check, Forge marks it and tries the next one. Version 1 keeps only one.
  Missing files in location 1 are skipped without a mark (see [`locations`](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/state-format.md#locations)).
- A step with `cache="reuse"` does not look for results of other runs if the plan also has a
  `cache="never"` step with the same operation and semantic parameters. Those two can turn out to
  share a result key, and a `cache="never"` step must not get another run's files that way (G3).
  The cost is one execution that a reuse could have saved.
- "Marked corrupt" in the guarantees means any invalid mark.

### `locations`

| Column | Meaning |
| --- | --- |
| `location_id` | Row number. 1 holds the files from version 1. |
| `kind` | `local` or `modal-volume`. Phase 3b adds more (OQ-C3). |
| `identity_json` | What finds the location again. For a local store it is `artifacts`, relative to the workspace, or the full path of a store that the caller passed in. It is empty for location 1 in a migrated workspace. For Modal it is the environment, the Volume name, the Volume ID and the root folder. Forge opens the Volume again with the keys `volume` and `environment`, and `id` tells whether it is still the same one ([targets.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/targets.py)). |

A Volume that was deleted and created again has a new ID, so it is a new location. The runner can
use a store outside the workspace today
([runner.py, lines 784 to 794](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/runner.py#L784-L794)). Each local store
that a runner writes to gets its own row, and Forge reads a saved result from the store that its
row names.

If the folder of a store is gone, its disk may only be unmounted, so a file that is missing there is
only a miss. Forge writes no `missing` mark for the result. It marks one row in one case: the run
that holds the row accepts a new result for the step, and the row has to make room for it. Forge
marks the old row and adds the new one in one transaction. A file that Forge has no permission to
read is not marked either.

The workspace's own `artifacts` folder is not on a removable disk. If nothing has that name any
more, its files are missing and Forge marks them. If the name is a link to a folder that is gone,
the rule above holds.

Version 1 did not save which store it used. Location 1 of a migrated workspace therefore means the
store that the runner was opened with, as today. A file that is missing there is only a miss, and
Forge writes no `missing` mark for it, because the user may have opened another store. The step
then runs again under G8, and its new result is saved in a location with a known path. A migrated
workspace keeps location 1 for old files only. New files get a new row, even in the same folder.

A copy that Forge makes for a consumer elsewhere goes to `copies/<artifact_id>/` under the root of
the target location, with `artifact.json` last. It needs no row, because its path follows from the
artifact. A copy without a manifest is unfinished, and Forge writes it again over what is there.
That is safe because the artifact ID fixes the content. This is Done on a fake backend
([copies.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/copies.py)).

### `events`

As in version 1, plus `attempt_id`. The log lines of steps that run in-process stay here. An attempt
that fails adds a `failed` event with its step and its error.

Before a step looks for a result of another run or starts, Forge adds a `not-reusable` event for
each reason why it cannot know the step's code, and a `warning` event for each part that it does not
follow. `detail` holds the text ([What Forge cannot see](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/identity.md#what-forge-cannot-see)).

A step that gets a carried result adds a `carried` event instead of `reused`, also on a resume.
`detail` names the run that made the result. For a step with `each`, the step has one such event. Its
`detail` has the number of parts that took a result and the run that the user named.

`forge prune` adds a `work-prune-started` event right before it deletes the working copy of an
attempt, a `checkpoints-prune-started` event right before it deletes the checkpoints of an attempt,
and a `temporary-prune-started` event right before it deletes the temporary files of a Vast.ai
attempt. `detail` holds the names and their size. Without a saved event Forge deletes nothing. The
deletion can still fail or stop after the event, so the event does not prove that the files are
gone. The next `forge prune` lists what is left, and adds another event if it deletes that.
`forge run --prune-work` and `forge retry --prune-work` add the same `work-prune-started` event,
right after the step or part has its verified result. They save no other trace of the option. In a
version 1 workspace it adds a version 1 event and does not convert the state
([pruning_delete.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pruning_delete.py)).

### `part_lists`

This section is Done ([parts.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/parts.py),
[test_each_state.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_each_state.py)). A step with `each` runs once for every value
of a list, and each of these executions is a part. The plan has one entry for the step, because
the list can be known only in the run. Forge saves the list before the first part starts, and the
list of a run never changes after that.

| Column | Meaning |
| --- | --- |
| `run_id`, `step` | The run and the step with `each`. |
| `source_json` | The identity of the artifact that has the list. Empty for a list in the pipeline. If the step before runs again and the new artifact has the same values, Forge saves the new identity here. |
| `values_json` | The values in order. A dictionary has its entries in the order of the user. Forge 0.1 sorted them. |
| `first_json` | For each position, the first position with the same value. Equal values share one part. Two dictionaries with another order of entries are two values. |
| `created_at` | When Forge saved the list. |

A step can take the results of another step with `each`. Its row then has the values and the
positions of that step, and `source_json` names the artifact with the list of results. Part 3 reads
the result of part 3 of the other step. The values are not the identities of the results, for two
reasons. Commands can name and pair the parts by the value that the user wrote, and Forge can make
a lost result again in the same run without a change of the list
([test_each_chain.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_each_chain.py)).

Each different value has a row in `tasks` with the name `<step>:<position>`, for example `clean:17`.
Its attempts and results use that name too. The step's own row and result stand for the whole list.
When a part gets another result, the same transaction takes the results of the step and of the steps
that read it away from their rows. A user's step cannot have a colon in its name, and the plan has
no entry for a part. The entry of a step that takes the results of another step with `each` keeps the
reference in `each`, and its `operation` has an input port with that name. The recorded inputs of an
attempt name the result of the one part.

The first run that needs this table adds it to version 2. An older Forge ignores the table, but not
the attempts of parts. While a part that runs in its own processes or at a provider is open, an
older Forge stops with an error in each `forge run` and `forge cancel` of that workspace, also for
other pipelines. It changes nothing, so its `forge cancel` does not stop a job at a provider. A
Forge that knows `each` settles the part, and the older one then works again for other pipelines.

Forge also adds two indexes on `attempts`, one on `run_id` and `step` and one on `task_key`. A
workspace from an older Forge gets them at the next run.

### `run_details`

One row per run, written when the run is registered.

| Column | Meaning |
| --- | --- |
| `run_id`, `pipeline` | The run and its pipeline's name. |
| `source_json` | The full paths of the pipeline and profile files, and `set` as one shell string when the run started with `--set`. Each `tracked-file:<step>` entry stores the original path from that step's FilesAdapter or PandasAdapter call, including on a pipeline written in Python. |
| `details_json` | The readable provenance ([provenance.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/provenance.py)). It has the package list with origins, the files of each callable step with their code digests, and the lockfile. |

`forge retry <run> <step>` and a resume need the pipeline definition. The stored paths describe the
run for inspection.
Forge loads the files named in `source_json`, applies any saved `set` options on `forge retry`, and
plans again. If the plan key differs, it stops and says that the pipeline changed (or on
`forge run --resume`, shows the saved `--set` options when they differ from the given ones).
Without `source_json`, the user passes the file, or retries from the Python program that defines
the pipeline.

Provider, region and file location are not part of the plan key (G4), so a changed profile can
pass that check. An attempt that exists keeps its saved request. A new attempt uses the profile as
it is now, and `forge plan` shows what that is. A profile that moves work to Modal still needs
`--allow-modal`.

Phase 1 adds this table to version 1. A new table is safe there and a new column is not. Older
Forge versions ignore a table they do not know, but they insert runs by position, so an extra
column would make that insert fail.

### Rules for writers

- Every change is one transaction. Only the process that holds the workspace lock writes.
- The one exception is a cancel request. In one transaction it sets `cancel_requested` on a run that
  has not finished and adds an event. Today it also changes the status
  ([state.py, lines 1193 to 1203](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/state.py#L1193-L1203)).
- The process that holds the lock acts on the requests of every run in the workspace, not only its
  own. An older run can still have a remote job, and the saved IDs are enough to stop it.
- The cancel command waits until the run has its final status, and keeps trying to take the lock
  meanwhile. If the other process exits first, the command takes the lock and does the work itself.
  Ctrl-C ends the wait and keeps the request, and the next process that takes the lock acts on it.
- Forge sets the final status of a run in a transaction that also reads the request. If every step
  is complete, the run is `succeeded` and the request came too late. Otherwise the run stays
  `cancelling` until every attempt has ended under the
  [order of checks](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/guarantees.md#order-of-checks), and then becomes `cancelled`. A receipt that
  Forge accepts on the way stays accepted.
- A failure never replaces an accepted result. The success event is part of the acceptance, so
  nothing can fail between the two.
- State holds no credentials. The compute request names a profile's settings, never a
  token. For Modal Secrets it has the names in `secrets`, or no such field if there are none.

## Files of an attempt

A step with a compute request uses this layout, locally and on a provider. The wrapper writes it.

```text
attempts/<execution key>/gen-<id>/
  outputs/<output>/artifact.json    manifest, as today
  outputs/<output>/payload/...      files, as today
  checkpoints/<checkpoint id>/files/...        files of the trainer
  checkpoints/<checkpoint id>/parts/<rank>.json  several nodes only, the files of another node
  checkpoints/<checkpoint id>/checkpoint.json  last, once the files are saved (G12)
  log.txt                           what the step printed
  receipt.json                      last, only on success
  outcome.json                      last, only without a receipt
  cluster.json                      several nodes only, what node 0 decided before the step
  saves/<number>.json               several nodes only, which checkpoint to save next
  nodes/<rank>/log.txt              several nodes only, what the step printed on another node
  nodes/<rank>/report.json          several nodes only, last on that node
```

In the workspace, the wrapper writes each record under a temporary name, flushes it and renames it
(G14).

A step without a compute request keeps today's layout, `attempts/<attempt id>/<output>/`, and
writes no receipt. Its manifests are the proof that Forge checks, as today
([storage.py, lines 175 to 235](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/storage.py#L175-L235)).

`log.txt` is saved on a best effort. It never counts as proof, and a missing log fails nothing.

On the Forge machine, `work/<execution key>/` holds what the new process needs and nothing that
counts as proof. `task.json` describes the step, `report.json` lists the output manifests that the
step made, and the step's work directory is next to them. `checkpoints/` is the folder in which the
step leaves its own checkpoints. The wrapper holds `wrapper.lock` in the
attempt directory while it runs, so the next Forge can wait until it has ended
([steps.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/steps.py),
[local.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/local.py)).

### How each record proves it is whole

The receipt, the outcome, the checkpoint record and the records of a step on several nodes share one
shape. `sha256` is the digest of the
canonical JSON of `body`, which Forge computes today for other records
([artifacts.py, lines 16 to 29](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/artifacts.py#L16-L29)).

```json
{
  "body": {"api_version": "mivern.receipt/v1", "run_id": "nightly", "step": "train"},
  "sha256": "<digest of body>"
}
```

A record that does not parse or fails its digest counts as not written (G14). A whole record with
an unknown `api_version` is different. It leaves the step `unknown`, and Forge asks for a newer
version of itself. The start marker has no digest, because the provider either adds it or does not
(G14).

### Receipt

| Field | Meaning |
| --- | --- |
| `api_version` | `mivern.receipt/v1`. |
| `run_id`, `step`, `result_key`, `execution_key`, `generation` | Which attempt and which start wrote it. |
| `outputs` | An object with one entry per declared output, under the output's name. Each has `ref`, today's `ArtifactRef`, and `manifest`, the content of its `artifact.json`. |
| `code_sha256`, `image` | The code digest from the request and, when the step uses an image, the registry digest or `locked:` image key. The wrapper writes the code digest only after each source file matched the SHA-256 in the request. |
| `untraced_files` | Optional. The user's own source files that the step loaded and that its code digest does not cover ([Code](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/identity.md#what-forge-cannot-see)). |
| `device` | Device type, device count and world size that the step really had. |
| `resumed_from` | The [checkpoint reference](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/state-format.md#checkpoint-reference) it started from, or nothing. |
| `started_at`, `finished_at` | When this start began and when the receipt was written. |
| `forge_version` | The version of the wrapper. |

The manifest already lists each file with its size and SHA-256
([artifacts.py, lines 91 to 123](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/artifacts.py#L91-L123)). With it
inside the receipt, `forge show` can describe a remote result without a download.

Forge accepts a receipt only when all of these hold.

1. The record is whole and its version is known.
2. The run, step, result key and execution key match the current attempt row, and the generation
   matches the directory that holds the record.
3. The outputs are exactly the declared ones. The `ref` and the `manifest` of each have the kind and
   contract declared for that name, and its path is `outputs/<name>` in that generation's
   directory.
4. The digest of each `manifest` equals the `artifact_id` in its `ref`. The manifest names the
   planned producer, the same result key and the same inputs, as Forge checks today
   ([verification.py, lines 53 to 90](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/verification.py#L53-L90)).
5. The code digest, the image and the device match the request.
6. Every file in a manifest exists with its listed size. Each `artifact.json` exists with the size
   of its canonical JSON.

What a failed check means depends on the check.

- Check 1 follows the rules above. The record counts as not written, or the step is `unknown`.
- Check 6 leaves the step `unknown` (see [Order of checks](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/guarantees.md#order-of-checks)).
- Checks 2 to 5 mean that Forge or its wrapper has a fault. Forge skips that receipt and still
  accepts a good one from another generation. If the attempt has ended and no receipt passes, its
  class is `receipt-invalid`, in the order that [Retry classes](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/compute-contract.md#retry-classes)
  gives. Forge names the check that failed.

Checks 1 and 2 apply to an outcome too, before Forge acts on it.

A receipt grows with the number of files. The file list alone takes about 180 bytes per file when a
`Payload` record is encoded with `canonical_bytes`. That is about 2 MB for 10,000 files. SQLite's
default limit for one row is 1 billion bytes ([SQLite limits](https://www.sqlite.org/limits.html)),
so Forge adds no limit of its own. If SQLite refuses a receipt, the attempt fails with that message.

### Outcome

| Field | Meaning |
| --- | --- |
| `api_version` | `mivern.outcome/v1`. |
| `run_id`, `step`, `result_key`, `execution_key`, `generation` | As in the receipt. |
| `class` | One of the outcomes that the wrapper can write, under [Retry classes](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/compute-contract.md#retry-classes). |
| `message` | One short text for the user, such as the exception. The full traceback is in `log.txt`. |
| `exit_code` | Of the trainer, if it ran. |
| `input` | For `input-corrupt`, the name of the input that failed its check. Forge finds the result to mark through `inputs_json`. |
| `device`, `started_at`, `finished_at`, `forge_version` | As in the receipt. |

### Records of several nodes

Only the nodes of one start read these records. Forge decides from the receipt or the outcome, which
node 0 writes. All of them name the attempt as the receipt does.

`cluster.json` has the `api_version` `mivern.cluster-start/v1`.

| Field | Meaning |
| --- | --- |
| `run` | Whether to run the step. It is false if an earlier start left an accepted receipt. |
| `stop_time` | When step work ends on every node (G11). |
| `main_port` | The value of `FORGE_MAIN_PORT` on every node. |
| `checkpoint` | The checkpoint that every node resumes from, or nothing. Node 0 has checked its bytes. |

`nodes/<rank>/report.json` has the `api_version` `mivern.node-report/v1`.

| Field | Meaning |
| --- | --- |
| `rank` | The node, from 1. |
| `failure` | An outcome record without its digest, or nothing after a success. |
| `interrupted` | Whether the provider told the node to stop. Such a report always has a `failure`. |
| `stopped` | Whether the node ended a healthy step because node 0 asked for the last checkpoint. It has no `failure` then. |
| `untraced_files` | As in the receipt, which gets those of all nodes. |
| `device`, `started_at`, `finished_at`, `forge_version` | As in the receipt, for this node. |

`saves/<number>.json` has the `api_version` `mivern.checkpoint-save/v1`. Node 0 writes it.

| Field | Meaning |
| --- | --- |
| `number` | From 1. A number is missing if its upload failed. |
| `checkpoint_id` | The checkpoint that every node saves. Only a last request can have none. |
| `last` | Whether the attempt has failed. A node that still runs its step ends it. Only an earlier request can still show up later. |

`checkpoints/<checkpoint id>/parts/<rank>.json` has the `api_version` `mivern.checkpoint-part/v1`. A
node writes it after the last of its files.

| Field | Meaning |
| --- | --- |
| `checkpoint_id`, `rank` | The checkpoint, and the node from 1. |
| `files` | The entries of the node's completion manifest. There can be none. |
| `problem` | Why the node cannot save its files, or nothing. The checkpoint gets no record then. |

A search for checkpoints skips the parts, and `forge prune` deletes them with their checkpoint.

### Start marker

One entry per attempt, keyed by the execution key.

| Field | Meaning |
| --- | --- |
| `api_version` | `mivern.start/v1`. |
| `run_id`, `step`, `result_key` | As in the receipt. |
| `generation` | The start that won. |
| `started_at` | The first start time (G11). |
| `provider_job_id` | The ID that Forge needs to find the job (G7). On Modal it is the function call ID. |

A marker that cannot be read, or has an unknown version, stops the start without step code. The
wrapper then writes an `infrastructure-failure` outcome (G9).

### Checkpoints

This section is Done ([records.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/records.py),
[checkpoints.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/checkpoints.py)). A checkpoint has two files with
the name `checkpoint.json`. The trainer writes the first one, and the wrapper the second.

The completion manifest is `$FORGE_CHECKPOINT_DIR/<checkpoint id>/checkpoint.json`. The trainer
writes it under a temporary name after every rank has finished, and renames it. It has no digest of
its own. `mivern_forge.complete_checkpoint` writes one, and a trainer can also do it without Forge.

| Field | Meaning |
| --- | --- |
| `api_version` | `mivern.checkpoint/v1`. |
| `files` | At least one entry, except on a node of a step on several nodes. Each has `path`, `size_bytes` and `sha256`. The path is relative to the folder of the checkpoint, and no path appears twice. |

The wrapper refuses a manifest that names a path outside its folder, a link or a file that is not a
regular one. The checkpoint ID is the name of the folder. It has letters, digits, dots, dashes and
underscores, and a folder whose name starts with a dot is not a checkpoint. A link to a folder is
not one either.

The checkpoint record is `checkpoints/<checkpoint id>/checkpoint.json` in the attempt's folder.

| Field | Meaning |
| --- | --- |
| `api_version` | `mivern.saved-checkpoint/v1`. |
| `run_id`, `step`, `result_key`, `execution_key`, `generation` | As in the receipt. |
| `checkpoint_id` | The name of the trainer's folder. |
| `saved_at` | When the wrapper wrote the record. A resume takes the newest one first. |
| `files` | The entries of the completion manifest, or those of all nodes in the order of their paths. The files are in `files/` next to the record. |

A start uses a checkpoint only if its record is whole, names the folder that holds it, and has the
run, step and result key of the start. Every file must have its size and digest.

### Checkpoint reference

The request and the receipt name a checkpoint in the same way. It has two fields.

| Field | Meaning |
| --- | --- |
| `location` | The `kind` and the `identity_json` content of the location that holds the checkpoint. |
| `path` | The path of the checkpoint's directory in that location. It names the attempt, the generation and the checkpoint ID. |

A retry can run in another location than the attempt that saved the checkpoint, so a path alone is
not enough. Forge copies no checkpoint to another location
([G12](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/guarantees.md#g12-a-checkpoint-counts-only-with-a-verified-completion-manifest)).

## Release bundles

The workspace stores release bundles in `releases/<id>/`. Each bundle has
a `release.json` record and the generated `README.md`. The payload stays in
the verified artifact store. Forge stores remote downloads under the
artifact store's `copies/<artifact_id>/` directory.

The record has a `body` with API version `mivern.release/v1`. It contains the
accepted result's identity, the file selection and digests, the input card
digest and generator version, lineage, optional evaluation and findings.
If the user [carried](identity.md#carried-results) the released step or the
evaluation step, `carried` names it. Each entry has the run and step that
made the result, the planned code and environment digests, and the reason.
A release without a carried step has no such field, so its ID stays the
same. An older Forge refuses a release that has the field. The card does
not show these details. It says that an earlier version of the code or
packages made the model or the dataset, if a digest differs from the planned
one. This is Done ([test_carry_reports.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_carry_reports.py)).

The release ID covers the canonical JSON body only. The generated
`README.md` embeds that ID and has its own checksum. The creation time and
card checksum sit alongside the body digest. The local record keeps the
original payload paths so Forge can locate the files. Command output
redacts recognized secrets, including those in file names.

Forge verifies both digests when it reads the bundle. Opening a release
also verifies the artifact against the accepted result and the file
descriptors. A release adds nothing to `control.sqlite`.

## Publishes

This section is Done ([publishing.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/publishing.py)).
`test_publishing.py` covers it with a local stand-in for the Hub. One
[publish to the real Hub](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-qwen-publish-run.md) created a
private repository.

The first override or publish adds two tables to `control.sqlite`, under the
workspace lock ([state_schema.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/state_schema.py)).
The state version stays 2. An older Forge that reads version 2 ignores the
tables and keeps their rows. A workspace of version 1 is converted first, as a
run does it. A preview adds no table.

`publishes` has one row for each confirmed publish.

| Column | Meaning |
| --- | --- |
| `publish_id` | A random ID. The staging branch on the Hub is `forge-<publish_id>`. |
| `release_sha256` | The release ID. |
| `endpoint`, `repo_type`, `repo_id` | The repository. |
| `status` | See the next table. |
| `plan_json` | The confirmed preview, the files of the release with their digests, the commit that the publish starts from, and the marker. |
| `staged_revision` | The commit on the staging branch, after its files passed the comparison. |
| `revision`, `receipt_json` | The commit on `main` and the receipt, for a published release. |
| `error` | Why a publish stopped. |
| `created_at`, `updated_at` | When Forge added the row and last changed it. |

| Status | Meaning | What the next start does |
| --- | --- | --- |
| `confirmed` | The user confirmed the publish. Its repository or staging branch may exist. | It goes on with the same code, or another confirmed publish replaces it. |
| `staged` | The staging branch holds the checked files. | As above. |
| `promoting` | The commit to `main` may have been sent. | It settles this publish before anything else. |
| `published` | The receipt is saved. | It deletes the staging branch if it is still there. |
| `stopped` | The publish ended without a receipt. | As above. |

A unique index allows one row that is neither `published` nor `stopped` for each
repository.

The marker is a random text that Forge sends only in the message of the commit
to `main`. It tells the commit of this publish from the commits of others.
After a lost reply, Forge accepts a commit only if it has the marker, the saved
starting commit as the next older one, and exactly the expected files. If the
marker is missing and `main` left the starting commit, the publish stopped. If
the history proves neither, the row stays `promoting` until the user confirms a
new preview. Forge then saves it as `stopped`, without a receipt.

The receipt has API version `mivern.publish/v1`. It names the publish, the
release, the repository with its visibility, the commits before and after, the
staging commit, each file with its size and digests, the deleted files and the
overrides with their reasons.

`publish_overrides` has one row for each accepted finding. Its key is the
finding ID, the endpoint, the repository type, the repository and the
visibility. It also holds the reason and the time. A new reason for the same key
replaces the old one. The receipt keeps the reason that was used.

Forge saves no token. A later state version has to carry both tables over.

## Read interface

Phase 1 builds the run catalog before phase 2 changes the state. The catalog therefore reads
through these calls, and they return the same records for version 1 and version 2. A field that
version 1 does not have comes back as `None`.

```python
from mivern_forge import Workspace

workspace = Workspace(".forge")
for run in workspace.runs(limit=20):
    print(run.run_id, run.pipeline, run.status)

record = workspace.run("nightly")
print(record.steps["train"].result.outputs)
```

| Call | Returns | Used by |
| --- | --- | --- |
| `Workspace(path)` | A reader. It fails if the folder has no state, and creates nothing. | All |
| `runs(limit=50, before=None, pipeline=None, status=None)` | Run summaries, last registered first. `before` takes the last run ID of the previous page. | `forge runs` |
| `run(run_id)` | One run with its plan, its details and every step. Each step has its result and all its attempts. | `forge show`, `forge status`, `forge explain` |
| `result(run_id, step, *, output=None, part=None, profile=None, allow_modal=False, allow_vast=False)` | A verified `ArtifactValue` or `PartsValue` for an accepted result. | `forge get` |
| `reusable(result_key)` | The recorded result that a new run would try to reuse, or `None`. The preview and runner use the same query, then check the files. | `forge plan --workspace` |
| `logs(run_id, step=None, after=0, limit=100)` | Events in order. `after` takes the last sequence number seen, and 0 starts at the beginning. For a step with a compute request, the attempt record gives the path of `log.txt`. | `forge logs`, `forge explain` |

- The order is the order of the rows in `runs`. SQLite numbers them as they are added, version 1
  included, and the migration keeps those numbers.
- One call reads everything in one transaction, so a running Forge cannot change it halfway.
- The calls never migrate a workspace and never change a record. They open the database read-only,
  as the status call does today
  ([state.py, lines 930 to 953](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/state.py#L930-L953)).
- A Forge process killed during a write can leave a journal that SQLite must roll back first. A
  read-only connection cannot do that and fails with `SQLITE_READONLY_ROLLBACK`
  ([SQLite result codes](https://www.sqlite.org/rescode.html)). The reader then takes the
  workspace lock without waiting, opens the database for writing and reads from it once, which makes
  SQLite restore the last committed state. If another Forge process holds the lock, the reader tries
  its read-only open once more. If that fails too, the error says that recovery is pending and that
  the user can try again. Without write access, the error says that recovery needs it.
- Catalog queries read records. `Workspace.result` asks the artifact store to verify the selected files.
- A part is not a step of the run in these records. `StepRecord.parts` has the values and the
  parts of a step with `each`, and `RunRecord.part` returns the part at a position of the list. `forge status`
  and `forge show` print counts, and name only the parts that started and have no valid result.
- They do not ask providers. A remote step shows its last observed status and the time of it.
- In version 1, `run_details` can be missing. The pipeline's name is then `None`.

`forge compare`, `Workspace.compare` and `Workspace.rank` read the selected runs in one
snapshot and verify the evaluation files with the artifact store. Ranking reads literal inputs
from the saved plan and item values from the saved part list. It displays tracked-file paths from
`source_json` and uses plan digests to decide which tracked inputs differ. It uses the same score
comparability checks as a two-run comparison. An unreadable evaluation stays in the ranking with its reason,
and the CLI exits with code 1 after printing the other rows. An evaluation on a provider
without a verified copy on this machine needs an explicit profile and
authorization. Forge then downloads it to a temporary folder. This is Done for a
Modal Volume and for an R2 bucket
([test_vast_files.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_vast_files.py)).

`forge get` and `Workspace.result` use the run record's accepted result and the store's digest checks. For an uncached remote output they use the same receipt and storage checks as compare and release, then keep the verified local copy under `artifacts/copies/`. This read changes no saved run records. The CLI checks output kinds from the run record before opening files. It stages exports beside the destination, checks that the destination is still unused, then renames the staged output into place.

### Status that is worked out when reading

Two statuses are never saved. The reader works them out, and the `status` filter uses them.

- `invalid` is a step whose accepted result has an invalid mark. A finished run shows it too.
- `interrupted` is a run that says `running` or `cancelling` while no Forge process drives it. Its
  active steps are interrupted too, unless a step is a remote job, which keeps its last status. A
  step with `each` stays `running` while a job of one of its parts can go on.

The reader learns which run is active from a second file, `active-run`. After a Forge process takes
the workspace lock, it writes its run ID into that file, then locks the file until it exits. The
operating system releases the lock when the process dies. The reader tries to lock the file in
shared mode, without waiting, and lets go at once.

- If that fails, the run named in the file is active. Every other run that says `running` or
  `cancelling` is interrupted.
- If that works, no run is active, whatever the file says, and every such run is interrupted. The
  reader first reads the run once more, because it may have ended in between.
- A run without a `run_details` row in a version 1 workspace came from an older Forge, which does
  not know the file. The reader shows its saved status.

An older Forge never opens `active-run`, so a reader cannot make it fail. A newer one waits for the
reader to let go. If an older Forge resumes a run of a newer one, the run reads as interrupted while
it runs. That ends with version 2, which an older Forge cannot open.

## Migration from version 1 to version 2

Automatic migration is Done under Q6 in issue #9. The first command of a newer Forge that takes
the workspace lock migrates the database and prints one line naming the copy. Read-only commands
leave migration to a writer. [Migration tests](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_forge_state.py).

1. Forge takes the workspace lock, and then SQLite's write lock until step 3 ends. An older Forge
   can write a cancel request without the workspace lock, and this keeps it out between the copy and
   the conversion. A request that waits meanwhile arrives after the conversion. The older command
   then reports the unsupported version, but the run still gets cancelled.
2. It copies the database with SQLite's backup call
   ([SQLite backup](https://www.sqlite.org/backup.html)) to a temporary file, flushes it and
   renames it to `control.v1.sqlite`. It does so on every try, so an old or partial copy never
   stays.
3. It converts everything in one transaction. It also creates `run_details` if the workspace never
   had it, and keeps its rows otherwise. The last statement sets the version to 2.

An older Forge refuses the converted file. To go back, the user restores the copy, which holds no
run from after the migration.

| Version 1 | Version 2 |
| --- | --- |
| A run | Same row, with `identity_version` 1. |
| An attempt | Same row, with adapter `in-process` in location 1. |
| The outputs on a task row, whatever its status | A result. The status of the task and the attempt stays. A task can be `failed` with saved outputs when a later write failed. A resume checks those files and then sets the task to `succeeded`, as today. |
| Outputs whose path names the task's own attempt | An executed result. |
| Outputs whose path names another attempt, which is a cache hit | A reused result. Its origin is the executed result of that attempt. Forge adds that one if no task holds it any more. |
| A cache row | The executed result of the attempt in its path becomes `reusable`. Forge adds it if needed, without a run if the attempt is unknown. |
| An event | Same row. |

Everything points at location 1, whose identity stays empty (see [`locations`](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/state-format.md#locations)). Artifact files, manifests, result keys and
plan keys do not change. Per-step Modal attempts use version 2 and write
their job IDs and file locations into this same workspace.
[Modal run evidence](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-gpu-run.md).

### Later versions

- A newer Forge reads and migrates every older version. An older Forge refuses a newer file.
- Forge keeps reading every published version of a receipt, an outcome and a start marker. A job
  can finish after the user upgraded Forge, so its records can be older than the reader.
- A new optional field in a record does not need a new version. A changed meaning does.

## Tests

| Test | Checks | Phase |
| --- | --- | --- |
| `test_read_interface_versions` | The historical fixture returns the same records and order before and after the migration. Reading changes no record. A leftover journal is rolled back under the workspace lock and the runs are shown. | 1, then 2 |
| `test_interrupted_run_is_visible` | A run whose process was killed reads as `interrupted`, also while another run is active. A live one does not. A run ID left by a killed process is ignored. A run of an older Forge shows its saved status. The status check never makes a Forge process fail, old or new. | 1 |
| `test_version_1_accepts_new_tables` | The pinned older Forge still runs in a workspace that has `run_details`. | 1 |
| `test_workspace_migration` | Every row of the table above, a crash at each statement and during the copy, a version 1 run between two tries, a workspace without `run_details`, and the refusal by an older Forge. Results in a store outside the workspace are still found after a cancel and after a run that opened the default store. A failed task whose saved file has changed does not count as complete on a resume or a cancel, with both cache policies. | 2 |
| `test_cancel_ordering` | A cancel after the last acceptance leaves the run `succeeded`. A cancel of an older run stops its remote job while another run is active, and also when that run's process exits right after the request. The run is not `cancelled` before the job has ended. | 2, then 3a |
| `test_result_uniqueness` | The database refuses a second valid result, and allows one after an invalid mark. A new step shares a valid migrated result. A `cache="never"` step with the same key as a `cache="reuse"` step gets no files of another run, also when the reuse happened before the migration. | 2 |
| `test_retry_finds_the_pipeline` | `forge retry` loads the saved files, and stops when the plan key differs or no file is saved. | 3a |
| `test_receipt_checks` | One case per acceptance rule, with the result it must give. Two outputs with swapped entries are refused. A bad receipt does not hide a good one of another generation. A file of the wrong size gives `unknown` and no new attempt, even if another generation left an outcome. | 3a |
| `test_record_versions` | A receipt or an outcome of an unknown version gives `unknown`, not a failure. A start marker of an unknown version gives an `infrastructure-failure` outcome and runs no step code. | 3a |
