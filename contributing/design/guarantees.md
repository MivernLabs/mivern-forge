# Execution guarantees

This page is a specification. State version 2 and
[local compute](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/compute-contract.md#local-compute) are Done. The rest is not built yet, except
where a statement is labelled Done. It defines what Forge promises when a step runs, which faults
those promises cover, and the test that will prove each promise. It implements the decisions
recorded in [issue #9](https://github.com/MivernLabs/mivern-forge/issues/9). The
[compute contract](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/compute-contract.md) defines the adapter operations these guarantees rely on.

## The model in short

Forge runs on one machine and orchestrates from there. Three rules follow.

1. Forge is the only writer of state. State is the SQLite file in the workspace. It holds runs,
   steps, attempts, provider job IDs and accepted results.
2. A step never reads or writes state. It reads its inputs, writes its output files into its
   own attempt directory, and Forge's wrapper writes a receipt last. A remote worker has no access
   to state at all (G13).
3. Files stay near the compute that made them. A local step uses the workspace, with or without a
   GPU. A Modal step uses a Modal Volume. State records where each result lives. Modal is one
   compute adapter, not a requirement.

A step is complete when Forge has checked the receipt and accepted the result in its own state.

Shared state on object storage, for control of one run from several machines, is a later optional
item. Nothing on this page depends on it.

## How to read this page

Each statement carries one of three labels from the docs rules.

| Label | Meaning |
| --- | --- |
| Done | Forge does this today. The statement cites the code. |
| Planned | An approved decision selects it. The statement cites the decision. |
| Proposed | This page suggests it. The owner has not approved it yet. |

Each guarantee below separates the promise from the mechanism. The promise is Planned and cites
its decision. The mechanism, the record layout and the test are Proposed unless a row says
otherwise.

For a local step with a compute request, G1, G2, G3, G4, G11 and G14 are Done
([test_compute_steps.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_compute_steps.py)).
G8 is Done for local runs ([test_step_retry.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_step_retry.py)).
G12 is Done for local steps with a compute request ([test_checkpoints.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_checkpoints.py)).

For a remote step, everything Done is tested offline. One [run on Modal](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-gpu-run.md)
also confirmed the path without failures. Another
[run on Modal](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-qwen-run.md) saved checkpoints and resumed from one after
the step process was killed.

- The worker's side of G4, G9, G11, G13 and G14 is Done on fake file stores with and without a mount
  ([test_remote_worker.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_remote_worker.py)).
- Forge's side of G1, G2, G3, G4, G6, G7, G8, G10 and G11 is Done on the mounted fake backend
  ([test_remote_steps.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_remote_steps.py)). The compute contract describes it under
  [Remote steps in a run](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/compute-contract.md#remote-steps-in-a-run).
- G12 is Done on both fake file stores ([test_checkpoints.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_checkpoints.py)).
- The Modal adapter's side of G6, G7, G9, G11, G12 and G13 is Done with native SDK payloads
  ([test_modal_compute.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_modal_compute.py)).

| Decision | Where it is recorded |
| --- | --- |
| Q4, Q5, Q6 as revised to local state, Q9, Q13, default 6 (checkpoints go to local disk before upload), default 9 (no Forge server), the restart rule, the code and image rule, and the roadmap phases | [Issue #9](https://github.com/MivernLabs/mivern-forge/issues/9). |
| Q3, Q7, the remote adapter defaults, the worker access rules, the authoring rule, the one-node rule for phase 3a and the hung-wrapper rule | [Issue #10](https://github.com/MivernLabs/mivern-forge/issues/10). |

Phase 2 extends the artifact store and migrates existing SQLite workspaces once. Phase 3a builds
the local compute adapter and then remote compute on Modal. Phase 3b adds SkyPilot. Issue #9 lists
the phases.

## Forge today

This section is Done. It records the behavior that the guarantees change or keep.

### Local runs

- A normal local step completes when the runner verifies its outputs and marks the task row
  `succeeded` in SQLite
  ([runner.py, lines 1522 to 1553](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/runner.py#L1522-L1553),
  [state.py, lines 1487 to 1538](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/state.py#L1487-L1538)).
- The task key is a digest of the operation identity, the semantic parameters and the input
  artifact identities
  ([tasks.py, lines 36 to 50](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/tasks.py#L36-L50)).
  [`tests/test_forge_compatibility.py`, line 59](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_forge_compatibility.py#L59)
  asserts that a historical fixture still produces its recorded task key.
- The shared cache holds one row per task key, and a later run replaces it
  ([state.py, lines 128 to 146](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/state.py#L128-L146)). A step with
  `cache="never"`, the default for a plain callable, never writes that row
  ([authoring.py, line 453](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/authoring.py#L453),
  [runner.py, line 1540](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/runner.py#L1540)).
- A step whose earlier attempt left no verified output runs again only when it is replay-safe
  ([runner.py, lines 1405 to 1407](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/runner.py#L1405-L1407)).
  `replay_safe` defaults to `False`
  ([authoring.py, line 119](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/authoring.py#L119)). The
  sentence-transformers adapter keeps that default, so a default training step is not replay-safe
  ([reuse-and-recovery.md](https://docs.mivern.ai/forge/concepts/reuse-and-recovery)).

### Runs on Modal

- With a compute profile, Forge submits each step with `compute` as its own CPU
  or GPU job. The Forge process plans the graph and keeps state in its local
  workspace. The worker uses a version 2 Volume for inputs and outputs.
  [Compute contract](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/compute-contract.md#forge-today).
- Forge saves the attempt before submission and records the app and function call
  IDs as it receives them. If the function call ID is missing, Forge looks for
  the start marker and can report the attempt as unresolved. See G6 and G7.
  [Modal submission](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/modal.py#L588-L600).
- A provider restart uses the first start marker to enforce the original time
  limit. The worker refuses to repeat a step that was not marked replay-safe.
  [Worker claim](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/remote_worker.py#L449-L476).
- A later `forge run --resume` can follow a job using the local workspace. The
  worker writes its terminal evidence to the Volume. Forge checks that evidence
  before accepting a result. [Modal run guide](https://docs.mivern.ai/forge/guides/run-on-modal#follow-interrupt-and-resume-a-run).

## Terms

The terms are Proposed unless the row cites a decision.

| Term | Meaning | Status |
| --- | --- | --- |
| State | The workspace's SQLite file. Only the Forge process that holds the workspace lock writes it, except for a cancel request. | Planned (Q6 as revised). The file and the lock are Done ([state.py, lines 91 to 109](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/state.py#L91-L109)). |
| Result key | The identity used for reuse. For a registered operation with no compute request it is today's task key, byte for byte. A callable step has the code and environment part of [identity version 2](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/identity.md). A compute request adds more settings to the digest (G4). | Done for a local step without a compute request ([authoring.py, lines 648 to 663](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/authoring.py#L648-L663)). The compute part is Done too ([identity_keys.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/identity_keys.py)). |
| Attempt | One submission of one step in one run. | Done for local steps ([runner.py, line 2040](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/runner.py#L2040)). |
| Execution key | The attempt's random ID. Forge saves it before submit and names the provider job from it. A random ID keeps two workspaces from finding each other's jobs. | Planned (Q4) for the split from the result key. The random ID is Proposed. |
| Generation | One start of an attempt on the provider. A provider restart begins a new generation of the same attempt. Its ID is random. On several nodes, one start of all nodes is one generation, and each node works out the ID from the IDs of the cluster and its containers. | Done for workers on a fake backend ([remote_worker.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/remote_worker.py)). |
| Wrapper | The Forge code that starts the step, enforces its limits and saves its files. It runs on the worker, and also around each local step that has a compute request. | Done for local steps ([local.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/local.py)), and for workers on a fake backend ([remote_worker.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/remote_worker.py)). |
| Start marker | A one-winner claim on an attempt. The first generation adds it, and every later one finds it taken. | Done for workers on a fake backend ([remote_worker.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/remote_worker.py)). |
| Attempt directory | `attempts/<execution key>/` in the step's file location. Each generation writes under `gen-<id>/`. | Done for local steps ([steps.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/steps.py)), and for workers on a fake backend ([remote_worker.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/remote_worker.py)). |
| Receipt | The last file the wrapper writes. See "The receipt". | Done for local steps ([records.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/records.py)), and for workers on a fake backend ([remote_worker.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/remote_worker.py)). |
| Accepted result | The state row that completes a step. It holds the receipt's content and the file location. A reused result points at an accepted result of another run. | Done for local steps, and for remote ones on a fake backend ([state.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/state.py)). |
| Completion manifest | A small manifest that a trainer writes after every rank finishes a checkpoint. It lists the checkpoint files. | Done ([checkpoints.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/checkpoints.py)). `mivern_forge.complete_checkpoint` writes it. |
| Checkpoint record | The last file that the wrapper saves for a checkpoint. It has the file list of the completion manifest, or of those of all nodes, and the identity of the attempt. | Done ([checkpoints.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/checkpoints.py)). |
| Unresolved | Forge cannot tell whether a provider job exists for an attempt. | Done on a fake backend ([remote_follow.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/remote_follow.py)). |

## State and files

Planned by Q6 as revised. The details are Proposed.

| | State | Files |
| --- | --- | --- |
| Holds | Runs, steps, attempts, job IDs, accepted results. | Datasets, checkpoints, models, receipts. |
| Lives in | The workspace on the Forge machine. | The workspace for a local step, a Modal Volume for a Modal step. OQ-C3 in the compute contract covers SkyPilot. |
| Written by | Forge only, in SQLite transactions. | The wrapper, in its own attempt directory only. |
| If it is lost | Run history and reuse are lost. Files on a Volume survive. | The accepted results that point at it are no longer usable. |

Forge copies files between locations only when a consumer runs somewhere else. For example, a
local evaluation step that reads a model trained on Modal causes one download. The copy goes
through the Forge machine, and Forge checks each digest on arrival. `forge plan` reports each
such copy. This is Done on a fake backend
([copies.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/copies.py)).

### One live copy of a workspace

Two live copies of a workspace can both control one job. A restored backup can be older than a
job that still runs, and Forge would then submit that step again. Forge detects neither case.
Stop Forge before a backup or a move, and use only one copy afterwards. After a restore, use a
new run ID for any run that was active when the backup was taken.

### The receipt

The receipt names the run ID, step name, result key, execution key and generation, so a person
can match files on a Volume to a run. It has one entry per declared output, with the artifact
identity that downstream result keys need
([artifacts.py, lines 67 to 88](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/artifacts.py#L67-L88)) and each
file's size and SHA-256. It also names the device that ran and carries a digest of its own
content. The [state and receipt format](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/state-format.md#receipt) lists every field.

### Where hashing happens

Forge never downloads a remote result to accept it.

1. The wrapper hashes each output file, uploads the files, then uploads the receipt. It exits with
   success only after it has read the receipt back.
2. Forge reads only the receipt and lists the attempt directory. It checks that the receipt is
   whole, that it names a current attempt, that it covers every declared output, and that every
   listed file exists with the listed size. Modal's `FileEntry` carries a size (`modal/types.py`,
   lines 448 to 455 in the 1.7.0 package).
3. A remote worker fetches the declared input files below its local root. The consumer hashes each
   input before the step opens it, where the consumer runs. On a remote worker, GPU time is billed
   while it does. The wrapper hashes the inputs again after the step, as the local runner does today
   ([worker input fetch](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/remote_worker.py#L550-L570),
   [runner.py, lines 2084 to 2086](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/runner.py#L2084-L2086)).

Accepting a result proves that the worker finished and that its files exist. It does not prove
that the stored bytes still match. A file that changes while the step reads it is caught only by
the check after the step. A final output has no consumer, so Forge checks its digests only when
it downloads or publishes the files.

A local step with a compute request uploads nothing. Its wrapper writes the files into the
attempt directory in the workspace, and the receipt last.

### What a Modal Volume provides

- "Last write wins in case of concurrent modification of the same file"
  ([Modal Volumes](https://modal.com/docs/guide/volumes)). Each generation therefore writes under
  its own directory, and no two writers share a file.
- Modal commits a writable mount "every few seconds" and again at container shutdown (same page).
  The step gets a read-only mount instead, writes to local disk, and the wrapper uploads the
  files. See "Worker access" in the compute contract.
- "You need to explicitly reload the Volume to see changes made since it was first mounted" (same
  page). The worker lists receipts and checkpoint records through its file store. When it
  fetches a file for a local read, Modal reloads the mount if it has no current snapshot.
  ([Modal fetch](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/modal.py#L326-L339))
- The pages do not say when an upload becomes visible to other readers, or whether it becomes
  visible as a whole. Forge treats a receipt that fails its own digest as not written yet, and
  reads more than once before it gives up. See "Order of checks".

## Fault model

The first fault model is Planned by Q4.

| Covered | Not covered |
| --- | --- |
| Loss of a worker process, for example an out-of-memory kill. | Loss or corruption of the state file. |
| Loss of a worker container or node, including provider preemption. | Two live copies of a workspace, or a restored backup older than a running attempt. |
| Loss of the Forge process, or a closed laptop. | Control of one run from a second machine. |
| A lost submit response, where the provider may or may not have accepted the job. | A provider that loses a job record or reports a false status. |
| A provider-initiated restart of an attempt, before or after its receipt, even while the old container still runs. | A step with outside effects that it does not declare, such as an upload to a model hub. |
| A file that changes after its receipt and before a consumer opens it. | A step that writes a wrong result correctly, or code that attacks Forge or the Volume on purpose. |
| A Volume that was deleted and created again under the same name. | Loss of the files themselves. Forge finds the loss and does not repair it. |

Forge promises one accepted result per run and key, not one execution.

## Order of checks

Planned by Q4, which makes a verified commit the definition of completed work. That commit is now
Forge's accepted row. The order is Done for local steps, and for remote ones on a fake backend
([remote_follow.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/remote_follow.py)). When Forge inspects a step, it
applies these rules in order.

1. If state holds an accepted result for the run and result key, and it is not marked corrupt,
   the step is complete.
2. Forge looks for a whole receipt in the current attempt's directory. If the listed files exist,
   it accepts the result. It skips a receipt whose result state already marks as corrupt.
3. Forge checks whether the attempt has ended. While it has not, Forge waits.
4. Once the attempt has ended, Forge reads the attempt directory again, a bounded number of times.
   Only if no read finds a receipt that rule 2 accepts may Forge use the outcome record, mark the
   attempt failed or start another.

A job can finish between rules 2 and 3, and its last upload can become visible late, so rule 4
reads again. An outcome record alone never ends an attempt.

Each file location sets how long Forge keeps reading before a missing or truncated receipt counts
as final. The workspace needs no wait. On Modal it is 30 seconds. A
[probe](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-volume-probe.md) saw 10 of 10 receipts on the Forge machine at
most 1.1 seconds after the upload returned, and the wait is set well above that. Without a measured
wait, an attempt that ends without a receipt stays `unknown`. Phase 3b sets the wait for SkyPilot in
the same way.

A measurement is not a guarantee, so a receipt can still appear after the wait. The cost is
limited. Forge starts a new attempt on its own only for a replay-safe step, so the worst case is
one repeated run of a step that the user marked safe to repeat. Forge ignores the late receipt and
still accepts one result.

| Target | An attempt has ended when |
| --- | --- |
| Modal | The function call has settled and the app is stopped with zero tasks. A second container can settle the call while the first one still uploads, so Forge first waits for zero tasks. The adapter stops the app itself and checks again ([modal.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/modal.py#L686-L701)). In the [probe](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-volume-probe.md), a detached app stopped on its own within seconds after its calls. |
| SkyPilot | The job has a final status. |
| Local compute | No process of the attempt's process group is alive, and no other process of the user carries the attempt's execution key. "Local compute" in the compute contract says how Forge recognizes them. |

The step stays `unknown`, and Forge starts nothing, in these cases.

- Forge cannot read the provider status or the attempt directory. While Forge follows a job it keeps
  trying, and gives up once the deadline has passed and the provider has been silent for 10 minutes.
- The provider took the request to stop a job, and 10 minutes later the job still shows as active.
- The file location has no measured wait yet, and the attempt ended without a receipt.
- Forge cannot tell whether a local process belongs to the attempt.
- The Volume's ID differs from the saved one. Forge saves the ID, not only the name.
- A receipt is whole but a listed file is still missing after the bounded reads.
- The provider reports success, but the bounded reads find no whole receipt. The wrapper reports
  success only after it read the receipt back, so the file should be there.

Forge ignores a receipt from an attempt that it has already replaced.

## Guarantees

Each guarantee has an ID, a promise, the mechanism, the faults it covers, the faults it leaves
out and a named test. Tests run on one of five backends. All of them are Proposed.

| Backend | What it is | Network and cost |
| --- | --- | --- |
| Local workspace | The local runner, its SQLite file and its artifact folder. | Offline, no cost. |
| Local adapter | The real local compute adapter with small CPU processes and a made-up list of GPUs. | Offline, no cost. |
| Fake backend | A fake remote backend for phase 3a, with a fake file location and a fake start marker. It shares the process code of the local adapter, and can drop responses, delay files, kill workers and overlap two generations on command. | Offline, no cost. |
| Provider dry run | The real adapter with its provider SDK boundary replaced by native response payloads. It shows what Forge asks for, not what the provider does. | Offline, no cost. |
| Live run | A real provider job on a disposable step. It runs only by explicit opt-in and with task authorization. A probe records what the provider did and passes either way. An acceptance test fails when the event did not happen. | Billed. |

### G1. Completion is an accepted result

| Part | Content |
| --- | --- |
| Promise | A step is complete in a run if and only if Forge has accepted its result in state and has not marked it corrupt. A provider "succeeded" status, a worker exit code, an outcome record or an unaccepted receipt does not make a step complete. Forge dispatches a downstream step only from accepted results. |
| Decision | Q4, and Q6 as revised. |
| Mechanism | The order of checks above. |
| Covers | A worker that saves its files and dies before the receipt. A provider that reports success for a job with no receipt. A Forge process that stops before it accepts the result. A receipt that appears between two of Forge's reads. |
| Does not cover | Files that disappear after acceptance. |
| Test | `test_g1_completion_requires_accepted_result`. Phase 3a, fake backend. Neither files without a receipt nor a provider success without a receipt may complete the step. Such a provider success must read as `unknown`. A receipt that appears between the first directory read and the status read, or only after the attempt has ended, must be accepted with no second submission. If the fake file location has no wait set, the step must stay `unknown`, even after an error. A receipt that appears after the wait must be ignored, and the run must still hold one accepted result. When a second generation settles the call while the first one still uploads, Forge must wait for the first. A whole receipt with one file still missing must read as `unknown`, then complete when the file appears. A receipt from a replaced attempt must be ignored. A Modal dry run and a SkyPilot dry run repeat the provider cases. |

### G2. One accepted result per run and result key

| Part | Content |
| --- | --- |
| Promise | State holds one accepted result per run and result key that is not marked corrupt. An accepted row never changes. A deliberate `cache="never"` rerun needs a new run ID and is accepted beside the earlier runs, because the default run ID comes from the plan key ([planning.py, line 240](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/planning.py#L240)). |
| Decision | Q4 and Q5. |
| Mechanism | Forge accepts a result in one SQLite transaction, under a unique constraint. If two generations both left a whole receipt, Forge accepts the first one it checks. The workspace lock refuses a second Forge process. A cancel request is the only write from outside the lock, as today ([state.py, lines 1193 to 1203](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/state.py#L1193-L1203)). |
| Covers | Two generations that both finish. A Forge process killed during acceptance. A second Forge process on the same workspace. |
| Does not cover | Two workspaces that run the same pipeline. Both do the work. Two live copies of one workspace are outside the fault model. |
| Test | `test_g2_one_accepted_result`. Phase 2, local workspace. The test kills Forge at each point of the transaction. State must hold no row or one whole row. A second process must be refused, and its cancel request must still arrive. One key under two run IDs must give two rows. Phase 3a, fake backend. Two generations each leave a whole receipt, and exactly one must be accepted. |

### G3. Verify before use, and reuse across runs

| Part | Content |
| --- | --- |
| Promise | Forge checks the digests of every input before the step opens it, whether it comes from the same run, from a reused result or from a checkpoint. Across runs, a `cache="never"` producer is never offered for reuse, and a `cache="never"` consumer never reuses. The one exception is a result that the user carries into a named run. Forge still verifies it first. |
| Decision | Q4. The repository rules also require artifacts to be verified before reuse. The cache opt-in keeps today's behavior ([runner.py, line 1540](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/runner.py#L1540)). |
| Mechanism | A `cache="reuse"` lookup is a query on accepted results in one workspace. A local file is checked at lookup. For a remote file, Forge checks at lookup that it exists, and the consumer's wrapper checks the digest. The rules below say what a failure does. |
| Covers | A file changed or lost after acceptance. A partial upload. |
| Does not cover | A final output that nothing downloads or publishes. |
| Test | `test_g3_verify_and_reuse`. Phase 2, local workspace. The test changes one byte after acceptance. A `cache="reuse"` lookup must drop the hit and run a fresh attempt. An explicit resume of the same run must run a replay-safe producer again. The two `cache="never"` rules must hold. Phase 3a, fake backend. The same change in a remote file must end the consumer as `input-corrupt` before step code runs. A resume must not dispatch that consumer against the same file. A missing remote file at lookup must be a miss. Phase 3b, SkyPilot dry run, repeats the remote cases on that file location. |

- At lookup, a missing file or a failed digest is a miss, and the step runs, as today
  ([runner.py, lines 1414 to 1432](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/runner.py#L1414-L1432)).
- In a consumer or a copy, a mismatch marks the producer's result corrupt and fails the run. The
  wrapper reports `input-corrupt`, or Forge finds the mismatch when a copy arrives. Forge never
  offers that result again. The wrapper checks each input before the step and runs no step code
  after a mismatch. It checks again after the step, and a step that changed an input gets no
  receipt.
- If a worker finds wrong content in a copy that Forge uploaded, the copy can be bad and the
  producer's result good. Forge checks the result, marks it only if that check fails, and writes the
  copy again otherwise. The run still fails. This is Done on a fake backend
  ([runner.py, lines 1021 to 1056](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/runner.py#L1021-L1056)).
- A worker that cannot see or read a file of an input reports an `infrastructure-failure` instead,
  and runs no step code. The upload can still show up, or the next read can work, so this does not
  mark the producer's result corrupt. This is Done on a fake backend
  ([worker.py, lines 95 to 102](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/worker.py#L95-L102)).
- On resume, `forge run --resume` runs a replay-safe producer again in the same run, as today,
  and then its consumer. A producer that is not replay-safe needs `forge retry` (G8).
- A carried result is one that the user takes from an earlier run although the code or the packages
  of its step changed ([Carried results](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/identity.md#carried-results)). Forge checks its files when
  the step is due, as at a lookup. If the check fails, the run fails, and Forge never runs the step
  instead. It marks the result by the same rules as any other. This is Done in the runner
  ([test_carry.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_carry.py)).
  For a step with `each`, this holds for each part that the user confirmed. The other parts of the
  step run, but only after every confirmed one passed its check. At a provider that check covers
  the manifest and the sizes, and the digest check of a reader can come after new parts ran. This
  is Done ([test_carry_each.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_carry_each.py)).

### G4. Result identity excludes placement and execution

| Part | Content |
| --- | --- |
| Promise | The result key covers code, environment, semantic parameters, input identities and the trainer-visible compute settings, which are world size, device type and precision. It excludes provider, region, instance type, file location, execution key, provider job ID and any checkpoint used for resume. A registered operation without a compute request keeps today's task key byte for byte. A callable step gets new keys once, with [identity version 2](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/identity.md). |
| Decision | Q3 for the settings, Q4 for the two identities, the code and image rule in issue #9, and the project rule to keep historical compatibility fixtures intact. |
| Mechanism | The compute settings enter the digest only when the step has a compute request, and the image identity only when that step runs in an image. A locked Modal image is identified by the pinned base, Python and build uv versions, and selected wheel hashes. The rules below say how code reaches the worker. Before step code runs, the wrapper checks the device it received and the digest of each source file it is about to run. From identity version 2 on, the `replay_safe` of a callable step is in the plan key and not in the result key. |
| Covers | Reuse across providers with a registry image in one workspace. Reuse on Modal for a locked image with the same wheels and base. A provider that substitutes a different GPU model. A worker that holds other code than Forge planned. |
| Does not cover | Numerical differences between two instance types with the same device type. Q3 accepts them. |
| Test | `test_g4_placement_does_not_change_result_key`. Phase 2, local workspace, checks that the compatibility fixture keeps its task key. Phase 3a, fake backend. One step planned for two placements with the same image must give one result key. Changing world size, device type or precision must change it. A wrong GPU model and a wrong source file must each stop the wrapper before step code runs. Two image digests must give two keys. Phase 3a, local adapter. Leaving out `device_type` and naming the GPU that the machine has must give one key. A mixed machine must fail at plan time without the field. A local step and the same step in an image must give two keys. |

Planned by the code and image rule. The transfer mechanism is Proposed.

- Forge sends the step's own source files with the job. They are the files that the step's
  identity already hashes. The image holds packages only, so a code edit needs no rebuild.
- The image digest stands for the worker's packages, CUDA and system libraries. A rebuilt image
  therefore reruns the steps that use it. One digest still gives reuse across providers. A local
  step uses no image. [Identity version 2](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/identity.md#environment) defines its environment part.
- Those files include the helper modules that Forge finds by reading the step's imports.
  [Files sent to a worker](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/identity.md#files-sent-to-a-worker) says what happens to a helper that
  Forge does not find.
- On Modal, added local files reach the container "as it starts up rather than introducing a new
  Image layer" ([Modal images](https://modal.com/docs/guide/images)).
- A remote worker still never sees the run's code snapshot. It gets only the step's own files.

The environment identity of a local callable step covers Python and every package installed where
planning runs
([identity_environment.py, lines 256 to 265](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/identity_environment.py#L256-L265)).
[Environment](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/identity.md#environment) says what takes its place for a step in an image.

### G5. Deduplication without leases

| Part | Content |
| --- | --- |
| Promise | Within one run, steps with the same result key dispatch once, and their consumers read the same result. Forge takes no lease. |
| Decision | Q5. |
| Mechanism | At run time the scheduler keeps one running owner per run and result key. A step that turns out equal waits for that owner and takes its result. The plan keeps both steps. |
| Covers | Duplicate registered-operation steps inside a run. |
| Does not cover | Callable steps, because their operation names come from unique step names ([authoring.py, line 516](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/authoring.py#L516)). Duplicate cost across two workspaces. |
| Test | `test_g5_duplicate_steps_submit_once`. Phase 2, local workspace. Two equal steps must execute once. That must also hold for two steps with different `needs`, and for two that are ready at once. |

Two equal steps could still get different results if the user carries only one of them, or carries
them from different attempts. Forge refuses such a choice before the run starts. A step can also
turn out equal only in the run, when Forge knows its inputs. The run then fails before that step
takes a result or starts. This is Done ([test_carry.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_carry.py)).

### G6. Job IDs are saved before Forge waits

| Part | Content |
| --- | --- |
| Promise | Forge saves an attempt row before it submits, and saves each provider ID on that row before it waits on the job. Forge submits a given execution key at most once. |
| Decision | The remote adapter defaults in issue #10 for recording the provider job ID before waiting. Q4 for the execution key. |
| Mechanism | Each save is its own SQLite transaction. On Modal the IDs are the app ID, then the function call ID. On SkyPilot they are the launch request ID, then the managed job ID. Submission is detached ([modal.py, lines 588 to 600](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/modal.py#L588-L600)). |
| Covers | A Forge process that dies after it saved the function call ID on Modal, or the request ID or job ID on SkyPilot. The next one reattaches. |
| Does not cover | A process that dies earlier. A Modal app ID alone names no job, so G7 covers it. |
| Test | `test_g6_ids_saved_before_wait`. Phase 3a, fake backend and Modal dry run. The test kills Forge after the call ID is saved. The next process must reattach and must not submit again. Phase 3b, SkyPilot dry run, repeats it after the request ID and after the job ID. |

### G7. An ambiguous submit is found or reported unresolved

| Part | Content |
| --- | --- |
| Promise | When an attempt has no ID that names a job, Forge looks the job up by its execution key. If it finds exactly one, it saves the ID and reattaches. Otherwise it reports the step unresolved and submits nothing for that step in that run. A later lookup that finds the job resolves the step without a person. |
| Decision | Q4. |
| Mechanism | The order of checks runs first, so a receipt settles the step without a lookup. On Modal, Forge reads the start marker, which holds the function call ID. On SkyPilot, it finds the managed job by name in the job queue. For an unresolved step, Forge prints the app or job name so that the user can check the provider. The user can then approve another attempt with `forge retry` (G8). |
| Covers | A lost submit response. A Forge process that dies at any point between the attempt row and the job ID. |
| Does not cover | Proof that no provider job exists. A Modal job that has not started has no marker, and a lookup that finds nothing proves only that Forge found nothing. |
| Test | `test_g7_lost_submit_response`. Phase 3a, fake backend and Modal dry run. The backend accepts the job and drops the response, and Forge must find the job with one submission. Forge dies after the app ID and before the submit, and the step must read as unresolved. The backend hides the job, then shows it, and the next lookup must resolve the step. Failed, empty and multiple lookups must give distinct messages. Phase 3b, SkyPilot dry run, repeats the lookup cases. |

Forge looks for 60 seconds, counted from the start of the attempt. After that the step is
`unresolved`, and each later start of the run looks again. This is Done on a fake backend
([remote_follow.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/remote_follow.py)).

### G8. Unaccepted work replays only when the rules allow

| Part | Content |
| --- | --- |
| Promise | When an attempt ends without a whole receipt, Forge starts another on its own only if the step is replay-safe and the failure class allows it. |
| Decision | Q4 and the restart rule in issue #9. This keeps today's local rule ([runner.py, lines 1405 to 1407](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pipeline/runner.py#L1405-L1407)). The two retry classes are a remote adapter default in issue #10. |
| Mechanism | The order of checks runs first. An infrastructure failure of a replay-safe step allows a new attempt up to the retry limit. A code failure allows none by default. The compute contract defines the classes. In every other case the user can approve one more attempt with `forge retry`, as described below. |
| Covers | A worker, node or process lost before the receipt. A code failure. |
| Does not cover | A step that declares itself replay-safe while it has undeclared outside effects. Forge trusts the declaration. A local process that left its process group and that the search of the compute contract cannot find. |
| Test | `test_g8_replay_rules`. Phase 2, local workspace. The test kills the runner before acceptance. A replay-safe step must get a second attempt, and a step that is not replay-safe must fail without one. Phase 3a, fake backend. A replay-safe step must not retry a code failure and must retry an infrastructure failure once. After `replay-refused`, `forge retry` must start one attempt with a new execution key in the same run, keep the accepted results of earlier steps, and refuse to run while the old attempt is still active. It must also work after an infrastructure failure of a step that is not replay-safe. It must refuse when the provider or the files cannot be read, and accept a receipt that appears meanwhile instead of starting. A Forge process killed right after the approval must not lead to two new attempts. A producer whose file changed without changing size must run again after `forge retry`, and its old receipt must not be accepted. Phase 3a, local adapter. The test kills Forge while a step runs with a child process. Both must stop. The case repeats with the wrapper killed too, and the next Forge must stop the child before it reuses the GPU or starts another attempt. That case includes a group whose first process has already exited, and an unrelated group that has the same ID and must not be killed. |

Planned by the restart rule. The command is Done for local steps, and for remote ones on a fake
backend. `Pipeline.retry` does the same from Python.

- `replay_safe` is the only flag. It stays off by default. A step with `replay_safe=True` goes on
  by itself after a restart.
- `forge retry <run> <step>` approves one more attempt in the same run. Earlier results stay
  accepted, so no earlier step runs again. The user judges whether outside effects are safe to
  repeat.
- The command then resumes the run. The approved step and the steps that it needs run first, so
  another step that also needs an approval cannot stop it.
- It works for any step of the run whose attempt has ended without an accepted result, whatever
  the reason, and for a corrupt producer (G3). A changed step gives a new plan key and needs a new
  run ID, as today.
- A step that is not replay-safe and whose last attempt left no result needs an approval, also when
  one of its inputs changed since then.
- Forge runs the order of checks first, and again after the user confirms. If a receipt has
  appeared, Forge accepts it and starts nothing. A receipt whose result is marked corrupt does
  not count.
- Forge refuses while the old attempt runs. It also refuses when it cannot read the provider or
  the files, or when the Volume's ID has changed.
- If the attempt had a process and its folder is missing, Forge cannot tell how it ended. An empty
  folder in place of the store can be the mount point of a disk that is away.
- Forge asks the user to confirm in the cases that it cannot settle. They are an unresolved step
  (G7), a receipt with a missing file, a provider success without a receipt, and any other
  attempt that ended but reads as `unknown`. It prints the app or job name first.
- Forge also refuses while it cannot tell whether local processes belong to the old attempt. It
  prints their IDs and keeps their GPUs reserved until they are gone.
- One approval creates one attempt row with a new execution key, in one transaction. If Forge dies
  after that, G6 and G7 apply to the new attempt.
- Forge ignores any late receipt of the old attempt.
- A new start resumes from the newest checkpoint that verifies (G12). `forge retry --checkpoint`
  names another one.

### G9. Provider-initiated restarts follow the replay rule

| Part | Content |
| --- | --- |
| Promise | Forge treats a restart that the provider starts on its own as a replay of the same attempt. Step code that is not replay-safe runs only in the generation that won the start marker. A restart that sees the receipt of an earlier generation ends with success. |
| Decision | Q4, and the scope of issue #9 on provider retries. |
| Mechanism | The wrapper follows the steps below on every start. |
| Covers | Modal preemption. A container crash that Modal reschedules. A new container that starts while the old one still runs. SkyPilot managed-job recovery, once phase 3b sets a file location and a marker. |
| Does not cover | A crash between the marker and the first line of step code. Forge then refuses a restart that would have been safe. A restart that cannot see an earlier receipt yet. A replay-safe step then runs again, and Forge accepts one result. |
| Test | `test_g9_provider_restart_follows_replay_rule`. Phase 3a, fake backend. A restart of a replay-safe step must finish and give one accepted result. A restart of any other step must report `replay-refused` and run no step code. A restart after the receipt must exit with success. A late first start must run no step code, and neither may a restart that overlaps or follows it. Two overlapping starts of a step that is not replay-safe must run step code once. If the first one then leaves a receipt, Forge must accept it although the second one refused. A Modal dry run repeats these, and the live tests are below. Phase 3b, SkyPilot dry run, repeats them for its marker. |

On every start, the wrapper does the following.

1. It looks for an acceptable receipt from an earlier generation. It retries unanswered reads
   and listings within a separate ten-second window and uses successful answers that arrive
   after the window. An acceptable receipt ends the start with success. If storage still fails
   to answer, the worker reports an `infrastructure-failure` before it tries to add or read the
   start marker.
2. It tries to add the start marker. The marker holds the generation ID, the start time and the
   function call ID.
3. It reads the first start time from the marker. If that time is after `start_by`, or the marker
   cannot be read, it runs no step code and writes an `infrastructure-failure` outcome. This holds
   for every generation, so a late first start cannot be rescued by a restart (G11).
4. If the marker holds its own generation ID, this is the first start, and it runs the step.
5. If the marker belongs to another generation and the step is not replay-safe, it writes a
   `replay-refused` outcome and exits.
6. If the marker belongs to another generation and the step is replay-safe, it runs the step in a
   new generation, within the time that is left (G11). The step resumes from a checkpoint (G12).

On Modal the marker is an entry in a named `modal.Dict`, keyed by the execution key. The wrapper
adds it with `put(key, value, skip_if_exists=True)`, which "Returns True if the key-value pair was
added and False if it wasn't because the key already existed" ([Modal Dict
reference](https://modal.com/docs/reference/modal.Dict)). Modal documents this use. When many
containers try the same operation, "you can guarantee "exactly once" semantics using
`skip_if_exists`" ([Modal blog](https://modal.com/blog/cache-dict-launch)). In the
[probe](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-volume-probe.md), the second of two such calls returned `False`
and the first value stayed. Dicts created before 2025-05-20 keep entries in memory only
(`modal/dict.py`, lines 265 to 270 in the 1.7.0 package), so Forge creates its own Dict. An entry
expires after 7 days without use (same lines), so `check` keeps each attempt shorter than that. A
backend without an equal claim gets no step that is not replay-safe, because `check` rejects it.

The live tests have to cause a restart.

- On Modal, a [probe](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-volume-probe.md) killed the container process on
  its first start. Modal ran the input again with the same function call ID, although `retries`
  was 0, so the acceptance test can cause a restart in this way. Modal retries container crashes
  in ephemeral apps ([Modal retries](https://modal.com/docs/guide/retries)), which Forge uses
  ([modal.py, line 588](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/modal.py#L588)).
- On SkyPilot, `recover_on_exit_codes` triggers recovery for the listed codes
  ([SkyPilot managed jobs](https://docs.skypilot.ai/en/latest/examples/managed-jobs.html)). Only
  this live test sets it, for a replay-safe step.

#### Provider retry behavior

| Behavior | Modal | SkyPilot managed jobs |
| --- | --- | --- |
| Restart after preemption | "All Modal Functions are subject to preemption by default", and Modal restarts the preempted input ([Modal preemption](https://modal.com/docs/guide/preemption)). | Recovers preemptions and hardware failures by default and restarts the job from scratch ([SkyPilot managed jobs](https://docs.skypilot.ai/en/latest/examples/managed-jobs.html)). |
| How often | "Preemptions are rare", and the likelihood "increases with Function run duration" ([Modal preemption](https://modal.com/docs/guide/preemption)). | Depends on the capacity type. Spot capacity is preemptible, and on-demand is the default ([SkyPilot YAML spec](https://docs.skypilot.ai/en/latest/reference/yaml-spec.html)). |
| Can Forge turn it off | Only for CPU functions. "The `nonpreemptible` parameter is not supported for GPU Functions" ([Modal preemption](https://modal.com/docs/guide/preemption)). | No. In v0.15.0, `job_recovery: none` clears the setting ([resources.py, lines 350 to 351](https://github.com/skypilot-org/skypilot/blob/v0.15.0/sky/resources.py#L350-L351)), and the job launch then fills in the default strategy ([dag_utils.py, lines 366 to 389](https://github.com/skypilot-org/skypilot/blob/v0.15.0/sky/utils/dag_utils.py#L366-L389)). |
| Warning before preemption | Modal sends an interrupt signal ([Modal preemption](https://modal.com/docs/guide/preemption)), and an exit handler gets 30 seconds ([Modal lifecycle hooks](https://modal.com/docs/guide/lifecycle-functions)). | Not documented on the managed jobs page. `unverified`. |

A default training step is not replay-safe, so a Modal preemption ends it with `replay-refused`,
and Forge cannot prevent the preemption on a GPU. `forge plan` lists each such step before the
user pays for it. `forge retry` lets the user go on from the newest good checkpoint (G8).

### G10. A closed laptop stalls the graph and loses no finished work

| Part | Content |
| --- | --- |
| Promise | When Forge stops, running remote jobs continue. A job that finishes meanwhile leaves its files and its receipt in its file location. Nothing dispatches the next step until Forge runs again. The next Forge process on that machine accepts the results and dispatches the steps that became ready. |
| Decision | Q4, the scope of issue #9, Q6 as revised and default 9 (no Forge server). |
| Mechanism | The worker needs nothing from the Forge machine after submit. Ctrl-C stops Forge and its local steps, leaves remote jobs running and prints how to resume. Forge cancels a remote job only on a user cancel, on a failure of the run, at its deadline, or after the job saved its receipt. The wrapper still ends step work at the stop time (G11). On SkyPilot, the jobs controller must survive the laptop, and the compute contract states which modes qualify. |
| Covers | A closed or suspended laptop, a killed Forge process and a lost network on the Forge machine. |
| Does not cover | Progress while Forge is not running. Return on a different machine, unless the user moved the workspace there. |
| Test | `test_g10_client_loss_stalls_and_recovers`. Phase 3a, fake backend. The test kills Forge while step A runs. Step A must leave a whole receipt, and step B must not start. The next process must accept A's result, start B once and finish the run. A second case suspends the process past A's deadline and resumes it, and expects the same. A third case sends Ctrl-C and expects A to finish. Phase 3a repeats the first case as an opt-in live acceptance test on Modal, and phase 3b on SkyPilot. |

### G11. Every remote attempt has a limit on step work

| Part | Content |
| --- | --- |
| Promise | Forge fixes an attempt's time limits before it submits. If the first start comes after `start_by`, no generation runs step code. All generations of an attempt share one `max_duration`, and the wrapper ends step work at the stop time. If the wrapper itself hangs, a second limit ends the step later. Forge promises a limit on step work. It does not promise that every provider charge ends then, and the compute contract lists the rest. |
| Decision | The remote adapter defaults in issue #10, which require an outer timeout, and the project rule against unbounded resource or cost settings. |
| Mechanism | `start_by` is submit time plus `max_queue_time`. `deadline` is `start_by` plus `max_duration`. The stop time is the earlier of `deadline` and first start plus `max_duration`, minus a finish margin. The first start time comes from the start marker. At the stop time the wrapper kills the trainer's process group, writes a `timed-out` outcome and leaves no receipt. A second limit from the provider or the shell stops a hung wrapper. The compute contract says how late that can be. A local step has a limit only if it sets `max_duration`, which then counts from the start of its process. |
| Covers | A closed laptop, which can no longer cancel. A trainer stuck in a native call. A restart after `start_by`, which may use the time that is left. |
| Does not cover | Wall time spent waiting for capacity. Charges outside step work. A stop on time when the wrapper hangs. |
| Test | `test_g11_attempt_limits`. Phase 3a, fake backend. A trainer that ignores signals must be killed at the stop time and must leave `timed-out`. A step that starts at once must stop after `max_duration`, not after the queue limit plus `max_duration`. A first start after `start_by` must run no step code, in any generation. A restart after `start_by` must run and stop at the shared limit. A restart after the stop time must run no step code. A hung wrapper must be ended by the second limit, or by Forge's cancel at the deadline, and neither may lead to an automatic new attempt. The same holds for a user cancel, and for a cancel after an earlier generation left an `infrastructure-failure` outcome. Phase 3a, local adapter, repeats the first case with `max_duration` set. Phase 3a and phase 3b dry runs check the limits that Forge sends to the provider. |

### G12. A checkpoint counts only with a verified completion manifest

| Part | Content |
| --- | --- |
| Promise | A checkpoint is usable only when its completion manifest exists and every file it lists verifies. |
| Decision | Q9, default 6 and the restart rule in issue #9. |
| Mechanism | The rules below. They are Done for local steps and for remote ones on a fake backend ([checkpoints.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/checkpoints.py)). One [run on Modal](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-qwen-run.md) saved checkpoints of 5.9 GB and resumed from one. |
| Covers | A rank that dies during a save. An upload cut off by preemption. A damaged newest checkpoint while an older one is good. |
| Does not cover | A checkpoint that verifies but that the trainer cannot load. The step then fails as a code failure. |
| Test | `test_g12_checkpoint_needs_completion_manifest`. The phase 3a cases are Done ([test_checkpoints.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_checkpoints.py)). A Modal dry run checks the upload order and a resume ([test_modal_compute.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_modal_compute.py)). Phase 3a, fake backend with a fake two-process trainer. A crash before the manifest must leave no usable checkpoint. Files from two saves must never form one checkpoint. A restart and a `forge retry` must use the newest checkpoint that verifies, fall back past a damaged one, and start from the beginning when none verifies. After two failed attempts, of which only the first left a good checkpoint, the third must use that one. A `resume_checkpoint` that fails its check must stop the step. Phase 3a, local adapter, repeats the restart cases. Phase 3b, SkyPilot dry run, repeats the cases on that file location. |

- The trainer writes each save to local disk under its own checkpoint ID, in the folder that
  `FORGE_CHECKPOINT_DIR` names. After every rank finishes, it writes the completion manifest, which
  lists each file with its size and digest.
- The wrapper saves each complete checkpoint while the step runs. It uploads every rank's files
  first. It then compares the trainer's files with the manifest once more, because the trainer can
  have changed them during the upload. The checkpoint record comes last, and it adds the identity of
  the attempt. A local step writes to the workspace in the same order.
- On several nodes, every wrapper uploads the files of its node and then a list of them. Node 0
  writes the record after it has the lists of all nodes. Without the files of one node there is no
  record. Two nodes that disagree on the content of a path get none either. Done on a fake backend
  ([test_cluster_checkpoints.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_cluster_checkpoints.py)). The compute contract has
  [the rules](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/compute-contract.md#checkpoints-of-several-nodes).
- A step that starts again uses the newest checkpoint that verifies, from any attempt of that step
  in the run with the same result key. Forge sends the list of those attempts with the job. The
  wrapper reads every byte of a checkpoint before the step starts, and `FORGE_RESUME_DIR` then
  names the folder. If none verifies, the step starts from the beginning without that variable.
- `resume_checkpoint` names one checkpoint, and `forge retry --checkpoint` sets it. Forge refuses
  the retry if the location has no record of that checkpoint. If the wrapper cannot find it, if it
  fails its check, or if it belongs to another run, step or result key, the step stops as a
  `code-failure` before step code runs. Later starts in the same command use a checkpoint that the
  step saved after the approval, or else the named one.
- Forge copies no checkpoint between file locations. If the earlier attempts used only other
  locations, Forge says before it submits that the step starts without a checkpoint.
- Only `forge prune` deletes a checkpoint, and only after the user confirms the list. The step needs
  a valid result in the same run, and Forge checks the files of that result first. The rule above
  about the run, step and result key shows that no other start in the workspace can need the
  checkpoint. Forge saves an event before it deletes anything. It then removes the record before the
  files, so a deletion that stops leaves nothing that a start would use
  ([pruning.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pruning.py),
  [pruning_delete.py](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/pruning_delete.py),
  [test_pruning.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_pruning.py)). Done on this machine and on a fake backend. A
  Modal SDK test checks the request that removes files. For checkpoints of Vast.ai steps in R2 it is
  Done against a loopback server
  ([test_vast_files.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_vast_files.py)),
  and a [live check](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-vast-live-run.md)
  did it in a real bucket. One
  [run on Modal](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-qwen-publish-run.md) deleted a finished checkpoint.
- With `--prune-work`, a run deletes `work/<attempt>/` of an attempt after the attempt has succeeded
  and Forge has committed its result and verified the files. Any other attempt keeps its folder. The
  deletion takes the same path as `forge prune`, so it saves the event first and follows no symlink.
  A deletion that fails or stops leaves a folder that no reader takes for a result, and `forge prune`
  lists it. Done on this machine
  ([test_prune_work.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_prune_work.py)).
- `forge prune` also deletes what a Vast.ai attempt needs only until its end. That is its uploaded
  job, the pieces of its live log and the error report of its machine. The error report stays until
  the step has a result in the same run, and so do the pieces if a start of the machine saved no
  `log.txt`. This is Done against a loopback server
  ([test_vast_files.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_vast_files.py)),
  and the [live check](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-vast-live-run.md)
  deleted the pieces of two real attempts.

The compute contract says [when the wrapper saves](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/compute-contract.md#checkpoints-of-a-step), and
the state format has [the files](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/state-format.md#checkpoints).

### G13. A remote worker cannot change state, and mistakes stay in its own directory

| Part | Content |
| --- | --- |
| Promise | A remote worker has no access to Forge's state, to the run's code snapshot or to the Hub token of the Forge machine. Those stay on the Forge machine. A mistake in step code cannot change another attempt's files. |
| Decision | Worker access rules in issue #10, with Q6 as revised. |
| Mechanism | The step sees the Volume through a read-only mount and writes to local disk. Only the wrapper uploads, only into its attempt directory, and an upload never overwrites a file. The Modal mechanism is Done. The worker removes `MODAL_*` variables from the step environment. See [Worker access](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/compute-contract.md#worker-access) and [the worker entry point](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/modal.py#L410-L442). |
| Covers | Step code that writes to the wrong path or deletes an input. |
| Does not cover | A token in a Modal Secret that the user names in the profile. Modal gives it to the step, and Forge never has it. See [Modal Secrets of a step](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/compute-contract.md#modal-secrets-of-a-step). A local step. It runs as the user on the Forge machine, as local steps do today, so it can reach everything that user can. Forge still checks its input digests before and after the step. Reads of undeclared files on the same Volume, which issue #10 accepts. Hostile step code. A Modal function can reach the other resources of its Modal workspace. A step that writes a wrong result in its own output is not caught. |
| Test | `test_g13_worker_access_confined`. Phase 3a, fake backend. A write to an input and a write elsewhere on the file location must fail. A second upload to one path must fail. Done offline. The Modal SDK test checks the read-only mount and duplicate upload refusal with native payloads. The job-builder test checks that the job request holds no hub token and no workspace path. ([test_modal_compute.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_modal_compute.py), [test_remote_worker.py](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_remote_worker.py#L765)) A live [probe](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-volume-probe.md) uploaded from inside a container, measured when the Forge machine and a second container saw the files, and got an error for a write to the mount and for a second upload to one path. Phase 3b adds a live probe that lists the credential files on a SkyPilot node. |

### G14. No half-written record is ever trusted

| Part | Content |
| --- | --- |
| Promise | A reader sees a record whole or treats it as missing. This covers state rows, receipts, outcome records and completion manifests. |
| Decision | Q4. |
| Mechanism | State changes are SQLite transactions. In the workspace, a file record is written to a temporary file, flushed, then moved to its final name. A remote record carries a digest of its own content. The start marker needs no such check, because the provider either adds it or does not. |
| Covers | Process loss while a record is written. A reader that reads while a writer writes. |
| Does not cover | A file location that loses a record after its upload succeeded. |
| Test | `test_g14_no_partial_records`. Phase 2, local workspace. The test kills the writer at each point of a write, and a reader must see nothing or the whole record. Phase 3a, fake backend. A truncated receipt must read as missing. Phase 3b, SkyPilot dry run, repeats it on that file location. |

## Moving existing workspaces

Planned for phase 2 by Q6 as revised, which asks for one versioned migration. The rules are
Proposed. `test_workspace_migration` checks each one and reattaches to a run from before the
migration.

- Old runs, results and cache rows stay readable. An interrupted migration leaves the old
  workspace usable.
- The unique rule of G2 applies to new rows only. An old run can hold two succeeded steps with
  one task key, and the migration keeps both.
- The historical compatibility fixture stays unchanged.

## Replacing the serial Modal worker

Done. The [offline Modal tests](https://github.com/MivernLabs/mivern-forge/blob/main/tests/test_modal_compute.py) cover submission
and status with SDK payloads. A [live GPU run](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-modal-gpu-run.md)
ran the per-step adapter with a T4 and an A10. Forge now rejects the retired
`executor.type: modal` declaration during loading.
[YAML migration](https://docs.mivern.ai/forge/reference/yaml-schema#executor-fields).

## Test summary

| ID | Test | Phase 2 | Phase 3a | Phase 3b |
| --- | --- | --- | --- | --- |
| G1 | `test_g1_completion_requires_accepted_result` | Not applicable | Fake backend, Modal dry run | SkyPilot dry run |
| G2 | `test_g2_one_accepted_result` | Local workspace | Fake backend | Covered by phase 3a |
| G3 | `test_g3_verify_and_reuse` | Local workspace | Fake backend | SkyPilot dry run |
| G4 | `test_g4_placement_does_not_change_result_key` | Local workspace | Fake backend, local adapter | Covered by phase 3a |
| G5 | `test_g5_duplicate_steps_submit_once` | Local workspace | Covered by phase 2 | Covered by phase 2 |
| G6 | `test_g6_ids_saved_before_wait` | Not applicable | Fake backend, Modal dry run | SkyPilot dry run |
| G7 | `test_g7_lost_submit_response` | Not applicable | Fake backend, Modal dry run | SkyPilot dry run |
| G8 | `test_g8_replay_rules` | Local workspace | Fake backend, local adapter | Covered by phase 3a |
| G9 | `test_g9_provider_restart_follows_replay_rule` | Not applicable | Fake backend, Modal dry run, opt-in live probe and acceptance | SkyPilot dry run, opt-in live acceptance |
| G10 | `test_g10_client_loss_stalls_and_recovers` | Not applicable | Fake backend, opt-in live acceptance | Opt-in live acceptance |
| G11 | `test_g11_attempt_limits` | Not applicable | Fake backend, local adapter, Modal dry run | SkyPilot dry run |
| G12 | `test_g12_checkpoint_needs_completion_manifest` | Not applicable | Fake backend, local adapter, Modal dry run | SkyPilot dry run |
| G13 | `test_g13_worker_access_confined` | Not applicable | Fake backend, Modal dry run, opt-in live probe | Opt-in live probe |
| G14 | `test_g14_no_partial_records` | Local workspace | Fake backend | SkyPilot dry run |
| Migration | `test_workspace_migration` | Local workspace | Not applicable | Not applicable |

"Covered by" means that the earlier test covers every backend.
