# CLI reference

Run Forge from the command line with `forge` or `python -m mivern_forge`.

## Commands

| Command | Purpose |
| --- | --- |
| `forge --help` / `forge -h` | Print top-level usage and exit `0`. |
| `forge --version` / `forge -V` | Print the installed Forge version and exit `0`. |
| `forge plan` | Compile a `mivern.forge/v1` YAML pipeline and print the plan JSON. |
| `forge run` | Run or resume a `mivern.forge/v1` YAML pipeline and show its results. |
| `forge runs` | List saved local runs, most recently registered first. |
| `forge show` | Show a run's pipeline, step states and attempts. Add `--all` for full details. |
| `forge status` | Show a saved run's status and the status of each step. |
| `forge logs` | Show saved events or the output of one step. |
| `forge explain` | Show a saved step's result key, what changed, and why the step ran or reused a result when Forge recorded the decision. |
| `forge compare` | Compare scores from evaluation artifacts in two saved runs. |
| `forge release` | Build a checked local release bundle for a model or dataset. |
| `forge publish` | Preview a release for a Hugging Face Hub repository, and send it after you confirm. |
| `forge releases` | List saved release bundles and where they were published. |
| `forge prune` | List the working copies and checkpoints that nothing needs, and delete them after you confirm. |
| `forge cancel` | Cancel a local run and wait until it has ended. |
| `forge retry` | Approve one more attempt of a step and resume its local run. |
| `forge completion SHELL` | Print the completion script for Bash, Zsh or Fish. |

Run `forge <command> --help` for the options of a command. Running `forge` on its own prints the full help to stderr and exits `2`. Use the full spelling of long options. Every command accepts `--no-input` before or after its name to suppress prompts.

## Shell completion

Enable completion in your shell using the
[installation instructions](../getting-started/installation.md#enable-shell-completion).
Tab completes commands, options, statuses, saved run IDs, steps and release IDs.
For saved runs, Forge reads the newest 100 records from `.forge` or the directory
you already typed after `--workspace`. It skips saved names that Forge could not
have created, because a shell could run a command inside such a name. The shell
completes file paths. Bash 3, the version that macOS includes, also offers file
names where Forge has no match.

Completion reads local state without creating or upgrading a workspace. It loads
no pipeline code and contacts no provider. It offers no value for `--confirm`.

## Terminal output

Forge formats `runs`, `show`, `status`, `compare`, `releases` and `prune` for a
terminal. Times in these views use the local time zone. Tables drop optional
columns when space is tight. Below 60 columns, each field gets its own line.
Forge uses plain symbols if the output encoding is outside UTF-8.

Pipes and files receive the same plain text, with tabs and UTC timestamps where
the command uses them. Pass `--json` to get JSON at a terminal. JSON keeps the
saved timestamps.

Every command accepts `--color` and `--no-color` before or after its name.
Forge decides separately for stdout and stderr. The first applicable rule wins:

1. The last color flag on the command line sets the choice.
2. A nonempty `NO_COLOR` turns color off.
3. A nonempty `FORCE_COLOR` turns color on. The values `0` and `false` turn it off.
4. A terminal uses color unless `TERM` is `dumb`. A pipe or file uses plain text.

`--color` can color the `forge:` prefix of errors in a pipe. The inspection
commands still use their pipe format.

## Inspect saved runs

```bash
forge runs [--before RUN] [--pipeline NAME] [--status STATUS] [--limit LIMIT]
forge show RUN [--all]
forge status RUN
forge logs RUN [--step STEP] [--after SEQUENCE] [--limit LIMIT] [--follow]
forge logs RUN --step STEP --output [--follow] [--profile FILE --allow-modal]
forge explain RUN STEP [--against RUN]
forge compare RUN_A RUN_B [--step NAME] [--profile FILE --allow-modal]
```

All inspection commands accept `--workspace WORKSPACE` and `--json`. The workspace
defaults to `.forge`.
The default output is a text table or list. With `--json`, Forge prints one
JSON line with sorted keys. `runs` and `logs` return arrays. `show` returns the
full run record, including its saved plan and [what it was made from](../concepts/pipelines-steps-runs.md#what-forge-records-about-a-run). `status` returns the run ID, run
status and a map from step names to statuses.

At a terminal, `show` and `status` list steps in plan order. `show` gives
more space to steps that failed, are running or needed another attempt.
Use `show --all` for every attempt, the plan key, artifact paths and saved
code details.

`compare` matches evaluation steps by name and scores by metric name and scope.
Use `--step NAME` to select one evaluation step in both runs. Forge verifies
the saved artifacts without loading the pipelines or changing the workspace.
It prints both values of each score. If it can rank them, it prints which run is
better and by how much. Otherwise it lists every reason. A terminal shows long
scores with six digits. `--json` and pipes keep the full value. A change in the evaluation
step's code appears as a note. Forge trusts the protocol settings and counts
that the step reports.

An evaluation that ran on Modal needs `--profile FILE --allow-modal`, unless this
machine already has a verified copy. The profile must name the saved Volume and
environment of both evaluations, so two evaluations on different Volumes cannot be
compared without local copies. Forge verifies a temporary copy.
`compare --json` prints a [comparison record](python-api.md#evaluation-results).
The command exits `0` after a comparison, including when the scores cannot be
ranked. A missing run, missing evaluation or invalid artifact exits `1`.
See [Compare two runs](../how-to/compare-two-runs.md) for an example.

By default, `explain` compares the step with the newest earlier run of the same
pipeline that contains the step. Use `--against RUN` to pick another run that has
the step. The comparison covers the operation, code and environment digests, semantic
parameters, inputs, cache policy, and the keys and artifact IDs from upstream inputs.
The text output names only what changed. Use `--json` to see every part.
When a digest changes, Forge uses the saved provenance to list the source files,
packages, Python version or system that changed. If provenance is missing, Forge
reports that gap. A comment does not count as a change of a file.

If Forge could not tell which code the step runs, the output says why and what to do.
If an older Forge made one of the two runs, the output says that the two runs have
step keys of different versions.

`explain --json` returns the run ID and step status, the current and previous task
keys, `parts`, `previous_parts`, `changed_parts`, and any available differences
in `source_files`, `packages`, `python`, or `system`. `problems` and `warnings` say
what Forge could not follow in the step's code. `identity_version` and
`previous_identity_version` name the version of the step keys of each run. The `decision` and `reason` fields
describe what the saved execution records establish. A step that ran and was then kept
by `--resume` has the decision `ran`. A step that took the result of an equal step in
the same run has the decision `reused`, and the reason names that step. Forge uses `null` for
missing details or when there is no comparison run. An empty list of file or
package changes means the recorded values match.

| Option | Behavior |
| --- | --- |
| `runs --before RUN` | Start after the specified run ID in reverse registration order. Pass the last run ID on the previous page. |
| `runs --pipeline NAME`, `runs --status STATUS` | Return only runs with the given pipeline name or displayed status. Valid statuses are `cancelled`, `cancelling`, `failed`, `interrupted`, `invalid`, `pending`, `running`, and `succeeded`. An unknown status exits `2`. |
| `runs --limit LIMIT` | Return up to this many runs. Defaults to 50. |
| `logs --step STEP` | Select one step. If the run has no step by that name, Forge lists its step names on stderr and exits `1`. |
| `logs --after SEQUENCE` | Include events with sequence numbers greater than this number. Defaults to 0. |
| `logs --limit LIMIT` | Return up to this many saved matching events. Defaults to 100. |
| `logs --follow` | Show every matching event and wait for new ones until the run ends. With `--output`, wait until the selected attempt ends. |
| `logs --output` | Show what the newest attempt printed. Requires `--step`. |
| `logs --profile FILE --allow-modal` | Read output on Modal. The profile must match the saved Volume and environment. |

`--json` cannot be used with `--output` or `--follow`. `--after` and `--limit`
apply only to events, and `--follow` takes no `--limit`. Incompatible options exit
with code 2.

For local compute steps, `--output` reads the attempt's `log.txt`. A pipe
receives the saved bytes. For a live Modal view, it receives the UTF-8 text
that Modal supplies. At a terminal, Forge strips control sequences and
keeps line breaks, tabs and carriage returns. An in-process step prints to the
run's terminal, so no output file is available. If a step reused a result or
followed a saved job, Forge names the run that supplied the output. If the
producer is unknown or the file is missing, Forge explains the problem and exits
with code 1.

For a running Modal step, Forge asks Modal for the log of the saved function
call every 2 seconds. If Modal does not answer, Forge says so once and keeps
trying. Lines that Modal delivers late can appear out of order. For an ended
step, Forge reads `log.txt` on the Volume. If the attempt ends while you watch
the call, Forge prints the path of the complete log. A killed worker can leave no
`log.txt`. Forge then names the `modal app logs` command for that call. Reading
starts no job. Live viewing on Modal is unverified.

Following exits with code 0 when the run or attempt ends, regardless of its
result. With `--output`, the view ends with the attempt that you watch. If Forge
starts another attempt, run the command again. Forge also stops following when it detects that the controller is gone.
Ctrl-C stops the view with code 130. The job keeps running.

The inspection commands use existing local SQLite state. A missing workspace,
run ID, or step for `explain` or `logs --step` prints `forge: <message>` to stderr and exits with code 1. If a crash left a
SQLite journal, the first read needs write access to the workspace to recover it. See
[Inspect a run](../how-to/inspect-a-run.md) for how Forge displays an interrupted run.

## Release bundles

```bash
forge release RUN (--model STEP | --dataset STEP) --card FILE [--evaluation STEP]
forge releases [--json]
```

Choose a step from a successful run. Choose a model output with `--model`, or
a directory, file, table or DataFrame output with `--dataset`. An evaluation
must have exactly one model input and it must match the released model.

Pass a Markdown card with optional YAML front matter. For a model release,
Forge adds the Hub datasets from the accepted result's lineage. If there is one
Hub base model, Forge adds it to the card. If several Hub models appear in the lineage, set
`base_model` to the repository name used as the base. Forge refuses a
`base_model` that contradicts the saved lineage. When you supply an evaluation,
the card shows each score with its coverage and reason.
Forge keeps the user's card text and front matter, including any user-supplied
`datasets` or `model-index` entries. Forge cannot check whether those entries
are true. For a dataset release, Forge changes no
front matter and lists the sources in the card's provenance section.

| Option | Effect |
| --- | --- |
| `--workspace DIR` | Use a saved workspace other than `.forge`. |
| `--include GLOB` | Keep matching artifact files. Quote the pattern to pass it to Forge. Repeat for more patterns. Each pattern must match an eligible file. |
| `--card-only` | Create a bundle with an empty payload selection. |
| `--profile FILE --allow-modal` | Download and verify remote outputs when Forge has no verified local copy. |

Forge replaces the root `README.md` and leaves out `.gitattributes` and
`.gitignore` in every folder. The bundle records the selected files and their digests. Forge
reads Hub card metadata at pinned revisions to check source licences. If the
Hub refuses a read or cannot be reached, the release fails and names the
source. Forge also scans the selected files and the card for secrets. The bundle
holds the findings about licences, secrets and files that the scan could not
read.

`forge releases` verifies the saved record and card of each bundle before
listing it. It names each damaged bundle on stderr and exits with code 1.
Below each release it prints its publishes, with the status, the repository and
the revision on `main`.

Pass `--json` for the release records and digests. Each record has the key
`publishes` with the saved publishes and their
[receipts](python-api.md#publish-a-release). Forge redacts recognized secrets
from command output.

## `forge publish`

```bash
forge publish RELEASE --to OWNER/NAME [--public] [--files]
forge publish RELEASE --to OWNER/NAME [--public] --confirm CODE
forge publish RELEASE --to OWNER/NAME [--public] --override FINDING --reason TEXT
```

Publishing needs the [`hub` extra](extras.md) and a login of the Hub client on
this machine whose token can write to the repository.

### Preview

Without `--confirm`, the command shows what it would change and sends nothing.
It names the repository, its visibility, the commit on `main`, the upload size,
the counts of added and replaced files, and each file that it would delete. The
last line has the code for `--confirm`.

A release of all files makes the repository equal to the release, so it deletes
every other file on `main`. `.gitattributes` always stays. A release that you
made with `--include` or `--card-only` deletes nothing.

If the repository does not exist, Forge creates it as a private one after you
confirm. Forge never creates a public repository and never changes who can see
one. For a repository that is public already, add `--public` to every command.

### Findings

Each finding of the release blocks the publish. The preview lists them and
exits with code `1`. Correct the cause and build a new release, or accept the
finding with `--override FINDING --reason TEXT`. `FINDING` is an ID from the
preview or its first characters.

An override holds for that finding in one repository with one visibility. If
the repository becomes public, you decide again. A later release with the same
finding uses the same override.

### Confirm

`--confirm CODE` sends exactly what the preview with that code showed. The code
stands for the release, the card, the repository and its visibility, the commit
on `main`, the changed files, and the overrides with their reasons. If one of
them is different now, Forge refuses the code and you preview again.

Forge uploads the files to a temporary branch and compares every file there with
the release. It then moves them to `main` in one commit, only if `main` did not
move since the preview. It reads that commit back, compares it again and saves a
receipt. Last, it deletes the temporary branch.

After an interruption or a network error, run the same command again. Forge
looks up what reached the repository and goes on from there. If the last step
may have reached the Hub, Forge waits up to two minutes for the commit.

If `main`, the name or the visibility of the repository changed during a
publish, Forge stops that publish. If the history cannot show whether the last
step reached `main`, Forge says so and writes no receipt. Preview the release
again to compare it with what is on `main` now. Confirming that preview ends the
earlier publish. If `main` already has exactly the files of the release, the
preview itself ends it.

Publish a release with the same version of the check rules that built it. If
the rules changed in a newer Forge, build the release again.

| Argument or flag | Effect |
| --- | --- |
| `RELEASE` | Full release ID or an unambiguous prefix. |
| `--to OWNER/NAME` | The Hub repository. Required. The release decides whether it is a model or a dataset. |
| `--workspace DIR` | Use a saved workspace other than `.forge`. |
| `--public` | Allow a repository that is public already. |
| `--files` | List the added and replaced files in the preview too. |
| `--confirm CODE` | Send what the preview with this code showed. |
| `--override FINDING` | Accept one finding. Needs `--reason`. |
| `--reason TEXT` | Why you accept the finding. Forge saves it in the workspace and in the receipt. |

| Exit code | Meaning |
| --- | --- |
| `0` | The preview can be confirmed or has nothing to publish, the override is saved, or the release is on `main` with a receipt. |
| `1` | A finding blocks the publish, or Forge refused or could not finish it. |
| `130` | You pressed Ctrl-C. |

See [Publish limits](limits.md#publish-limits) for the limits, and
[Post-train a model and publish it](../how-to/post-train-and-publish.md) for a
full walkthrough.

## `forge prune`

```bash
forge prune [RUN ...] [--workspace DIR] [--json]
forge prune [RUN ...] [--workspace DIR] [--json] --confirm CODE
```

A workspace keeps files that Forge needs only while a step runs or can resume.
This command lists them and deletes that list after you confirm it.

| Files | When Forge can delete them |
| --- | --- |
| Working copy, `work/<attempt>/` | The attempt has ended, with or without success. The published outputs and saved checkpoints have their own copy in the artifact store. |
| Saved checkpoints of a step, with unfinished uploads | The step has a valid result in the same run, and the files of that result are whole. A resume only uses checkpoints of its own run and step. |

Before Forge offers the checkpoints of a step, it checks the result, because
the checkpoints are the fallback if the result is damaged later. On this
machine Forge reads every byte of the result, which takes a while for a large
model. For a result on Modal it compares the manifest, and the names and sizes
of the files. A file there with the same size and other bytes passes this check.
If the check fails or cannot run, the checkpoints stay.

A working copy of a failed step can hold files that the step never saved with
Forge, such as a trainer's own checkpoints. No Forge command can use them, but
copy them first if you want them.

Everything else stays: results, `copies/`, `code-snapshots/`, releases,
receipts, logs, the state and the Hub cache. The checkpoints of a step without
a result stay for a resume. All files of an attempt stay if it has not ended or
if Forge does not know how it ended. Forge ignores every file that this
workspace did not save, so workspaces can share an artifact store or a Volume.
It does not follow links. If `work`, or a folder of an attempt, is a link, the
files stay.

### Preview and confirm

Without `--confirm`, the command changes nothing. It prints the files that it
can delete for each run and step with their sizes, and the files that it keeps
with the reason. The last line is the command with the code.

At a terminal, a table adds up the folders of each step. It shows their number
only if Forge looked at them. Use `--json` to list each folder. In a pipe,
Forge prints one tab-separated line for each folder, after a header line:
`ACTION`, `RUN ID`, `STEP`, `FILES`, `BYTES`, `PLACE`, `PATH` and `REASON`.
`ACTION` is `delete` or `keep` in the preview, and `deleted` or `failed` after
`--confirm`. A value that Forge does not know is `-`.

`--confirm CODE` deletes exactly that list. The code stands for the selected
runs, the Volume, and each folder with its number of files and its size. If one
of them is different now, Forge deletes nothing and you preview again. Forge
asks no question.

Both commands take the workspace lock, so they stop if another Forge process
works in the workspace. A run that a stopped Forge left does not block the
others.

After Ctrl-C or an error, the command prints what it deleted, and which folders
can still be there. Preview again to go on. Forge deletes the `checkpoint.json`
of a checkpoint before its files, so no step resumes from a checkpoint that is
partly deleted.

Before each deletion Forge adds an event to `forge logs`, `work-prune-started`
or `checkpoints-prune-started`. If Forge cannot save the event, it deletes
nothing more and stops. `forge show --all` says if Forge deleted, or started to
delete, the checkpoint that a result resumed from. `forge show --json` prints
the saved receipt, which still has the path.

### Files on Modal

The preview does not contact Modal on its own. It names the runs that can have
checkpoints there, and prints the command that includes them:

```bash
forge prune --profile modal.yaml --allow-modal
```

Forge looks only at the Volume that the profile names, and only if its ID is
the saved one. For runs on several Volumes, repeat the command with a profile
for each. If the result of a step is on another Volume than its checkpoints,
the checkpoints stay.

Modal can bill deleted files for up to four more days, and a container that has
the Volume mounted sees the deletion after a reload
([Modal Volumes](https://modal.com/docs/guide/volumes)).

| Argument or flag | Effect |
| --- | --- |
| `RUN ...` | Look only at these runs. By default Forge looks at every run. |
| `--workspace DIR` | Use a saved workspace other than `.forge`. |
| `--confirm CODE` | Delete what the preview with this code showed. |
| `--json` | Print the preview with its `code`, or the lists `deleted` and `failed`, as JSON. `code` is `null` if there is nothing to delete. |
| `--profile FILE` | Profile that names the Volume to look at. Needs `--allow-modal`. |
| `--allow-modal` | Allow Forge to read files on Modal, and to delete them with `--confirm`. |

| Exit code | Meaning |
| --- | --- |
| `0` | Forge printed the preview, or deleted the whole list. |
| `1` | Forge refused, or could not delete a part of the list. |
| `130` | You pressed Ctrl-C. |

## `forge cancel`

```bash
forge cancel RUN [--workspace WORKSPACE]
```

Forge records the request, waits until the run has ended, and prints the run ID and its final status. The status is `cancelled`, or `succeeded` if every step already had a result. A finished run keeps its status, and Forge prints that status. If the run is interrupted and another run is active, the cancel can wait until a running step of the other run ends. Ctrl-C ends the wait with exit code `130` and keeps the request. The next Forge process that uses the workspace then acts on it.

If a job at a provider still shows as active 10 minutes after the provider took the request to stop it, the command fails with exit code `1` and names the job. Look for the job at the provider, or run the command again to send the request once more.

If an older Forge is running in a workspace that is not [converted](../concepts/pipelines-steps-runs.md#upgrade-a-workspace) yet, the command fails and records nothing. Stop the older Forge or wait until it ends, then try again.

A step with a compute request and any processes it started end at once without help from step code. Steps without a compute request stop when they reach a cancellation check. See [Cancellation](../concepts/reuse-and-recovery.md#cancellation-and-current-limits).

## `forge retry`

```bash
forge retry [-h] [--json] [--no-input] [--workspace WORKSPACE] [--pipeline FILE] [--yes] [--checkpoint PATH] [--profile FILE] [--allow-modal] RUN STEP
```

| Argument or flag | Type | Default | Meaning |
| --- | --- | --- | --- |
| `RUN` | Positional string | Required | Saved local run ID in the workspace. |
| `STEP` | Positional string | Required | Step name in that run to approve for one more attempt. |
| `--json` | Boolean flag | Off | Print the result as JSON even at a terminal. |
| `--workspace WORKSPACE` | Option | `.forge` | Local workspace directory. |
| `--pipeline FILE` | Option | Saved path | Path to the `mivern.forge/v1` YAML pipeline file. Omit to use the file that the run started from. Pass this option if the file moved or the run started from Python. |
| `--yes` | Boolean flag | Off | Confirm another attempt if an earlier attempt finished and Forge cannot use its files, or if Forge cannot find its job at the provider. |
| `--no-input` | Boolean flag | Off | Suppress prompts. Pass it before or after the command name. |
| `--checkpoint PATH` | Option | Newest good one | Folder of the checkpoint to resume from, relative to the file location of the step, such as `attempts/<attempt>/gen-<start>/checkpoints/<name>`. The log of the step prints it. |
| `--profile FILE` | Option | Saved path | [Profile](#run-steps-at-a-provider) of the provider. Omit to use the file that the run started with. |
| `--allow-modal` | Boolean flag | Off | Authorizes steps on Modal, which cost money. Required when the run has a profile, and refused when it has none. |
| `-h`, `--help` | Boolean flag | Off | Print command help to stdout and exit `0`. |

`forge retry` approves one more attempt of `STEP` in local run `RUN` and continues the run. It works for steps with or without a compute request, including steps with `replay_safe: false`. You judge whether repeating the step is safe.

Forge loads the pipeline file recorded in the saved run unless you pass `--pipeline`. Results that the run already holds stay accepted after Forge verifies them. Forge runs `STEP` and the steps it needs first, then continues with the remaining steps. Another step that needs approval stops the run afterward with its own message and needs its own `forge retry`.

Forge refuses `forge retry` in these cases:

- The compiled plan changed since the run started.
- `RUN` does not exist in the workspace, or `STEP` is not in `RUN`.
- `STEP` already has a verified result in `RUN`.
- A process of an earlier attempt in `RUN` can still be alive.
- The artifact store that holds an earlier attempt or result of `STEP` is not available.
- An earlier attempt of `STEP` finished, and Forge has no permission to read one of its files.
- `--checkpoint` names a folder without a complete checkpoint, or `STEP` has no compute request.

A step with a compute request resumes from the newest checkpoint that passes its check. Forge looks at the checkpoints that earlier attempts of `STEP` in `RUN` saved with the same code, inputs and settings. If none passes, the step starts from the beginning. If you pass `--checkpoint` and that checkpoint is damaged, the attempt fails before your code runs. At a provider, the check of the files happens on the worker, so the provider charges for it.

If another run already has a result for `STEP` with the same code, inputs and settings, and the step allows reuse, Forge takes that result. It then starts no attempt and does not use the checkpoint.

A checkpoint that Forge saved while the provider stopped the worker can be missing from the log. The newest good checkpoint still includes it.

Forge does not copy checkpoints between file locations. If you change the Volume, Forge prints that the step starts without a checkpoint.

If an earlier attempt of `STEP` finished but Forge cannot use its files, Forge can prompt `Run the step again? [y/N]` on stderr. Answering `y` or `yes` rechecks the workspace and repeats the step if the files are still unusable. Answering anything else stops with `forge: Nothing was started`. The prompt requires both stdin and stderr to be terminals, no `--no-input`, and an empty or unset `CI` variable. When Forge needs confirmation and cannot prompt, it exits `1` and names `--yes`.

`forge retry` uses the same [progress lines, summary, JSON output and exit codes](#run-json-output-and-artifact-paths) as `forge run`. It works for runs in the local workspace, including runs with Modal steps.

## `forge plan`

```bash
forge plan [-h] [--workspace WORKSPACE] [--allow-modal] [--profile FILE] pipeline
```

| Argument or flag | Type | Default | Meaning |
| --- | --- | --- | --- |
| `pipeline` | Positional path | Required | Path to a `mivern.forge/v1` YAML pipeline file. |
| `--workspace WORKSPACE` | Option | `.forge` | Workspace path. Passing it explicitly adds a reuse preview. Local planning does not create this directory. |
| `--allow-modal` | Boolean flag | Off | Requires `--profile FILE`. Planning starts no Modal jobs regardless of this flag. |
| `--profile FILE` | Option | None | [Profile](#run-steps-at-a-provider) of the provider that runs the steps with a compute request. Planning asks no provider, so it needs no `--allow-modal`. |
| `-h`, `--help` | Boolean flag | Off | Print command help to stdout and exit `0`. |

`forge plan` has no `--run-id` option.

### Plan JSON output

`forge plan` writes one sorted JSON line to stdout containing:

| Field | Meaning |
| --- | --- |
| `plan_key` | SHA-256 digest of the compiled semantic plan. |
| `run_id` | Default logical run ID. Forge uses `run-` plus the first 24 hex characters of `plan_key`. It appends a random suffix if [the Python process can hold older code](../concepts/identity.md#edits-in-a-running-python-session) than the files. |
| `apiVersion` | `"mivern.pipeline/v1"`, the internal compiled format rather than authoring `"mivern.forge/v1"`. |
| `steps` | Map from each step name to its `operation`, `params`, `inputs`, `needs`, and `cache`. A callable step also has `replay_safe`. A step with a compute request has it too, and also `compute` with `device_type`, `precision`, and `world_size`. |
| `reuse_preview` | Map from each step name to a reuse prediction. Present only when you pass `--workspace`. |

`forge plan` also writes one line to stderr for each problem or warning about the code of a step with `cache: reuse`, with and without `--workspace`.

When a local step has a compute request, `forge plan` compares the request with the machine without starting any step. If the machine meets every request, `forge plan` prints one line on stderr per step with a compute request, such as `forge: model runs on this machine in its own process (1 h100 GPU)`. If the machine cannot meet a request, `forge plan` and `forge run` exit with code `1` and print one line on stderr per missing requirement.

### Local reuse preview

The preview describes a new run with a fresh run ID. For each step it reports
`status` as `reuses`, `runs` or `depends`, a `reason`, the `task_key` when Forge can
compute it, and an `upstream` list of the producers whose outputs Forge does not
know yet. `problems` and `warnings` say what Forge [could not follow](../concepts/identity.md#files-that-forge-cannot-find)
in the step's code. This field is outside the compiled plan, so it does not affect the plan key.

| Reason | Meaning |
| --- | --- |
| `verified_saved_result` | Forge found a reusable result and verified its files, contract, producer and lineage. |
| `unchecked_remote_result` | The saved result is at a provider, which a plan does not ask. The run checks that its files still exist, and the step runs if they do not. |
| `equal_step` | An earlier step of the plan has the same key, and this step takes its result. If steps run in parallel, Forge can start this one first, and the earlier step then takes its result. |
| `cache_never` | The step has `cache: never`. |
| `equal_cache_never` | The plan has a step with `cache: never` and the same registered operation, parameters and `compute` settings that count for the key. This step then does not look for results of other runs. |
| `code_uncertain` | Forge cannot tell which code the step runs, so it does not look for results of other runs. `problems` says why and what to do. |
| `no_saved_result` | The workspace has no reusable result for the step's key. |
| `invalid_result` | No saved result for the step's key passed verification. |
| `upstream_runs` | The steps in `upstream`, or steps before them, have to run first, so the status is `depends` and the key is unset. Forge reuses this step if their outputs come out the same and a saved result exists. |

An ordering dependency alone does not prevent verification during planning. When
the workspace has no saved state, only an `equal_step` shows `reuses`. Planning verifies
saved files without launching local work or invalidating any result. A run checks
again before reuse. A run that reattaches to an existing run ID can also reuse that run's own outputs.

## `forge run`

```bash
forge run [-h] [--workspace WORKSPACE] [--allow-modal] [--profile FILE] [--run-id RUN_ID] [--resume] [--json] pipeline
```

| Argument or flag | Type | Default | Meaning |
| --- | --- | --- | --- |
| `pipeline` | Positional path | Required | Path to a `mivern.forge/v1` YAML pipeline file. |
| `--workspace WORKSPACE` | Option | `.forge` | Workspace directory for state, locks, work directories and local artifacts. |
| `--allow-modal` | Boolean flag | Off | Authorizes Modal jobs for the run. Requires `--profile FILE`. |
| `--profile FILE` | Option | None | [Profile](#run-steps-at-a-provider) of the provider that runs the steps with a compute request. Needs `--allow-modal`. |
| `--run-id RUN_ID` | Option | Omitted | Logical run ID within the workspace. Defaults to the plan's `run_id`. |
| `--resume` | Boolean flag | Off | Explicitly resumes a run after failure, cancellation or interruption. |
| `--json` | Boolean flag | Off | Print the result as JSON even at a terminal. |
| `-h`, `--help` | Boolean flag | Off | Print command help to stdout and exit `0`. |

### Run steps at a provider

With `--profile FILE`, Forge sends each step with a [compute request](yaml-schema.md#stepsnamecompute) to the provider that the file names. The other steps run in the Forge process. A run with a profile needs the `modal` extra, `mivern-forge[modal]`, and a Modal login on this machine. The Volume must exist and be a version 2 Volume. Forge uploads input files from this machine. To use inputs stored on a Volume, download them to this machine first. One [run on Modal](../validation/forge-modal-gpu-run.md) used a T4 and an A10, and [another one](../validation/forge-modal-qwen-run.md) used `forge retry` to resume a training. Automatic retries, cancels and preemptions are tested against a stubbed Modal server only. `forge plan --profile FILE` needs no login. It prints on stderr where each step runs, the notes on each step and the inputs that Forge has to copy. See [Run a step on a Modal GPU](../how-to/run-a-step-on-modal.md) for a walkthrough.

```yaml title="modal.yaml"
provider: modal
volume: my-forge-files
image: ghcr.io/me/train@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
```

| Field | Default | Meaning |
| --- | --- | --- |
| `provider` | Required | `modal`. |
| `volume` | Required | Name of the Modal Volume that holds the files of the steps. |
| `environment` | `null` | Name of the Modal environment. |
| `image` | `null` | Linux amd64 container image pinned by digest. It must include Python 3.11 or later, Pydantic, PyYAML, and what the step imports. Forge sends its own code and the step files, so the image needs neither. Modal supplies `nvidia-smi` on a GPU machine. A step can set its own in `compute`. |
| `registry_secret` | `null` | Name of the Modal Secret for a private image. |
| `placement` | `null` | `region`, the Modal region. |
| `preemptible` | `true` | Whether Modal can take the machine back. Modal does not support `false` for GPU steps. |
| `max_queue_time` | `1h` | How long a step can wait before it starts. |

A step at a provider does not need Forge while it runs. Ctrl-C and a closed laptop leave it running, and it costs money until it ends. After Ctrl-C, `forge run` prints the command that follows the step again and the `forge cancel` command that stops it. `forge cancel` cancels the step at the provider and waits until it has ended.

You can change the region or the Volume in the profile and go on with `--resume`. A job that is still running keeps the settings it started with.

If Forge cannot tell whether a job exists, the step becomes `unresolved` and Forge starts nothing in its place. Run the same command again to look once more. `forge retry` starts a new attempt after you confirm it. The old job can still be running then, so look for it at the provider first. Until the step is settled, Forge starts no step other than the one you approve and the steps that it needs. `forge show --all` prints its IDs, its Volume and its last seen status.

### Run JSON output and artifact paths

`forge run` and `forge retry` write progress lines to stderr as steps start, finish, are reused, or are skipped. The final progress line gives the run outcome and the number of completed and reused steps. In a pipe, Forge keeps each line whole and shows times in UTC, which end in `Z`.

Forge prints a `forge logs --output --follow` command once Modal has confirmed a
job. The output of a local step appears in the terminal of the run. If a Modal start fails
before Forge saves a call, Forge prints a `modal app logs` command for the app.
Queued and running lines report what Modal observed.

After a failure, Forge reports the step error and points to the saved run. If another attempt can help, it prints a `forge retry` command. Approve another attempt with `forge retry` to replay a non-replay-safe step, even if the step saved a checkpoint.

At a terminal, stdout shows the output paths of the last steps in the dependency graph and a `forge show` command. In a pipe or when you pass `--json`, stdout holds one sorted JSON line with four top-level keys:

| Field | Meaning |
| --- | --- |
| `run_id` | Logical run ID. |
| `plan_key` | Compiled plan SHA-256 digest. |
| `status` | `"succeeded"` or `"cancelled"`. |
| `outputs` | Nested mapping `outputs.<step>.<port>` of verified artifact references, each containing `artifact_id`, `manifest_sha256`, `kind`, `contract`, and `path`. |

`forge run` serializes the result through `PipelineResult.as_dict()`, which enforces a 1 MiB canonical JSON cap on the whole result. Because serialization happens after `pipeline.run()` returns, exceeding 1 MiB can fail the CLI command even after every step has succeeded.

The CLI `path` field is relative to the store that holds the output.

- For **local steps**, `outputs.<step>.<port>.path` is relative to `<workspace>/artifacts/` and points to the parent directory of `payload/` (for example, `attempts/<attempt-id>/result`). If a step reused a result from an artifact store outside the workspace, the path is relative to that store, and `forge show --all` prints the full path. To inspect a local JSON output file on disk, read `<workspace>/artifacts/<path>/payload/value.json`. In Python, `result[step].path` is the full path of `payload/` in the store that holds the result.
- For **steps at a provider**, `outputs.<step>.<port>.path` is relative to the provider's storage. `forge show --all` prints which storage that is.

## Output streams

- **stdout** receives help text, inspection output, the `forge plan` JSON line, or the summary or JSON from `forge run` and `forge retry`. While Forge loads, plans, and runs a pipeline, it redirects Python-level `sys.stdout` (such as `print(...)`) to stderr. Subprocesses and native libraries can still write directly to stdout.
- **stderr** receives run progress, redirected Python-level output, CLI error messages (`forge: ...`), usage errors, the problems and warnings that `forge plan` finds in step code, and one line when Forge [converts a workspace](../concepts/pipelines-steps-runs.md#upgrade-a-workspace).
- Task logs written via `current_task_context().log()` go to local SQLite (`control.sqlite`) for in-process steps. A compute worker writes `log.txt` in its attempt directory. On Modal, the output of a step also appears in the log of its app while the step runs.

## Exit codes

| Exit code | Meaning |
| --- | --- |
| `0` | The command succeeded. A successful run reports `"status": "succeeded"`. |
| `1` | An error during loading, planning, validation, execution, resume, authorization, or result serialization. |
| `2` | CLI usage error (such as a missing subcommand or missing `pipeline` path). |
| `3` | A local run stopped on cancellation, also if a step failed after the request. `forge logs` shows the error of that step. In a pipe or with `--json`, stdout contains one JSON line with `"status": "cancelled"`. |
| `130` | Ctrl-C interrupted Forge. For an interrupted local run, stderr reports the run ID and the command to resume it. It also names the steps that go on at a provider and the command that cancels them. |

If a script previously relied on exit `0` for cancellation, handle exit `3` before treating a nonzero code as an error. The script can still read the run result from stdout.

On a step failure, Forge prints the step name and its error on stderr. The
message includes the exception type unless it is `RuntimeError`. For a step
that ran in the Forge process, the report includes source lines from your
code. It gives the number of steps with results and the command to inspect
the run. If an input name is wrong, Forge prints that the step cannot run. If
an input value is wrong, Forge prints that the step cannot use input `<name>`.
These errors occur before Forge creates a run. `forge plan` finds the same errors.
For a step in a separate process, find the worker traceback in its `log.txt`.

Set `FORGE_DEBUG=1` to include Forge's traceback and any chained causes.
Unexpected errors in Forge include the Forge and Python versions and the issue
tracker address. Errors in your Python files include the relevant source lines.
Tracebacks can contain paths and values from your code.

If Ctrl-C interrupts a parallel run while a step still runs in the Forge
process, Forge names that step while it waits. Press Ctrl-C again to stop
waiting.

Both `forge` and `python -m mivern_forge` exit with code 130 when Ctrl-C
interrupts the loading of command code. The installed `forge` command also
handles Ctrl-C while Python loads Forge's entry point.

When Forge recognizes a likely spelling for an unknown command, option, run ID,
step name, status or pipeline key, it prints a suggestion on stderr. The original
command still fails with its usual exit code. Forge does not suggest a shortened
name that fits several choices or has fewer than three letters. It never suggests
`--allow-modal`, `--confirm`, `--override`, `--public` or `--yes`.

## Common local error messages

| Message on stderr | Cause |
| --- | --- |
| `forge: Run needs an explicit pipeline resume` | Re-running a `failed`, `cancelled`, or `cancelling` run ID without `--resume`. |
| `forge: Step <step>: No verified output. This step does not permit replay without explicit approval` followed by `forge: If it is safe to run the step again, approve one more attempt with: forge retry <run> <step> [--workspace <workspace>]` | Resuming a failed or incomplete step that has no verified output and `replay_safe: false`. The step can also hold a result whose files failed their check or whose artifact store is not available. `--workspace` appears only when the workspace is not `.forge`. |
| `forge: Run <id> did not start from a pipeline file. Pass the file with --pipeline, or call Pipeline.retry in the Python program that defines the pipeline` | Running `forge retry` without `--pipeline` on a run that started from Python. |
| `forge: The pipeline file <path> of run <id> does not exist. Pass its new path with --pipeline` | Running `forge retry` when the saved YAML pipeline file moved or no longer exists. |
| `forge: The pipeline changed since run <id> started, so this run cannot go on with it. Undo the change, or start a new run` | Running `forge retry` after changing the compiled plan of the pipeline. |
| `forge: Run <id> has no step <step>` | Passing a step name that is not in the saved run to `forge retry`. |
| `forge: Step <step> already has a result in run <id>, so there is nothing to retry` | Running `forge retry` on a step that already has a verified result. |
| `forge: Forge cannot tell whether an earlier process of step <step> still runs, so run <id> cannot go on. <error>. Stop the process, then try again` | Running `forge run`, `forge retry`, or `forge cancel` while a process of an earlier attempt can still be alive. |
| `forge: Step <step>: Forge cannot read the artifact store <folder>, which can hold a result of the step. Make it available, then try again` | Running `forge retry` while the artifact store for an earlier attempt or result of the step is not available. |
| `forge: Step <step> ended, but Forge cannot use its files, so run <id> cannot go on. <error>. Restore the files, approve another attempt, or use a new run ID` followed by the `forge retry` command | Resuming a local run whose earlier attempt finished without usable output files. |
| `forge: Step <step> ended, but Forge cannot use its files. <error>. A new attempt repeats its work, and Forge then ignores the earlier attempt <attempt-id>. Add --yes to confirm it` | Running `forge retry` without `--yes` when an earlier attempt finished without usable files and Forge cannot prompt. |
| `forge: Step <step> ended, and Forge cannot read <path>. Make it readable, then try again` | Running `forge retry` when a file of the earlier attempt exists and Forge has no permission to read it. |
| `forge: Nothing was started` | Answering anything other than `y` or `yes` at the `forge retry` confirmation prompt. |
| `forge: An older Forge is running in this workspace, ...` | Running `forge cancel` while an older Forge runs in a workspace that is not converted yet. |
| `forge: Run ID already belongs to a different semantic plan; use a new run ID` | Reusing an existing `--run-id` after changing the compiled plan. |
| `forge: Forge <version> made run <id> with older step keys, ...` | Using a run ID of an [older Forge](../concepts/pipelines-steps-runs.md#upgrade-a-workspace) whose plan has Python function or adapter steps. Without a recorded version, the message starts with `An older Forge`. |
| `forge: Step <step> failed. ValueError: The code of step <step> changed after planning. ...` | A source file of the step changed while the run was in progress. Start the run again. |
| `forge: Loaded Python code has changed source; reload it: <file>` | A function in memory no longer matches its file. If the error occurs during a step, its report also names the step and exception type. See [Edits in a running Python session](../concepts/identity.md#edits-in-a-running-python-session). |
| `forge: Install required package '<name>' before planning this step.` | A package in `packages`, or one that a data format needs, is not installed. |
| `forge: Cannot resume a run without existing local state` | Passing `--resume` for a workspace that has no `control.sqlite` state file at all. |
| `forge: Unsupported pipeline state version` | Opening a workspace that a newer Forge wrote or converted. |
| `forge: A result that the run used failed a later check` | A saved file changed while the run was in progress. Resume the run to make that result again. |
| `forge: Unknown pipeline run: <id>` | Passing `--resume` for a workspace that has `control.sqlite`, but no run with that ID. |
| `forge: --allow-modal requires --profile FILE` | Passing `--allow-modal` without a profile. |
| `forge: With the profile <file>, steps run on Modal and cost money. Add --allow-modal to allow that` | Running `forge run` or `forge retry` with a profile and without `--allow-modal`. |
| `forge: Steps on Modal need the modal package. Install mivern-forge[modal]` | Running a pipeline with a profile without the `modal` extra. |
| `forge: This machine cannot meet the compute request of each step:` | One or more steps request GPUs, CPU, memory, or local disk that this machine cannot provide. Each following line names the step and missing requirement. |
