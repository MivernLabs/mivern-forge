---
title: Workspace, evaluation and publishing
description: Reference for Workspace, Evaluation, RunComparison, ReleaseBundle, PublishPreview, PublishReceipt and pruning types.
---

## `Workspace`

Import `Workspace` from `mivern_forge`. Open an existing local workspace with
`Workspace(path)`, where `path` is a `str` or `Path`. A path without local
pipeline state raises `ValueError` and Forge creates nothing.

| Method | Return value |
| --- | --- |
| `runs(limit=50, before=None, pipeline=None, status=None)` | A tuple of `RunSummary` records in reverse registration order. Pass the last run ID from a page as `before`. The optional filters match the pipeline name and displayed status. |
| `run(run_id)` | A `RunRecord` with summary fields, the saved plan, source paths, [what the run was made from](https://docs.mivern.ai/forge/concepts/pipelines-steps-runs#what-forge-records-about-a-run) as `details`, and a map of step names to `StepRecord` records. Each step lists its saved attempts. It has a result if it has saved outputs. |
| `compare(run_a, run_b, *, step=None, profile=None, allow_modal=False)` | A `RunComparison` of verified saved evaluations. Pass the profile path and set `allow_modal=True` together to read from Modal. |
| `release(run_id, *, card, model=None, dataset=None, evaluation=None, include=(), card_only=False, profile=None, allow_modal=False)` | A checked `ReleaseBundle` from a successful run. Supply exactly one of `model` and `dataset` as a step name. |
| `open_release(release_id)` | A saved `ReleaseBundle` with its record, card and artifact verified. Accepts a full ID or an unambiguous prefix. |
| `releases(*, on_damage=None)` | Saved release bundles in reverse creation order. Checks the records and cards. Raises on damage unless `on_damage` handles each error. |
| `override_finding(release_id, finding_id, *, to, reason, public=False)` | A `PublishOverride`. Accepts one finding of a release for the Hub repository `to`, with the visibility that it has now. |
| `preview_publish(release_id, *, to, public=False)` | A `PublishPreview` of what a publish to the repository `to` would change. |
| `publish(preview)` | A `PublishReceipt`. Sends exactly what the preview shows, and raises `ValueError` if a fact in it changed. |
| `publishes(release_id=None)` | A tuple of `PublishRecord` records, oldest first. Pass a full release ID to read the publishes of one release. |
| `preview_prune(runs=(), *, profile=None, allow_modal=False)` | A `PrunePreview` of the working copies and checkpoints that nothing needs. Without `runs` it covers every run. |
| `prune(preview)` | A `PruneReport`. Deletes exactly what the preview lists, and raises `ValueError` if the list changed. |
| `reusable(result_key)` | A `ResultRecord` for the saved result that a new run would try first, or `None` when there is none. `outputs` maps output names to saved `ArtifactRef` records. `store` is the full path of the artifact store that holds the files, or `None` for the workspace's own `artifacts/` folder. It is also `None` for a result from state version 1, which did not save the store. |
| `logs(run_id, step=None, after=0, limit=100)` | A tuple of `LogRecord` entries in sequence order. Set `step` to include only that step and pass the last sequence number as `after` to continue reading. |

Import `RunSummary`, `RunRecord`, `StepRecord`, `ResultRecord`, `AttemptRecord` and `LogRecord` from `mivern_forge.workspace`. These models are frozen.
Fields that the workspace did not record are `None`. For example, a run
registered by an older Forge has no pipeline name, source paths or details.
The reader opens state versions 1 and 2 and never converts a workspace. Fields
that only version 2 has, such as `created_at` and `result_id`, are `None` in
version 1.
Each call reads its records in a SQLite snapshot. The reader uses the workspace
lock to roll back an unfinished SQLite transaction when a crash leaves a hot
journal. This recovery needs write access.

The catalog reads saved metadata. Artifact stores verify files when the runner
opens or reuses a result and when `compare` reads evaluation scores. The local
CLI reuse preview also verifies files before it predicts a cache hit.

### Compare saved steps

```python
from mivern_forge import Workspace
from mivern_forge.explanation import compare_step, explain_step

workspace = Workspace(".forge")
record = compare_step(
    workspace.run("second"),
    "summary",
    workspace.run("first"),
    events=workspace.logs("second", step="summary"),
)
print(record.changed_parts, record.reason)
print(explain_step(workspace, "second", "summary").reason)
```

`compare_step(run, step, previous=None, *, events=())` returns a frozen
`StepExplanation` from saved records. It compares with `previous` when supplied.
Pass the step's saved events in sequence order to include the runner's cache
decision. Use the `after` cursor on `Workspace.logs` for additional pages.
`explain_step(workspace, run_id, step, *, against=None)` loads the events and
selects the same comparison run as [the CLI](https://docs.mivern.ai/forge/guides/inspect-a-run).

### Release a saved result

```python
from mivern_forge import Workspace

workspace = Workspace(".forge")
release = workspace.release(
    "training", model="fit", evaluation="evaluate", card="card.md"
)
print(release.id)
```

`card` accepts a path. Pass `include` as a sequence of repository-relative glob
patterns or set `card_only=True` for an empty payload selection. Supply both
`profile` and `allow_modal=True` when Forge needs to download a remote artifact.
`ReleaseBundle.id` is the full digest. The bundle's `body` contains the source,
selection, files, lineage, evaluation and findings about licenses, secrets and
files that the scan could not read. See [Release bundles](https://docs.mivern.ai/forge/reference/cli/release#release-bundles)
for the input rules.

### Publish a release

```python
from mivern_forge import Workspace

workspace = Workspace(".forge")
[release, *_] = workspace.releases()
preview = workspace.preview_publish(release.id, to="acme/support")
print(preview.deleted, preview.findings)

receipt = workspace.publish(preview)
print(receipt.revision)
```

`preview_publish` changes nothing on the Hub. Check the preview before you pass
it to `publish`, because `publish` does not ask again. The rules are those of
[`forge publish`](https://docs.mivern.ai/forge/reference/cli/publish). Pass `public=True` to
`preview_publish` for a repository that is public already.

After an interruption, call `preview_publish` with the same release and pass the
result to `publish`. Forge goes on with the unfinished publish if nothing else
changed. If the earlier publish had reached `main`, the new preview has no
changes, and `publishes()` returns its receipt.

| Type | Fields |
| --- | --- |
| `PublishPreview` | `release_id`, `readme_sha256`, `selection`, `repo_type`, `endpoint`, `repo_id`, `url`, `new`, `visibility`, `base_revision`, `added`, `replaced`, `deleted`, `unchanged`, `upload_bytes`, `findings`, `overrides`, `notices`. `findings` holds only those that still block the publish. `base_revision` is the commit on `main`, or `None` for a new repository. The property `code` is the code of the command line, and `changes` counts the changed files. |
| `PublishReceipt` | `api_version`, `publish_id`, `release_id`, `endpoint`, `repo_type`, `repo_id`, `visibility`, `previous_revision`, `staging_revision`, `revision`, `files`, `deleted`, `overrides`, `started_at`, `finished_at`. `revision` is the commit on `main` that Forge compared with the release. Pin it to fetch these files again. |
| `PublishRecord` | `publish_id`, `release_id`, `endpoint`, `repo_type`, `repo_id`, `visibility`, `status`, `code`, `staging_branch`, `revision`, `receipt`, `error`, `created_at`, `updated_at`. [`status`](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/state-format.md#publishes) says how far the publish came. |
| `PublishOverride` | `finding_id`, `rule`, `message`, `reason`. |

The names in `added`, `replaced`, `deleted` and `files` are the real ones. The
command line hides recognized secrets in them, and these records do not.
Import `PublishRecord` and `PublishOverride` from `mivern_forge.publishing`.

### Delete files that nothing needs

```python
from mivern_forge import Workspace

workspace = Workspace(".forge")
preview = workspace.preview_prune()
for item in preview.items:
    print(item.run_id, item.step, item.path, item.size_bytes)

report = workspace.prune(preview)
print(report.size_bytes, report.failed)
```

The rules are those of [`forge prune`](https://docs.mivern.ai/forge/reference/cli/prune). Check the preview
before you pass it to `prune`, because `prune` does not ask again. To include a
Volume, pass `profile` and `allow_modal=True` to `preview_prune`. `prune` then
contacts Modal too. Ctrl-C during the deletion raises `PruneInterrupted`, a
`KeyboardInterrupt` with the `report` so far.

| Type | Fields |
| --- | --- |
| `PrunePreview` | `runs`, `volume`, `environment`, `items`, `kept`, `remote_runs`. `remote_runs` names the runs that can have files on Modal if the preview did not look there. The properties `code` and `size_bytes` are those of the command line. |
| `PruneItem` | One folder, with `run_id`, `step`, `attempt_id`, `kind`, `path`, `root`, `location`, `files`, `size_bytes`. `kind` is `"work"` or `"checkpoints"`. `path` starts at the folder `root`, or at the storage in `location`. |
| `KeptFiles` | One folder with the fields of `PruneItem` and a `reason`. If Forge did not look at the files, `path`, `files` and `size_bytes` are `None`, and the entry stands for all such folders of the attempt. |
| `PruneReport` | `deleted`, a tuple of items, and `failed`, a tuple of records with an `item` and a `reason`. The property `size_bytes` adds up the deleted items. |

Import `PruneItem` and `KeptFiles` from `mivern_forge.pruning`. Import `PruneInterrupted` from `mivern_forge.pruning_delete`.

## Evaluation results

| Type | Fields |
| --- | --- |
| `Metric` | `name`, `version`, `higher_is_better`. Change the version when the metric definition changes. |
| `Score` | `metric`, `value`, and by keyword `evaluated`, `expected`, `scope="all"`, `reason=None`. Values must be finite or `None`. Give a reason for a partial or unmeasured score. |
| `Evaluation` | `benchmark` names a step artifact input. `settings` holds the protocol as a JSON object. The type of a number counts, so `1` and `1.0` are different settings. `scores` takes a list or tuple of scores with unique metric and scope pairs and one definition per metric name. |
| `RunComparison` | `run_a`, `run_b`, `steps`. |
| `StepComparison` | `step`, `code_sha256_a`, `code_sha256_b`, `code_changed`, `scores`. |
| `ScoreComparison` | `metric`, `scope`, `a`, `b`, `difference`, `better`, `reasons`. `a` and `b` are scores or `None` for missing scores. `better` is `"a"`, `"b"`, `"tie"` or `None`. The difference is `B - A`, or `None` if Forge cannot rank the scores or the difference is too large for a float. |

`Evaluation` is the whole return annotation of an evaluation step. A later
step can accept the output with an `Evaluation` parameter annotation.
Forge trusts the reported counts and settings. Comparisons require matching
benchmark content and [dataset fields](https://docs.mivern.ai/forge/reference/python/datasets#datasetbinding), protocol settings,
metric definitions and complete coverage. Forge does not compare the other inputs
of the step, so put everything that the scores depend on in the one benchmark artifact.
See [Compare two runs](https://docs.mivern.ai/forge/guides/compare-runs).
