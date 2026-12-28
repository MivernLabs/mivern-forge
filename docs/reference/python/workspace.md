---
title: Workspace, evaluation and publishing
description: Reference for Workspace, Evaluation, RunComparison, ReleaseBundle, PublishPreview, PublishReceipt and pruning types.
---

Use this page to inspect saved runs, explain cache decisions, evaluate models, build release bundles, publish to Hugging Face Hub and prune unneeded workspace files.

## `Workspace`

Import `Workspace` from `mivern_forge`. Opens an existing local Forge workspace without creating files or upgrading its SQLite schema.

```python
from mivern_forge import Workspace

workspace = Workspace(".forge")
for summary in workspace.runs(limit=5):
    print(summary.run_id, summary.status)
```

```python
Workspace(path: str | Path) -> Workspace
```

| Parameter or return | Type | Default | Meaning |
| --- | --- | --- | --- |
| `path` | `str \| Path` | Required | Path to an existing local workspace directory containing Forge state. |
| Returns | `Workspace` | | Read and management handle over local runs, releases, publishes and prunes. |

Raises `ValueError` if `path` has no local pipeline state or if SQLite hot-journal recovery needs write access or is still pending. Each read opens a SQLite snapshot; hot-journal recovery uses the workspace lock and requires local write access.

### Querying runs and logs

```python
Workspace.runs(
    limit: int = 50,
    before: str | None = None,
    pipeline: str | None = None,
    status: str | None = None,
) -> tuple[RunSummary, ...]
Workspace.run(run_id: str) -> RunRecord
Workspace.reusable(result_key: str) -> ResultRecord | None
Workspace.logs(
    run_id: str,
    step: str | None = None,
    after: int = 0,
    limit: int = 100,
) -> tuple[LogRecord, ...]
```

| Method and parameters | Type | Default | Return and meaning |
| --- | --- | --- | --- |
| `runs(limit, before, pipeline, status)` | `int`, `str \| None`, `str \| None`, `str \| None` | `50`, `None`, `None`, `None` | Returns `tuple[RunSummary, ...]` in reverse registration order. Pass the last run ID of a page as `before`. Filters match pipeline name and displayed status. |
| `run(run_id)` | `str` | Required | Returns `RunRecord` with summary fields, saved plan, source paths, provenance `details` and `steps: dict[str, StepRecord]`. |
| `reusable(result_key)` | `str` | Required | Returns `ResultRecord \| None` for the saved result a new run would try first. `store` is the artifact store path, or `None` for the workspace's own `artifacts/` folder or state version 1 records. |
| `logs(run_id, step, after, limit)` | `str`, `str \| None`, `int`, `int` | Required, `None`, `0`, `100` | Returns `tuple[LogRecord, ...]` in sequence order. Pass the last sequence number as `after` for the next page. |

`runs`, `run` and `logs` raise `ValueError` for unknown run IDs, unknown step names, nonpositive limits or negative cursors. Catalog queries read saved metadata without verifying payload files; verification runs when opening artifacts, comparing scores or previewing local CLI reuse.

### Read a saved result

```python
Workspace.result(
    run_id: str,
    step: str,
    *,
    output: str | None = None,
    part: int | None = None,
    profile: str | Path | None = None,
    allow_modal: bool = False,
    allow_vast: bool = False,
) -> ArtifactValue
```

`Workspace.result` verifies the saved result without loading the pipeline. Pass `output` to choose a named output when a step has several. Pass `part` for a zero-based position of a step with `each`, or omit `part` to get a `PartsValue` with the parts in list order.

```python
from mivern_forge import Workspace

print(Workspace("cli-runs").result("first", "summary").value)
```

```text
{'rows': 3}
```

The [`ArtifactValue`](https://docs.mivern.ai/forge/reference/python/pipelines#stepresult-and-artifactvalue) exposes the artifact reference on `.ref`, the verified payload folder on `.path`, and a decoded value on `.value`. For an application-owned contract, read the payload from `.path`; Forge raises `ValueError` on `.value` when no built-in decoder applies.

Pass `profile` with `allow_modal=True` or `allow_vast=True` only when downloading an uncached saved result from a Modal Volume or R2 bucket. Forge stores a verified local copy in the workspace for later reads. If a saved result is marked invalid, `Workspace.result` raises `ValueError` with its saved reason.

### Catalog record types

Import `RunSummary`, `RunRecord`, `StepRecord`, `ResultRecord`, `AttemptRecord`, `PartsRecord` and `LogRecord` from `mivern_forge.workspace`. All seven models are frozen. Fields unrecorded by state version 1 or older Forge releases are `None`.

| Type | Public fields |
| --- | --- |
| `RunSummary` | `run_id`, `pipeline`, `plan_key`, `status`, `cancel_requested`, `updated_at`, `created_at`, `identity_version`. |
| `RunRecord` | All `RunSummary` fields plus `plan`, `source`, `details`, `steps`. `part(step, position)` returns the `StepRecord` of one part of a step with `each`. |
| `StepRecord` | `name`, `status`, `task_key`, `attempt_id`, `result`, `attempts`, and `parts` for a step with `each`. |
| `PartsRecord` | `values`, `first` and `records`. `first` has, for each position, the first position with the same value. `records` has a `StepRecord` for each different value, under a name such as `clean:17`. `counts()` counts the values by status. |
| `ResultRecord` | `task_key`, `outputs`, `run_id`, `step`, `attempt_id`, `result_id`, `origin_id`, `location_id`, `store`, `location`, `receipt`, `reusable`, `accepted_at`, `invalid_at`, `invalid_reason`, `migrated`. |
| `AttemptRecord` | `attempt_id`, `run_id`, `step`, `task_key`, `status`, `error`, `created_at`, `updated_at`, `cause`, `inputs`, `adapter`, `location_id`, `request`, `start_by`, `deadline`, `provider_ids`, `observed`, `outcome_class`, `outcome`, `cancel_reason`, `ended_at`, `log_path`, `location`. |
| `LogRecord` | `sequence`, `run_id`, `step`, `event`, `detail`, `created_at`, `attempt_id`. |

### Compare saved steps

Import `compare_step` and `explain_step` from `mivern_forge.explanation`. Both return a frozen `StepExplanation` describing why a step ran or reused a cached result.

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

```python
compare_step(
    run: RunRecord,
    step: str,
    previous: RunRecord | None = None,
    *,
    events: Iterable[LogRecord] = (),
    part: int | None = None,
) -> StepExplanation
explain_step(
    workspace: Workspace,
    run_id: str,
    step: str,
    *,
    against: str | None = None,
    part: int | None = None,
) -> StepExplanation
```

| Function and parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `compare_step(run, step, previous, *, events, part)` | `RunRecord`, `str`, `RunRecord \| None`, `Iterable[LogRecord]`, `int \| None` | Required, Required, `None`, `()`, `None` | Compares `step` in `run` against `previous` using saved records and optional step `events` in sequence order. |
| `explain_step(workspace, run_id, step, *, against, part)` | `Workspace`, `str`, `str`, `str \| None`, `int \| None` | Required, Required, Required, `None`, `None` | Loads events from `workspace` and selects the comparison run with the same rules as [`forge explain`](https://docs.mivern.ai/forge/reference/cli/explain). |
| Returns | `StepExplanation` | | Frozen explanation with `changed_parts`, `reordered` (values with the same entries in a different order), `decision` (`"ran"`, `"reused"`, `"carried"`, `"unknown"`), `reason`, `problems`, `warnings` and detail diffs. The `tracked_files` and `previous_tracked_files` mappings give saved paths and digests by step name. |

`part` is a position in the list of a step with `each`, starting at `0`. The explanation is then about that part, and its `part` field has `position`, `first`, `value` and `made_in`. `made_in` is the run that made the saved result. For a step whose parts were carried, `carried_parts` has `run_id`, `reason`, `taken` and `values`. It is `None` if no part took a carried result. `compare_step` reads no workspace, so its `made_in` is `None` for a reused saved result. For `compare_step`, pass the events of the part, whose name is `run.part(step, part).name`.

Both raise `ValueError` for unknown runs, unknown steps, a part that is not there or missing saved plan data.

### Release a saved result

Import `ReleaseBundle` from `mivern_forge`. `Workspace.release` builds a checked release bundle from a successful run, while `open_release` and `releases` verify and read saved bundles.

```python
from mivern_forge import Workspace

workspace = Workspace(".forge")
release = workspace.release(
    "training", model="fit", evaluation="evaluate", card="card.md"
)
print(release.id)
```

```python
Workspace.release(
    run_id: str,
    *,
    card: str | Path,
    model: str | None = None,
    dataset: str | None = None,
    evaluation: str | None = None,
    include: Sequence[str] = (),
    card_only: bool = False,
    profile: str | Path | None = None,
    allow_modal: bool = False,
    allow_vast: bool = False,
) -> ReleaseBundle
Workspace.open_release(release_id: str) -> ReleaseBundle
Workspace.releases(
    *,
    on_damage: Callable[[ValueError], None] | None = None,
) -> tuple[ReleaseBundle, ...]
```

| Parameter or return | Type | Default | Meaning |
| --- | --- | --- | --- |
| `run_id` | `str` | Required | ID of a run that succeeded. The outputs to release must still verify. |
| `card` | `str \| Path` | Required | Path to the Markdown card file. |
| `model` | `str \| None` | `None` | Model step name. Supply exactly one of `model` and `dataset`. |
| `dataset` | `str \| None` | `None` | Dataset step name. Supply exactly one of `model` and `dataset`. |
| `evaluation` | `str \| None` | `None` | Optional evaluation step name to attach to the bundle. Needs `model`. |
| `include` | `Sequence[str]` | `()` | Repository-relative glob patterns selecting files to include. Mutually exclusive with `card_only=True`. |
| `card_only` | `bool` | `False` | Releases only the card with an empty payload selection. |
| `profile` | `str \| Path \| None` | `None` | Path of the profile that names the storage of a remote artifact. |
| `allow_modal`, `allow_vast` | `bool` | `False` | Pass `allow_modal=True` with a Modal profile, or `allow_vast=True` with a Vast.ai profile, to download the artifact from the Volume or the R2 bucket. |
| `release_id` | `str` | Required | Full release digest or unambiguous prefix for `open_release`. |
| `on_damage` | `Callable[[ValueError], None] \| None` | `None` | Optional error callback for `releases`; when `None`, damaged bundles raise `ValueError`. |
| Returns | `ReleaseBundle` or `tuple[ReleaseBundle, ...]` | | `ReleaseBundle` exposes `id` (full SHA-256 digest), `body`, `sha256`, `readme_sha256` and `created_at`. `body` records source, selection, files, lineage, evaluation and findings. |

Raises `ValueError` for invalid step selections, non-succeeded runs, unreadable or invalid cards, corrupt artifacts, oversized folders, ambiguous prefixes or a profile without the option for its provider. Raises `RuntimeError` if a download needs the `modal` or `vast` extra, or the keys for Vast.ai and R2, and they are missing. See [`forge release`](https://docs.mivern.ai/forge/reference/cli/release).

### Publish a release

Import `PublishPreview` and `PublishReceipt` from `mivern_forge`. Import `PublishRecord` and `PublishOverride` from `mivern_forge.publishing`. Requires the `hub` extra.

```python
from mivern_forge import Workspace

workspace = Workspace(".forge")
[release, *_] = workspace.releases()
preview = workspace.preview_publish(release.id, to="acme/support")
print(preview.deleted, preview.findings)

receipt = workspace.publish(preview)
print(receipt.revision)
```

```python
Workspace.override_finding(
    release_id: str,
    finding_id: str,
    *,
    to: str,
    reason: str,
    public: bool = False,
) -> PublishOverride
Workspace.preview_publish(
    release_id: str,
    *,
    to: str,
    public: bool = False,
) -> PublishPreview
Workspace.publish(preview: PublishPreview) -> PublishReceipt
Workspace.publishes(release_id: str | None = None) -> tuple[PublishRecord, ...]
```

| Method and parameters | Type | Default | Return and meaning |
| --- | --- | --- | --- |
| `override_finding(release_id, finding_id, *, to, reason, public)` | `str`, `str`, `str`, `str`, `bool` | Required except `public=False` | Returns `PublishOverride`. Records an exception for one finding scoped to repository `to` and its current visibility. |
| `preview_publish(release_id, *, to, public)` | `str`, `str`, `bool` | Required, Required, `False` | Returns `PublishPreview` without modifying the Hub. Set `public=True` for an existing public repository. |
| `publish(preview)` | `PublishPreview` | Required | Returns `PublishReceipt`. Uploads exactly what `preview` shows without prompting again. |
| `publishes(release_id)` | `str \| None` | `None` | Returns `tuple[PublishRecord, ...]`, oldest first. Pass a full release ID to filter to one release. |

`preview_publish` returns the findings that block a publish in `preview.findings`. Check them before you call `publish`, which raises `ValueError` if one is left. Both raise `ValueError` for a missing `hub` extra, public-repository mismatches, over 100 changed files, Hub errors or any change between preview and publish. After an interruption, pass the same preview to `publish` again. Forge then checks what reached the Hub and finishes the upload. In a new process, call `preview_publish` again and read `preview.notices`. They say whether the publish goes on or is already on `main`.

| Type | Public fields and properties |
| --- | --- |
| `PublishPreview` | `release_id`, `readme_sha256`, `selection`, `repo_type`, `endpoint`, `repo_id`, `url`, `new`, `visibility`, `base_revision`, `added`, `replaced`, `deleted`, `unchanged`, `upload_bytes`, `findings` (remaining blockers only), `overrides`, `notices`, plus properties `code` and `changes`. |
| `PublishReceipt` | `api_version`, `publish_id`, `release_id`, `endpoint`, `repo_type`, `repo_id`, `visibility`, `previous_revision`, `staging_revision`, `revision` (pin this commit to fetch again), `files`, `deleted`, `overrides`, `started_at`, `finished_at`. |
| `PublishRecord` | `publish_id`, `release_id`, `endpoint`, `repo_type`, `repo_id`, `visibility`, `status`, `code`, `staging_branch`, `revision`, `receipt`, `error`, `created_at`, `updated_at`. |
| `PublishOverride` | `finding_id`, `rule`, `message`, `reason`. |

File names in `added`, `replaced`, `deleted` and `files` are unredacted raw paths (unlike CLI output). See [`forge publish`](https://docs.mivern.ai/forge/reference/cli/publish).

### Delete files that nothing needs

Import `PrunePreview` and `PruneReport` from `mivern_forge`. Import `PruneItem` and `KeptFiles` from `mivern_forge.pruning`. Import `PruneInterrupted` from `mivern_forge.pruning_delete`.

```python
from mivern_forge import Workspace

workspace = Workspace(".forge")
preview = workspace.preview_prune()
for item in preview.items:
    print(item.run_id, item.step, item.path, item.size_bytes)

report = workspace.prune(preview)
print(report.size_bytes, report.failed)
```

```python
Workspace.preview_prune(
    runs: Sequence[str] = (),
    *,
    profile: str | Path | None = None,
    allow_modal: bool = False,
    allow_vast: bool = False,
) -> PrunePreview
Workspace.prune(preview: PrunePreview) -> PruneReport
```

| Method and parameters | Type | Default | Return and meaning |
| --- | --- | --- | --- |
| `preview_prune(runs, *, profile, allow_modal, allow_vast)` | `Sequence[str]`, `str \| Path \| None`, `bool`, `bool` | `()`, `None`, `False`, `False` | Returns `PrunePreview` of removable work directories, unneeded checkpoints and temporary files. Empty `runs` covers all runs. Pass `profile` with `allow_modal=True` to include a Modal Volume, or with `allow_vast=True` to include an R2 bucket. |
| `prune(preview)` | `PrunePreview` | Required | Returns `PruneReport`. Deletes exactly what `preview` lists without prompting again. |

Raises `ValueError` if the profile and the option for its provider are not paired, if an unknown run ID is given or if the removable list changed since the preview. If Forge cannot open the storage of the profile, for example because an extra or a key is missing, `preview_prune` keeps the files there and gives the reason in `kept`. Ctrl-C during deletion raises `PruneInterrupted` (a `KeyboardInterrupt` subclass with `report: PruneReport` holding work completed so far).

| Type | Public fields and properties |
| --- | --- |
| `PrunePreview` | `runs`, `storage` (the provider and the fields of the storage that the profile names), `volume`, `environment`, `items`, `kept`, `remote_runs`, `unseen` (the `location` and `runs` of each storage that Forge did not look at), plus properties `code` and `size_bytes`. |
| `PruneItem` | `run_id`, `step`, `attempt_id`, `kind` (`"work"`, `"checkpoints"` or `"temporary"`), `root`, `location`, `path`, `files`, `size_bytes`, `single_file` (`True` if `path` is a file and not a folder). |
| `KeptFiles` | Same fields as `PruneItem` without `single_file`, plus `reason`. When files were not inspected, `path`, `files` and `size_bytes` are `None`. |
| `PruneReport` | `deleted` (`tuple[PruneItem, ...]`), `failed` (tuple of records with `item` and `reason`), plus property `size_bytes`. |

## Evaluation results

Import `Evaluation`, `Metric`, `Score`, `RunComparison`, `StepComparison` and `ScoreComparison` from `mivern_forge`. Return `Evaluation` as the whole return annotation of an evaluation step, and compare two saved runs with `Workspace.compare`.

```python
from mivern_forge import Evaluation, Metric, Score, Workspace


def evaluate_model(benchmark: list[str]) -> Evaluation:
    mrr = Metric("mrr", "1", higher_is_better=True)
    return Evaluation(
        benchmark="benchmark",
        settings={"k": 10},
        scores=[Score(mrr, 0.84, evaluated=len(benchmark), expected=len(benchmark))],
    )


comparison = Workspace(".forge").compare("baseline", "candidate")
```

The benchmark must be the output of another step, not a literal list. Forge then records which benchmark the scores belong to:

```python
evaluation = Step("evaluate", evaluate_model, inputs={"benchmark": benchmark_step.output})
```

```python
Metric(name: str, version: str, higher_is_better: bool) -> Metric
Score(
    metric: Metric,
    value: float | None,
    *,
    evaluated: int,
    expected: int,
    scope: str = "all",
    reason: str | None = None,
) -> Score
Evaluation(
    benchmark: str,
    settings: Mapping[str, JsonValue],
    scores: Sequence[Score],
) -> Evaluation
Workspace.compare(
    run_a: str,
    run_b: str,
    *,
    step: str | None = None,
    profile: str | Path | None = None,
    allow_modal: bool = False,
    allow_vast: bool = False,
) -> RunComparison
```

| Type or method | Parameters or fields | Default | Meaning and constraints |
| --- | --- | --- | --- |
| `Metric` | `name: str`, `version: str`, `higher_is_better: bool` | All required | Nonblank name and version. Bump `version` when the metric definition changes. |
| `Score` | `metric: Metric`, `value: float \| None`, `evaluated: int`, `expected: int`, `scope: str`, `reason: str \| None` | `scope="all"`, `reason=None` | `value` must be finite or `None`. `evaluated <= expected`, `value` requires `evaluated >= 1`, and partial or unmeasured scores require a nonblank `reason`. |
| `Evaluation` | `benchmark: str`, `settings: Mapping[str, JsonValue]`, `scores: Sequence[Score]` | All required | `benchmark` names an artifact input of the step. `settings` is a JSON object where numeric types matter (`1` differs from `1.0`). `scores` must be nonempty with unique `(metric.name, scope)` pairs and one definition per metric name. |
| `Workspace.compare` | `run_a: str`, `run_b: str`, `step: str \| None`, `profile: str \| Path \| None`, `allow_modal: bool`, `allow_vast: bool` | `step=None`, `profile=None`, `allow_modal=False`, `allow_vast=False` | Returns `RunComparison` after verifying saved evaluation artifacts. Pass `profile` with `allow_modal=True` or `allow_vast=True` to read evaluations from a Modal Volume or an R2 bucket. |
| `RunComparison` | `run_a: str`, `run_b: str`, `steps: tuple[StepComparison, ...]`, `tracked_files: tuple[TrackedFileChange, ...]` | | One score comparison for each evaluation step that is in at least one of the runs. Each tracked-file change names the step and gives `before` and `after` records with the saved `path` and `sha256`, when available. |
| `StepComparison` | `step: str`, `code_sha256_a: str \| None`, `code_sha256_b: str \| None`, `code_changed: bool`, `scores: tuple[ScoreComparison, ...]` | | Per-step score comparisons and evaluation code comparison. |
| `ScoreComparison` | `metric: str`, `scope: str`, `a: Score \| None`, `b: Score \| None`, `difference: float \| None`, `better: Literal["a", "b", "tie"] \| None`, `reasons: tuple[str, ...]` | | `difference` is `B - A`, or `None` when unrankable or out of float range. |

Invalid `Metric`, `Score` or `Evaluation` fields raise Pydantic `ValidationError` (a `ValueError`). `Workspace.compare` raises `ValueError` for unknown runs, unknown steps, corrupt evaluation artifacts or a profile without the option for its provider. It raises `RuntimeError` if a download needs the `modal` or `vast` extra, or the keys for Vast.ai and R2, and they are missing. See [Compare and rank runs](https://docs.mivern.ai/forge/guides/compare-runs) for ranking rules.

### Rank saved evaluations

Import `RunRanking`, `RankedEntry` and `RankingCarry` from `mivern_forge`. These records are frozen. Call `Workspace.rank` with one saved run ID to rank the parts of an evaluation step with `each`, or with several IDs to rank runs against the first one.

```python
Workspace.rank(
    *run_ids: str,
    step: str | None = None,
    metric: str | None = None,
    scope: str | None = None,
    profile: str | Path | None = None,
    allow_modal: bool = False,
    allow_vast: bool = False,
) -> RunRanking
```

If you omit `step`, Forge selects the only evaluation step of the baseline run, or looks across the supplied runs when the baseline has none. With one run ID, Forge looks for an evaluation step with `each` and uses the first part with a measured, full-coverage score as the reference. Pass `step` when several steps match.

Pass `metric` or `scope` to select a score. If you omit either and several names match, `notices` lists the choices and `entries` keeps input order. Forge applies the same compatibility checks as `Workspace.compare`. Missing evaluations, incompatible scores, and failed parts receive a reason and `rank=None`, and an unreadable or unverified evaluation sets `read_failed=True`.

`Workspace.rank` raises `ValueError` for an unknown run ID, an invalid step or profile selection, or a metric or scope that matches no verified score. If an evaluation read failed and the metric or scope matches no verified score, `Workspace.rank` returns the record with the read failure and the selection notice instead of raising.

| Type | Public fields |
| --- | --- |
| `RunRanking` | `run_ids` in the order supplied, `step`, `metric`, `scope`, `reference_part` (zero-based position, or `None`), `entries` (tuple of `RankedEntry`), `notices` (tuple of strings), `carried` (tuple of `RankingCarry`). |
| `RankedEntry` | `run_id`, `part` (zero-based position, or `None` for a run), `rank` (starts at 1, `None` if unranked), `inputs` (differing step inputs keyed by `step.input`), `scores` (tuple of verified `Score` records), `reasons` (tuple of strings), `read_failed`, `code_sha256`, `code_changed` (relative to the reference), `tracked_files` (saved paths and digests keyed by step input name). |
| `RankingCarry` | `run_id`, `step`, `source_run_id`, `source_step`, `parts` and `values`. For a step with `each`, `parts` of its `values` took a saved result. Both are `None` for other steps, and JSON omits them. |

From the example folder in [Compare and rank runs](https://docs.mivern.ai/forge/guides/compare-runs#rank-a-sweep), run:

```bash
python compare.py sweep 6 5 4 7
```

```python
from mivern_forge import Workspace

ranking = Workspace(".forge").rank("sweep", metric="accuracy")
print([(row.rank, row.inputs["evaluate.threshold"]) for row in ranking.entries])
```

```text
[(1, 5), (2, 6), (2, 4), (4, 7)]
```
