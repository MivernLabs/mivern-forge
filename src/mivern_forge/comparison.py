"""Compare verified evaluations from two saved Forge runs."""

from __future__ import annotations

import json
import math
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, Literal

from pydantic import JsonValue

from mivern_forge.compute.copies import (
    answered,
    check_files,
    check_manifest,
    copy_ref,
    fetch_copy,
    holds_copy,
)
from mivern_forge.compute.profile import ModalProfile
from mivern_forge.compute.records import Receipt
from mivern_forge.compute.remote_follow import same_storage
from mivern_forge.compute.targets import Targets
from mivern_forge.evaluation import Score
from mivern_forge.pipeline.artifacts import ArtifactRef, ContractRegistry, Record, canonical_bytes
from mivern_forge.pipeline.evaluation import (
    EVALUATION_PORT,
    StoredEvaluation,
    benchmark_fields,
    read_evaluation,
    validate_evaluation,
)
from mivern_forge.pipeline.state import Location, StateStore
from mivern_forge.pipeline.storage import FileArtifactStore

if TYPE_CHECKING:
    from mivern_forge.workspace import ResultRecord, RunRecord


class ScoreComparison(Record):
    metric: str
    scope: str
    a: Score | None
    b: Score | None
    difference: float | None
    better: Literal["a", "b", "tie"] | None
    reasons: tuple[str, ...]


class StepComparison(Record):
    step: str
    code_sha256_a: str | None
    code_sha256_b: str | None
    code_changed: bool
    scores: tuple[ScoreComparison, ...]


class RunComparison(Record):
    run_a: str
    run_b: str
    steps: tuple[StepComparison, ...]


@dataclass(frozen=True)
class _Saved:
    stored: StoredEvaluation
    code_sha256: str
    fields: JsonValue


def _no_check() -> None:
    pass


def _remote_copy(
    store: FileArtifactStore,
    result: ResultRecord,
    receipt: Receipt,
    output: str,
    *,
    label: str,
    profile: ModalProfile | None,
    targets: Targets,
) -> ArtifactRef:
    assert result.location is not None
    if profile is None:
        raise ValueError(
            f"The evaluation of {label} is on Modal. Reading it needs a profile and allow_modal. "
            "On the command line, add --profile FILE --allow-modal"
        )
    kind = result.location.get("kind")
    fields = {name: value for name, value in result.location.items() if name != "kind"}
    if not isinstance(kind, str) or (fields.get("volume"), fields.get("environment")) != (
        profile.volume,
        profile.environment,
    ):
        raise ValueError(
            f"The evaluation of {label} is on the Volume {fields.get('volume')!r} in "
            f"{_environment(fields.get('environment'))}, and the profile names the Volume "
            f"{profile.volume!r} in {_environment(profile.environment)}. One profile must match "
            "the evaluations of both runs"
        )
    ref, saved = result.outputs[output], receipt.outputs.get(output)
    if saved is None or saved.ref != ref or receipt.result_key != result.task_key:
        raise ValueError(f"The evaluation of {label} does not match its saved receipt")
    target = targets.open(profile)
    location = Location(kind, json.dumps(fields, sort_keys=True))
    if not answered(lambda: same_storage(target, location), _no_check):
        raise ValueError(
            f"The Volume {profile.volume!r} with the evaluation of {label} was deleted or created "
            "again"
        )
    check_files(target.files, ref, saved.manifest, _no_check)
    check_manifest(target.files, ref, saved.manifest, _no_check)
    return fetch_copy(target.files, store.root, ref, saved.manifest, _no_check)


def _environment(name: object) -> str:
    return "the default environment" if name is None else f"the environment {name!r}"


def _read_run(
    run: RunRecord,
    step: str | None,
    workspace: Path,
    *,
    profile: ModalProfile | None,
    targets: Targets,
    contracts: ContractRegistry,
) -> dict[str, _Saved]:
    found: dict[str, _Saved] = {}
    for name, record in run.steps.items():
        result = record.result
        if result is None or (step is not None and step != name):
            continue
        outputs = [
            (output, ref)
            for output, ref in result.outputs.items()
            if ref.contract == EVALUATION_PORT.contract
        ]
        if not outputs:
            continue
        label = f"step {name!r} in run {run.run_id!r}"
        if len(outputs) != 1:
            raise ValueError(f"The result of {label} has multiple evaluation outputs")
        if result.invalid_at is not None:
            raise ValueError(f"The evaluation of {label} is invalid: {result.invalid_reason}")

        output, ref = outputs[0]
        local = workspace / (result.store or "artifacts")
        copied = result.location is not None and holds_copy(local, ref)
        if result.location is None or copied:
            store = FileArtifactStore(local, contracts)
            root, manifest = store.read(copy_ref(ref) if copied else ref)
            evaluation = read_evaluation(root)
        else:
            with TemporaryDirectory(prefix="forge-compare-") as folder:
                store = FileArtifactStore(folder, contracts)
                assert result.result_id is not None
                # A reused result has no receipt of its own.
                receipt = StateStore(workspace).receipt(result.result_id)
                copy = _remote_copy(
                    store,
                    result,
                    Receipt.model_validate_json(receipt),
                    output,
                    label=label,
                    profile=profile,
                    targets=targets,
                )
                root, manifest = store.read(copy)
                evaluation = read_evaluation(root)
        if manifest.producer.task_key != result.task_key:
            raise ValueError(f"The evaluation of {label} has another producer")
        fields = benchmark_fields(evaluation.evaluation.benchmark, manifest)
        found[name] = _Saved(evaluation, manifest.producer.code_sha256, fields)
    if not found:
        selection = "" if step is None else f" for step {step!r}"
        raise ValueError(f"Run {run.run_id!r} has no evaluation{selection}")
    return found


def _compare_score(
    key: tuple[str, str],
    a: Score | None,
    b: Score | None,
    shared_reasons: tuple[str, ...],
) -> ScoreComparison:
    reasons = list(shared_reasons)
    difference: float | None = None
    better: Literal["a", "b", "tie"] | None = None
    if a is None or b is None:
        reasons.append(f"Score missing in run {'A' if a is None else 'B'}")
    else:
        if a.metric != b.metric:
            reasons.append("Metric definitions differ")
        if (a.evaluated, a.expected) != (b.evaluated, b.expected):
            reasons.append(
                f"Coverage counts differ (A {a.evaluated}/{a.expected}, B {b.evaluated}/{b.expected})"
            )
        elif a.evaluated < a.expected:
            reasons.append(
                f"Coverage is partial ({a.evaluated}/{a.expected}) and the evaluated items may differ"
            )
        if a.value is None:
            reasons.append(f"Score unmeasured in run A: {a.reason}")
        if b.value is None:
            reasons.append(f"Score unmeasured in run B: {b.reason}")
        if not reasons and a.value is not None and b.value is not None:
            delta = b.value - a.value
            # Two finite values can lie further apart than a float can hold.
            difference = delta if math.isfinite(delta) else None
            if a.value == b.value:
                better = "tie"
            else:
                better = "b" if (b.value > a.value) == a.metric.higher_is_better else "a"
    return ScoreComparison(
        metric=key[0],
        scope=key[1],
        a=a,
        b=b,
        difference=difference,
        better=better,
        reasons=tuple(reasons),
    )


def _changed_settings(a: Mapping[str, JsonValue], b: Mapping[str, JsonValue]) -> list[str]:
    return [
        name
        for name in sorted(a.keys() | b.keys())
        if name not in a or name not in b or canonical_bytes(a[name]) != canonical_bytes(b[name])
    ]


def _scores(saved: _Saved | None) -> dict[tuple[str, str], Score]:
    if saved is None:
        return {}
    return {(score.metric.name, score.scope): score for score in saved.stored.evaluation.scores}


def _compare_step(name: str, a: _Saved | None, b: _Saved | None) -> StepComparison:
    reasons = []
    if a is not None and b is not None:
        if a.stored.benchmark_sha256 != b.stored.benchmark_sha256:
            reasons.append("Benchmark content differs")
        if a.fields != b.fields:
            reasons.append("Benchmark fields differ")
        settings_a, settings_b = a.stored.evaluation.settings, b.stored.evaluation.settings
        if changed := _changed_settings(settings_a, settings_b):
            reasons.append(f"Protocol settings differ: {', '.join(changed)}")
    scores_a, scores_b = _scores(a), _scores(b)
    return StepComparison(
        step=name,
        code_sha256_a=None if a is None else a.code_sha256,
        code_sha256_b=None if b is None else b.code_sha256,
        code_changed=a is not None and b is not None and a.code_sha256 != b.code_sha256,
        scores=tuple(
            _compare_score(key, scores_a.get(key), scores_b.get(key), tuple(reasons))
            for key in sorted(scores_a.keys() | scores_b.keys())
        ),
    )


def compare_runs(
    workspace: Path, a: RunRecord, b: RunRecord, *, step: str | None, profile: ModalProfile | None
) -> RunComparison:
    contracts = ContractRegistry()
    contracts.register(EVALUATION_PORT.contract, validate_evaluation)
    targets = Targets()
    scores_a = _read_run(a, step, workspace, profile=profile, targets=targets, contracts=contracts)
    scores_b = _read_run(b, step, workspace, profile=profile, targets=targets, contracts=contracts)
    return RunComparison(
        run_a=a.run_id,
        run_b=b.run_id,
        steps=tuple(
            _compare_step(name, scores_a.get(name), scores_b.get(name))
            for name in sorted(scores_a.keys() | scores_b.keys())
        ),
    )
