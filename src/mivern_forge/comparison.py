"""Compare verified evaluations from two saved Forge runs."""

from __future__ import annotations

import math
from collections import Counter
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, Literal

from pydantic import Field, JsonValue

from mivern_forge.compute.copies import copy_ref, holds_copy
from mivern_forge.compute.profile import ComputeProfile
from mivern_forge.compute.records import Receipt
from mivern_forge.compute.saved_artifacts import copy_saved_output
from mivern_forge.compute.targets import Targets
from mivern_forge.evaluation import Score
from mivern_forge.pipeline.artifacts import (
    ContractRegistry,
    Record,
    canonical_bytes,
    ordered_bytes,
)
from mivern_forge.pipeline.entry_order import keeps_order
from mivern_forge.pipeline.evaluation import (
    EVALUATION_PORT,
    StoredEvaluation,
    benchmark_fields,
    read_evaluation,
    validate_evaluation,
)
from mivern_forge.pipeline.parts import owning_step
from mivern_forge.pipeline.state import StateStore
from mivern_forge.pipeline.storage import FileArtifactStore
from mivern_forge.suggestions import UnknownStep
from mivern_forge.tracked_files import TrackedFileChange, changed_tracked_files, tracked_files

if TYPE_CHECKING:
    from mivern_forge.workspace import RunRecord, StepRecord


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


class CarriedInto(Record):
    """A step that got its result by a carry, and the run and step that made the result.

    For a step with ``each`` it is the run that the user named, and ``parts`` of its ``values`` took
    a result.
    """

    run: Literal["a", "b"]
    step: str
    run_id: str
    made_by_step: str
    parts: int | None = Field(default=None, exclude_if=lambda value: value is None)
    values: int | None = Field(default=None, exclude_if=lambda value: value is None)


class RunComparison(Record):
    run_a: str
    run_b: str
    steps: tuple[StepComparison, ...]
    # Every such step of the two runs, also one without an evaluation.
    carried: tuple[CarriedInto, ...] = Field(default=(), exclude_if=lambda value: not value)
    tracked_files: tuple[TrackedFileChange, ...] = Field(
        default=(), exclude_if=lambda value: not value
    )


@dataclass(frozen=True)
class _Saved:
    stored: StoredEvaluation
    code_sha256: str
    fields: JsonValue


def _with_parts(
    run: RunRecord, step: str | None = None, *, ordered: bool = True
) -> Iterator[tuple[str, StepRecord]]:
    """Name each step, and each part by its value. A part can have another position in each run.

    Without ``ordered``, a name has the entries of each dictionary in sorted order, as in every run
    of Forge 0.1. Parts that would then share a name match no part of such a run, because it does
    not say which of them it had.
    """
    for name, record in run.steps.items():
        if step is not None and step != name:
            continue
        yield name, record
        if record.parts is not None:
            values = {
                part.name: record.parts.value(part.name) for part in record.parts.records.values()
            }
            shared = Counter(map(canonical_bytes, values.values()))
            for part in record.parts.records.values():
                value, text = values[part.name], canonical_bytes(values[part.name])
                if ordered:
                    text = ordered_bytes(value)
                elif shared[text] > 1:
                    text = ordered_bytes(value) + b" in this order"
                yield f"{name} {text.decode()}", part


def _keeps_order(run: RunRecord) -> bool:
    """Say whether the run saved the order of dictionary entries in every list of ``each``."""
    return all(
        keeps_order(run.plan_entry(name) or {})
        for name, record in run.steps.items()
        if record.parts is not None
    )


def _read_step(
    workspace: Path,
    run_id: str,
    name: str,
    record: StepRecord,
    *,
    profile: ComputeProfile | None,
    targets: Targets,
    contracts: ContractRegistry,
    profile_advice: str,
) -> _Saved | None:
    result = record.result
    if result is None:
        return None
    outputs = [
        (output, ref)
        for output, ref in result.outputs.items()
        if ref.contract == EVALUATION_PORT.contract
    ]
    if not outputs:
        return None
    label = f"step {name!r} in run {run_id!r}"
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
            copy = copy_saved_output(
                store,
                result,
                Receipt.model_validate_json(receipt),
                output,
                label=f"evaluation of {label}",
                profile=profile,
                targets=targets,
                profile_advice=profile_advice,
            )
            root, manifest = store.read(copy)
            evaluation = read_evaluation(root)
    if manifest.producer.task_key != result.task_key:
        raise ValueError(f"The evaluation of {label} has another producer")
    fields = benchmark_fields(evaluation.evaluation.benchmark, manifest)
    return _Saved(evaluation, manifest.producer.code_sha256, fields)


def _read_run(
    run: RunRecord,
    step: str | None,
    workspace: Path,
    *,
    profile: ComputeProfile | None,
    targets: Targets,
    contracts: ContractRegistry,
    ordered: bool,
) -> dict[str, _Saved]:
    found: dict[str, _Saved] = {}
    for name, record in _with_parts(run, step, ordered=ordered):
        saved = _read_step(
            workspace,
            run.run_id,
            name,
            record,
            profile=profile,
            targets=targets,
            contracts=contracts,
            profile_advice=". One profile must match the evaluations of both runs",
        )
        if saved is not None:
            found[name] = saved
    if not found:
        selection = "" if step is None else f" for step {step!r}"
        message = f"Run {run.run_id!r} has no evaluation{selection}"
        if step is not None and step not in run.steps:
            evaluations = (
                owning_step(record.name)
                for _, record in _with_parts(run)
                if record.result is not None
                and any(
                    ref.contract == EVALUATION_PORT.contract
                    for ref in record.result.outputs.values()
                )
            )
            raise UnknownStep(message, step, evaluations)
        raise ValueError(message)
    return found


def _compare_score(
    key: tuple[str, str],
    a: Score | None,
    b: Score | None,
    shared_reasons: tuple[str, ...],
    *,
    labels: tuple[str, str] = ("run A", "run B"),
) -> ScoreComparison:
    reasons = list(shared_reasons)
    difference: float | None = None
    better: Literal["a", "b", "tie"] | None = None
    if a is None or b is None:
        reasons.append(f"Score missing in {labels[0] if a is None else labels[1]}")
    else:
        if a.metric != b.metric:
            reasons.append("Metric definitions differ")
        if (a.evaluated, a.expected) != (b.evaluated, b.expected):
            reasons.append(
                f"Coverage counts differ ({labels[0].removeprefix('run ')} "
                f"{a.evaluated}/{a.expected}, {labels[1].removeprefix('run ')} "
                f"{b.evaluated}/{b.expected})"
            )
        elif a.evaluated < a.expected:
            reasons.append(
                f"Coverage is partial ({a.evaluated}/{a.expected}) and the evaluated items may differ"
            )
        if a.value is None:
            reasons.append(f"Score unmeasured in {labels[0]}: {a.reason}")
        if b.value is None:
            reasons.append(f"Score unmeasured in {labels[1]}: {b.reason}")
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


def _shared_reasons(a: _Saved | None, b: _Saved | None) -> tuple[str, ...]:
    reasons = []
    if a is not None and b is not None:
        if a.stored.benchmark_sha256 != b.stored.benchmark_sha256:
            reasons.append("Benchmark content differs")
        if a.fields != b.fields:
            reasons.append("Benchmark fields differ")
        settings_a, settings_b = a.stored.evaluation.settings, b.stored.evaluation.settings
        if changed := _changed_settings(settings_a, settings_b):
            reasons.append(f"Protocol settings differ: {', '.join(changed)}")
    return tuple(reasons)


def _compare_step(name: str, a: _Saved | None, b: _Saved | None) -> StepComparison:
    reasons = _shared_reasons(a, b)
    scores_a, scores_b = _scores(a), _scores(b)
    return StepComparison(
        step=name,
        code_sha256_a=None if a is None else a.code_sha256,
        code_sha256_b=None if b is None else b.code_sha256,
        code_changed=a is not None and b is not None and a.code_sha256 != b.code_sha256,
        scores=tuple(
            _compare_score(key, scores_a.get(key), scores_b.get(key), reasons)
            for key in sorted(scores_a.keys() | scores_b.keys())
        ),
    )


@dataclass(frozen=True)
class _Carry:
    step: str
    run_id: str
    made_by_step: str
    parts: int | None = None
    values: int | None = None


def _carried_steps(run: RunRecord) -> Iterator[_Carry]:
    for step in run.steps_in_plan_order():
        if (carried := run.carried(step.name)) is not None:
            yield _Carry(step.name, carried.run_id, carried.step)
        elif (parts := run.carried_parts(step.name)) is not None and parts.taken:
            yield _Carry(step.name, parts.run_id, step.name, parts.taken, parts.values)


def _compare_carried(label: Literal["a", "b"], run: RunRecord) -> Iterator[CarriedInto]:
    for carry in _carried_steps(run):
        yield CarriedInto(
            run=label,
            step=carry.step,
            run_id=carry.run_id,
            made_by_step=carry.made_by_step,
            parts=carry.parts,
            values=carry.values,
        )


def _evaluation_contracts() -> ContractRegistry:
    contracts = ContractRegistry()
    contracts.register(EVALUATION_PORT.contract, validate_evaluation)
    return contracts


def compare_runs(
    workspace: Path, a: RunRecord, b: RunRecord, *, step: str | None, profile: ComputeProfile | None
) -> RunComparison:
    contracts = _evaluation_contracts()
    targets = Targets()
    ordered = _keeps_order(a) and _keeps_order(b)
    scores_a, scores_b = (
        _read_run(
            run,
            step,
            workspace,
            profile=profile,
            targets=targets,
            contracts=contracts,
            ordered=ordered,
        )
        for run in (a, b)
    )
    return RunComparison(
        run_a=a.run_id,
        run_b=b.run_id,
        steps=tuple(
            _compare_step(name, scores_a.get(name), scores_b.get(name))
            for name in sorted(scores_a.keys() | scores_b.keys())
        ),
        carried=(*_compare_carried("a", a), *_compare_carried("b", b)),
        tracked_files=changed_tracked_files(tracked_files(a, step), tracked_files(b, step)),
    )
