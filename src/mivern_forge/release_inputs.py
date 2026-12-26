"""Find release inputs through the attempts that produced accepted results."""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from pathlib import Path

from pydantic import JsonValue, TypeAdapter

from mivern_forge.adapters.hub import _pinned_revision
from mivern_forge.compute.copies import copy_ref, holds_copy
from mivern_forge.compute.profile import ModalProfile
from mivern_forge.compute.provider_rules import check_command_reads, require_location_rules
from mivern_forge.compute.records import Receipt
from mivern_forge.compute.saved_artifacts import copy_saved_output, saved_receipt_output
from mivern_forge.compute.targets import Targets
from mivern_forge.pipeline.artifacts import ArtifactManifest, ArtifactRef, ContractRegistry, Record
from mivern_forge.pipeline.provenance import GitDetails
from mivern_forge.pipeline.state import StateStore
from mivern_forge.pipeline.storage import FileArtifactStore
from mivern_forge.release_card import LocalSource, ReleaseSource, ReleaseType, read_hub_source
from mivern_forge.suggestions import UnknownStep
from mivern_forge.workspace import ResultRecord, RunRecord, _result

_JSON_OBJECT = TypeAdapter(dict[str, JsonValue])


class _AcceptedInput(Record):
    artifact: ArtifactRef
    location_id: int | None
    result_id: int | None


_INPUTS = TypeAdapter(dict[str, _AcceptedInput])


@dataclass(frozen=True)
class AcceptedOutput:
    result: ResultRecord
    name: str
    ref: ArtifactRef

    @property
    def label(self) -> str:
        return f"artifact of step {self.result.step!r} in run {self.result.run_id!r}"


@dataclass(frozen=True)
class _Origin:
    result: ResultRecord
    inputs: dict[str, _AcceptedInput] | None
    step: JsonValue
    git: GitDetails | None


def selected_output(
    run: RunRecord, step: str, *, kinds: frozenset[str], label: str
) -> AcceptedOutput:
    record = run.steps.get(step)
    if record is None:
        raise UnknownStep(f"Unknown step {step!r} in run {run.run_id!r}", step, run.steps)
    result = record.result
    if record.status != "succeeded" or result is None:
        raise ValueError(f"Step {step!r} in run {run.run_id!r} has no successful accepted result")
    matches = [(name, ref) for name, ref in result.outputs.items() if ref.kind in kinds]
    if len(matches) != 1:
        names = ", ".join(f"{name} ({ref.kind})" for name, ref in sorted(result.outputs.items()))
        raise ValueError(
            f"Step {step!r} must have exactly one {label} output. "
            f"It has {names or 'no outputs'}. Choose a step with one {label} output"
        )
    name, ref = matches[0]
    return AcceptedOutput(result, name, ref)


def _git(details: JsonValue) -> GitDetails | None:
    if isinstance(details, dict) and (git := details.get("git")) is not None:
        return GitDetails.model_validate(git)
    return None


def _origin(db: sqlite3.Connection, result_id: int) -> _Origin:
    row = db.execute(
        """
        SELECT result.*, locations.kind, locations.identity_json, attempts.inputs_json,
               runs.plan_json, run_details.details_json
        FROM results AS accepted
        JOIN results AS result ON result.result_id = COALESCE(accepted.origin_id, accepted.result_id)
        JOIN locations ON locations.location_id = result.location_id
        JOIN runs ON runs.run_id = result.run_id
        LEFT JOIN attempts ON attempts.attempt_id = result.attempt_id
        LEFT JOIN run_details ON run_details.run_id = result.run_id
        WHERE accepted.result_id = ?
        """,
        (result_id,),
    ).fetchone()
    if row is None:
        raise ValueError(f"Release input result {result_id} is missing")
    result = _result(row)
    plan = _JSON_OBJECT.validate_json(row["plan_json"])
    steps = plan.get("steps")
    step = steps.get(row["step"]) if isinstance(steps, dict) else None
    details = _JSON_OBJECT.validate_json(row["details_json"]) if row["details_json"] else None
    inputs = _INPUTS.validate_json(row["inputs_json"]) if row["inputs_json"] is not None else None
    return _Origin(result, inputs, step, _git(details))


def _receipt(state: StateStore, output: AcceptedOutput) -> Receipt:
    if output.result.result_id is None:
        raise ValueError(f"Missing remote result ID for {output.label}")
    return Receipt.model_validate_json(state.receipt(output.result.result_id))


def _check_producer(output: AcceptedOutput, manifest: ArtifactManifest) -> None:
    if manifest.producer.task_key != output.result.task_key:
        raise ValueError(f"The {output.label} has another producer")


def _store(state: StateStore, output: AcceptedOutput) -> FileArtifactStore:
    return FileArtifactStore(
        state.workspace / (output.result.store or "artifacts"), ContractRegistry()
    )


def verify_output(
    state: StateStore,
    output: AcceptedOutput,
    *,
    profile: ModalProfile | None = None,
    targets: Targets | None = None,
) -> tuple[Path, ArtifactManifest]:
    store = _store(state, output)
    ref = output.ref
    if output.result.location is not None:
        if targets is None:
            ref = copy_ref(ref)
        elif holds_copy(store.root, ref):
            ref = copy_ref(ref)
        else:
            provider = require_location_rules(output.result.location.get("kind")).provider
            check_command_reads(provider, "release")
            if profile is None:
                raise ValueError(
                    f"Reading the {output.label} on {provider.label} needs a profile and "
                    f"{provider.approval_parameter}. "
                    f"On the command line, add --profile FILE {provider.approval_flag}"
                )
            ref = copy_saved_output(
                store,
                output.result,
                _receipt(state, output),
                output.name,
                label=output.label,
                profile=profile,
                targets=targets,
            )
    path, manifest = store.verify(ref)
    _check_producer(output, manifest)
    return path, manifest


def _manifest(state: StateStore, output: AcceptedOutput) -> ArtifactManifest:
    if output.result.location is None:
        manifest = _store(state, output).read_manifest(output.ref)
    else:
        saved = saved_receipt_output(
            output.result, _receipt(state, output), output.name, label=output.label
        )
        manifest = saved.manifest
    _check_producer(output, manifest)
    return manifest


def _hub_input(step: JsonValue) -> tuple[ReleaseType, str, str] | None:
    match step:
        case {
            "params": {
                "callable": {
                    "origin": "mivern_forge.adapters.hub",
                    "function": "HubAdapter.fetch_model" | "HubAdapter.fetch_dataset" as method,
                },
                "binding": {"repo_id": str(repo_id), "revision": revision},
            }
        }:
            return (
                "model" if method == "HubAdapter.fetch_model" else "dataset",
                repo_id,
                _pinned_revision(revision),
            )
    return None


def _lineage(
    db: sqlite3.Connection, state: StateStore, selected: AcceptedOutput, manifest: ArtifactManifest
) -> tuple[set[tuple[ReleaseType, str, str]], dict[str, LocalSource], GitDetails | None]:
    hub: set[tuple[ReleaseType, str, str]] = set()
    local: dict[str, LocalSource] = {}
    seen: set[tuple[int, str]] = set()
    pending: list[tuple[AcceptedOutput, ArtifactManifest | None]] = [(selected, manifest)]
    git = None
    while pending:
        output, saved = pending.pop()
        if output.result.result_id is None:
            assert saved is not None
            local.update(
                (item.artifact_id, LocalSource(artifact_id=item.artifact_id))
                for item in saved.lineage
            )
            continue
        origin = _origin(db, output.result.result_id)
        assert origin.result.result_id is not None
        key = (origin.result.result_id, output.ref.artifact_id)
        if key in seen:
            continue
        seen.add(key)
        if output is selected:
            git = origin.git
        if origin.result.outputs.get(output.name) != output.ref:
            raise ValueError(f"The {output.label} differs from the result that made it")

        source = _hub_input(origin.step)
        if source is not None:
            hub.add(source)
        inputs: tuple[_AcceptedInput, ...]
        if origin.inputs is None:
            # Older attempts need the manifest to tell which artifacts they used.
            if saved is None:
                try:
                    saved = _manifest(state, output)
                except (OSError, ValueError) as error:
                    raise ValueError(
                        f"Cannot read the manifest for the {output.label}. {error}"
                    ) from error
            for identity in saved.lineage:
                local.setdefault(
                    identity.artifact_id, LocalSource(artifact_id=identity.artifact_id)
                )
            has_inputs = bool(saved.lineage)
            inputs = ()
        else:
            inputs = tuple(item for _, item in sorted(origin.inputs.items()))
            has_inputs = bool(inputs)
            if (
                saved is not None
                and tuple(item.artifact.identity() for item in inputs) != saved.lineage
            ):
                raise ValueError(f"The {output.label} does not match its accepted input lineage")

        if output is not selected and source is None and not has_inputs:
            local[output.ref.artifact_id] = LocalSource(
                artifact_id=output.ref.artifact_id,
                run_id=origin.result.run_id,
                step=origin.result.step,
                output=output.name,
            )
        for item in inputs:
            if item.result_id is None:
                artifact_id = item.artifact.artifact_id
                local.setdefault(artifact_id, LocalSource(artifact_id=artifact_id))
                continue
            producer = _origin(db, item.result_id).result
            name = next(
                (name for name, ref in producer.outputs.items() if ref == item.artifact), None
            )
            if name is None:
                raise ValueError(
                    f"The {output.label} has an input with no matching accepted output"
                )
            pending.append((AcceptedOutput(producer, name, item.artifact), None))
    return hub, local, git


def release_lineage(
    state: StateStore,
    run: RunRecord,
    output: AcceptedOutput,
    manifest: ArtifactManifest,
) -> tuple[tuple[ReleaseSource, ...], GitDetails | None]:
    hub, local, git = state.read_snapshot(lambda db: _lineage(db, state, output, manifest))
    sources: list[ReleaseSource] = [
        read_hub_source(repo_type, repo, revision) for repo_type, repo, revision in sorted(hub)
    ]
    sources.extend(local[artifact_id] for artifact_id in sorted(local))
    if output.result.result_id is None:
        git = _git(run.details)
    return tuple(sources), git
