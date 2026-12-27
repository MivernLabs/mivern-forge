"""Select and open accepted outputs through the workspace catalog and artifact store."""

from __future__ import annotations

from dataclasses import dataclass, replace
from pathlib import Path

from mivern_forge.compute.copies import copy_ref, holds_copy
from mivern_forge.compute.profile import ComputeProfile
from mivern_forge.compute.saved_artifacts import copy_saved_output, saved_receipt
from mivern_forge.compute.targets import Targets
from mivern_forge.pipeline.artifacts import ArtifactManifest, ArtifactRef, ContractRegistry
from mivern_forge.pipeline.authoring import ArtifactValue, PartsValue
from mivern_forge.pipeline.parts import owning_step, part_position, refuse_part_name
from mivern_forge.pipeline.state import StateStore
from mivern_forge.pipeline.storage import FileArtifactStore
from mivern_forge.pipeline.values import PARTS_PORT, PORTS, register_value_contracts
from mivern_forge.workspace import ResultRecord, RunRecord, StepRecord, allowed_profile


@dataclass(frozen=True)
class _SavedOutput:
    result: ResultRecord
    name: str
    label: str
    parts: tuple[_SavedOutput, ...] | None = None

    @property
    def ref(self) -> ArtifactRef:
        return self.result.outputs[self.name]


def _select_result(
    run: RunRecord,
    step: str,
    *,
    output: str | None,
    part: int | None,
) -> _SavedOutput:
    """Choose outputs from one run snapshot before opening any artifact files."""

    refuse_part_name(step)

    def select(record: StepRecord, position: int | None) -> _SavedOutput:
        name = f"step {owning_step(record.name)!r}"
        if position is not None:
            name = f"part {position} of {name}"
        label = f"{name} in run {run.run_id!r}"
        return _select_output(record, label=label, output=output)

    record = run.known_step(step) if part is None else run.part(step, part)
    selected = select(record, part)
    if record.parts is None:
        return selected
    by_name = {
        name: select(item, part_position(name)) for name, item in record.parts.records.items()
    }
    return replace(
        selected, parts=tuple(by_name[item.name] for item in record.parts.at_positions())
    )


def _select_output(record: StepRecord, *, label: str, output: str | None) -> _SavedOutput:
    result = record.result
    if result is not None and result.invalid_at is not None:
        raise ValueError(f"The result of {label} is invalid ({result.invalid_reason})")
    if result is None or not result.outputs:
        raise ValueError(f"The {label} has no result ({record.status})")
    if output is None:
        if len(result.outputs) > 1:
            names = ", ".join(sorted(result.outputs))
            raise ValueError(
                f"The result of {label} has several outputs ({names}). Choose one with output. "
                "On the command line, add --output NAME"
            )
        output = next(iter(result.outputs))
    if output not in result.outputs:
        names = ", ".join(sorted(result.outputs))
        raise ValueError(f"The result of {label} has no output {output!r}. Choose from: {names}")

    return _SavedOutput(result, output, label)


def _open_result(
    state: StateStore,
    selected: _SavedOutput,
    *,
    profile: str | Path | None,
    allow_modal: bool,
    allow_vast: bool,
) -> ArtifactValue:
    loaded = allowed_profile(
        profile,
        "Reading a result",
        allow_modal=allow_modal,
        allow_vast=allow_vast,
    )
    targets = Targets()

    def open_output(output: _SavedOutput) -> ArtifactValue:
        return _open_output(state, output, profile=loaded, targets=targets)

    value = open_output(selected)
    if selected.parts is None:
        return value
    unique = {part.label: part for part in selected.parts}
    opened = {label: open_output(part) for label, part in unique.items()}
    return PartsValue(
        value.ref, value.store, value.fetch, tuple(opened[part.label] for part in selected.parts)
    )


def _open_output(
    state: StateStore,
    selected: _SavedOutput,
    *,
    profile: ComputeProfile | None,
    targets: Targets,
) -> ArtifactValue:
    label = f"result of {selected.label}"
    result, ref = selected.result, selected.ref
    contracts = ContractRegistry()
    register_value_contracts(contracts)
    if ref.contract not in {port.contract for port in (*PORTS.values(), PARTS_PORT)}:
        contracts.register(ref.contract, _opaque_payload)
    store = FileArtifactStore(state.workspace / (result.store or "artifacts"), contracts)
    if result.location is not None:
        if holds_copy(store.root, ref):
            ref = copy_ref(ref)
        else:
            ref = copy_saved_output(
                store,
                result,
                saved_receipt(state, result, label=label),
                selected.name,
                label=label,
                profile=profile,
                targets=targets,
            )

    _, manifest = store.verify(ref)
    if manifest.producer.task_key != result.task_key:
        raise ValueError(f"The {label} has another producer")
    return ArtifactValue(ref, store)


def _opaque_payload(_root: Path, _manifest: ArtifactManifest) -> None:
    """The store checks the digests. Forge cannot validate an application contract."""
