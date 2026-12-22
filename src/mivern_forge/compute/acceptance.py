"""Verify one receipt, then classify terminal evidence in contract order."""

from __future__ import annotations

import stat
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from mivern_forge.compute.records import (
    AttemptIdentity,
    ComputeRequest,
    Device,
    Outcome,
    OutcomeClass,
    Receipt,
    RecordRead,
    RetryClass,
    read_record,
)
from mivern_forge.pipeline.artifacts import Producer, digest
from mivern_forge.pipeline.operations import Port


@dataclass(frozen=True)
class ReceiptAcceptance:
    state: Literal["accepted", "not-written", "unknown", "receipt-invalid"]
    check: Literal[1, 2, 3, 4, 5, 6] | None = None
    receipt: Receipt | None = None
    reason: str | None = None


def _file_size_matches(path: Path, size: int) -> bool:
    """Expect a path below a resolved root, so that any symlink on it changes the path."""
    info = path.lstat()
    return stat.S_ISREG(info.st_mode) and info.st_size == size and path.resolve() == path


def accept_receipt(
    root: Path,
    attempt: AttemptIdentity,
    request: ComputeRequest,
    *,
    outputs: Mapping[str, Port],
    producer: Producer,
) -> ReceiptAcceptance:
    read = read_record(root / attempt.directory / "receipt.json", Receipt)
    if read.record is None:
        state: Literal["not-written", "unknown"] = (
            "not-written" if read.state == "not-written" else "unknown"
        )
        return ReceiptAcceptance(state, 1, reason=read.reason)
    return verify_receipt(root, attempt, request, read.record, outputs=outputs, producer=producer)


def verify_receipt(
    root: Path,
    attempt: AttemptIdentity,
    request: ComputeRequest,
    receipt: Receipt,
    *,
    outputs: Mapping[str, Port],
    producer: Producer,
) -> ReceiptAcceptance:
    identity = AttemptIdentity.model_validate(receipt.model_dump())
    if identity != attempt:
        return ReceiptAcceptance("receipt-invalid", 2, reason="Attempt identity differs")

    if receipt.outputs.keys() != outputs.keys():
        return ReceiptAcceptance("receipt-invalid", 3, reason="Declared outputs differ")
    for name, output in receipt.outputs.items():
        port = outputs[name]
        contract = (port.kind, port.contract)
        if (
            (output.ref.kind, output.ref.contract) != contract
            or (output.manifest.kind, output.manifest.contract) != contract
            or output.ref.path != f"{attempt.directory}/outputs/{name}"
        ):
            return ReceiptAcceptance("receipt-invalid", 3, reason=f"Output {name} differs")

    lineage = tuple(ref.identity() for _, ref in sorted(request.inputs.items()))
    for name, output in receipt.outputs.items():
        manifest = output.manifest
        if (
            digest(manifest.model_dump(mode="json")) != output.ref.artifact_id
            or manifest.producer != producer
            or manifest.producer.task_key != attempt.result_key
            or manifest.lineage != lineage
        ):
            return ReceiptAcceptance("receipt-invalid", 4, reason=f"Manifest for {name} differs")

    expected_device = Device(
        device_type=request.device_type or "cpu",
        count=request.gpus_per_node,
        world_size=request.world_size,
    )
    if (
        (request.gpus_per_node and request.device_type is None)
        or receipt.device != expected_device
        or receipt.code_sha256 != producer.code_sha256
        or receipt.image != request.image
    ):
        return ReceiptAcceptance("receipt-invalid", 5, reason="Code, image or device differs")

    try:
        directory = root.resolve() / attempt.directory
        for name, output in receipt.outputs.items():
            output_dir = directory / "outputs" / name
            if not _file_size_matches(output_dir / "artifact.json", len(output.manifest.encode())):
                return ReceiptAcceptance(
                    "unknown", 6, reason=f"Manifest for {name} is missing or has the wrong size"
                )
            for item in output.manifest.payloads:
                if not _file_size_matches(output_dir / "payload" / item.path, item.size_bytes):
                    return ReceiptAcceptance(
                        "unknown", 6, reason=f"Payload for {name} is missing or has the wrong size"
                    )
    except (OSError, RuntimeError):
        return ReceiptAcceptance("unknown", 6, reason="Cannot read the output files")

    return ReceiptAcceptance("accepted", receipt=receipt)


def read_outcome(root: Path, attempt: AttemptIdentity) -> RecordRead[Outcome]:
    read = read_record(root / attempt.directory / "outcome.json", Outcome)
    if read.record is None:
        return read
    if AttemptIdentity.model_validate(read.record.model_dump()) != attempt:
        return RecordRead("not-written", reason="Outcome names a different attempt")
    return read


@dataclass(frozen=True)
class TerminalEvidence:
    """Evidence after checking all generations and confirming that the attempt ended."""

    receipts: tuple[ReceiptAcceptance, ...] = ()
    cancel_reason: Literal["deadline", "user", "run-failed"] | None = None
    provider_timed_out: bool = False
    outcomes: tuple[Outcome, ...] = ()
    outcome_unknown: bool = False
    provider_failure: OutcomeClass | None = None
    provider_lost_result: bool = False
    provider_succeeded: bool = False
    skypilot_stop_time_passed: bool = False


def retry_class(evidence: TerminalEvidence) -> RetryClass | None:
    if any(receipt.state == "accepted" for receipt in evidence.receipts):
        return None
    if any(receipt.state == "unknown" for receipt in evidence.receipts):
        return "unknown"
    if evidence.cancel_reason == "deadline" or evidence.provider_timed_out:
        return "timed-out"
    if evidence.cancel_reason in ("user", "run-failed"):
        return "cancelled"
    if any(receipt.state == "receipt-invalid" for receipt in evidence.receipts):
        return "receipt-invalid"
    if evidence.outcome_unknown:
        return "unknown"
    if evidence.outcomes:
        latest = max(evidence.outcomes, key=lambda item: (item.finished_at, item.generation))
        return latest.outcome_class
    if evidence.provider_failure is not None:
        return evidence.provider_failure
    if evidence.provider_lost_result or evidence.provider_succeeded:
        return "unknown"
    if evidence.skypilot_stop_time_passed:
        return "timed-out"
    return "infrastructure-failure"
