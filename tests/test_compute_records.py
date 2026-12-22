from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Literal

import pytest

from mivern_forge.compute.acceptance import (
    ReceiptAcceptance,
    TerminalEvidence,
    accept_receipt,
    read_outcome,
    retry_class,
)
from mivern_forge.compute.records import (
    AttemptIdentity,
    ComputeRequest,
    Device,
    Outcome,
    Receipt,
    ReceiptOutput,
    RetryClass,
    StartMarker,
    read_record,
    write_record,
)
from mivern_forge.pipeline.artifacts import (
    ArtifactIdentity,
    ArtifactManifest,
    ArtifactRef,
    Payload,
    Producer,
    canonical_bytes,
    digest,
)
from mivern_forge.pipeline.operations import Port


@dataclass(frozen=True)
class PlannedOutput:
    attempt: AttemptIdentity
    request: ComputeRequest
    receipt: Receipt
    producer: Producer
    port: Port


@pytest.fixture
def plan(tmp_path: Path) -> PlannedOutput:
    attempt = AttemptIdentity(
        run_id="nightly", step="train", result_key="a" * 64, execution_key="job", generation="first"
    )
    producer = Producer(
        operation="train@1",
        code_sha256="b" * 64,
        environment_sha256="c" * 64,
        task_key=attempt.result_key,
    )
    port = Port(kind="example", contract="example/v1")
    manifest = ArtifactManifest(
        kind=port.kind,
        contract=port.contract,
        producer=producer,
        payloads=(Payload(path="model", sha256="d" * 64, size_bytes=3, media_type="text/plain"),),
    )
    artifact_id = digest(manifest.model_dump(mode="json"))
    ref = ArtifactRef(
        kind=port.kind,
        contract=port.contract,
        artifact_id=artifact_id,
        manifest_sha256=artifact_id,
        path=f"{attempt.directory}/outputs/model",
    )
    now = datetime.now(UTC)
    receipt = Receipt(
        run_id=attempt.run_id,
        step=attempt.step,
        generation=attempt.generation,
        execution_key=attempt.execution_key,
        result_key=attempt.result_key,
        outputs={"model": ReceiptOutput(ref=ref, manifest=manifest)},
        code_sha256=producer.code_sha256,
        device=Device(device_type="cpu", count=0, world_size=1),
        started_at=now,
        finished_at=now,
        forge_version="test",
    )
    directory = tmp_path / ref.path
    (directory / "payload").mkdir(parents=True)
    (directory / "artifact.json").write_bytes(manifest.encode())
    (directory / "payload/model").write_bytes(b"abc")
    return PlannedOutput(attempt, ComputeRequest(), receipt, producer, port)


def _check(tmp_path: Path, plan: PlannedOutput) -> ReceiptAcceptance:
    return accept_receipt(
        tmp_path,
        plan.attempt,
        plan.request,
        outputs={"model": plan.port},
        producer=plan.producer,
    )


def test_compute_record_and_start_marker(tmp_path: Path) -> None:
    request = ComputeRequest.model_validate({"gpus_per_node": 2, "max_duration": "30m"})
    assert request.max_duration == 1800
    assert request.world_size == 2
    request_path = tmp_path / "request.json"
    write_record(request_path, request)
    assert b'"sha256":' in request_path.read_bytes()
    assert read_record(request_path, ComputeRequest).record == request

    marker = StartMarker(
        run_id="run",
        step="train",
        result_key="a" * 64,
        generation="first",
        started_at=datetime.now(UTC),
        provider_job_id="1234",
    )
    marker_path = tmp_path / "start.json"
    write_record(marker_path, marker, claim=True)
    assert b'"sha256":' not in marker_path.read_bytes()
    with pytest.raises(FileExistsError):
        write_record(marker_path, marker.model_copy(update={"generation": "second"}), claim=True)
    assert read_record(marker_path, StartMarker).record == marker
    assert {path.name for path in tmp_path.iterdir()} == {"request.json", "start.json"}


@pytest.mark.parametrize("problem", ["missing", "truncated", "bad-digest", "version", "schema"])
def test_receipt_check_one(tmp_path: Path, plan: PlannedOutput, problem: str) -> None:
    path = tmp_path / plan.attempt.directory / "receipt.json"
    if problem == "truncated":
        path.write_bytes(b'{"body":')
    elif problem in {"version", "bad-digest", "schema"}:
        body = plan.receipt.model_dump(mode="json")
        if problem == "version":
            body["api_version"] = "mivern.receipt/v2"
        if problem == "schema":
            del body["device"]
        checksum = "0" * 64 if problem == "bad-digest" else digest(body)
        path.write_bytes(canonical_bytes({"body": body, "sha256": checksum}))
    result = _check(tmp_path, plan)
    assert result.check == 1
    assert result.state == ("unknown" if problem in {"version", "schema"} else "not-written")


@pytest.mark.parametrize(
    ("change", "check"),
    [
        ({"generation": "another"}, 2),
        ({"outputs": {}}, 3),
        ({"code_sha256": "9" * 64}, 5),
        ({"image": "different"}, 5),
        ({"device": Device(device_type="t4", count=1, world_size=1)}, 5),
    ],
)
def test_receipt_mismatch(
    tmp_path: Path, plan: PlannedOutput, change: dict[str, object], check: int
) -> None:
    receipt = plan.receipt.model_copy(update=change)
    write_record(tmp_path / plan.attempt.directory / "receipt.json", receipt)
    result = _check(tmp_path, plan)
    assert result.state == "receipt-invalid"
    assert result.check == check


def test_receipt_rejects_swapped_outputs(tmp_path: Path, plan: PlannedOutput) -> None:
    output = plan.receipt.outputs["model"]
    wrong = output.model_copy(
        update={"ref": output.ref.model_copy(update={"path": output.ref.path + "-other"})}
    )
    receipt = plan.receipt.model_copy(update={"outputs": {"model": wrong, "other": output}})
    write_record(tmp_path / plan.attempt.directory / "receipt.json", receipt)
    result = accept_receipt(
        tmp_path,
        plan.attempt,
        plan.request,
        outputs={"model": plan.port, "other": plan.port},
        producer=plan.producer,
    )
    assert result.check == 3


@pytest.mark.parametrize("change_digest", [False, True])
def test_receipt_checks_manifest_and_planned_producer(
    tmp_path: Path, plan: PlannedOutput, change_digest: bool
) -> None:
    output = plan.receipt.outputs["model"]
    producer = plan.producer.model_copy(update={"operation": "other@1"})
    manifest = output.manifest.model_copy(update={"producer": producer})
    ref = output.ref
    if change_digest:
        artifact_id = digest(manifest.model_dump(mode="json"))
        ref = ref.model_copy(update={"artifact_id": artifact_id, "manifest_sha256": artifact_id})
    receipt = plan.receipt.model_copy(
        update={"outputs": {"model": ReceiptOutput(ref=ref, manifest=manifest)}}
    )
    write_record(tmp_path / plan.attempt.directory / "receipt.json", receipt)
    result = _check(tmp_path, plan)
    assert result.state == "receipt-invalid" and result.check == 4


@pytest.mark.parametrize(
    ("place", "change", "check"),
    [
        ("ref", {"kind": "other"}, 3),
        ("ref", {"contract": "example/v2"}, 3),
        ("manifest", {"kind": "other"}, 3),
        ("manifest", {"contract": "example/v2"}, 3),
        (
            "manifest",
            {"lineage": (ArtifactIdentity(kind="a", contract="a/v1", artifact_id="e" * 64),)},
            4,
        ),
    ],
)
def test_receipt_rejects_an_output_that_differs_from_the_plan(
    tmp_path: Path, plan: PlannedOutput, place: str, change: dict[str, object], check: int
) -> None:
    output = plan.receipt.outputs["model"]
    ref, manifest = output.ref, output.manifest
    if place == "ref":
        ref = ref.model_copy(update=change)
    else:
        manifest = manifest.model_copy(update=change)
        artifact_id = digest(manifest.model_dump(mode="json"))
        ref = ref.model_copy(update={"artifact_id": artifact_id, "manifest_sha256": artifact_id})
    receipt = plan.receipt.model_copy(
        update={"outputs": {"model": ReceiptOutput(ref=ref, manifest=manifest)}}
    )
    write_record(tmp_path / plan.attempt.directory / "receipt.json", receipt)
    result = _check(tmp_path, plan)
    assert result.state == "receipt-invalid" and result.check == check


@pytest.mark.parametrize("folder", [".", "payload"])
def test_receipt_rejects_a_symlinked_output(
    tmp_path: Path, plan: PlannedOutput, folder: str
) -> None:
    write_record(tmp_path / plan.attempt.directory / "receipt.json", plan.receipt)
    output = tmp_path / plan.receipt.outputs["model"].ref.path / folder
    elsewhere = tmp_path / "elsewhere"
    output.rename(elsewhere)
    output.symlink_to(elsewhere, target_is_directory=True)
    assert _check(tmp_path, plan).check == 6


@pytest.mark.parametrize("remove", [False, True])
@pytest.mark.parametrize(
    "missing_or_wrong_size",
    [None, "artifact.json", "payload/model"],
)
def test_receipt_checks_files(
    tmp_path: Path, plan: PlannedOutput, missing_or_wrong_size: str | None, remove: bool
) -> None:
    write_record(tmp_path / plan.attempt.directory / "receipt.json", plan.receipt)
    if missing_or_wrong_size is not None:
        path = tmp_path / plan.receipt.outputs["model"].ref.path / missing_or_wrong_size
        path.unlink()
        if not remove:
            path.write_bytes(b"X")
    result = _check(tmp_path, plan)
    if missing_or_wrong_size is None:
        assert result.state == "accepted" and result.receipt == plan.receipt
    else:
        assert result.state == "unknown" and result.check == 6


@pytest.mark.parametrize(
    ("evidence", "expected"),
    [
        (TerminalEvidence(), "infrastructure-failure"),
        (TerminalEvidence(skypilot_stop_time_passed=True), "timed-out"),
        (TerminalEvidence(provider_succeeded=True, skypilot_stop_time_passed=True), "unknown"),
        (TerminalEvidence(provider_lost_result=True, skypilot_stop_time_passed=True), "unknown"),
        (
            TerminalEvidence(provider_failure="code-failure", provider_lost_result=True),
            "code-failure",
        ),
        (TerminalEvidence(outcome_unknown=True, provider_failure="code-failure"), "unknown"),
        (TerminalEvidence(receipts=(ReceiptAcceptance("receipt-invalid", 4),)), "receipt-invalid"),
        (
            TerminalEvidence(receipts=(ReceiptAcceptance("unknown", 6),), provider_timed_out=True),
            "unknown",
        ),
        (
            TerminalEvidence(receipts=(ReceiptAcceptance("unknown", 1),), cancel_reason="user"),
            "unknown",
        ),
        (
            TerminalEvidence(
                receipts=(ReceiptAcceptance("receipt-invalid", 5),), cancel_reason="run-failed"
            ),
            "cancelled",
        ),
        (TerminalEvidence(cancel_reason="user", provider_timed_out=True), "timed-out"),
        (TerminalEvidence(cancel_reason="deadline"), "timed-out"),
        (
            TerminalEvidence(
                receipts=(ReceiptAcceptance("receipt-invalid", 4), ReceiptAcceptance("accepted"))
            ),
            None,
        ),
    ],
)
def test_retry_order(evidence: TerminalEvidence, expected: RetryClass | None) -> None:
    assert retry_class(evidence) == expected


@pytest.mark.parametrize("record_class", ["code-failure", "input-corrupt", "replay-refused"])
def test_outcome_precedes_provider_class(
    tmp_path: Path,
    plan: PlannedOutput,
    record_class: Literal["code-failure", "input-corrupt", "replay-refused"],
) -> None:
    receipt = plan.receipt
    outcome = Outcome(
        **plan.attempt.model_dump(),
        device=receipt.device,
        started_at=receipt.started_at,
        finished_at=receipt.finished_at,
        forge_version=receipt.forge_version,
        outcome_class=record_class,
        message="The wrapper did not finish",
        input="dataset" if record_class == "input-corrupt" else None,
    )
    path = tmp_path / plan.attempt.directory / "outcome.json"
    write_record(path, outcome)
    assert b'"class":' in path.read_bytes()
    read = read_outcome(tmp_path, plan.attempt)
    assert read.record == outcome
    assert read.record is not None
    older = Outcome(
        **plan.attempt.model_copy(update={"generation": "older"}).model_dump(),
        device=receipt.device,
        started_at=receipt.started_at,
        finished_at=receipt.finished_at - timedelta(seconds=1),
        forge_version=receipt.forge_version,
        outcome_class="infrastructure-failure",
        message="An earlier start failed",
    )
    evidence = TerminalEvidence(
        outcomes=(read.record, older), provider_failure="infrastructure-failure"
    )
    assert retry_class(evidence) == record_class
    invalid_receipt = ReceiptAcceptance("receipt-invalid", 2)
    assert retry_class(replace(evidence, receipts=(invalid_receipt,))) == "receipt-invalid"

    write_record(path, outcome.model_copy(update={"generation": "other"}))
    assert read_outcome(tmp_path, plan.attempt).state == "not-written"
