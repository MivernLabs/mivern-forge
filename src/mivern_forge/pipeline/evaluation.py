"""Bind callable evaluations to their verified benchmark and store the result."""

from __future__ import annotations

from pathlib import Path

from pydantic import ConfigDict, Field, JsonValue

from mivern_forge.evaluation import Evaluation
from mivern_forge.pipeline.artifacts import (
    SHA256,
    ArtifactDraft,
    ArtifactIdentity,
    ArtifactManifest,
    Record,
    canonical_bytes,
    digest,
)
from mivern_forge.pipeline.files import FILE_CONTRACT, validate_closed
from mivern_forge.pipeline.operations import Port, TaskContext

EVALUATION_PORT = Port(kind="evaluation", contract="mivern.forge.evaluation/v1")
EVALUATION_FILE = "evaluation.json"
MAX_EVALUATION_BYTES = 1024 * 1024
INPUT_CHECKS = "mivern.forge.input_checks/v1"


class StoredEvaluation(Record):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    evaluation: Evaluation
    benchmark: ArtifactIdentity
    benchmark_sha256: str = Field(pattern=SHA256)


def _content_sha256(manifest: ArtifactManifest) -> str:
    """Return one digest for equal content of one contract, whichever run made it."""
    # In a directory, a path can carry meaning, such as a label in the name of a folder.
    named = manifest.contract != FILE_CONTRACT
    files = sorted((item.path if named else "", item.sha256) for item in manifest.payloads)
    return digest({"contract": manifest.contract, "files": files})


def benchmark_fields(benchmark: str, manifest: ArtifactManifest) -> JsonValue:
    """Return which column had which role, if the step read the benchmark through a binding."""
    checks: dict[str, dict[str, JsonValue]] = manifest.provenance.get(INPUT_CHECKS, {})
    return checks.get(benchmark, {}).get("fields")


def dump_evaluation(
    evaluation: Evaluation, destination: Path, context: TaskContext
) -> ArtifactDraft:
    name = evaluation.benchmark
    if name not in context.input_refs:
        raise ValueError(f"Evaluation benchmark {name!r} must name a step artifact input")
    record = StoredEvaluation(
        evaluation=evaluation,
        benchmark=context.input_refs[name].identity(),
        benchmark_sha256=_content_sha256(context.input_manifests[name]),
    )
    payload = canonical_bytes(record.model_dump(mode="json", warnings="error"))
    if len(payload) > MAX_EVALUATION_BYTES:
        raise ValueError("Evaluation exceeds 1 MiB")
    destination.mkdir()
    (destination / EVALUATION_FILE).write_bytes(payload)
    return ArtifactDraft(
        kind=EVALUATION_PORT.kind,
        contract=EVALUATION_PORT.contract,
        files={EVALUATION_FILE: "application/json"},
    )


def read_evaluation(root: Path) -> StoredEvaluation:
    with (root / EVALUATION_FILE).open("rb") as source:
        payload = source.read(MAX_EVALUATION_BYTES + 1)
    if len(payload) > MAX_EVALUATION_BYTES:
        raise ValueError("Evaluation exceeds 1 MiB")
    return StoredEvaluation.model_validate_json(payload)


def validate_evaluation(root: Path, manifest: ArtifactManifest) -> None:
    if (manifest.kind, manifest.contract) != (EVALUATION_PORT.kind, EVALUATION_PORT.contract):
        raise ValueError("Invalid evaluation kind or contract")
    if len(manifest.payloads) != 1 or (
        manifest.payloads[0].path,
        manifest.payloads[0].media_type,
    ) != (EVALUATION_FILE, "application/json"):
        raise ValueError("Evaluation requires exactly evaluation.json with application/json")
    validate_closed(root, manifest, "Evaluation must contain only evaluation.json")
    if read_evaluation(root).benchmark not in manifest.lineage:
        raise ValueError("Evaluation benchmark does not match artifact lineage")
