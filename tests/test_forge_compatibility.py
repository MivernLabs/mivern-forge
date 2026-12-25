"""Pre-extraction artifacts and state stay usable, and Forge runs without Embed."""

from __future__ import annotations

import hashlib
import json
import shutil
import sqlite3
import subprocess
import sys
from pathlib import Path

from forge_number_fixture import FIXTURES, Baseline, Number, fixture_registry, unexpected_execution
from pydantic import BaseModel

from mivern_forge.pipeline.artifacts import ArtifactManifest, ArtifactRef, Record
from mivern_forge.pipeline.runner import LocalRunner

FORGE = Path(__file__).resolve().parents[1]


class Event(Record):
    sequence: int
    run_id: str
    step: str | None
    event: str
    detail: str
    created_at: str


class ExampleResult(BaseModel):
    status: dict[str, object]
    events: list[Event]


def test_pre_extraction_manifest_reference_and_state_remain_usable(tmp_path: Path) -> None:
    baseline = Baseline.model_validate_json((FIXTURES / "baseline.json").read_bytes())
    manifest_bytes = (FIXTURES / "artifact.json").read_bytes()
    ref = ArtifactRef.model_validate_json((FIXTURES / "reference.json").read_bytes())
    assert hashlib.sha256(manifest_bytes).hexdigest() == baseline.manifest_sha256
    assert ref.artifact_id == ref.manifest_sha256 == baseline.manifest_sha256
    assert ArtifactManifest.model_validate_json(manifest_bytes).encode() == manifest_bytes

    runner = LocalRunner(tmp_path, fixture_registry(unexpected_execution))
    directory = runner.store.root / ref.path
    (directory / "payload").mkdir(parents=True)
    shutil.copyfile(FIXTURES / "artifact.json", directory / "artifact.json")
    shutil.copyfile(FIXTURES / "number.json", directory / "payload/number.json")
    with sqlite3.connect(runner.state.path) as database:
        database.executescript((FIXTURES / "control.sql").read_text())
        assert database.execute("PRAGMA user_version").fetchone() == (1,)

    plan = runner.plan(FIXTURES / "pipeline.json")
    assert plan.key == baseline.plan_key
    assert plan.default_run_id == baseline.run_id
    result = runner.run(FIXTURES / "pipeline.json", run_id=baseline.run_id, resume=True)
    assert result["status"] == "succeeded"
    task = runner.state.task(baseline.run_id, "number")
    assert task["task_key"] == baseline.task_key
    assert json.loads(task["outputs_json"])["number"] == ref.model_dump(mode="json")
    root, manifest = runner.store.read(ref)
    assert manifest.encode() == manifest_bytes
    assert Number.model_validate_json((root / "number.json").read_bytes()).value == 7
    assert runner.state.logs(baseline.run_id)[-2]["event"] == "reused"


def test_standalone_forge_executes_and_reuses_without_embed_or_ml(tmp_path: Path) -> None:
    command = [
        sys.executable,
        "-I",
        str(FIXTURES / "run_isolated.py"),
        str(FORGE / "src"),
        str(FORGE / "examples/number_pipeline.py"),
        str(tmp_path / "workspace"),
    ]
    results = []
    for _ in range(2):
        process = subprocess.run(
            command, cwd=tmp_path, capture_output=True, text=True, timeout=20, check=True
        )
        results.append(ExampleResult.model_validate_json(process.stdout))
    first, second = results
    assert first.status["status"] == second.status["status"] == "succeeded"
    assert first.status["run_id"] == second.status["run_id"]
    assert [event.event for event in first.events] == [
        "run-started",
        "started",
        "succeeded",
        "succeeded",
    ]
    assert [event.event for event in second.events] == [
        "run-started",
        "started",
        "succeeded",
        "succeeded",
        "run-started",
        "reused",
        "succeeded",
    ]
