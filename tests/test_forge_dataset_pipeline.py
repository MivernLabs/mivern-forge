"""Exercise resource-driven dataset execution with application and ML imports blocked."""

from __future__ import annotations

import hashlib
import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
import yaml
from pydantic import BaseModel

from mivern_forge.pipeline.artifacts import ArtifactManifest, ArtifactRef, ContractRegistry
from mivern_forge.pipeline.state import StateStore
from mivern_forge.pipeline.storage import FileArtifactStore

ROOT = Path(__file__).resolve().parents[1]
EXPECTED_ROWS = (
    b'{"item_id":"one","value":2}\n{"item_id":"two","value":4}\n{"item_id":"three","value":6}\n'
)


class Status(BaseModel):
    run_id: str
    status: str


class Event(BaseModel):
    event: str


class Result(BaseModel):
    status: Status
    events: list[Event]


def isolated_command(example: Path, workspace: Path) -> list[str]:
    return [
        sys.executable,
        "-I",
        str(ROOT / "tests/fixtures/forge/run_isolated.py"),
        str(ROOT / "src"),
        str(example),
        str(workspace),
    ]


def copy_example(tmp_path: Path) -> Path:
    shutil.copytree(ROOT / "examples", tmp_path / "examples")
    return tmp_path / "examples/dataset_pipeline.py"


def validate_expected_rows(root: Path, manifest: ArtifactManifest) -> None:
    assert {payload.path for payload in manifest.payloads} == {"rows.jsonl"}
    assert (root / "rows.jsonl").read_bytes() == EXPECTED_ROWS


def test_standalone_dataset_build_and_reuse_without_model_or_provider(tmp_path: Path) -> None:
    workspace = tmp_path / "workspace"
    results = []
    for _ in range(2):
        output = subprocess.run(
            isolated_command(ROOT / "examples/dataset_pipeline.py", workspace),
            cwd=tmp_path,
            capture_output=True,
            text=True,
            timeout=20,
            check=True,
        )
        results.append(Result.model_validate_json(output.stdout))
    first, second = results
    assert first.status.status == second.status.status == "succeeded"
    assert first.status.run_id == second.status.run_id
    assert sum(event.event == "started" for event in second.events) == 1
    assert sum(event.event == "reused" for event in second.events) == 1
    task = StateStore(workspace).task(second.status.run_id, "prepare")
    ref = ArtifactRef.model_validate(json.loads(task["outputs_json"])["dataset"])
    contracts = ContractRegistry()
    contracts.register("example.number_rows/v1", validate_expected_rows)
    payload, manifest = FileArtifactStore(workspace / "artifacts", contracts).read(ref)
    assert manifest.metadata == {"rows": 3}
    assert (payload / "rows.jsonl").read_bytes() == EXPECTED_ROWS


@pytest.mark.parametrize("failure", ["changed_digest", "duplicate_ids", "invalid_config"])
def test_dataset_example_fails_closed_for_bad_inputs(tmp_path: Path, failure: str) -> None:
    example = copy_example(tmp_path)
    inputs = example.parent / "datasets"
    resource = inputs / "numbers.yaml"
    spec = yaml.safe_load(resource.read_text())
    if failure == "invalid_config":
        spec["config"]["multiplier"] = "not a number"
    else:
        rows = inputs / "numbers.jsonl"
        payload = b'{"item_id":"duplicate","value":1}\n' * 2
        rows.write_bytes(payload)
        if failure == "duplicate_ids":
            spec["inputs"]["rows"]["sha256"] = hashlib.sha256(payload).hexdigest()
    resource.write_text(yaml.safe_dump(spec))
    process = subprocess.run(
        isolated_command(example, tmp_path / "workspace"),
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=20,
        check=False,
    )
    assert process.returncode != 0
    expected = {
        "changed_digest": "digest mismatch",
        "duplicate_ids": "distinct item IDs",
        "invalid_config": "multiplier",
    }
    assert expected[failure] in process.stderr
    assert not list((tmp_path / "workspace/artifacts").rglob("artifact.json"))
