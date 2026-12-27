"""Exercise the local Ray Data example when Ray is installed."""

from __future__ import annotations

import hashlib
import os
import shutil
import signal
import subprocess
import sys
import time
from importlib.util import find_spec
from pathlib import Path

import pytest
import yaml

from mivern_forge import Workspace
from mivern_forge.pipeline.artifacts import ArtifactManifest

# Importing Ray puts its bundled packages on sys.path, which changes the identity of every step
# that a later test plans in this process.
if find_spec("ray") is None:
    pytest.skip("Ray is not installed", allow_module_level=True)
parquet = pytest.importorskip("pyarrow.parquet")

EXAMPLE = Path(__file__).resolve().parents[1] / "examples/how-to/process-data-with-ray"
FORGE_SCRIPT = Path(sys.executable).with_name("forge")
FORGE = (str(FORGE_SCRIPT),) if FORGE_SCRIPT.is_file() else (sys.executable, "-m", "mivern_forge")


@pytest.fixture
def example(tmp_path: Path) -> Path:
    return shutil.copytree(
        EXAMPLE, tmp_path / "example", ignore=shutil.ignore_patterns(".forge", "__pycache__")
    )


def _processes() -> dict[int, tuple[int, str]]:
    output = subprocess.check_output(
        ["/bin/ps", "-ax", "-o", "pid=,ppid=,comm="], text=True, timeout=5
    )
    rows = [line.split(maxsplit=2) for line in output.splitlines()]
    return {int(pid): (int(parent), command) for pid, parent, command in rows}


def _record_descendants(
    processes: dict[int, tuple[int, str]], tracked: dict[int, set[str]]
) -> None:
    # The name changes: it is the parent's before exec, and ps marks an ended process.
    for pid in tracked.keys() & processes.keys():
        tracked[pid].add(processes[pid][1])
    children: dict[int, list[int]] = {}
    for pid, (parent, _) in processes.items():
        children.setdefault(parent, []).append(pid)
    pending = list(tracked.keys() & processes.keys())
    while pending:
        for pid in children.get(pending.pop(), []):
            if pid not in tracked:
                tracked[pid] = {processes[pid][1]}
                pending.append(pid)


def _run_forge(
    folder: Path, workspace: str, run_id: str, *, expected_exit: int = 0, starts_ray: bool = True
) -> str:
    home = folder.parent / "home"
    home.mkdir(exist_ok=True)
    env = {
        "HOME": str(home),
        "PATH": os.environ.get("PATH", os.defpath),
        "MODAL_CONFIG_PATH": os.devnull,
        "RAY_ADDRESS": "127.0.0.1:1",
    }
    command = [*FORGE, "run", "summarize.yaml", "--workspace", workspace, "--run-id", run_id]
    log = folder.parent / f"{run_id}.log"
    with log.open("w", encoding="utf-8") as output:
        process = subprocess.Popen(
            command,
            cwd=folder,
            env=env,
            stdout=output,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        tracked = {process.pid: {"forge"}}
        try:
            deadline = time.monotonic() + 240
            while process.poll() is None and time.monotonic() < deadline:
                _record_descendants(_processes(), tracked)
                time.sleep(0.1)
            assert process.poll() is not None, log.read_text(encoding="utf-8")

            deadline = time.monotonic() + 8
            remaining = tracked.keys() & _processes().keys()
            while remaining and time.monotonic() < deadline:
                time.sleep(0.1)
                remaining = tracked.keys() & _processes().keys()
            assert not remaining, {pid: tracked[pid] for pid in remaining}
        finally:
            for pid in tracked.keys() & _processes().keys():
                try:
                    os.kill(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            process.wait(timeout=5)

    messages = log.read_text(encoding="utf-8")
    assert process.returncode == expected_exit, messages
    saw_raylet = any(Path(name).name == "raylet" for names in tracked.values() for name in names)
    assert saw_raylet == starts_ray, (tracked, messages)
    return messages


def _summary(workspace: Path, run_id: str) -> Path:
    result = Workspace(workspace).run(run_id).steps["summarize"].result
    assert result is not None
    artifact = result.outputs["result"]
    assert artifact.kind == "directory"
    folder = workspace / "artifacts" / artifact.path
    manifest = ArtifactManifest.model_validate_json((folder / "artifact.json").read_bytes())
    (entry,) = manifest.payloads
    assert entry.path == "by-site.parquet"
    summary = folder / "payload" / entry.path
    assert entry.sha256 == hashlib.sha256(summary.read_bytes()).hexdigest()
    return summary


def test_summary_reuses_and_fresh_run_matches(example: Path) -> None:
    _run_forge(example, "runs", "first")
    summary = _summary(example / "runs", "first")
    assert parquet.read_table(summary).to_pylist() == [
        {"site": "east", "sum(calibrated)": 21},
        {"site": "north", "sum(calibrated)": 18},
        {"site": "west", "sum(calibrated)": 28},
    ]

    _run_forge(example, "runs", "second", starts_ray=False)
    workspace = Workspace(example / "runs")
    first = workspace.run("first").steps["summarize"]
    second = workspace.run("second").steps["summarize"]
    assert not second.attempts
    assert first.result is not None and second.result is not None
    assert second.result.origin_id == first.result.result_id

    _run_forge(example, "fresh-runs", "fresh")
    repeated = _summary(example / "fresh-runs", "fresh")
    assert repeated.read_bytes() == summary.read_bytes()


@pytest.mark.parametrize("with_compute", [False, True], ids=["inline", "compute"])
def test_worker_error_fails_step_and_ends_ray(example: Path, with_compute: bool) -> None:
    if not with_compute:
        path = example / "summarize.yaml"
        document = yaml.safe_load(path.read_text(encoding="utf-8"))
        del document["steps"]["summarize"]["compute"]
        path.write_text(yaml.safe_dump(document), encoding="utf-8")

    with (example / "raw/readings-00.jsonl").open("a", encoding="utf-8") as shard:
        shard.write('{"site":"west","channel":5,"reading":9}\n')
    messages = _run_forge(example, "runs", "failed", expected_exit=1)
    assert "MapBatches(Calibrate)" in messages
    assert "Unknown sensor channel" in messages
    assert Workspace(example / "runs").run("failed").steps["summarize"].result is None
