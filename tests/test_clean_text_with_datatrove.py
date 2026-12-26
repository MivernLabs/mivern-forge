"""Exercise the datatrove text-cleaning example when datatrove is installed."""

from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest
import yaml

from mivern_forge import Workspace

pytest.importorskip("datatrove")
pytest.importorskip("orjson")
pytest.importorskip("regex")
pytest.importorskip("tokenizers")

EXAMPLE = Path(__file__).resolve().parents[1] / "examples/how-to/clean-text-with-datatrove"
FORGE_SCRIPT = Path(sys.executable).with_name("forge")
FORGE = (str(FORGE_SCRIPT),) if FORGE_SCRIPT.is_file() else (sys.executable, "-m", "mivern_forge")

_OFFLINE_GUARD = """
import signal
import sys

if signal.getsignal(signal.SIGINT) == signal.SIG_IGN:
    signal.signal(signal.SIGINT, signal.default_int_handler)

def guard(event, args):
    if event in {
        "socket.connect",
        "socket.getaddrinfo",
        "socket.gethostbyname",
        "socket.gethostbyaddr",
        "socket.getnameinfo",
        "socket.sendto",
    }:
        target = args[1] if event in {"socket.connect", "socket.sendto"} else args[0]
        # Allow local UNIX domain sockets used by Python multiprocessing managers and forkserver.
        if isinstance(target, (str, bytes)):
            return
        if isinstance(target, tuple) and target and target[0] in {"127.0.0.1", "::1"}:
            return
        raise AssertionError(f"Offline datatrove example attempted network access: {event} {target}")

sys.addaudithook(guard)
"""

_SLOW_STAGE = """
import os
import time
from pathlib import Path

from datatrove.pipeline.base import PipelineStep


class HoldWorker(PipelineStep):
    def __init__(self, marker_dir: str) -> None:
        super().__init__()
        self.marker_dir = marker_dir

    def run(self, data, rank: int = 0, world_size: int = 1):
        marker = Path(self.marker_dir) / f"worker-{rank}-{os.getpid()}.pid"
        marker.write_text(f"{os.getpid()} {os.getpgrp()}\\n", encoding="utf-8")
        time.sleep(30)
        yield from ()
"""


def _copy_example(root: Path, *, offline_guard: bool = True) -> tuple[Path, dict[str, str]]:
    folder = root / "clean-text-with-datatrove"
    shutil.copytree(
        EXAMPLE,
        folder,
        ignore=shutil.ignore_patterns("__pycache__", ".forge", "*-runs"),
    )
    modal_config = root / "modal.toml"
    modal_config.touch()
    env = {
        **os.environ,
        "PYTHONDONTWRITEBYTECODE": "1",
        "MODAL_CONFIG_PATH": str(modal_config),
        "HF_HUB_OFFLINE": "1",
        "HF_ENDPOINT": "http://127.0.0.1:1",
    }
    if offline_guard:
        guard = root / "guard"
        guard.mkdir()
        (guard / "sitecustomize.py").write_text(_OFFLINE_GUARD, encoding="utf-8")
        pythonpath = str(guard)
        if existing := os.environ.get("PYTHONPATH"):
            pythonpath += os.pathsep + existing
        env["PYTHONPATH"] = pythonpath
    else:
        env.pop("PYTHONPATH", None)
    return folder, env


def _run_forge(
    folder: Path, env: dict[str, str], *args: str, expected_exit: int = 0
) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(
        [*FORGE, *args],
        cwd=folder,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == expected_exit, (result.stdout, result.stderr)
    return result


def _report_value(folder: Path, workspace: str, run_id: str) -> dict[str, int]:
    run = Workspace(folder / workspace).run(run_id)
    result = run.steps["report"].result
    assert result is not None
    payload = (
        folder / workspace / "artifacts" / result.outputs["result"].path / "payload/value.json"
    )
    data = json.loads(payload.read_text(encoding="utf-8"))
    assert isinstance(data, dict)
    return {str(key): int(value) for key, value in data.items()}


def _ps_rows() -> list[tuple[int, int, int]]:
    output = subprocess.check_output(
        ["/bin/ps", "-ax", "-o", "pid=,ppid=,pgid="], text=True, timeout=5
    )
    rows: list[tuple[int, int, int]] = []
    for line in output.splitlines():
        parts = line.split()
        if len(parts) == 3 and all(part.isdigit() for part in parts):
            rows.append((int(parts[0]), int(parts[1]), int(parts[2])))
    return rows


def _live_descendants(root_pids: set[int], pgids: set[int]) -> set[int]:
    rows = _ps_rows()
    tracked = set(root_pids)
    changed = True
    while changed:
        changed = False
        for pid, ppid, pgid in rows:
            if pid not in tracked and (ppid in tracked or pgid in pgids):
                tracked.add(pid)
                changed = True
    alive = {pid for pid, _, _ in rows}
    return tracked & alive


def test_clean_text_pipeline_reuses_and_invalidates(tmp_path: Path) -> None:
    # Keep PYTHONPATH free of a test sitecustomize.py so Forge does not mark it untraced.
    folder, env = _copy_example(tmp_path, offline_guard=False)

    planned = _run_forge(folder, env, "plan", "clean.yaml")
    assert "clean runs on this machine in its own process (CPU only)" in planned.stderr

    first = _run_forge(folder, env, "run", "clean.yaml", "--run-id", "first", "--json")
    first_data = json.loads(first.stdout)
    assert first_data["status"] == "succeeded"
    assert first_data["outputs"]["clean"]["result"]["kind"] == "directory"
    assert _report_value(folder, ".forge", "first") == {
        "files": 2,
        "documents": 6,
        "duplicates_removed": 2,
        "words": 84,
    }

    second = _run_forge(folder, env, "run", "clean.yaml", "--run-id", "second", "--json")
    assert json.loads(second.stdout)["status"] == "succeeded"
    workspace = Workspace(folder / ".forge")
    first_run = workspace.run("first")
    second_run = workspace.run("second")
    assert not second_run.steps["clean"].attempts
    assert not second_run.steps["report"].attempts
    assert second_run.steps["clean"].result is not None
    assert first_run.steps["clean"].result is not None
    assert second_run.steps["clean"].result.origin_id == first_run.steps["clean"].result.result_id

    with (folder / "raw/notes-01.jsonl").open("a", encoding="utf-8") as handle:
        handle.write(
            json.dumps(
                {
                    "id": "n-013",
                    "text": "Inspect the wooden trellis joints every spring before climbing beans take hold.",
                }
            )
            + "\n"
        )
    third = _run_forge(folder, env, "run", "clean.yaml", "--run-id", "third", "--json")
    assert json.loads(third.stdout)["status"] == "succeeded"
    assert _report_value(folder, ".forge", "third") == {
        "files": 2,
        "documents": 7,
        "duplicates_removed": 2,
        "words": 96,
    }


@pytest.mark.parametrize("start_method", ["forkserver", "spawn", "fork"])
@pytest.mark.parametrize("with_compute", [False, True])
def test_start_methods_with_and_without_compute(
    tmp_path: Path, start_method: str, with_compute: bool
) -> None:
    folder, env = _copy_example(tmp_path)
    document = yaml.safe_load((folder / "clean.yaml").read_text(encoding="utf-8"))
    document["steps"]["clean"]["inputs"]["start_method"] = start_method
    if not with_compute:
        document["steps"]["clean"].pop("compute", None)
    (folder / "clean.yaml").write_text(yaml.safe_dump(document), encoding="utf-8")

    result = _run_forge(
        folder, env, "run", "clean.yaml", "--workspace", "runs", "--run-id", "run-1", "--json"
    )
    assert json.loads(result.stdout)["status"] == "succeeded"
    assert _report_value(folder, "runs", "run-1") == {
        "files": 2,
        "documents": 6,
        "duplicates_removed": 2,
        "words": 84,
    }


def test_failed_attempt_starts_fresh_without_stale_completions(tmp_path: Path) -> None:
    folder, env = _copy_example(tmp_path)
    gate = folder / "allow.txt"
    source = (folder / "steps.py").read_text(encoding="utf-8")
    marker = "    dedup = ExactDedupConfig("
    inject = (
        "    if not Path(__file__).with_name('allow.txt').exists():\n"
        "        raise RuntimeError('stop after filter stage')\n"
        f"{marker}"
    )
    assert marker in source
    (folder / "steps.py").write_text(source.replace(marker, inject, 1), encoding="utf-8")

    failed = _run_forge(
        folder,
        env,
        "run",
        "clean.yaml",
        "--workspace",
        "runs",
        "--run-id",
        "retry-run",
        expected_exit=1,
    )
    assert "stop after filter stage" in failed.stderr
    completions = list((folder / "runs/work").glob("*/step/datatrove-logs/filter/completions/*"))
    assert len(completions) == 2

    gate.write_text("ok\n", encoding="utf-8")
    resumed = _run_forge(
        folder,
        env,
        "run",
        "clean.yaml",
        "--workspace",
        "runs",
        "--run-id",
        "retry-run",
        "--resume",
        "--json",
    )
    assert json.loads(resumed.stdout)["status"] == "succeeded"
    assert _report_value(folder, "runs", "retry-run") == {
        "files": 2,
        "documents": 6,
        "duplicates_removed": 2,
        "words": 84,
    }
    workdirs = sorted((folder / "runs/work").glob("*/step/datatrove-logs/filter/completions"))
    assert len(workdirs) == 2


@pytest.mark.parametrize("with_compute", [False, True])
def test_ctrl_c_leaves_no_worker_processes(tmp_path: Path, with_compute: bool) -> None:
    folder, env = _copy_example(tmp_path)
    helper_dir = tmp_path / "helpers"
    helper_dir.mkdir()
    (helper_dir / "slow_stage.py").write_text(_SLOW_STAGE, encoding="utf-8")
    env["PYTHONPATH"] = f"{helper_dir}{os.pathsep}{env['PYTHONPATH']}"

    markers = tmp_path / "markers"
    markers.mkdir()
    (folder / "slow_steps.py").write_text(
        """from __future__ import annotations

from mivern_forge import DirectoryExport, current_task_context


def hold(marker_dir: str) -> DirectoryExport:
    from datatrove.executor.local import LocalPipelineExecutor
    from slow_stage import HoldWorker

    workdir = current_task_context().workdir
    output_dir = workdir / "out"
    output_dir.mkdir()
    LocalPipelineExecutor(
        pipeline=[HoldWorker(marker_dir)],
        tasks=2,
        workers=2,
        logging_dir=str(workdir / "logs"),
        start_method="forkserver",
    ).run()
    (output_dir / "done.txt").write_text("ok", encoding="utf-8")
    return DirectoryExport(output_dir)
""",
        encoding="utf-8",
    )
    pipeline: dict[str, object] = {
        "apiVersion": "mivern.forge/v1",
        "kind": "Pipeline",
        "name": "ctrl-c-datatrove",
        "steps": {
            "clean": {
                "operation": {"python": "./slow_steps.py:hold"},
                "inputs": {"marker_dir": str(markers)},
                "packages": ["datatrove"],
                **({"compute": {"cpu": 1, "max_duration": "2m"}} if with_compute else {}),
            }
        },
    }
    (folder / "slow.yaml").write_text(yaml.safe_dump(pipeline), encoding="utf-8")

    process = subprocess.Popen(
        [*FORGE, "run", "slow.yaml", "--workspace", "runs"],
        cwd=folder,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    worker_pids: set[int] = set()
    tracked_pgids: set[int] = {process.pid}
    try:
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline and process.poll() is None:
            files = list(markers.glob("worker-*.pid"))
            if len(files) >= 2:
                for path in files:
                    pid_text, pgid_text = path.read_text(encoding="utf-8").split()
                    worker_pids.add(int(pid_text))
                    tracked_pgids.add(int(pgid_text))
                break
            time.sleep(0.05)
        assert len(worker_pids) == 2
        seen = _live_descendants({process.pid, *worker_pids}, tracked_pgids)
        process.send_signal(signal.SIGINT)
        _, err = process.communicate(timeout=15)
        assert process.returncode == 130, err
    finally:
        if process.poll() is None:
            for pgid in tracked_pgids:
                try:
                    os.killpg(pgid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            process.communicate(timeout=5)

    deadline = time.monotonic() + 3
    remaining = _live_descendants(seen, tracked_pgids)
    while remaining and time.monotonic() < deadline:
        time.sleep(0.05)
        remaining = _live_descendants(seen, tracked_pgids)
    assert remaining == set()
