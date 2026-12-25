from __future__ import annotations

import importlib.util
import json
import os
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path
from types import ModuleType

import pandas as pd
import pytest
from test_forge_minilm_composed import _inject_evaluation
from test_forge_training_request import _inject_training, _model

from mivern_forge import Pipeline
from mivern_forge.pipeline import identity_code
from mivern_forge.pipeline.state import StateStore

ROOT = Path(__file__).resolve().parents[1]
EXAMPLE = ROOT / "examples/getting-started"
OFFLINE_TUTORIAL = """
import runpy
import socket
import sys

def no_network(*args, **kwargs):
    raise AssertionError('The MiniLM tutorial must stay offline')

socket.socket.connect = no_network
socket.socket.connect_ex = no_network
socket.create_connection = no_network
target, *arguments = sys.argv[1:]
sys.argv = [target, *arguments]
runpy.run_path(target, run_name='__main__')
"""


def copy_example(tmp_path: Path, *names: str) -> None:
    for name in names:
        shutil.copyfile(EXAMPLE / name, tmp_path / name)


def test_python_quickstart(tmp_path: Path) -> None:
    copy_example(tmp_path, "quickstart.py", "quickstart_steps.py")
    command = [sys.executable, "quickstart.py"]
    completed = subprocess.run(
        command,
        cwd=tmp_path,
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert completed.stdout.splitlines() == [
        "Running add",
        "Running double",
        "First run 10",
        "Second run 10",
    ]
    assert completed.stderr == ""
    reused = subprocess.run(
        command,
        cwd=tmp_path,
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert reused.stdout.splitlines() == ["First run 10", "Second run 10"]
    assert reused.stderr == ""


def test_yaml_quickstart(tmp_path: Path) -> None:
    copy_example(tmp_path, "quickstart.yaml", "quickstart_steps.py")
    forge = Path(sys.executable).with_name("forge")
    args = ["quickstart.yaml", "--workspace", "yaml-runs"]
    planned = subprocess.run(
        [forge, "plan", *args],
        cwd=tmp_path,
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    )
    plan = json.loads(planned.stdout)
    assert planned.stderr == ""
    assert not (tmp_path / "yaml-runs").exists()
    first = subprocess.run(
        [forge, "run", *args, "--run-id", "first"],
        cwd=tmp_path,
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    )
    second = subprocess.run(
        [forge, "run", *args, "--run-id", "second"],
        cwd=tmp_path,
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert [line for line in first.stderr.splitlines() if not line.startswith("forge: ")] == [
        "Running add",
        "Running double",
    ]
    assert "Run first succeeded" in first.stderr
    assert "Run second succeeded" in second.stderr
    assert second.stderr.count("reused   ") == 2
    assert second.stderr.count("from run first") == 2
    initial, reused = json.loads(first.stdout), json.loads(second.stdout)
    assert initial["run_id"] == "first"
    assert reused["run_id"] == "second"
    assert initial["plan_key"] == reused["plan_key"] == plan["plan_key"]
    assert initial["status"] == reused["status"] == "succeeded"
    assert initial["outputs"] == reused["outputs"]
    payload = tmp_path / "yaml-runs/artifacts" / reused["outputs"]["doubled"]["result"]["path"]
    assert json.loads((payload / "payload/value.json").read_text()) == 10


def _load_offline_tutorial(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    def deny_network(*args: object, **kwargs: object) -> None:
        raise AssertionError("The MiniLM tutorial must stay offline")

    monkeypatch.setattr(socket.socket, "connect", deny_network)
    monkeypatch.setattr(socket.socket, "connect_ex", deny_network)
    monkeypatch.setattr(socket, "create_connection", deny_network)
    copy_example(tmp_path, "tutorial.py", "train.csv", "benchmark.csv")
    spec = importlib.util.spec_from_file_location(
        "getting_started_tutorial", tmp_path / "tutorial.py"
    )
    assert spec is not None and spec.loader is not None
    tutorial = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, tutorial)
    spec.loader.exec_module(tutorial)
    return tutorial


def test_tutorial_offline(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    tutorial = _load_offline_tutorial(tmp_path, monkeypatch)

    pairs = pd.read_csv(tmp_path / "train.csv")
    prepared: pd.DataFrame = tutorial.strip_questions(pairs)
    assert pairs["question"].iloc[0] == " How do I tune a guitar? "
    assert prepared["question"].iloc[0] == "How do I tune a guitar?"
    pd.testing.assert_series_equal(prepared["paraphrase"], pairs["paraphrase"])

    calls = _inject_training(monkeypatch)
    _inject_evaluation(monkeypatch)
    pipeline: Pipeline = tutorial.make_pipeline(_model(tmp_path))
    workspace = tmp_path / "tutorial-runs"
    plan = pipeline.plan(workspace)
    assert {step.name for step in plan.steps} == {
        "pairs",
        "benchmark",
        "training",
        "evaluation",
        "training.dataset.prepare.0",
        "training.dataset.validate",
    }
    result = pipeline.run(workspace)
    assert result.status == "succeeded"
    assert result["evaluation"].value == {"queries": 2, "hit_rate_at_1": 1.0}
    rows = calls["rows"]
    assert isinstance(rows, list) and len(rows) == len(pairs)
    assert rows[0] == {
        "anchor": "How do I tune a guitar?",
        "positive": "Adjust the strings until they match the target notes.",
    }


def test_tutorial_interrupted_run_reuses_steps_under_new_run_id(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    tutorial = _load_offline_tutorial(tmp_path, monkeypatch)
    _inject_training(monkeypatch)
    _inject_evaluation(monkeypatch)

    trainer_class = sys.modules["sentence_transformers"].__dict__["SentenceTransformerTrainer"]
    original_train = trainer_class.train
    train_calls = 0

    def interrupt_once(self: object, *, resume_from_checkpoint: bool) -> None:
        nonlocal train_calls
        train_calls += 1
        if train_calls == 1:
            raise KeyboardInterrupt("Simulated Ctrl-C during training")
        original_train(self, resume_from_checkpoint=resume_from_checkpoint)

    monkeypatch.setattr(trainer_class, "train", interrupt_once)
    # The copied script is newer than this process, but every call stands for a new one.
    monkeypatch.setattr(identity_code, "process_started_ns", time.time_ns)

    model = _model(tmp_path)
    workspace = tmp_path / "tutorial-runs"
    base_args = ["tutorial.py", "--model", str(model), "--workspace", str(workspace)]

    monkeypatch.setattr(sys, "argv", [*base_args, "--run-id", "first"])
    with pytest.raises(KeyboardInterrupt, match="Simulated Ctrl-C"):
        tutorial.main()
    assert train_calls == 1

    store = StateStore(workspace)
    first_status = store.status("first")
    assert first_status["status"] == "running"
    first_tasks = {task["name"]: task for task in first_status["tasks"]}
    reusable = (
        "benchmark",
        "pairs",
        "training.dataset.prepare.0",
        "training.dataset.validate",
    )
    for name in reusable:
        assert first_tasks[name]["status"] == "succeeded"
        assert first_tasks[name]["attempt_id"] is not None
    assert first_tasks["training"]["status"] == "running"
    assert first_tasks["training"]["attempt_id"] is not None
    assert first_tasks["evaluation"]["status"] == "pending"

    with pytest.raises(ValueError, match="does not permit replay"):
        tutorial.main()
    assert train_calls == 1
    assert store.status("first")["status"] == "failed"

    monkeypatch.setattr(sys, "argv", [*base_args, "--run-id", "second"])
    tutorial.main()
    captured = capsys.readouterr()
    assert json.loads(captured.out) == {
        "status": "succeeded",
        "evaluation": {"queries": 2, "hit_rate_at_1": 1.0},
    }
    assert captured.err == ""
    assert train_calls == 2

    second_status = store.status("second")
    assert second_status["status"] == "succeeded"
    second_tasks = {task["name"]: task for task in second_status["tasks"]}
    second_logs = store.logs("second")
    reused_steps = {
        entry["step"]
        for entry in second_logs
        if entry["event"] == "reused" and entry["detail"] == "verified shared cache"
    }
    started_steps = {entry["step"] for entry in second_logs if entry["event"] == "started"}
    assert reused_steps == set(reusable)
    assert started_steps == {"training", "evaluation"}
    for name in reusable:
        assert second_tasks[name]["attempt_id"] is None
        assert second_tasks[name]["outputs"] == first_tasks[name]["outputs"]
    assert second_tasks["training"]["attempt_id"] is not None
    assert second_tasks["training"]["attempt_id"] != first_tasks["training"]["attempt_id"]
    assert second_tasks["evaluation"]["attempt_id"] is not None

    tutorial.main()
    reattached = capsys.readouterr()
    assert json.loads(reattached.out) == {
        "status": "succeeded",
        "evaluation": {"queries": 2, "hit_rate_at_1": 1.0},
    }
    assert reattached.err == ""
    assert train_calls == 2


@pytest.mark.skipif(
    os.environ.get("MIVERN_FORGE_TEST_COMPOSED_MINILM") != "1",
    reason="Explicit CPU integration opt-in and pinned local initialization required",
)
def test_tutorial(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    configured = os.environ.get("MIVERN_FORGE_MINILM_MODEL")
    assert configured, "Set MIVERN_FORGE_MINILM_MODEL to the prepared model's absolute directory"
    model = Path(configured)
    assert model.is_absolute() and model.is_dir()
    prepare = ROOT / "examples/learning/minilm-smoke/prepare_model.py"
    verification = [sys.executable, "-B", str(prepare), "--destination", str(model)]
    subprocess.run(verification, check=True, capture_output=True, text=True, timeout=30)

    for name in ("HF_HUB_OFFLINE", "TRANSFORMERS_OFFLINE", "HF_DATASETS_OFFLINE"):
        monkeypatch.setenv(name, "1")
    for name in ("OMP_NUM_THREADS", "MKL_NUM_THREADS"):
        monkeypatch.setenv(name, "1")
    monkeypatch.setenv("TOKENIZERS_PARALLELISM", "false")
    copy_example(tmp_path, "tutorial.py", "train.csv", "benchmark.csv")
    command = [sys.executable, "-B", "-c", OFFLINE_TUTORIAL, "tutorial.py", "--model", str(model)]
    completed = subprocess.run(
        command,
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=180,
    )
    assert completed.returncode == 0, completed.stdout + completed.stderr
    report_line = completed.stdout.splitlines()[-1]
    report = json.loads(report_line)
    assert report["status"] == "succeeded"
    assert report["evaluation"]["queries"] == 2
    assert 0.0 <= report["evaluation"]["hit_rate_at_1"] <= 1.0

    work = tmp_path / "tutorial-runs/work"
    workdirs = set(work.iterdir())
    reused = subprocess.run(
        command,
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=180,
    )
    assert reused.returncode == 0, reused.stdout + reused.stderr
    assert reused.stdout.splitlines()[-1] == report_line
    assert "train_runtime" not in reused.stdout + reused.stderr
    assert set(work.iterdir()) == workdirs
    subprocess.run(verification, check=True, capture_output=True, text=True, timeout=30)
