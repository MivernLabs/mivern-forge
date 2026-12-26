from __future__ import annotations

import importlib.util
import json
import os
import shutil
import socket
import subprocess
import sys
import time
from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path
from types import ModuleType

import pandas as pd
import pytest
from hub_standin import HubStandIn, serve_hub
from huggingface_hub import constants
from test_forge_minilm_composed import _inject_evaluation
from test_forge_training_request import _inject_training

from mivern_forge import ModelExport, Pipeline
from mivern_forge.pipeline import identity_code
from mivern_forge.pipeline.state import StateStore

ROOT = Path(__file__).resolve().parents[1]
EXAMPLE = ROOT / "examples/getting-started"
MODEL_REPO = "sentence-transformers/all-MiniLM-L6-v2"
MODEL_REVISION = "1110a243fdf4706b3f48f1d95db1a4f5529b4d41"
MODEL_FILES = {
    "modules.json",
    "config.json",
    "config_sentence_transformers.json",
    "sentence_bert_config.json",
    "tokenizer.json",
    "tokenizer_config.json",
    "model.safetensors",
    "1_Pooling/config.json",
}
TUTORIAL_FILES = ("tutorial.py", "tutorial_steps.py", "train.csv", "benchmark.csv")
LOOPBACK_TUTORIAL = """
import os
import runpy
import socket
import sys
from urllib.parse import urlsplit

endpoint = urlsplit(os.environ["HF_ENDPOINT"])

def loopback_only(connect):
    def guarded(sock, address):
        assert address == (endpoint.hostname, endpoint.port), address
        return connect(sock, address)
    return guarded

socket.socket.connect = loopback_only(socket.socket.connect)
socket.socket.connect_ex = loopback_only(socket.socket.connect_ex)
sys.argv = sys.argv[1:]
runpy.run_path(sys.argv[0], run_name="__main__")
"""


def copy_example(tmp_path: Path, *names: str) -> None:
    for name in names:
        shutil.copyfile(EXAMPLE / name, tmp_path / name)


def test_python_quickstart(tmp_path: Path) -> None:
    copy_example(tmp_path, "quickstart.py", "quickstart_steps.py")

    def run(run_id: str) -> list[str]:
        completed = subprocess.run(
            [sys.executable, "quickstart.py", run_id],
            cwd=tmp_path,
            check=True,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert completed.stderr == ""
        return completed.stdout.splitlines()

    assert run("first") == ["Running add", "Running double", "Result 10"]
    assert run("second") == ["Result 10"]
    steps = tmp_path / "quickstart_steps.py"
    source = steps.read_text(encoding="utf-8")
    written = steps.stat().st_mtime
    steps.write_text(source.replace("value * 2", "value * 3"), encoding="utf-8")
    # Python takes old bytecode for a file of the same size that changed within the same second.
    os.utime(steps, (written + 2, written + 2))
    assert run("third") == ["Running double", "Result 15"]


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


def _serve_model(hub: HubStandIn, files: dict[str, bytes]) -> None:
    repo = hub.add(MODEL_REPO, private=False)
    revision = repo.commit("main", files)
    repo.commits[MODEL_REVISION] = replace(repo.commits[revision], revision=MODEL_REVISION)


@pytest.fixture
def tutorial_hub(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[HubStandIn]:
    with serve_hub() as hub:
        files = dict.fromkeys(MODEL_FILES, b"{}")
        files.update(
            {
                "modules.json": b"[]",
                "model.safetensors": b"authored-model",
                "pytorch_model.bin": b"unused",
            }
        )
        _serve_model(hub, files)
        address = ("127.0.0.1", int(hub.endpoint.rsplit(":", 1)[1]))
        connect = socket.socket.connect
        connect_ex = socket.socket.connect_ex

        def connect_to_hub(sock: socket.socket, target: tuple[str, int]) -> None:
            assert target == address, target
            connect(sock, target)

        def connect_ex_to_hub(sock: socket.socket, target: tuple[str, int]) -> int:
            assert target == address, target
            return connect_ex(sock, target)

        monkeypatch.setattr(socket.socket, "connect", connect_to_hub)
        monkeypatch.setattr(socket.socket, "connect_ex", connect_ex_to_hub)
        monkeypatch.setenv("NO_PROXY", "127.0.0.1")
        monkeypatch.setattr(constants, "ENDPOINT", hub.endpoint)
        monkeypatch.setattr(
            constants,
            "HUGGINGFACE_CO_URL_TEMPLATE",
            hub.endpoint + "/{repo_id}/resolve/{revision}/{filename}",
        )
        monkeypatch.setattr(constants, "HF_HUB_CACHE", str(tmp_path / "hf"))
        monkeypatch.setattr(constants, "HF_HUB_OFFLINE", False)
        monkeypatch.setattr(constants, "HF_HUB_DISABLE_IMPLICIT_TOKEN", True)
        monkeypatch.setattr(constants, "HF_HUB_DISABLE_XET", True)
        yield hub


def _load_tutorial(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    copy_example(tmp_path, *TUTORIAL_FILES)
    for name in ("tutorial_steps", "tutorial"):
        spec = importlib.util.spec_from_file_location(name, tmp_path / f"{name}.py")
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        monkeypatch.setitem(sys.modules, name, module)
        spec.loader.exec_module(module)
    return module


def test_tutorial_offline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tutorial_hub: HubStandIn
) -> None:
    tutorial = _load_tutorial(tmp_path, monkeypatch)

    pairs = pd.read_csv(tmp_path / "train.csv")
    prepared: pd.DataFrame = tutorial.strip_questions(pairs)
    assert pairs["question"].iloc[0] == " How do I tune a guitar? "
    assert prepared["question"].iloc[0] == "How do I tune a guitar?"
    pd.testing.assert_series_equal(prepared["paraphrase"], pairs["paraphrase"])

    calls = _inject_training(monkeypatch)
    _inject_evaluation(monkeypatch)
    pipeline: Pipeline = tutorial.make_pipeline()
    workspace = tmp_path / "tutorial-runs"
    plan = pipeline.plan(workspace)
    assert {step.name for step in plan.steps} == {
        "model",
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
    model = result["model"].value
    assert isinstance(model, ModelExport)
    assert {
        path.relative_to(model.path).as_posix() for path in model.path.rglob("*") if path.is_file()
    } == MODEL_FILES
    weights = f"/{MODEL_REPO}/resolve/{MODEL_REVISION}/model.safetensors"
    assert ("GET", weights) in tutorial_hub.requests
    rows = calls["rows"]
    assert isinstance(rows, list) and len(rows) == len(pairs)
    assert rows[0] == {
        "anchor": "How do I tune a guitar?",
        "positive": "Adjust the strings until they match the target notes.",
    }


def test_tutorial_interrupted_run_reuses_steps_under_new_run_id(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tutorial_hub: HubStandIn,
) -> None:
    tutorial = _load_tutorial(tmp_path, monkeypatch)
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

    workspace = tmp_path / "tutorial-runs"
    base_args = ["tutorial.py", "--workspace", str(workspace)]

    monkeypatch.setattr(sys, "argv", [*base_args, "--run-id", "first"])
    with pytest.raises(KeyboardInterrupt, match="Simulated Ctrl-C"):
        tutorial.main()
    assert train_calls == 1
    capsys.readouterr()
    first_requests = list(tutorial_hub.requests)

    store = StateStore(workspace)
    first_status = store.status("first")
    assert first_status["status"] == "running"
    first_tasks = {task["name"]: task for task in first_status["tasks"]}
    reusable = (
        "model",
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
    assert tutorial_hub.requests == first_requests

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
    assert tutorial_hub.requests == first_requests


@pytest.mark.skipif(
    os.environ.get("MIVERN_FORGE_TEST_COMPOSED_MINILM") != "1",
    reason="Explicit CPU integration opt-in and pinned local initialization required",
)
def test_tutorial(tmp_path: Path) -> None:
    configured = os.environ.get("MIVERN_FORGE_MINILM_MODEL")
    assert configured, "Set MIVERN_FORGE_MINILM_MODEL to the prepared model's absolute directory"
    model = Path(configured)
    assert model.is_absolute() and model.is_dir()
    prepare = ROOT / "examples/learning/minilm-smoke/prepare_model.py"
    verification = [sys.executable, "-B", str(prepare), "--destination", str(model)]
    subprocess.run(verification, check=True, capture_output=True, text=True, timeout=30)

    copy_example(tmp_path, "tutorial.py", "train.csv", "benchmark.csv")
    command = [sys.executable, "-B", "-c", LOOPBACK_TUTORIAL, "tutorial.py"]
    with serve_hub() as hub:
        _serve_model(hub, {name: (model / name).read_bytes() for name in MODEL_FILES})
        env = {
            "PATH": os.environ["PATH"],
            "HF_HOME": str(tmp_path / "hf"),
            "HF_ENDPOINT": hub.endpoint,
            "HF_HUB_DISABLE_IMPLICIT_TOKEN": "1",
            "HF_HUB_DISABLE_XET": "1",
            "HF_HUB_DISABLE_TELEMETRY": "1",
            "MODAL_CONFIG_PATH": "/dev/null",
            "OMP_NUM_THREADS": "1",
            "MKL_NUM_THREADS": "1",
            "TOKENIZERS_PARALLELISM": "false",
        }
        completed = subprocess.run(
            command,
            cwd=tmp_path,
            env=env,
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
        first_requests = list(hub.requests)
        reused = subprocess.run(
            command,
            cwd=tmp_path,
            env=env,
            capture_output=True,
            text=True,
            timeout=180,
        )
        assert reused.returncode == 0, reused.stdout + reused.stderr
        assert reused.stdout.splitlines()[-1] == report_line
        assert "train_runtime" not in reused.stdout + reused.stderr
        assert set(work.iterdir()) == workdirs
        assert hub.requests == first_requests
    subprocess.run(verification, check=True, capture_output=True, text=True, timeout=30)
