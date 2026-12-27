from __future__ import annotations

import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
from collections.abc import Callable
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from tempfile import mkdtemp

import pandas as pd
import pytest
from forge_number_fixture import fixture_registry
from pydantic import BaseModel
from terminal_program import forge

from mivern_forge import Pipeline, Step
from mivern_forge.pipeline.artifacts import ArtifactDraft
from mivern_forge.pipeline.operations import TaskContext

EXAMPLES = Path(__file__).resolve().parents[1] / "examples"
FORGE_SCRIPT = Path(sys.executable).with_name("forge")
FORGE = (str(FORGE_SCRIPT),) if FORGE_SCRIPT.is_file() else (sys.executable, "-m", "mivern_forge")
SUBPROCESS_GUARD = """
import signal
import sys

if signal.getsignal(signal.SIGINT) == signal.SIG_IGN:
    signal.signal(signal.SIGINT, signal.default_int_handler)

def guard(event, args):
    if event in {"socket.connect", "socket.getaddrinfo", "socket.gethostbyname",
                 "socket.gethostbyaddr", "socket.getnameinfo", "socket.sendto"}:
        raise AssertionError(f"Offline example attempted network access: {event}")

sys.addaudithook(guard)
"""


@pytest.fixture
def example(tmp_path: Path) -> Callable[[str], Path]:
    guard = tmp_path / "sitecustomize.py"
    guard.write_text(SUBPROCESS_GUARD, encoding="utf-8")

    def copy(slug: str) -> Path:
        return shutil.copytree(
            EXAMPLES / slug,
            tmp_path / Path(slug).name,
            ignore=shutil.ignore_patterns("__pycache__", ".forge", "*-runs", "shards", "ready.txt"),
        )

    return copy


def run(
    folder: Path, *command: str, expected_exit: int = 0, timeout: float = 30
) -> subprocess.CompletedProcess[str]:
    pythonpath = str(folder.parent)
    if existing := os.environ.get("PYTHONPATH"):
        pythonpath += os.pathsep + existing
    env = {**os.environ, "PYTHONPATH": pythonpath, "PYTHONDONTWRITEBYTECODE": "1"}
    completed = subprocess.run(
        command, cwd=folder, env=env, capture_output=True, text=True, timeout=timeout
    )
    assert completed.returncode == expected_exit, (completed.stdout, completed.stderr)
    return completed


def output_root(folder: Path, workspace: str | Path, stdout: str, step: str) -> Path:
    data = json.loads(stdout)
    assert data["status"] == "succeeded"
    output = data["outputs"][step]["result"]
    return folder / workspace / "artifacts" / str(output["path"])


def json_output(folder: Path, workspace: str | Path, stdout: str, step: str) -> object:
    root = output_root(folder, workspace, stdout, step)
    return json.loads((root / "payload" / "value.json").read_bytes())


def test_publish_model(example: Callable[[str], Path]) -> None:
    folder = example("how-to/publish-step-files")
    result = run(folder, sys.executable, "publish.py")
    assert result.stdout.splitlines() == ["model", "weight=3"]
    assert result.stderr == ""
    (model_root,) = (folder / "model-runs/artifacts/attempts").glob("*/result")
    manifest = json.loads((model_root / "artifact.json").read_bytes())
    assert manifest["contract"] == "mivern.forge.model/v1"
    assert [file["path"] for file in manifest["payloads"]] == ["weights.txt"]
    with closing(sqlite3.connect(folder / "model-runs/control.sqlite")) as database:
        (event,) = database.execute("SELECT step, detail FROM events WHERE event='log'").fetchall()
    assert event == ("model", "Prepared the model export")


def test_reject_empty_model_and_missing_task_context(example: Callable[[str], Path]) -> None:
    folder = example("how-to/publish-step-files")
    empty = run(folder, sys.executable, "publish.py", "--empty", expected_exit=1)
    assert empty.stderr.splitlines()[-1] == "ValueError: Model export is empty"
    assert not list((folder / "model-runs/artifacts").glob("attempts/*/result/artifact.json"))
    direct = run(
        folder,
        sys.executable,
        "-c",
        "from publish import export_model; export_model()",
        expected_exit=1,
    )
    assert direct.stderr.splitlines()[-1] == (
        "ValueError: This adapter operation must run inside a Forge task"
    )


def test_reject_export_of_task_workdir(example: Callable[[str], Path]) -> None:
    folder = example("how-to/publish-step-files")
    script = folder / "publish.py"
    source = script.read_text(encoding="utf-8")
    script.write_text(
        source.replace("return ModelExport(export)", "return ModelExport(context.workdir)"),
        encoding="utf-8",
    )
    result = run(folder, sys.executable, script.name, expected_exit=1)
    assert result.stdout == ""
    assert result.stderr.splitlines()[-1] == (
        "ValueError: Model export must be a private directory under the task workdir"
    )
    assert not list((folder / "model-runs/artifacts").glob("attempts/*/result/artifact.json"))


def test_pass_files_python_and_yaml(example: Callable[[str], Path]) -> None:
    folder = example("how-to/pass-files-between-steps")
    expected = ["file directory", "{'label-0.jsonl': 3, 'label-1.jsonl': 2}"]
    refused = run(folder, sys.executable, "pass_files.py", "--max-bytes", "10", expected_exit=1)
    assert refused.stderr.splitlines()[-1] == (
        "ValueError: File export exceeds 10 bytes; raise max_bytes in limits"
    )
    assert not list((folder / "file-runs/artifacts").glob("attempts/*/result/artifact.json"))
    resumed = run(folder, sys.executable, "pass_files.py", "--resume")
    assert resumed.stdout.splitlines() == expected

    declared = run(folder, *FORGE, "run", "pass_files.yaml", "--workspace", "yaml-runs")
    predictions = output_root(folder, "yaml-runs", declared.stdout, "predictions")
    assert len((predictions / "payload/predictions.jsonl").read_text().splitlines()) == 5
    counts = json_output(folder, "yaml-runs", declared.stdout, "counts")
    assert counts == {"label-0.jsonl": 3, "label-1.jsonl": 2}


def test_read_local_files_yaml(example: Callable[[str], Path]) -> None:
    folder = example("how-to/pass-files-between-steps")
    command = (*FORGE, "run", "read_files.yaml", "--workspace", "tracked-runs", "--run-id")
    first = run(folder, *command, "tracked")
    unchanged = run(folder, *command, "unchanged")
    assert json.loads(unchanged.stdout)["outputs"] == json.loads(first.stdout)["outputs"]
    assert json_output(folder, "tracked-runs", first.stdout, "counts") == {
        "label-0.jsonl": 2,
        "label-1.jsonl": 1,
    }
    with (folder / "predictions.jsonl").open("a", encoding="utf-8") as source:
        source.write('{"id": 3, "label": 1}\n')
    edited = run(folder, *command, "edited")
    assert json_output(folder, "tracked-runs", edited.stdout, "counts") == {
        "label-0.jsonl": 2,
        "label-1.jsonl": 2,
    }


def test_parallel_python_and_yaml(example: Callable[[str], Path]) -> None:
    folder = example("how-to/run-parallel-steps")
    python = run(folder, sys.executable, "branches.py")
    assert python.stdout == "{'words': 3, 'letters': 14}\n"
    planned = run(folder, *FORGE, "plan", "branches.yaml", "--workspace", "yaml-runs")
    steps = json.loads(planned.stdout)["steps"]
    assert steps["words"]["needs"] == steps["letters"]["needs"] == ["ready"]
    assert steps["summary"]["needs"] == ["letters", "words"]
    assert steps["summary"]["inputs"] == {
        "words": "step://words/result",
        "letters": "step://letters/result",
    }
    yaml = run(folder, *FORGE, "run", "branches.yaml", "--workspace", "yaml-runs")
    assert json_output(folder, "yaml-runs", yaml.stdout, "summary") == {"words": 3, "letters": 14}


def test_a_step_for_each_file_python_and_yaml(example: Callable[[str], Path]) -> None:
    folder = example("how-to/run-a-step-for-each-file")
    first = [
        "Forge runs steps",
        "A step makes one result",
        "Each file is one part",
        "The last step joins the parts",
    ]
    python = run(folder, sys.executable, "clean_files.py")
    assert python.stdout.splitlines() == first

    # A file without text fails alone, and the next run repeats only its part.
    declared = (*FORGE, "run", "clean_files.yaml", "--workspace", "yaml-runs", "--run-id")
    (folder / "raw/b.txt").write_text("")
    failed = run(folder, *declared, "one", expected_exit=1)
    assert "1 of 3 parts of step clean failed" in failed.stderr
    assert "b.txt has no text" in failed.stderr
    (folder / "raw/b.txt").write_text("The file is good now\n")
    fixed = run(folder, *declared, "two")
    corpus = output_root(folder, "yaml-runs", fixed.stdout, "corpus") / "payload/corpus.txt"
    assert corpus.read_text().splitlines() == [*first[:2], "The file is good now", first[3]]
    explained = run(folder, *FORGE, "explain", "two", "clean", "--workspace", "yaml-runs")
    assert (
        "The step has 3 parts. 1 ran in this run and 2 reused a saved result." in explained.stdout
    )
    part = run(folder, *FORGE, "explain", "two", "clean", "--part", "0", "--workspace", "yaml-runs")
    assert "The result comes from run one." in part.stdout


def test_a_second_step_for_each_file_python_and_yaml(example: Callable[[str], Path]) -> None:
    folder = example("how-to/run-a-step-for-each-file")
    python = run(folder, sys.executable, "tokenize_files.py")
    assert python.stdout == "{'files': 3, 'tokens': 19}\n"

    declared = (*FORGE, "run", "tokenize_files.yaml", "--workspace", "yaml-runs", "--run-id")
    first = run(folder, *declared, "one")
    assert json_output(folder, "yaml-runs", first.stdout, "count") == {"files": 3, "tokens": 19}
    (folder / "raw/c.txt").write_text("Another good file\n")
    run(folder, *declared, "two")
    for step in ("clean", "tokenize"):
        explained = run(folder, *FORGE, "explain", "two", step, "--workspace", "yaml-runs")
        counts = "The step has 3 parts. 1 ran in this run and 2 reused a saved result."
        assert counts in explained.stdout
    part = ("tokenize", "--part", "2", "--workspace", "yaml-runs")
    assert json.loads(run(folder, *FORGE, "get", "two", *part).stdout) == [
        "another",
        "good",
        "file",
    ]

    # A failed first part keeps the second step from starting. Its next run repeats one file.
    (folder / "raw/b.txt").write_text("")
    failed = run(folder, *declared, "three", expected_exit=1)
    assert "1 of 3 parts of step clean failed" in failed.stderr
    assert "2 steps did not start: tokenize, count" in failed.stderr


def test_request_compute_python_and_yaml(example: Callable[[str], Path]) -> None:
    folder = example("how-to/request-compute")
    python = run(folder, sys.executable, "fit.py")
    assert python.stdout.splitlines() == [
        "Fitting 4 values, GPUs: none",
        "{'mean': 3.0, 'gpus': 'none'}",
    ]
    yaml = run(folder, *FORGE, "run", "fit.yaml", "--workspace", "yaml-runs")
    assert json_output(folder, "yaml-runs", yaml.stdout, "model") == {"mean": 3.0, "gpus": "none"}
    assert "Fitting 4 values, GPUs: none" in yaml.stderr


def test_save_and_resume_checkpoints(example: Callable[[str], Path]) -> None:
    folder = example("how-to/save-checkpoints")
    command = (*FORGE, "run", "train.yaml", "--workspace", "runs", "--run-id", "first")
    failed = run(folder, *command, expected_exit=1)
    assert "Training starts after step 0\n" in failed.stderr
    assert "/checkpoints/step-50\n" in failed.stderr
    assert "forge: Step model failed. Waiting for ready.txt. The step printed to " in failed.stderr
    (folder / "ready.txt").write_text("ready\n")
    retry = run(folder, *FORGE, "retry", "first", "model", "--workspace", "runs")
    assert "Training starts after step 50\n" in retry.stderr
    assert json_output(folder, "runs", retry.stdout, "model") == 3.0
    shown = run(folder, *FORGE, "show", "first", "--workspace", "runs").stdout
    assert "/checkpoints/step-50\n" in shown.partition("    resumed from  ")[2]


@pytest.mark.parametrize("gpus", [0, 1])
def test_request_a_gpu(
    example: Callable[[str], Path], monkeypatch: pytest.MonkeyPatch, gpus: int
) -> None:
    folder = example("how-to/request-compute")
    smi = folder / "nvidia-smi"
    smi.write_text("#!/bin/sh\n" + "echo '0, GPU-0, NVIDIA H100'\n" * gpus)
    smi.chmod(0o755)
    monkeypatch.setenv("PATH", f"{folder}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.delenv("CUDA_VISIBLE_DEVICES", raising=False)
    command = (*FORGE, "run", "fit-gpu.yaml", "--workspace", "gpu-runs")
    result = run(folder, *command, expected_exit=0 if gpus else 1)
    if gpus:
        output = json_output(folder, "gpu-runs", result.stdout, "model")
        assert output == {"mean": 3.0, "gpus": "GPU-0"}
    else:
        assert result.stderr == (
            "forge: This machine cannot meet the compute request of each step:\n"
            "  model  gpus: No GPUs are visible\n"
        )
        assert not (folder / "gpu-runs/control.sqlite").exists()


def test_ready_branches_overlap(example: Callable[[str], Path]) -> None:
    folder = example("how-to/run-parallel-steps")
    pipeline_file = folder / "branches.py"
    source = pipeline_file.read_text(encoding="utf-8")
    # Both ready branches must be live before either one can finish.
    source = "from threading import Barrier\n\n" + source.replace(
        "def prepare()", "rendezvous = Barrier(2, timeout=5)\n\n\ndef prepare()", 1
    )
    for name in ("count_words", "count_letters"):
        signature = f"def {name}(text: str) -> int:\n"
        source = source.replace(signature, f"{signature}    rendezvous.wait()\n", 1)
    assert source.count("rendezvous.wait()") == 2
    pipeline_file.write_text(source, encoding="utf-8")
    python = run(folder, sys.executable, "branches.py")
    assert python.stdout == "{'words': 3, 'letters': 14}\n"
    result = run(folder, *FORGE, "run", "branches.yaml", "--workspace", "yaml-runs")
    assert json_output(folder, "yaml-runs", result.stdout, "summary") == {"words": 3, "letters": 14}


@pytest.mark.parametrize(
    ("original", "replacement", "error"),
    [
        (
            "concurrency: 2",
            "concurrency: 65",
            "Local concurrency must be an integer between 1 and 64",
        ),
        (
            "step://words/result",
            "step://words/unknown",
            "Unknown step output: step://words/unknown",
        ),
        ("needs: [ready]", "needs: [summary]", "Pipeline has a dependency cycle"),
    ],
)
def test_invalid_parallel_graph(
    example: Callable[[str], Path], original: str, replacement: str, error: str
) -> None:
    folder = example("how-to/run-parallel-steps")
    config = folder / "branches.yaml"
    source = config.read_text(encoding="utf-8")
    config.write_text(source.replace(original, replacement, 1), encoding="utf-8")
    invalid = run(folder, *FORGE, "plan", config.name, expected_exit=1)
    assert invalid.stderr == f"forge: {error}\n"
    assert invalid.stdout == ""


def test_parallel_concurrency_below_one(example: Callable[[str], Path]) -> None:
    folder = example("how-to/run-parallel-steps")
    config = folder / "branches.yaml"
    source = config.read_text(encoding="utf-8")
    config.write_text(source.replace("concurrency: 2", "concurrency: 0"), encoding="utf-8")
    invalid = run(folder, *FORGE, "plan", config.name, expected_exit=1)
    assert invalid.stderr.startswith("forge: 1 validation error for")
    assert "\nexecutor.concurrency\n" in invalid.stderr
    assert "Input should be greater than or equal to 1" in invalid.stderr
    assert invalid.stdout == ""


def test_parallel_missing_letters_argument(example: Callable[[str], Path]) -> None:
    folder = example("how-to/run-parallel-steps")
    config = folder / "branches.yaml"
    source = config.read_text(encoding="utf-8")
    config.write_text(source.replace(", letters: step://letters/result", ""), encoding="utf-8")
    invalid = run(folder, *FORGE, "plan", config.name, expected_exit=1)
    assert "TypeError: missing a required argument: 'letters'" in invalid.stderr
    assert invalid.stderr.startswith("forge: Step summary cannot run.")
    assert "Traceback" not in invalid.stderr
    assert invalid.stdout == ""


def assert_prepared_sentences(workspace: Path) -> None:
    with closing(sqlite3.connect(workspace / "control.sqlite")) as database:
        prepared_task = database.execute(
            "SELECT status, outputs_json FROM tasks JOIN results USING (result_id) "
            "WHERE name='counts.dataset.prepare.0'"
        ).fetchone()
    assert prepared_task is not None
    status, outputs = prepared_task
    assert status == "succeeded"
    prepared = workspace / "artifacts" / json.loads(outputs)["result"]["path"]
    frame = pd.read_parquet(prepared / "payload" / "data.parquet")
    assert frame["sentence"].tolist() == ["alpha", "beta", "gamma"]


def test_bind_csv(example: Callable[[str], Path]) -> None:
    folder = example("how-to/bind-a-dataset")
    expected = {"test": 1, "train": 2}
    assert json.loads(run(folder, sys.executable, "bind.py").stdout) == expected
    assert_prepared_sentences(folder / "binding-runs")
    yaml = run(folder, *FORGE, "run", "bind.yaml", "--workspace", "yaml-runs")
    assert json_output(folder, "yaml-runs", yaml.stdout, "counts") == expected
    assert_prepared_sentences(folder / "yaml-runs")
    evidence_root = output_root(folder, "yaml-runs", yaml.stdout, "counts")
    evidence = json.loads((evidence_root / "artifact.json").read_bytes())["provenance"]
    assert evidence["mivern.forge.input_checks/v1"]["dataset"]["reports"][0]["checked_rows"] == 3


def test_bind_shards_in_python_and_yaml(example: Callable[[str], Path]) -> None:
    folder = example("how-to/bind-a-dataset")
    caller = folder.with_name("parquet-caller")
    caller.mkdir()
    sharded = run(caller, sys.executable, str(folder / "sharded.py"))
    contract, counts = sharded.stdout.splitlines()
    assert contract == "mivern.forge.table/v1"
    assert json.loads(counts) == {"test": 1, "train": 2}
    assert not (caller / "shards").exists()
    shards = sorted((folder / "shards").glob("*.parquet"))
    assert len(shards) == 2
    pins: list[dict[str, str | int]] = []
    for path in shards:
        data = path.read_bytes()
        pins.append(
            {
                "path": path.relative_to(folder).as_posix(),
                "size_bytes": len(data),
                "sha256": hashlib.sha256(data).hexdigest(),
            }
        )
    (folder / "sharded.yaml").write_text(
        f"""\
apiVersion: mivern.forge/v1
kind: Pipeline
name: bind-shards
adapters:
  tables: {{type: parquet}}
steps:
  source:
    operation: tables.read_shards
    inputs: {json.dumps({"files": pins})}
  counts:
    operation: {{python: ./dataset_steps.py:count_by_split}}
    inputs:
      dataset:
        from: step://source/result
        fields: {{text: sentence, split: partition, group: family}}
        requirement:
          roles: {{text: {{kind: text}}}}
          required_splits: [train, test]
          disjoint_groups: true
""",
        encoding="utf-8",
    )
    yaml = run(folder, *FORGE, "run", "sharded.yaml", "--workspace", "shard-yaml-runs")
    assert json.loads(yaml.stdout)["outputs"]["source"]["result"]["contract"] == contract
    assert json_output(folder, "shard-yaml-runs", yaml.stdout, "counts") == {"test": 1, "train": 2}


@pytest.mark.parametrize(
    ("old", "new", "error"),
    [
        ("beta  ,test,b", "beta  ,train,b", "Dataset is missing required splits: test"),
        ("beta  ,test,b", "beta  ,test,a", "Dataset group occurs in multiple splits"),
        ("  alpha,train,a", "   ,train,a", "Invalid dataset role 'text' at row 1"),
    ],
)
def test_dataset_validation_blocks_consumer(
    example: Callable[[str], Path], old: str, new: str, error: str
) -> None:
    folder = example("how-to/bind-a-dataset")
    csv = folder / "text.csv"
    csv.write_text(csv.read_text(encoding="utf-8").replace(old, new), encoding="utf-8")
    result = run(folder, *FORGE, "run", "bind.yaml", "--workspace", "yaml-runs", expected_exit=1)
    assert f"forge: Step counts.dataset.validate failed. ValueError: {error}\n" in result.stderr
    assert result.stdout == ""
    with closing(sqlite3.connect(folder / "yaml-runs/control.sqlite")) as database:
        (task,) = database.execute("SELECT status FROM tasks WHERE name='counts'").fetchone()
    assert task == "pending"


def test_train_and_evaluate(example: Callable[[str], Path]) -> None:
    folder = example("learning/custom-fit")
    result = run(folder, sys.executable, "fit.py")
    report = json.loads(result.stdout)
    assert report["values"] == [
        {
            "metric": "mae",
            "scope": "all",
            "value": 1.0,
            "coverage": {"expected": 2, "observed": 2, "status": "evaluated", "reason": None},
        }
    ]
    assert report["model"]["contract"] == "example.constant_model/v1"
    (model_root,) = (folder / "fit-runs/artifacts/attempts").glob("*/model")
    assert (model_root / "payload" / "prediction.txt").read_text(encoding="utf-8") == "2.0\n"
    manifest = json.loads((model_root / "artifact.json").read_bytes())
    provenance = manifest["provenance"]["mivern.forge.training/v1"]
    assert provenance["recipe_snapshot"]["config"] == {"fraction": 0.5}
    (report_path,) = (folder / "fit-runs/artifacts/attempts").glob("*/report/payload/report.json")
    assert json.loads(report_path.read_bytes()) == report


@pytest.mark.parametrize(
    ("file", "old", "new", "error"),
    [
        ("initial.txt", "0", "1", "Local input digest mismatch: initialization"),
        (
            "protocol.yaml",
            "[all]",
            "[all, extra]",
            "Report requires exactly every declared metric/scope pair",
        ),
    ],
)
def test_learning_rejects_incompatible_resources_or_report(
    example: Callable[[str], Path], file: str, old: str, new: str, error: str
) -> None:
    folder = example("learning/custom-fit")
    target = folder / file
    target.write_text(target.read_text(encoding="utf-8").replace(old, new), encoding="utf-8")
    invalid = run(folder, sys.executable, "fit.py", expected_exit=1)
    assert error in invalid.stderr
    assert invalid.stdout == ""
    assert not list((folder / "fit-runs/artifacts/attempts").glob("*/report"))


def test_resume_failed_run(example: Callable[[str], Path]) -> None:
    folder = example("how-to/resume-a-run")
    command = (*FORGE, "run", "retry.yaml", "--workspace", "retry-runs", "--run-id", "first")
    missing = run(folder, *command, "--resume", expected_exit=1)
    assert missing.stderr == "forge: Cannot resume a run without existing local state\n"
    first = run(folder, *command, expected_exit=1)
    assert "Preparing input\n" in first.stderr
    assert "forge: Step double failed. ValueError: Waiting for ready.txt\n" in first.stderr
    (folder / "ready.txt").write_text("ready\n", encoding="utf-8")
    explicit = run(folder, *command, expected_exit=1)
    assert explicit.stderr == "forge: Run needs an explicit pipeline resume\n"
    resumed = run(folder, *command, "--resume")
    assert "Doubling input\n" in resumed.stderr
    assert "Run first succeeded" in resumed.stderr
    assert json_output(folder, "retry-runs", resumed.stdout, "double") == 12
    reattached = run(folder, *command)
    assert reattached.stdout == resumed.stdout
    assert reattached.stderr.count("reused   ") == 2
    assert "Doubling input" not in reattached.stderr

    config = folder / "retry.yaml"
    config.write_text(
        config.read_text(encoding="utf-8").replace("cache: never", "cache: reuse"),
        encoding="utf-8",
    )
    changed = run(folder, *command, "--resume", expected_exit=1)
    assert changed.stderr == (
        "forge: Run ID already belongs to a different semantic plan; use a new run ID\n"
    )


def test_resume_refuses_unsafe_replay(example: Callable[[str], Path]) -> None:
    folder = example("how-to/resume-a-run")
    command = (*FORGE, "run", "blocked.yaml", "--workspace", "blocked-runs")
    assert (
        "forge: Step double failed. ValueError: Waiting for ready.txt"
        in run(folder, *command, "--run-id", "first", expected_exit=1).stderr
    )
    (folder / "ready.txt").write_text("ready\n", encoding="utf-8")
    blocked = run(folder, *command, "--run-id", "first", "--resume", expected_exit=1)
    retry = "forge retry first double --workspace blocked-runs"
    assert blocked.stderr.endswith(
        "forge: Step double: No verified output. This step does not permit replay without explicit approval\n"
        f"forge: If it is safe to run the step again, approve one more attempt with: {retry}\n"
    )
    retried = run(folder, *FORGE, *retry.split()[1:])
    assert "Doubling input\n" in retried.stderr
    assert "retrying  One more attempt approved" in retried.stderr
    assert json_output(folder, "blocked-runs", retried.stdout, "double") == 12
    new_run = run(folder, *command, "--run-id", "second")
    assert [line for line in new_run.stderr.splitlines() if not line.startswith("forge: ")] == [
        "Preparing input",
        "Doubling input",
    ]
    assert json_output(folder, "blocked-runs", new_run.stdout, "double") == 12


def test_replay_after_sigint(example: Callable[[str], Path]) -> None:
    folder = example("how-to/resume-a-run")
    readiness = folder / "ready.txt"
    readiness.write_text("interrupt\n", encoding="utf-8")
    command = (*FORGE, "run", "retry.yaml", "--workspace", "interrupt-runs", "--run-id", "first")
    result = run(folder, *command, expected_exit=130)
    assert "Traceback" not in result.stderr
    assert "forge: Run first interrupted. To resume:" in result.stderr.splitlines()
    with closing(sqlite3.connect(folder / "interrupt-runs/control.sqlite")) as database:
        assert database.execute("SELECT status FROM runs").fetchone() == ("running",)
        assert database.execute("SELECT status FROM tasks WHERE name='double'").fetchone() == (
            "running",
        )
    readiness.write_text("ready\n", encoding="utf-8")
    replayed = run(folder, *command)
    assert "Doubling input\n" in replayed.stderr
    assert "Run first succeeded" in replayed.stderr
    assert json_output(folder, "interrupt-runs", replayed.stdout, "double") == 12


def test_run_a_step_on_modal_plan_and_guard(
    example: Callable[[str], Path], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    config = tmp_path / "empty-modal.toml"
    config.write_text("", encoding="utf-8")
    monkeypatch.setenv("MODAL_CONFIG_PATH", str(config))
    folder = example("how-to/run-a-step-on-modal")

    planned = run(folder, *FORGE, "plan", "train.yaml", "--profile", "modal.yaml")
    assert planned.stderr.splitlines() == [
        "forge: model runs on Modal, with its files in Volume my-forge-files (1 h100 GPU)",
        "forge: Note for step model. A Modal preemption may end this step with replay-refused.",
        "forge: Forge uploads input values of model to the Volume, unless it is there",
        "forge: Forge downloads input model of summary from the Volume",
    ]
    plan = json.loads(planned.stdout)
    assert list(plan["steps"]) == ["data", "model", "summary"]
    assert plan["steps"]["model"]["compute"] == {
        "device_type": "h100",
        "precision": "bf16",
        "world_size": 1,
    }
    assert plan["steps"]["model"]["replay_safe"] is False
    assert not (folder / ".forge").exists()

    denied = run(
        folder,
        *FORGE,
        "run",
        "train.yaml",
        "--profile",
        "modal.yaml",
        "--workspace",
        "modal-runs",
        expected_exit=1,
    )
    assert denied.stderr == (
        "forge: With the profile modal.yaml, steps run on Modal and cost money. "
        "Add --allow-modal to allow that\n"
    )
    assert denied.stdout == ""
    assert not (folder / "modal-runs").exists()


def test_run_a_step_on_modal_rejects_nonpreemptible_gpu(
    example: Callable[[str], Path], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    config = tmp_path / "empty-modal.toml"
    config.write_text("", encoding="utf-8")
    monkeypatch.setenv("MODAL_CONFIG_PATH", str(config))
    folder = example("how-to/run-a-step-on-modal")
    profile = folder / "modal.yaml"
    profile.write_text(
        profile.read_text(encoding="utf-8") + "preemptible: false\n", encoding="utf-8"
    )
    invalid = run(folder, *FORGE, "plan", "train.yaml", "--profile", "modal.yaml", expected_exit=1)
    assert "profile.preemptible: Write true, because Modal can preempt every GPU step" in (
        invalid.stderr
    )
    assert invalid.stdout == ""


def test_inspect_python_and_cli_result(example: Callable[[str], Path]) -> None:
    folder = example("how-to/inspect-a-run")
    python = run(folder, sys.executable, "inspect_run.py")
    status, value, payload, result = python.stdout.splitlines()
    assert (status, value, payload) == ("first succeeded", '{"rows": 3}', "payload")
    cli = run(folder, *FORGE, "run", "inspect.yaml", "--workspace", "cli-runs", "--run-id", "first")
    root = output_root(folder, "cli-runs", cli.stdout, "summary")
    manifest = json.loads((root / "artifact.json").read_bytes())
    assert manifest["contract"] == "mivern.forge.json/v1"
    assert json_output(folder, "cli-runs", cli.stdout, "summary") == {"rows": 3}
    assert json.loads(result)["outputs"]["summary"]["result"].keys() == (
        json.loads(cli.stdout)["outputs"]["summary"]["result"].keys()
    )
    assert (folder / "cli-runs/control.sqlite").is_file()
    assert (folder / "cli-runs/controller.lock").is_file()
    assert (folder / "cli-runs/work" / root.parent.name).is_dir()


def test_inspect_named_outputs_and_application_contract(tmp_path: Path) -> None:
    # The result API is documented. The fixture registry supplies the custom operation.
    registry = fixture_registry(lambda: None)
    number = registry.require("example.number@1")

    def produce_pair(context: TaskContext, arguments: BaseModel) -> dict[str, ArtifactDraft]:
        draft = number.execute(context, arguments)["number"]
        shutil.copytree(context.workdir / "number", context.workdir / "copy")
        return {"number": draft, "copy": draft}

    pair = replace(
        number,
        name="example.number_pair@1",
        execute=produce_pair,
        outputs={"number": number.outputs["number"], "copy": number.outputs["number"]},
    )
    step = Step("pair", pair, params={"value": 3})
    result = Pipeline("inspect-pair", [step], registry=registry).run(tmp_path / "inspect-runs")
    outputs = result[step]
    assert set(outputs.outputs) == {"number", "copy"}
    for alias in ("value", "path", "ref"):
        with pytest.raises(ValueError) as error:
            getattr(outputs, alias)
        assert str(error.value) == "Select a named result for a multi-output operation"
    artifact = outputs.outputs["number"]
    assert artifact.ref.contract == "example.number/v1"
    assert json.loads((artifact.path / "number.json").read_bytes()) == {"value": 3}
    with pytest.raises(ValueError) as error:
        _ = artifact.value
    assert str(error.value) == "Use path/ref for an application-owned artifact contract"


def test_artifact_reader_detects_corruption(example: Callable[[str], Path]) -> None:
    folder = example("how-to/inspect-a-run")
    probe = """
import sys
from pathlib import Path

from mivern_forge import Pipeline, Step
from inspect_run import show_result, summarize

step = Step("summary", summarize)
result = Pipeline("inspect-output", [step], base_dir=Path.cwd()).run(sys.argv[1], run_id="first")
(result[step].path / "value.json").write_text("0", encoding="utf-8")
show_result(result)
"""
    for _ in range(2):
        workspace = Path(mkdtemp(prefix="forge-tamper.", dir=folder.parent))
        invalid = run(folder, sys.executable, "-c", probe, str(workspace), expected_exit=1)
        assert invalid.stdout == "first succeeded\n"
        assert "ValueError: Unverified artifact at attempts/" in invalid.stderr
        assert invalid.stderr.endswith(": Artifact payload digest/size mismatch: value.json\n")
        command = (*FORGE, "run", "inspect.yaml", "--workspace", str(workspace), "--run-id")
        reattached = run(folder, *command, "first", expected_exit=1)
        assert reattached.stdout == ""
        assert reattached.stderr.endswith(
            "forge: Step summary: No verified output. This step does not permit replay without explicit approval\n"
            "forge: If it is safe to run the step again, approve one more attempt with: "
            f"forge retry first summary --workspace {workspace}\n"
        )
        new_run = run(folder, *command, "second")
        assert json_output(folder, workspace, new_run.stdout, "summary") == {"rows": 3}


def test_wrap_library_python_and_yaml(example: Callable[[str], Path]) -> None:
    folder = example("how-to/wrap-a-library")
    assert run(folder, sys.executable, "wrap.py").stdout == "2.33\n"
    command = (*FORGE, "run", "wrap.yaml", "--workspace", "yaml-runs", "--run-id")
    cli = run(folder, *command, "first")
    assert json_output(folder, "yaml-runs", cli.stdout, "mean") == 2.33
    first = json.loads(cli.stdout)
    second = json.loads(run(folder, *command, "second").stdout)
    assert (first["run_id"], second["run_id"]) == ("first", "second")
    assert second["plan_key"] == first["plan_key"]
    assert second["outputs"]["mean"]["result"] == first["outputs"]["mean"]["result"]
    yaml = folder / "wrap.yaml"
    source = yaml.read_text(encoding="utf-8")
    yaml.write_text(source.replace("digits: 2", "digits: 1"), encoding="utf-8")
    changed = run(folder, *command, "third")
    changed_result = json.loads(changed.stdout)
    assert changed_result["plan_key"] != first["plan_key"]
    assert changed_result["outputs"]["mean"]["result"] != first["outputs"]["mean"]["result"]
    assert json_output(folder, "yaml-runs", changed.stdout, "mean") == 2.3

    yaml.write_text(source.replace("digits: 2", "digits: 9"), encoding="utf-8")
    invalid = run(folder, *FORGE, "plan", "wrap.yaml", expected_exit=1)
    assert invalid.stderr.startswith("forge: digits must be an integer from 0 through 8\n")
    assert invalid.stdout == ""
    yaml.write_text(source.replace("[1, 1, 5]", "[]"), encoding="utf-8")
    empty = run(folder, *FORGE, "run", "wrap.yaml", "--workspace", "empty-runs", expected_exit=1)
    assert "forge: Step mean failed. ValueError: mean requires at least one value\n" in empty.stderr
    assert empty.stdout == ""


def test_compare_evaluations_of_two_runs(example: Callable[[str], Path]) -> None:
    folder = example("how-to/compare-evaluations")
    run(folder, sys.executable, "compare.py", "baseline", "6")
    run(folder, sys.executable, "compare.py", "candidate", "5")
    arguments = ("compare", "baseline", "candidate", "--step", "evaluate", "--no-color")
    compared = forge(folder / ".forge", *arguments, tty="stdout", columns=100)
    assert compared.code == 0, compared
    guide = EXAMPLES.parent / "docs" / "guides" / "compare-runs.md"
    assert f"```text\n{compared.out.decode()}```" in guide.read_text(encoding="utf-8")


def test_rank_evaluations_of_one_sweep(example: Callable[[str], Path]) -> None:
    folder = example("how-to/compare-evaluations")
    run(folder, sys.executable, "compare.py", "sweep", "6", "5", "4", "7")
    ranked = forge(
        folder / ".forge", "compare", "sweep", "--step", "evaluate", "--metric", "accuracy"
    )
    assert ranked.code == 0, ranked
    for page in ("guides/compare-runs.md", "reference/cli/compare.md"):
        guide = EXAMPLES.parent / "docs" / page
        assert f"```text\n{ranked.out.decode()}```" in guide.read_text(encoding="utf-8")


def test_rank_learning_rates(example: Callable[[str], Path]) -> None:
    folder = example("how-to/sweep-learning-rates")
    run(folder, sys.executable, "sweep.py")
    arguments = ("compare", "rates", "--step", "trials", "--no-color")
    ranked = forge(folder / ".forge", *arguments, tty="stdout", columns=100)
    assert ranked.code == 0, ranked
    guide = EXAMPLES.parent / "docs" / "guides" / "compare-runs.md"
    assert f"```text\n{ranked.out.decode()}```" in guide.read_text(encoding="utf-8")


def test_log_metrics_to_trackio(
    example: Callable[[str], Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    pytest.importorskip("trackio")
    folder = example("how-to/track-metrics")
    monkeypatch.setenv("TRACKIO_DIR", str(folder / "metrics"))
    first = run(folder, *FORGE, "run", "track.yaml", "--run-id", "first", timeout=180)
    assert json_output(folder, ".forge", first.stdout, "fit") == 3.5

    trackio = str(Path(sys.executable).with_name("trackio"))
    query = ("get", "metric", "--project", "forge-demo", "--run", "fit", "--metric", "loss")
    logged = run(folder, trackio, *query, "--json", timeout=180).stdout
    assert [row["value"] for row in json.loads(logged)["values"]] == [4.0, 1.0, 0.25]

    repeated = run(folder, *FORGE, "run", "track.yaml", "--run-id", "repeat", timeout=180)
    assert "fit reused from run first" in " ".join(repeated.stderr.split())
    assert run(folder, trackio, *query, "--json", timeout=180).stdout == logged


def test_train_and_resume_lora_with_trl(example: Callable[[str], Path]) -> None:
    pytest.importorskip("trl")
    import torch
    from tokenizers import Tokenizer
    from tokenizers.models import WordLevel
    from tokenizers.pre_tokenizers import Whitespace
    from transformers import LlamaConfig, LlamaForCausalLM, PreTrainedTokenizerFast

    folder = example("how-to/fine-tune-with-lora")
    base = folder / "base"
    base.mkdir()
    vocabulary = ["[UNK]", "[PAD]", "[EOS]", "fruit", "vegetable", "Question", "Answer"]
    tokenizer = Tokenizer(
        WordLevel({word: i for i, word in enumerate(vocabulary)}, unk_token="[UNK]")
    )
    tokenizer.pre_tokenizer = Whitespace()
    PreTrainedTokenizerFast(  # type: ignore[no-untyped-call] # Transformers leaves this constructor untyped.
        tokenizer_object=tokenizer, unk_token="[UNK]", pad_token="[PAD]", eos_token="[EOS]"
    ).save_pretrained(base)
    with torch.random.fork_rng(devices=[]):
        torch.manual_seed(0)
        LlamaForCausalLM(
            LlamaConfig(
                vocab_size=len(vocabulary),
                hidden_size=16,
                intermediate_size=32,
                num_hidden_layers=1,
                num_attention_heads=2,
                pad_token_id=1,
                eos_token_id=2,
            ),
        ).save_pretrained(base)

    plan = run(folder, *FORGE, "plan", "train-gpu.yaml", "--profile", "modal.yaml")
    assert "train runs on Modal" in plan.stderr
    assert json.loads(plan.stdout)["steps"]["train"]["compute"] == {
        "device_type": "a10",
        "precision": "bf16",
        "world_size": 1,
    }

    step_file = folder / "steps.py"
    source = step_file.read_text(encoding="utf-8")
    checkpoint = (
        '            complete_checkpoint(checkpoint_dir / f"checkpoint-{state.global_step}")'
    )
    assert source.count(checkpoint) == 1
    stop_after_checkpoint = """
            if not Path(__file__).with_name("continue-training").exists():
                raise RuntimeError("Stopped after saving a checkpoint")
"""
    step_file.write_text(
        source.replace(checkpoint, checkpoint + stop_after_checkpoint), encoding="utf-8"
    )
    stopped = run(
        folder,
        *FORGE,
        "run",
        "train.yaml",
        "--run-id",
        "lora",
        "--set",
        "train.inputs.steps=2",
        "--set",
        "train.inputs.save_steps=1",
        expected_exit=1,
        timeout=180,
    )
    assert "Stopped after saving a checkpoint" in stopped.stderr
    assert "/checkpoints/checkpoint-1\n" in stopped.stderr

    (folder / "continue-training").touch()
    resumed = run(folder, *FORGE, "retry", "lora", "train", timeout=180)
    logs = run(folder, *FORGE, "logs", "lora", "--step", "train", "--output")
    assert "Training starts after step 1" in logs.stdout
    adapter = output_root(folder, ".forge", resumed.stdout, "train")
    assert (adapter / "payload" / "adapter_model.safetensors").is_file()
    assert (adapter / "payload" / "adapter_config.json").is_file()
    assert not (adapter / "payload" / "model.safetensors").exists()

    run(folder, *FORGE, "get", "lora", "evaluate", "--to", "scores")
    report = json.loads((folder / "scores" / "evaluation.json").read_text(encoding="utf-8"))
    scores = report["evaluation"]["scores"]
    base_score, tuned_score = scores
    assert (base_score["scope"], tuned_score["scope"]) == ("base", "lora")
    assert all(score["evaluated"] == score["expected"] == 4 for score in scores)
    assert base_score["value"] != tuned_score["value"]
