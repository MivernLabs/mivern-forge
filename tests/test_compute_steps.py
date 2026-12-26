"""Steps with a compute request, run by real Forge processes on this machine."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
import yaml
from pydantic import JsonValue

from mivern_forge import Compute, FileExport, Pipeline, Step, Workspace
from mivern_forge.adapters.base import Adapter, current_task_context
from mivern_forge.cli import main
from mivern_forge.compute.local import LiveProcessesError
from mivern_forge.compute.recovery import Recovery, live_group
from mivern_forge.compute.steps import AttemptEnd, LocalCompute, StepLaunch
from mivern_forge.config import load_pipeline_document
from mivern_forge.pipeline import runner
from mivern_forge.pipeline.identity_environment import SourceInventory
from mivern_forge.pipeline.state import StateStore
from mivern_forge.pipeline.storage import FileArtifactStore
from mivern_forge.workspace import AttemptRecord, RunRecord

_TIMEOUT = 60
_STEPS = """
import json
import os
import subprocess
import sys
import time
from pathlib import Path

from helper import add


def numbers() -> list[int]:
    return [1, 2]


def total(values: list[int], extra: int = 1) -> dict[str, object]:
    print("step output")
    names = ("CUDA_VISIBLE_DEVICES", "FORGE_WORLD_SIZE", "FORGE_MAIN_PORT")
    return {"sum": add(sum(values), extra), "pid": os.getpid()} | {n: os.environ[n] for n in names}


def fail() -> int:
    raise ValueError("The loss is not a number")


def leave() -> int:
    sys.exit(0)


def wait(folder: str) -> int:
    print("waiting")
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(600)"])
    Path(folder, f"{os.getpid()}.ready").write_text(str(child.pid))
    while not Path(folder, "go").exists():
        time.sleep(0.02)
    child.kill()
    return 1


def hold(folder: str, name: str) -> list[str]:
    gpu, port = os.environ["CUDA_VISIBLE_DEVICES"], os.environ["FORGE_MAIN_PORT"]
    lock = Path(folder, gpu)
    lock.touch(exist_ok=False)
    time.sleep(0.3)
    lock.unlink()
    return [name, gpu, port]


def hidden() -> int:
    name = "late"
    return __import__(name).VALUE


def listed() -> int:
    import runpy

    return runpy.run_path("late.py")["VALUE"]
"""


class Project:
    def __init__(self, folder: Path) -> None:
        self.root = folder / "project"
        self.workspace = folder / "runs"
        self.tools = folder / "bin"
        self.shared = folder / "shared"
        for path in (self.root, self.tools, self.shared):
            path.mkdir()
        self.write("steps.py", _STEPS)
        self.write("helper.py", "def add(a: int, b: int) -> int:\n    return a + b\n")
        self.gpus()

    def write(self, name: str, content: str) -> None:
        (self.root / name).write_text(content, encoding="utf-8")

    def gpus(self, *models: str) -> None:
        lines = "".join(f"echo '{i}, GPU-{i}, NVIDIA {m}'\n" for i, m in enumerate(models))
        smi = self.tools / "nvidia-smi"
        smi.write_text(f"#!/bin/sh\n{lines}")
        smi.chmod(0o755)

    def pipeline(self, steps: dict[str, dict[str, object]], concurrency: int = 1) -> None:
        document = {
            "apiVersion": "mivern.forge/v1",
            "kind": "Pipeline",
            "name": "x",
            "executor": {"type": "local", "concurrency": concurrency},
            "steps": {
                name: {**step, "operation": {"python": f"./steps.py:{step['operation']}"}}
                for name, step in steps.items()
            },
        }
        self.write("pipeline.yaml", yaml.safe_dump(document))

    def start(self, *args: str) -> subprocess.Popen[str]:
        environment = {
            **os.environ,
            "PATH": f"{self.tools}{os.pathsep}{os.environ['PATH']}",
            "PYTHONPATH": os.pathsep.join(
                filter(None, (str(self.root), os.environ.get("PYTHONPATH")))
            ),
        }
        environment.pop("CUDA_VISIBLE_DEVICES", None)
        return subprocess.Popen(
            [sys.executable, "-B", *args],
            cwd=self.root,
            env=environment,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

    def python(self, *args: str, code: int = 0, timeout: float = _TIMEOUT) -> tuple[str, str]:
        with self.start(*args) as process:
            out, err = process.communicate(timeout=timeout)
        assert process.returncode == code, (out, err)
        return out, err

    def run(self, run_id: str, *options: str, code: int = 0) -> str:
        return self.python(*self.command(run_id, *options), code=code)[1]

    def command(self, run_id: str, *options: str) -> tuple[str, ...]:
        workspace = ("--workspace", str(self.workspace))
        return (
            "-m",
            "mivern_forge",
            "run",
            "pipeline.yaml",
            *workspace,
            "--run-id",
            run_id,
            *options,
        )

    def plan(self, code: int = 0) -> dict[str, dict[str, object]] | str:
        out, err = self.python("-m", "mivern_forge", "plan", "pipeline.yaml", code=code)
        if code:
            return err
        steps: dict[str, dict[str, object]] = json.loads(out)["steps"]
        return steps

    def record(self, run_id: str) -> RunRecord:
        return Workspace(self.workspace).run(run_id)

    def attempt(self, run_id: str, step: str) -> AttemptRecord:
        return self.record(run_id).steps[step].attempts[-1]

    def value(self, run_id: str, step: str) -> object:
        result = self.record(run_id).steps[step].result
        assert result is not None
        folder = self.workspace / "artifacts" / result.outputs["result"].path / "payload"
        (payload,) = folder.iterdir()
        return json.loads(payload.read_text())

    def ready(self) -> int:
        """Wait until the step ``wait`` runs. Return the process ID of the step."""
        return int(_until(lambda: next(self.shared.glob("*.ready"), None)).stem)

    def reservations(self) -> dict[str, list[str]]:
        file = self.workspace / "compute-gpus.json"
        saved: dict[str, list[str]] = json.loads(file.read_text()) if file.exists() else {}
        return saved


def _until(probe: Callable[[], Path | None]) -> Path:
    deadline = time.monotonic() + _TIMEOUT
    while (found := probe()) is None:
        assert time.monotonic() < deadline, "The step did not get ready"
        time.sleep(0.02)
    return found


@pytest.fixture
def project(tmp_path: Path) -> Project:
    return Project(tmp_path)


def _total(**step: object) -> dict[str, dict[str, object]]:
    return {
        "numbers": {"operation": "numbers", "cache": "reuse"},
        "total": {
            "operation": "total",
            "inputs": {"values": "step://numbers/result"},
            "cache": "reuse",
            "compute": {"gpus": 1},
            **step,
        },
    }


def test_step_runs_in_its_own_process_on_the_gpu_that_forge_found(project: Project) -> None:
    project.gpus("H100 PCIe")
    project.pipeline(_total())
    assert "step output" in project.run("one")

    value = project.value("one", "total")
    assert isinstance(value, dict)
    attempt = project.attempt("one", "total")
    assert value["sum"] == 4
    assert (value["CUDA_VISIBLE_DEVICES"], value["FORGE_WORLD_SIZE"]) == ("GPU-0", "1")
    assert attempt.provider_ids is not None and attempt.request is not None
    ids = {entry["kind"]: entry["id"] for entry in attempt.provider_ids}
    assert ids.keys() == {"process-group", "gpu", "main-port"}
    assert (ids["gpu"], str(ids["main-port"])) == ("GPU-0", value["FORGE_MAIN_PORT"])
    assert (attempt.adapter, attempt.status) == ("local", "succeeded")
    assert attempt.request["device_type"] == "h100"
    assert attempt.log_path is not None
    assert Path(attempt.log_path).read_text() == "step output\n"
    result = project.record("one").steps["total"].result
    assert result is not None and result.receipt is not None and result.reusable
    assert project.attempt("one", "numbers").adapter == "in-process"
    assert project.reservations() == {}

    project.run("two")
    assert project.record("two").steps["total"].attempts == ()


def test_g4_placement_does_not_change_result_key(project: Project) -> None:
    project.gpus("H100 PCIe")

    def key(**compute: object) -> object:
        project.pipeline(_total(compute=compute))
        project.run(run_id := f"run-{len(Workspace(project.workspace).runs()) if ran else 0}")
        ran.append(run_id)
        return project.record(run_id).steps["total"].task_key

    ran: list[str] = []
    found = key(gpus=1)
    assert key(gpus=1, device_type="h100", cpu=1, max_duration="1h") == found
    assert len({found, key(gpus=1, precision="bf16"), key(), key(precision="fp32")}) == 4
    project.gpus("A100-SXM4-80GB", "A100-SXM4-80GB")
    assert key(gpus=1) != found
    assert key(gpus=2) != key(gpus=1)


def test_plan_names_every_part_that_the_machine_cannot_meet(project: Project) -> None:
    steps = _total(compute={"gpus": 1, "cpu": 100_000})
    steps["other"] = {"operation": "numbers", "compute": {"precision": "bf16"}}
    project.pipeline(steps)
    error = project.plan(code=1)
    assert "total  gpus: No GPUs are visible" in error
    assert "total  cpu: Available capacity is" in error
    assert "other  precision: Precision bf16 is unsupported" in error
    assert not project.workspace.exists()

    project.gpus("H100 PCIe", "Tesla T4")
    project.pipeline(_total())
    assert "device_type: Choose a recognized model" in project.plan(code=1)


def test_plan_holds_the_compute_part_and_replay_safe(project: Project) -> None:
    project.pipeline(_total(compute={}))
    steps = project.plan()
    assert isinstance(steps, dict)
    assert steps["total"]["compute"] == {"device_type": "cpu", "precision": None, "world_size": 1}
    assert "compute" not in steps["numbers"]


@pytest.mark.parametrize(
    ("operation", "compute", "outcome", "message"),
    [
        ("fail", {}, "code-failure", "ValueError: The loss is not a number"),
        ("leave", {}, "code-failure", "SystemExit: 0"),
        ("wait", {"max_duration": "8s"}, "timed-out", "The local step reached max_duration"),
    ],
)
def test_failed_step(
    project: Project, operation: str, compute: dict[str, object], outcome: str, message: str
) -> None:
    inputs = {"folder": str(project.shared)} if operation == "wait" else {}
    project.pipeline({"step": {"operation": operation, "inputs": inputs, "compute": compute}})
    error = project.run("one", code=1)
    attempt = project.attempt("one", "step")
    assert (attempt.status, attempt.outcome_class) == ("failed", outcome)
    assert attempt.error == message and message in error
    assert attempt.log_path is not None and attempt.log_path in error
    assert {"fail": message, "leave": "SystemExit: 0", "wait": "waiting"}[operation] in Path(
        attempt.log_path
    ).read_text()
    assert project.record("one").status == "failed"


def test_two_steps_never_share_a_gpu(project: Project) -> None:
    project.gpus("H100 PCIe", "H100 PCIe")
    project.pipeline(
        {
            f"step{i}": {
                "operation": "hold",
                "inputs": {"folder": str(project.shared), "name": str(i)},
                "compute": {"gpus": 1},
            }
            for i in range(4)
        },
        concurrency=4,
    )
    project.run("one")
    values = [project.value("one", f"step{i}") for i in range(4)]
    assert {value[1] for value in values if isinstance(value, list)} == {"GPU-0", "GPU-1"}
    events = [event.event for event in Workspace(project.workspace).logs("one")]
    assert events.count("waiting") >= 1
    assert project.reservations() == {}


def _waiting(project: Project, **step: object) -> None:
    project.gpus("H100 PCIe")
    inputs = {"folder": str(project.shared)}
    project.pipeline(
        {"step": {"operation": "wait", "inputs": inputs, "compute": {"gpus": 1}, **step}}
    )


def _groups(project: Project) -> list[int]:
    ids = project.attempt("one", "step").provider_ids or ()
    return [int(str(entry["id"])) for entry in ids if entry["kind"] == "process-group"]


@pytest.mark.parametrize("replay_safe", [True, False])
@pytest.mark.parametrize("stop", [signal.SIGINT, signal.SIGKILL])
def test_a_stopped_forge_stops_the_step(
    project: Project, stop: signal.Signals, replay_safe: bool
) -> None:
    _waiting(project, replay_safe=replay_safe)
    with project.start(*project.command("one")) as forge:
        project.ready()
        forge.send_signal(stop)
        forge.communicate(timeout=_TIMEOUT)
    assert forge.returncode == (130 if stop == signal.SIGINT else -signal.SIGKILL)
    (project.shared / "go").touch()
    error = project.run("one", "--resume", code=0 if replay_safe else 1)
    assert not any(live_group(group) for group in _groups(project))
    attempts = project.record("one").steps["step"].attempts
    assert (attempts[0].status, attempts[0].outcome_class) == ("failed", "infrastructure-failure")
    assert project.reservations() == {}
    if replay_safe:
        assert [attempt.status for attempt in attempts] == ["failed", "succeeded"]
    else:
        assert "does not permit replay" in error and len(attempts) == 1
        assert "skipped" not in error and "Run one failed" in error


def test_next_forge_ends_a_step_whose_wrapper_died_too(project: Project) -> None:
    _waiting(project, replay_safe=True)
    with project.start(*project.command("one")) as forge:
        step = project.ready()
        (wrapper,) = _children(forge.pid)
        os.kill(wrapper, signal.SIGSTOP)  # It cannot act when the pipe from Forge closes.
        forge.kill()
        forge.wait(_TIMEOUT)
        os.kill(wrapper, signal.SIGKILL)
    (group,) = _groups(project)
    assert step in live_group(group)
    assert len(project.reservations()) == 1
    (project.shared / "go").touch()
    project.run("one", "--resume")
    assert live_group(group) == ()
    assert project.record("one").status == "succeeded"
    assert project.reservations() == {}


def test_impatient_ctrl_c_leaves_the_files_of_a_running_save(project: Project) -> None:
    """Forge can exit before the wrapper does, which then still reads what it kept for the save."""
    _waiting(project, replay_safe=True)
    with project.start(*project.command("one")) as forge:
        project.ready()
        (wrapper,) = _children(forge.pid)
        os.kill(wrapper, signal.SIGSTOP)
        try:
            held = next((project.workspace / "work").iterdir()) / ".saving-a"
            held.mkdir()
            while forge.poll() is None:
                forge.send_signal(signal.SIGINT)
                time.sleep(0.5)
            assert held.exists()
        finally:
            os.kill(wrapper, signal.SIGKILL)


def _children(pid: int) -> list[int]:
    listing = subprocess.check_output(["ps", "-ax", "-o", "pid=,ppid="], text=True)
    return [int(line.split()[0]) for line in listing.splitlines() if line.split()[1] == str(pid)]


def test_cancel_stops_the_step(project: Project) -> None:
    _waiting(project)
    with project.start(*project.command("one")) as forge:
        project.ready()
        project.python("-m", "mivern_forge", "cancel", "one", "--workspace", str(project.workspace))
        forge.communicate(timeout=_TIMEOUT)
    assert forge.returncode == 3
    attempt = project.attempt("one", "step")
    assert (attempt.status, attempt.outcome_class, attempt.cancel_reason) == (
        "cancelled",
        "cancelled",
        "user",
    )
    assert not any(live_group(group) for group in _groups(project))
    assert project.reservations() == {}


def _kill_forge_before_it_reads_the_end(project: Project, **step: object) -> None:
    """Let the wrapper write its record, then kill Forge."""
    project.gpus("H100 PCIe")
    project.write(
        "driver.py",
        """
import os
import signal
import sys

from mivern_forge.cli import main
from mivern_forge.pipeline import runner

runner.read_end = lambda *_, **__: os.kill(os.getpid(), signal.SIGKILL)
main(sys.argv[1:])
""",
    )
    project.pipeline({"step": {"compute": {"gpus": 1}, "cache": "reuse", **step}})
    project.python("driver.py", *project.command("one")[2:], code=-signal.SIGKILL)
    assert project.attempt("one", "step").status == "running"
    assert len(project.reservations()) == 1


@pytest.mark.parametrize("command", ["run", "cancel"])
def test_receipt_that_forge_did_not_accept_completes_the_step(
    project: Project, command: str
) -> None:
    _kill_forge_before_it_reads_the_end(project, operation="numbers")
    if command == "run":
        header, step, end = project.run("one").splitlines()
        assert "Run one of pipeline x, 1 step" in header
        assert "step  reused    verified result of this run" in step
        assert end.endswith("1 step reused")
    else:
        # The step finished before the request, so the request comes too late.
        workspace = ("--workspace", str(project.workspace))
        out, _ = project.python("-m", "mivern_forge", "cancel", "one", *workspace)
        assert out.split() == ["one", "succeeded"]
    assert project.record("one").status == "succeeded"
    assert project.reservations() == {}
    (attempt,) = project.record("one").steps["step"].attempts
    assert (attempt.status, attempt.outcome_class) == ("succeeded", None)
    result = project.record("one").steps["step"].result
    assert result is not None and result.receipt is not None
    project.run("two")
    assert project.record("two").steps["step"].attempts == ()  # It takes the result of run one.


def test_restart_does_not_repeat_a_step_that_failed(project: Project) -> None:
    _kill_forge_before_it_reads_the_end(project, operation="fail", replay_safe=True)
    error = project.run("one", code=1)
    assert "The loss is not a number. The step printed to" in error
    assert project.record("one").status == "failed"
    assert project.attempt("one", "step").outcome_class == "code-failure"
    assert project.reservations() == {}
    assert "explicit pipeline resume" in project.run("one", code=1)
    assert len(project.record("one").steps["step"].attempts) == 1
    project.run("one", "--resume", code=1)
    assert len(project.record("one").steps["step"].attempts) == 2


def test_second_crash_does_not_repeat_a_step_that_failed(project: Project) -> None:
    _kill_forge_before_it_reads_the_end(project, operation="fail", replay_safe=True)
    driver = (
        (project.root / "driver.py")
        .read_text()
        .replace(
            "runner.read_end = lambda *_, **__: ",
            "fail = runner.LocalRunner._fail_compute\n"
            "runner.LocalRunner._fail_compute = lambda *args: fail(*args) or ",
        )
    )
    project.write("driver.py", driver)
    project.python("driver.py", *project.command("one")[2:], code=-signal.SIGKILL)
    logs = project.workspace / "artifacts" / "attempts"
    away = logs.rename(project.shared / "away")
    # The error is in the state, so a run needs no log to go on.
    assert "The loss is not a number" in project.run("one", code=1)
    away.rename(logs)
    assert project.record("one").status == "failed"
    assert len(project.record("one").steps["step"].attempts) == 1


def test_killed_resume_does_not_repeat_an_old_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def stop(*_: Any, **__: Any) -> None:
        raise KeyboardInterrupt

    step = Step("numbers", make_numbers, compute=Compute(), replay_safe=True)
    pipeline = Pipeline("x", [step])
    with monkeypatch.context() as patch, pytest.raises(ValueError, match="No receipt"):
        patch.setattr(
            runner, "read_end", lambda *_, **__: AttemptEnd(None, "cancelled", "No receipt")
        )
        pipeline.run(tmp_path, run_id="one")
    state = StateStore(tmp_path)
    with state.connection(write=True) as db:
        db.execute("UPDATE attempts SET cancel_reason='run-failed'")
    with monkeypatch.context() as patch, pytest.raises(KeyboardInterrupt):
        patch.setattr(runner.LocalRunner, "_check_held_results", stop)
        pipeline.run(tmp_path, run_id="one", resume=True)
    assert pipeline.run(tmp_path, run_id="one").status == "succeeded"


def test_step_with_a_missing_output_file_waits_for_it(project: Project) -> None:
    _kill_forge_before_it_reads_the_end(project, operation="numbers", replay_safe=True)
    (payload,) = project.workspace.glob("artifacts/attempts/*/gen-*/outputs/*/payload/*")
    away = payload.rename(project.shared / "away")
    assert "Restore the files, approve another attempt" in project.run("one", code=1)
    assert project.attempt("one", "step").status == "unknown"
    assert project.reservations() == {}
    # No process is alive, so a cancel has nothing to wait for.
    project.python("-m", "mivern_forge", "cancel", "one", "--workspace", str(project.workspace))
    assert project.record("one").status == "cancelled"
    assert "Restore the files" in project.run("one", "--resume", code=1)
    away.rename(payload)
    project.run("one", "--resume")
    (attempt,) = project.record("one").steps["step"].attempts
    assert attempt.status == "succeeded"


def test_edit_after_planning_stops_only_the_step_that_changed(project: Project) -> None:
    _waiting(project)
    document = yaml.safe_load((project.root / "pipeline.yaml").read_text())
    for name in ("same", "changed"):
        project.write(f"{name}.py", "def step() -> int:\n    return 1\n")
        document["steps"][name] = {
            "operation": {"python": f"./{name}.py:step"},
            "needs": ["step"],
            "compute": {},
        }
    document["steps"]["changed"]["needs"] = ["same"]
    project.write("pipeline.yaml", yaml.safe_dump(document))
    with project.start(*project.command("one")) as forge:
        project.ready()
        project.write("changed.py", "def step( -> int:")
        (project.shared / "go").touch()
        _, error = forge.communicate(timeout=_TIMEOUT)
    assert forge.returncode == 1
    assert project.record("one").steps["same"].status == "succeeded"
    assert "changed.py changed after planning" in error


def test_identity_untraced_files(project: Project) -> None:
    project.write("late.py", "VALUE = 1\n")
    project.write(
        "steps.py",
        "import sys\n\n\ndef count() -> int:\n"
        "    finder = sys.meta_path[-1]\n"
        "    spec = finder.find_spec('late')\n"
        "    module = type(sys)(spec.name)\n"
        "    sys.modules[spec.name] = module\n"
        "    module.__file__ = spec.origin\n"
        "    spec.loader.exec_module(module)\n"
        "    return module.VALUE\n",
    )
    step: dict[str, object] = {"operation": "count", "cache": "reuse", "compute": {}}
    project.pipeline({"count": step})
    project.run("one")
    result = project.record("one").steps["count"].result
    assert result is not None and result.receipt is not None
    assert not result.reusable
    assert result.receipt["untraced_files"] == [str((project.root / "late.py").resolve())]
    warnings = [e.detail for e in Workspace(project.workspace).logs("one") if e.event == "warning"]
    assert any("late.py" in warning for warning in warnings)

    project.pipeline({"count": {**step, "code_dependencies": ["late.py"]}})
    project.run("two")
    result = project.record("two").steps["count"].result
    assert result is not None and result.reusable


_SCRIPT = """
import functools
from pathlib import Path

from mivern_forge import Compute, Pipeline, Step


def twice(function):
    @functools.wraps(function)
    def wrapper(*args, **kwargs):
        return 2 * function(*args, **kwargs)
    return wrapper


@twice
def count(value: int, extra: int = len("ab")) -> int:
    return value + extra


step = Step("count", count, inputs={"value": 1}, compute=Compute(max_duration="1m"), cache="reuse")
"""
_MAIN = "print(Pipeline('x', [step]).run({workspace!r}, run_id={run!r})['count'].value)"


def test_python_script_defines_the_step(project: Project) -> None:
    workspace = str(project.workspace)
    for run in ("one", "two"):
        main = _MAIN.format(workspace=workspace, run=run)
        project.write("script.py", f"{_SCRIPT}\nif __name__ == '__main__':\n    {main}\n")
        assert project.python("script.py")[0] == "6\n"
    assert project.attempt("one", "count").adapter == "local"
    # The step process does not run the code under the main guard, so an edit there changes nothing.
    assert project.record("two").steps["count"].attempts == ()


_CASES = """
import functools
from dataclasses import dataclass
from datetime import datetime

import pandas as pd

from mivern_forge import Compute, DatasetBinding, Pipeline, Preparation, Step
from mivern_forge.adapters.base import current_task_context
from mivern_forge.datasets.table import DatasetInput

from .scale import FACTOR


class _Base:
    @classmethod
    def name(cls) -> str:
        return cls.__name__


class Child(_Base):
    pass


@dataclass
class Settings:
    size: int


def times(value: int) -> int:
    return value * FACTOR


@functools.wraps(times)
def twice(value: int) -> int:
    return 2 * times(value)


doubled = twice
del twice


def show(value: object) -> str:
    return repr(value)


def next_year(value: datetime) -> int:
    return value.year + 1


def count(value: set[str]) -> int:
    return len(value)


def size(value: Settings) -> int:
    return value.size


def workdir() -> list[str]:
    return [path.name for path in current_task_context().workdir.iterdir()]


def rows() -> pd.DataFrame:
    return pd.DataFrame({"text": ["a"]})


def _upper(dataset: pd.DataFrame) -> pd.DataFrame:
    return dataset.assign(text=dataset["text"].str.upper())


def texts(data: DatasetInput) -> list[str]:
    return list(data.to_pandas()["text"])


def main() -> None:
    table = Step("rows", rows)
    dataset = DatasetBinding(table.output, prepare=(Preparation(_upper),))
    calls = [
        (Child.name, {}),
        (doubled, {"value": 3}),
        (show, {"value": "step: hello"}),
        (show, {"value": {"artifact": 1}}),
        (next_year, {"value": datetime(2024, 1, 1)}),
        (count, {"value": set("abcdefgh")}),
        (size, {"value": Settings(4)}),
        (workdir, {}),
        (texts, {"data": dataset}),
    ]
    steps = [table]
    for index, (function, inputs) in enumerate(calls):
        steps.append(Step(f"plain{index}", function, inputs=inputs))
        steps.append(Step(f"compute{index}", function, inputs=inputs, compute=Compute()))
    result = Pipeline("x", steps).run("cases", run_id="one")
    for index in range(len(calls)):
        print(result[f"plain{index}"].value, "|", result[f"compute{index}"].value)


if __name__ == "__main__":
    main()
"""


def test_step_gives_the_same_value_with_and_without_compute(project: Project) -> None:
    (project.root / "package").mkdir()
    project.write("package/__init__.py", "")
    project.write("package/scale.py", "FACTOR = 5\n")
    project.write("package/cases.py", _CASES)
    # Nine sequential compute steps each start fresh Python processes and import Pandas.
    out, _ = project.python("-m", "package.cases", timeout=180)
    pairs = [line.split(" | ") for line in out.splitlines()]
    assert [plain for plain, _ in pairs] == [compute for _, compute in pairs]
    assert [plain for plain, _ in pairs] == [
        "Child",
        "30",
        "'step: hello'",
        "{'artifact': 1}",
        "2025",
        "8",
        "4",
        "[]",
        "['A']",
    ]


def test_step_does_not_run_other_code_than_the_plan_has(project: Project) -> None:
    for folder, value in (("first", 1), ("second", 2)):
        (project.root / folder).mkdir()
        project.write(f"{folder}/found.py", f"VALUE = {value}\n")
    project.write("work.py", "from found import VALUE\n\n\ndef value() -> int:\n    return VALUE\n")
    project.write(
        "script.py",
        """
import sys

sys.path.insert(0, "first")
import work
from mivern_forge import Compute, Pipeline, Step

sys.path.insert(0, "second")
step = Step("value", work.value, cache="reuse", compute=Compute())
if __name__ == "__main__":
    Pipeline("x", [step]).run("runs", run_id="one")
""",
    )
    error = project.python("script.py", code=1)[1]
    assert "Step value finds second/found.py in a new Python process" in error


def test_step_of_a_script_does_not_lose_an_optional_helper(project: Project) -> None:
    (project.root / "extra").mkdir()
    project.write("extra/optional.py", "VALUE = 1\n")
    project.write(
        "script.py",
        """
import sys

from mivern_forge import Compute, Pipeline, Step

try:
    import optional
except ImportError:
    optional = None


def value() -> int:
    return 0 if optional is None else optional.VALUE


step = Step("value", value, cache="reuse", compute=Compute())
if __name__ == "__main__":
    del sys.path[sys.path.index("extra")]
    Pipeline("x", [step]).run("runs", run_id="one")
""",
    )
    run = "import runpy, sys; sys.path.insert(0, 'extra'); "
    run += "runpy.run_path('script.py', run_name='__main__')"
    error = project.python("-c", run, code=1)[1]
    assert "The code of step value is not the same in a new Python process" in error


def test_yaml_step_gets_the_helpers_and_no_unused_adapter(project: Project) -> None:
    (project.root / "sub").mkdir()
    project.write("late.py", "VALUE = 1\n")
    project.write("sub/late.py", "VALUE = 2\n")
    project.write("sub/work.py", "import late\n\n\ndef value() -> int:\n    return late.VALUE\n")
    project.write("echo.py", "def echo(name: str) -> str:\n    return name\n")
    project.write(
        "tool.py",
        "from mivern_forge.adapters.base import Adapter\n\n\nclass Tool(Adapter):\n"
        "    def configuration(self):\n        return {}\n",
    )
    value = {"operation": {"python": "./sub/work.py:value"}}
    document = {
        "apiVersion": "mivern.forge/v1",
        "kind": "Pipeline",
        "name": "x",
        "adapters": {"data": {"python": "./tool.py:Tool"}},
        "steps": {
            # The files that one step declares decide what the imports of all steps find.
            "plain": {**value, "code_dependencies": ["late.py"]},
            "value": {**value, "compute": {}},
            "echo": {
                "operation": {"python": "./echo.py:echo"},
                "inputs": {"name": "data.csv"},
                "cache": "reuse",
                "compute": {},
            },
        },
    }
    project.write("pipeline.yaml", yaml.safe_dump(document))
    project.run("one")
    assert project.value("one", "plain") == project.value("one", "value") == 1
    result = project.record("one").steps["echo"].result
    assert result is not None and result.reusable


def test_edit_of_a_file_that_configures_the_step_gives_no_old_result(project: Project) -> None:
    project.write("scaled.py", "SCALE = 1\n\n\ndef ten() -> int:\n    return 10 * SCALE\n")
    project.pipeline({"step": {"operation": "ten", "cache": "reuse", "compute": {}}})
    document = (project.root / "pipeline.yaml").read_text()
    project.write("pipeline.yaml", document.replace("steps.py", "facade.py"))
    for run, scale in (("one", 2), ("two", 3)):
        project.write(
            "facade.py", f"import scaled\nfrom scaled import ten\n\nscaled.SCALE = {scale}\n"
        )
        project.run(run)
        assert project.value(run, "step") == 10 * scale


def test_script_without_a_main_guard_does_not_run_itself_again(project: Project) -> None:
    main = _MAIN.format(workspace=str(project.workspace), run="one")
    project.write("script.py", f"{_SCRIPT}\n{main}\n")
    error = project.python("script.py", code=1)[1]
    assert "runs a pipeline while a new process loads it" in error
    assert len(project.record("one").steps["count"].attempts) == 1


_TRAINER = """
from pathlib import Path

import pandas as pd

from mivern_forge import Compute, DatasetBinding, Pipeline, Preparation, Resolve, Step
from mivern_forge.adapters.base import ModelExport, TrainingAdapter, current_task_context
from mivern_forge.adapters.training.request import TrainingRequest
from mivern_forge.datasets.contracts import DatasetRequirement, RoleRequirement


class Trainer(TrainingAdapter):
    def __init__(self, scale: int) -> None:
        self.scale = scale

    model_capability = "test"

    def configuration(self):
        return {"scale": self.scale}

    def declaration(self):
        return {"python": f"{__file__}:Trainer", "config": {"scale": self.scale}}

    def requirements(self, method, arguments):
        return {"dataset": DatasetRequirement(roles={"text": RoleRequirement(kind="text")})}

    def train(self, request) -> ModelExport:
        texts = list(request.dataset.to_pandas()["text"])
        folder = current_task_context().workdir / "model"
        folder.mkdir()
        (folder / "model.txt").write_text(f"{texts} {self.scale * request.recipe['epochs']}")
        return ModelExport(folder)


def rows() -> pd.DataFrame:
    return pd.DataFrame({"question": ["a", "b"]})


def upper(dataset: pd.DataFrame) -> pd.DataFrame:
    return dataset.assign(question=dataset["question"].str.upper())


def fields(info: dict[str, object]) -> dict[str, str]:
    return {"text": "question"}


def build(workspace: str) -> None:
    first = Step("rows", rows)
    dataset = DatasetBinding(first.output, fields=Resolve(fields), prepare=(Preparation(upper),))
    request = TrainingRequest(dataset=dataset, recipe={"epochs": 3})
    train = Step("train", Trainer(2).train, inputs={"request": request}, compute=Compute())
    Pipeline("x", [first, train]).run(workspace, run_id="one")
"""


@pytest.mark.parametrize("authored", ["yaml", "module", "script"])
def test_training_adapter_with_a_dataset_binding(project: Project, authored: str) -> None:
    project.write("trainer.py", _TRAINER)
    if authored == "yaml":
        dataset = {
            "from": "step://rows/result",
            "fields": {"resolve": {"python": "./trainer.py:fields"}},
            "prepare": [{"operation": {"python": "./trainer.py:upper"}}],
        }
        document = {
            "apiVersion": "mivern.forge/v1",
            "kind": "Pipeline",
            "name": "x",
            "adapters": {
                "trainer": {"python": "./trainer.py:Trainer", "config": {"scale": 2}},
                "unused": {"type": "pandas"},
            },
            "steps": {
                "rows": {"operation": {"python": "./trainer.py:rows"}},
                "train": {
                    "operation": "trainer.train",
                    "inputs": {"request": {"dataset": dataset, "recipe": {"epochs": 3}}},
                    "compute": {},
                },
            },
        }
        project.write("pipeline.yaml", yaml.safe_dump(document))
        project.run("one")
    elif authored == "module":
        project.python("-c", f"import trainer; trainer.build({str(project.workspace)!r})")
    else:
        main = f"build({str(project.workspace)!r})"
        project.write("trainer.py", f"{_TRAINER}\n\nif __name__ == '__main__':\n    {main}\n")
        project.python("trainer.py")
    result = project.record("one").steps["train"].result
    assert result is not None and result.attempt_id is not None
    assert result.receipt is not None and "untraced_files" not in result.receipt
    folder = project.workspace / "artifacts" / result.outputs["result"].path
    assert next(folder.rglob("model.txt")).read_text() == "['A', 'B'] 6"


_REGISTRY = """
import sys
from pathlib import Path

sys.path.insert(0, {tests!r})
from forge_number_fixture import fixture_registry


def make():
    return fixture_registry(lambda: None)
"""


def test_registered_operation(project: Project) -> None:
    tests = str(Path(__file__).resolve().parent)
    project.write("registry.py", _REGISTRY.format(tests=tests))
    step: dict[str, object] = {"operation": "example.number@1", "params": {"value": 7}}
    document = {
        "apiVersion": "mivern.forge/v1",
        "kind": "Pipeline",
        "name": "x",
        "registry": "./registry.py:make",
        "steps": {
            "plain": {**step, "cache": "never"},
            "number": {**step, "cache": "reuse", "compute": {}},
        },
    }
    project.write("pipeline.yaml", yaml.safe_dump(document))
    project.run("one")
    steps = project.record("one").steps
    assert steps["number"].attempts[0].adapter == "local"
    assert steps["number"].task_key != steps["plain"].task_key
    # The other step has another result key, so its cache setting does not matter here.
    project.run("two")
    assert project.record("two").steps["number"].attempts == ()
    planned = project.plan()
    assert isinstance(planned, dict)
    assert planned["number"]["replay_safe"] is True and "replay_safe" not in planned["plain"]


def make_numbers() -> list[int]:
    return [1, 2]


def sum_numbers(values: list[int]) -> int:
    return sum(values)


def _sum_pipeline() -> Pipeline:
    first = Step("numbers", make_numbers, cache="reuse")
    total = Step("total", sum_numbers, inputs={"values": first.output}, compute=Compute())
    return Pipeline("x", [first, total])


def test_changed_input_stops_the_step_and_marks_its_producer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run = LocalCompute.run

    def corrupt(self: LocalCompute, launch: StepLaunch, *args: Any, **kwargs: Any) -> None:
        ref = launch.inputs["values"]
        (payload,) = (launch.input_stores["values"] / ref.path / "payload").iterdir()
        payload.write_text("[1,3]")
        run(self, launch, *args, **kwargs)

    monkeypatch.setattr(LocalCompute, "run", corrupt)
    with pytest.raises(ValueError, match="digest/size mismatch"):
        _sum_pipeline().run(tmp_path, run_id="one")
    steps = Workspace(tmp_path).run("one").steps
    assert steps["total"].attempts[0].outcome_class == "input-corrupt"
    assert steps["numbers"].status == "invalid"


def save_number() -> FileExport:
    path = Path(current_task_context().workdir, "number.txt")
    path.write_text("1")
    return FileExport(path)


def add_file(values: Path) -> int:
    values.with_name("extra.txt").write_text("1")
    return 0


def test_step_that_adds_a_file_to_its_input_leaves_no_receipt(tmp_path: Path) -> None:
    first = Step("number", save_number)
    second = Step("add", add_file, inputs={"values": first.output}, compute=Compute())
    with pytest.raises(ValueError):
        Pipeline("x", [first, second]).run(tmp_path, run_id="one")
    steps = Workspace(tmp_path).run("one").steps
    assert steps["add"].attempts[0].outcome_class == "input-corrupt"
    assert steps["number"].status == "invalid"
    assert not list(tmp_path.rglob("receipt.json"))


def test_receipt_wins_over_a_late_cancel(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    run = LocalCompute.run

    def finish_first(self: LocalCompute, *args: Any, check_cancelled: Any, **kwargs: Any) -> None:
        run(self, *args, check_cancelled=lambda: None, **kwargs)
        StateStore(tmp_path).cancel("one")
        check_cancelled()

    monkeypatch.setattr(LocalCompute, "run", finish_first)
    assert _sum_pipeline().run(tmp_path, run_id="one").status == "succeeded"


def test_process_that_forge_cannot_identify_blocks_its_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def interrupt(self: LocalCompute, launch: StepLaunch, *_: Any, **__: Any) -> None:
        raise LiveProcessesError("Local attempt still has live processes: (12,)")

    monkeypatch.setattr(LocalCompute, "run", interrupt)
    with pytest.raises(LiveProcessesError):
        _sum_pipeline().run(tmp_path, run_id="one")
    monkeypatch.undo()
    (attempt,) = StateStore(tmp_path).open_attempts("local")
    allocator = tmp_path / "compute-gpus.json"
    allocator.write_text(json.dumps({attempt.attempt_id: ["GPU-0"], "leaked": ["GPU-1"]}))

    unknown = Recovery("unknown", (12,), "Cannot verify process identity or environment")
    monkeypatch.setattr(runner, "recover_attempt", lambda *_: unknown)
    with pytest.raises(ValueError, match="Process IDs: 12. Stop the process"):
        _sum_pipeline().run(tmp_path, run_id="one", resume=True)
    assert json.loads(allocator.read_text()) == {attempt.attempt_id: ["GPU-0"]}
    assert Workspace(tmp_path).run("one").steps["total"].attempts[0].status == "unknown"
    # Another run is free to go on.
    assert _sum_pipeline().run(tmp_path, run_id="two").status == "succeeded"

    monkeypatch.undo()
    with pytest.raises(ValueError, match="does not permit replay"):
        _sum_pipeline().run(tmp_path, run_id="one", resume=True)
    assert json.loads(allocator.read_text()) == {}


def test_cancel_waits_for_a_process_that_forge_cannot_identify(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def interrupt(*_: Any, **__: Any) -> None:
        StateStore(tmp_path).cancel("one")
        raise LiveProcessesError("Cannot list the saved process group")

    monkeypatch.setattr(LocalCompute, "run", interrupt)
    with pytest.raises(ValueError, match="Stop the process, then try again"):
        _sum_pipeline().run(tmp_path, run_id="one")
    state = StateStore(tmp_path)
    assert state.pending_cancels() == ["one"]
    assert main(["cancel", "one", "--workspace", str(tmp_path)]) == 0
    assert Workspace(tmp_path).run("one").status == "cancelled"
    assert state.open_attempts("local") == []


def test_cancel_during_recovery_waits_for_a_process_of_another_step(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def interrupt(*_: Any, **__: Any) -> None:
        raise LiveProcessesError("Cannot list the saved process group")

    monkeypatch.setattr(LocalCompute, "run", interrupt)
    with pytest.raises(LiveProcessesError):
        _sum_pipeline().run(tmp_path, run_id="one")
    state = StateStore(tmp_path)
    assert state.finish_run("one", error="Another step failed") == "running"
    unknown = Recovery("unknown", (12,), "Cannot verify process identity or environment")
    with monkeypatch.context() as patch:
        patch.setattr(runner, "recover_attempt", lambda *_: unknown)
        assert main(["cancel", "one", "--workspace", str(tmp_path)]) == 1
    assert state.pending_cancels() == ["one"]
    assert main(["cancel", "one", "--workspace", str(tmp_path)]) == 0
    assert Workspace(tmp_path).run("one").status == "cancelled"


def test_receipt_after_a_crash_replaces_a_result_whose_store_is_away(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    step = Step("numbers", make_numbers, compute=Compute(), replay_safe=True)
    pipeline = Pipeline("x", [step])
    spec, registry = pipeline._compile(SourceInventory(pipeline.base_dir))
    disk, workspace = tmp_path / "disk", tmp_path / "runs"

    def run(store: FileArtifactStore | None = None) -> None:
        local = runner.LocalRunner(workspace, registry, store)
        local.run_spec(spec, base_dir=pipeline.base_dir, run_id="one")

    def interrupt(*_: Any, **__: Any) -> None:
        raise KeyboardInterrupt

    run(FileArtifactStore(disk, registry.contracts))
    disk.rename(tmp_path / "away")
    with monkeypatch.context() as patch, pytest.raises(KeyboardInterrupt):
        patch.setattr(runner, "read_end", interrupt)
        run()
    run()
    record = Workspace(workspace).run("one").steps["numbers"]
    assert record.result is not None and len(record.attempts) == 2
    assert record.result.attempt_id == record.attempts[-1].attempt_id


def test_cancel_before_the_step_starts_runs_no_step_code(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    save = StateStore.save_process

    def save_and_cancel(self: StateStore, *args: Any) -> None:
        save(self, *args)
        self.cancel("one")

    monkeypatch.setattr(StateStore, "save_process", save_and_cancel)
    assert _sum_pipeline().run(tmp_path, run_id="one").status == "cancelled"
    assert not list(tmp_path.glob("artifacts/attempts/*/start.json"))


def test_failure_of_another_step_stops_the_step(project: Project) -> None:
    project.pipeline(
        {
            "step": {
                "operation": "wait",
                "inputs": {"folder": str(project.shared)},
                "compute": {},
            },
            "bad": {"operation": "fail"},
        },
        concurrency=2,
    )
    assert "The loss is not a number" in project.run("one", code=1)
    record = project.record("one")
    assert record.status == "failed"
    for attempt in record.steps["step"].attempts:
        assert (attempt.status, attempt.cancel_reason) == ("cancelled", "run-failed")


@pytest.mark.parametrize("origin", ["saved", "missing", "other-run"])
def test_recovery_attributes_a_failed_run_to_the_original_step(
    project: Project, origin: str
) -> None:
    with (project.root / "steps.py").open("a", encoding="utf-8") as source:
        source.write(
            "\ndef inproc(folder: str) -> int:\n"
            "    from pathlib import Path\n"
            "    import time\n"
            "    deadline = time.monotonic() + 15\n"
            "    while not list(Path(folder).glob('*.ready')):\n"
            "        if time.monotonic() >= deadline:\n"
            "            raise AssertionError('compute step did not get ready')\n"
            "        time.sleep(0.02)\n"
            "    raise KeyError('origin')\n"
        )
    project.pipeline(
        {
            "inproc": {"operation": "inproc", "inputs": {"folder": str(project.shared)}},
            "comp": {"operation": "wait", "inputs": {"folder": str(project.shared)}, "compute": {}},
        },
        concurrency=2,
    )
    project.write(
        "driver.py",
        "import os, sys\n"
        "from mivern_forge.cli import main\n"
        "from mivern_forge.pipeline.state import StateStore\n"
        "StateStore.finish_run = lambda *args, **kwargs: os._exit(19)\n"
        "raise SystemExit(main(sys.argv[1:]))\n",
    )
    project.python("driver.py", *project.command("one")[2:], code=19)
    record = project.record("one")
    (comp,) = record.steps["comp"].attempts
    assert (comp.status, comp.cancel_reason) == ("cancelled", "run-failed")
    (inproc,) = record.steps["inproc"].attempts
    assert inproc.error == "KeyError: 'origin'"
    if origin == "missing":
        with StateStore(project.workspace).connection(write=True) as db:
            db.execute("UPDATE attempts SET error=NULL WHERE attempt_id=?", (inproc.attempt_id,))
    run = "two" if origin == "other-run" else "one"
    error = project.run(run, code=1)
    assert "forge: Step comp failed" not in error
    if origin == "missing":
        assert error == "forge: Another pipeline task stopped the run\n"
    else:
        assert error.count("forge: Step inproc failed. KeyError: 'origin'\n") == 1
        assert f"forge show {run}" in error
        if origin == "other-run":
            assert "forge show one" not in error


def test_run_goes_on_after_only_a_step_in_the_forge_process_failed(project: Project) -> None:
    with (project.root / "steps.py").open("a", encoding="utf-8") as source:
        source.write(
            "\ndef once(folder: str) -> int:\n"
            "    from pathlib import Path\n"
            "    marker = Path(folder) / 'tried'\n"
            "    if not marker.exists():\n"
            "        marker.touch()\n"
            "        raise KeyError('origin')\n"
            "    return 1\n"
        )
    inputs = {"folder": str(project.shared)}
    project.pipeline({"once": {"operation": "once", "inputs": inputs, "replay_safe": True}})
    project.write(
        "driver.py",
        "import os, sys\n"
        "from mivern_forge.cli import main\n"
        "from mivern_forge.pipeline.state import StateStore\n"
        "StateStore.finish_run = lambda *args, **kwargs: os._exit(19)\n"
        "raise SystemExit(main(sys.argv[1:]))\n",
    )
    project.python("driver.py", *project.command("one")[2:], code=19)
    assert project.record("one").steps["once"].status == "failed"
    project.run("one")
    assert project.record("one").status == "succeeded"


def test_cancel_after_forge_died(project: Project) -> None:
    _waiting(project)
    with project.start(*project.command("one")) as forge:
        project.ready()
        forge.kill()
    project.python("-m", "mivern_forge", "cancel", "one", "--workspace", str(project.workspace))
    assert project.record("one").status == "cancelled"
    assert not any(live_group(group) for group in _groups(project))
    assert project.reservations() == {}


def test_pipeline_document_keeps_step_compute() -> None:
    steps = _sum_pipeline().to_document()["steps"]
    assert isinstance(steps, dict) and isinstance(steps["total"], dict)
    assert steps["total"]["compute"] == {"gpus": 0}


def test_pipeline_document_keeps_several_nodes() -> None:
    compute = Compute(nodes=2, gpus=4)
    pipeline = Pipeline("x", [Step("numbers", make_numbers, compute=compute)])
    steps = pipeline.to_document()["steps"]
    assert isinstance(steps, dict) and isinstance(steps["numbers"], dict)
    assert steps["numbers"]["compute"] == {"nodes": 2, "gpus": 4}
    (loaded,) = load_pipeline_document(pipeline.to_document(), base_dir=".").steps
    assert loaded.compute == compute


def _module_step(value: int) -> int:
    return value


def test_function_that_a_new_process_cannot_find_is_refused(tmp_path: Path) -> None:
    def local(value: int) -> int:
        return value

    for function in (local, _module_step):
        step = Step("count", function, inputs={"value": 1}, compute=Compute())
        with pytest.raises(ValueError, match="loads it from its file by name"):
            Pipeline("x", [step]).plan(tmp_path)


def test_private_adapter_method_is_refused_in_the_plan(tmp_path: Path) -> None:
    class Tool(Adapter):
        def configuration(self) -> dict[str, JsonValue]:
            return {}

        def _hidden(self) -> int:
            return 1

    step = Step("hidden", Tool()._hidden, compute=Compute())
    with pytest.raises(ValueError, match="public method"):
        Pipeline("x", [step]).plan(tmp_path)


def test_compute_needs_the_right_values() -> None:
    assert Compute(max_duration="4h").request().max_duration == 4 * 3600
    for wrong in ({"gpus": -1}, {"gpu": 1}, {"max_duration": "4"}, {"cpu": 0}):
        with pytest.raises(ValueError):
            Compute(**wrong)
