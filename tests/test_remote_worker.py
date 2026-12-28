"""The worker wrapper, run by real processes on a provider that lives on this machine."""

from __future__ import annotations

import importlib
import json
import os
import signal
import subprocess
import sys
import time
from collections.abc import Callable, Iterator, Mapping
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from importlib.metadata import version
from pathlib import Path
from types import SimpleNamespace
from typing import cast

import pytest
import yaml
from remote_fakes import APP_KIND, CALL_KIND, FakeProvider

from mivern_forge.compute.acceptance import ReceiptAcceptance, accept_receipt, read_outcome
from mivern_forge.compute.checkpoints import SearchStopped
from mivern_forge.compute.records import (
    AttemptIdentity,
    CheckpointLocation,
    CheckpointSource,
    ComputeRequest,
    Outcome,
    Receipt,
)
from mivern_forge.compute.remote import (
    AttemptLimits,
    Content,
    ProviderUnavailable,
    RemoteJob,
    RemoteTask,
    WorkerFiles,
    generations,
)
from mivern_forge.compute.remote_job import build_remote_job
from mivern_forge.compute.remote_worker import _RetryWindow, _Start, _WorkerFileReads
from mivern_forge.compute.steps import StepLaunch, new_attempt
from mivern_forge.compute.worker import SentCode, StepTask, _check_contracts, _InputFailed
from mivern_forge.config import load_pipeline
from mivern_forge.pipeline.artifacts import (
    ArtifactManifest,
    ArtifactRef,
    ContractRegistry,
    canonical_bytes,
    digest,
)
from mivern_forge.pipeline.identity_environment import SourceInventory
from mivern_forge.pipeline.planning import PlannedStep, compile_pipeline_spec

DIGEST = "sha256:" + "a" * 64
IMAGE = f"registry.example/trainer@{DIGEST}"
_STEPS = """
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

from helper import add

from mivern_forge import FileExport

print("step file loads")


def numbers() -> list[int]:
    print("step output")
    return [1, 2]


def save() -> FileExport:
    from mivern_forge.adapters.base import current_task_context

    path = Path(current_task_context().workdir, "saved.txt")
    path.write_text("1")
    return FileExport(path)


def mark_file(values: Path) -> int:
    print("step code runs")
    return 0


def total(values: list[int], extra: int = 1) -> int:
    return add(sum(values), extra)


def fail() -> int:
    raise ValueError("The loss is not a number")


def look(folder: str) -> dict[str, object]:
    Path(folder, f"{os.getpid()}.ran").touch()
    return {"environment": dict(os.environ), "cwd": os.getcwd(), "path": sys.path}


def mark(values: list[int]) -> int:
    print("step code runs")
    return 0


def _input() -> Path:
    from mivern_forge.adapters.base import current_task_context

    (folder,) = current_task_context().inputs.values()
    (payload,) = Path(folder).iterdir()
    return payload


def change_input(values: list[int]) -> int:
    payload = _input()
    payload.chmod(0o644)
    payload.write_text("[1,3]")
    return 0


def vandal(values: list[int]) -> list[str]:
    payload = _input()
    mount = next(path.parent for path in payload.parents if path.name == "attempts")
    errors = []
    for change in (
        lambda: payload.write_text("[1,3]"),
        payload.unlink,
        lambda: payload.with_name("new").touch(),
        lambda: (mount / "attempts/other").mkdir(),
    ):
        try:
            change()
        except OSError as error:
            errors.append(type(error).__name__)
    return errors


def wait(folder: str) -> int:
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(600)"])
    mark = Path(folder, f"{os.getpid()}.new")
    mark.write_text(str(child.pid))
    mark.rename(mark.with_suffix(".ran"))
    print("the step waits")
    while not Path(folder, "go").exists():
        time.sleep(0.02)
    child.kill()
    print("the step goes on \u00e9")
    return 1
"""


class Project:
    """One project with its provider. A test submits single steps, as the runner will do."""

    def __init__(self, folder: Path) -> None:
        self.root = folder / "project"
        self.shared = folder / "shared"
        self.workspace = folder / "runs"
        for path in (self.root, self.shared, self.workspace):
            path.mkdir()
        self.provider = FakeProvider(folder / "provider")
        self.files = self.provider.files
        self.write("steps.py", _STEPS)
        self.write("helper.py", "def add(a: int, b: int) -> int:\n    return a + b\n")

    def write(self, name: str, content: str) -> Path:
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
        return path

    def plan(self, steps: Mapping[str, Mapping[str, object]], **document: object) -> PlannedStep:
        """Plan the pipeline and return its last step."""
        content = {
            "apiVersion": "mivern.forge/v1",
            "kind": "Pipeline",
            "name": "x",
            "steps": steps,
            **document,
        }
        path = self.write("pipeline.yaml", yaml.safe_dump(content, sort_keys=False))
        pipeline = load_pipeline(path)
        spec, registry = pipeline._compile(SourceInventory(pipeline.base_dir))
        return compile_pipeline_spec(spec, pipeline.base_dir, registry).steps[-1]

    def step(self, name: str, file: str = "steps.py", **settings: object) -> PlannedStep:
        step = {"operation": {"python": f"./{file}:{name}"}, "compute": {}, **settings}
        return self.plan({name: step})

    def waiting(self, **settings: object) -> PlannedStep:
        """Plan a step that ignores signals, starts a child and runs until ``go``."""
        return self.step("wait", "steps.py", inputs={"folder": str(self.shared)}, **settings)

    def go(self) -> None:
        (self.shared / "go").touch()

    def children(self) -> list[int]:
        return [int(path.read_text()) for path in self.shared.glob("*.ran")]

    def reader(self, name: str, source: str = "numbers", **inputs: object) -> PlannedStep:
        """Plan a step that reads the output of another one."""
        first: dict[str, object] = {"operation": {"python": f"./steps.py:{source}"}, "compute": {}}
        step: dict[str, object] = {
            "operation": {"python": f"./steps.py:{name}"},
            "inputs": {"values": f"step://{source}/result", **inputs},
            "compute": {},
        }
        return self.plan({source: first, name: step})

    def input(self, source: str = "numbers") -> tuple[Receipt, StepLaunch]:
        """Run a step on the provider, which saves an input for ``reader``."""
        launch = self.launch(self.step(source))
        return self.run(launch), launch

    def volume(self) -> dict[str, bytes]:
        """Return the content of every file in the file location."""
        root = self.provider.root / "volume"
        return {
            path.relative_to(root).as_posix(): path.read_bytes()
            for path in root.rglob("*")
            if path.is_file() and not path.name.startswith(".")
        }

    def launch(
        self, step: PlannedStep, inputs: Mapping[str, ArtifactRef] | None = None, **request: object
    ) -> StepLaunch:
        assert step.compute is not None
        limits = {"image": IMAGE, "max_queue_time": 60.0, "max_duration": 60.0}
        compute = replace(
            step.compute, request=step.compute.request.model_copy(update=limits | request)
        )
        inputs = dict(inputs or {})
        key = f"{step.name}-{time.time_ns():x}"
        return StepLaunch(
            step=step,
            compute=compute,
            attempt=new_attempt("one", step.name, step.task_key(inputs), key),
            inputs=inputs,
            input_stores={},
            checkpoints=CheckpointSource(
                location=CheckpointLocation(
                    kind=self.files.kind, identity_json=dict(self.files.identity)
                )
            ),
        )

    def build(self, launch: StepLaunch, *, margin: float = 0, late: float = 0) -> RemoteJob:
        submitted = datetime.now(UTC) - timedelta(seconds=late)
        limits = AttemptLimits.at_submit(submitted, launch.request, finish_margin=margin)
        return build_remote_job(launch, limits, workspace=self.workspace)

    def submit(self, launch: StepLaunch, *, margin: float = 0, late: float = 0) -> str:
        ids: dict[str, str] = {}
        self.provider.submit(self.build(launch, margin=margin, late=late), ids.__setitem__, print)
        assert ids.keys() == {APP_KIND, CALL_KIND}
        return ids[CALL_KIND]

    def run(self, launch: StepLaunch) -> Receipt:
        """Run a step to its end and accept its result."""
        call = self.submit(launch)
        status = self.provider.wait(call)
        assert status.succeeded, (self.provider.output(call), self.outcomes(launch))
        return self.receipt(launch)

    def attempts(self, launch: StepLaunch) -> list[AttemptIdentity]:
        return [
            launch.attempt.model_copy(update={"generation": generation})
            for generation in generations(self.files, launch.attempt.execution_key)
        ]

    def accept(self, launch: StepLaunch, attempt: AttemptIdentity) -> ReceiptAcceptance:
        return accept_receipt(
            self.files,
            attempt,
            launch.request,
            outputs=launch.step.operation.outputs,
            producer=launch.producer,
        )

    def receipts(self, launch: StepLaunch) -> list[Receipt]:
        found = (self.accept(launch, attempt).receipt for attempt in self.attempts(launch))
        return [receipt for receipt in found if receipt is not None]

    def receipt(self, launch: StepLaunch) -> Receipt:
        (receipt,) = self.receipts(launch)
        return receipt

    def outcomes(self, launch: StepLaunch) -> list[Outcome]:
        found = (read_outcome(self.files, attempt).record for attempt in self.attempts(launch))
        return sorted(
            (outcome for outcome in found if outcome is not None), key=lambda item: item.started_at
        )

    def classes(self, launch: StepLaunch) -> list[str]:
        return [outcome.outcome_class for outcome in self.outcomes(launch)]

    def value(self, launch: StepLaunch, name: str = "result") -> object:
        path = self.receipt(launch).outputs[name].ref.path
        (payload,) = self.files.list(f"{path}/payload")
        content = self.files.read(payload)
        assert content is not None
        return json.loads(content)

    def ran(self) -> int:
        """Return how many processes ran the code of a step that leaves a mark."""
        return len(list(self.shared.glob("*.ran")))


def until(condition: Callable[[], bool], timeout: float = 30) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline
        time.sleep(0.02)


def alive(pid: int) -> bool:
    state = subprocess.run(("ps", "-o", "stat=", "-p", str(pid)), capture_output=True, text=True)
    # The system can take a moment to clear away a process that has ended.
    return state.stdout.strip()[:1] not in ("", "Z")


@pytest.fixture(params=[False, True], ids=["mounted", "unmounted"])
def project(
    request: pytest.FixtureRequest, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Iterator[Project]:
    empty = tmp_path / "modal.toml"
    empty.touch()
    monkeypatch.setenv("MODAL_CONFIG_PATH", str(empty))
    for name in ("MODAL_TOKEN_ID", "MODAL_TOKEN_SECRET", "HF_TOKEN", "HUGGING_FACE_HUB_TOKEN"):
        monkeypatch.delenv(name, raising=False)
    project = Project(tmp_path)
    project.provider.change(unmounted_files=request.param)
    monkeypatch.syspath_prepend(str(project.root))
    before = set(sys.modules)
    importlib.invalidate_caches()
    yield project
    project.provider.close()
    for name in set(sys.modules) - before:
        module = getattr(sys.modules[name], "__file__", None)
        if module is not None and Path(module).is_relative_to(tmp_path):
            del sys.modules[name]


def test_step_on_a_worker(project: Project) -> None:
    receipt, launch = project.input()
    folder = f"attempts/{launch.attempt.execution_key}/gen-{receipt.generation}"
    log = project.files.read(f"{folder}/log.txt")
    assert log is not None and b"step output" in log
    assert (receipt.image, receipt.code_sha256) == (DIGEST, launch.producer.code_sha256)
    assert receipt.forge_version == version("mivern-forge") and receipt.untraced_files == ()

    second = project.launch(
        project.reader("total", extra=4), {"values": receipt.outputs["result"].ref}
    )
    project.run(second)
    assert project.value(second) == 7


def test_environment_of_the_step(project: Project) -> None:
    project.provider.change(environment={"IMAGE_VARIABLE": "1"})
    launch = project.launch(project.step("look", inputs={"folder": str(project.shared)}))
    project.run(launch)
    value = project.value(launch)
    assert isinstance(value, dict)
    environment, path, cwd = value["environment"], value["path"], value["cwd"]
    # macOS adds the last two on its own.
    assert environment.keys() - {"__CF_USER_TEXT_ENCODING", "LC_CTYPE"} == {
        "PATH",
        "TMPDIR",
        "IMAGE_VARIABLE",
        "PYTHONPATH",
        "CUDA_VISIBLE_DEVICES",
        "FORGE_CHECKPOINT_DIR",
        "FORGE_EXECUTION_KEY",
        "FORGE_NODE_RANK",
        "FORGE_NUM_NODES",
        "FORGE_NODE_ADDRS",
        "FORGE_MAIN_ADDR",
        "FORGE_MAIN_PORT",
        "FORGE_PROCS_PER_NODE",
        "FORGE_WORLD_SIZE",
    }
    assert environment["PYTHONPATH"].split(os.pathsep)[0] == cwd == path[0]
    assert not any(entry.startswith(str(project.root)) for entry in path)


@pytest.mark.parametrize("problem", ["gpu", "source", "missing-source", "forge"])
def test_g4_placement_does_not_change_result_key(project: Project, problem: str) -> None:
    """A worker with another GPU model or another source file runs no step code."""
    step = project.step("look", inputs={"folder": str(project.shared)})
    launch = project.launch(step)
    if problem == "gpu":
        project.provider.gpus("T4")
        launch = project.launch(step, gpus_per_node=1, device_type="l4")
    project.provider.change(hold_start=True)
    call = project.submit(launch)
    sent = project.provider.root / "jobs" / call / "files"
    if problem == "source":
        with (sent / "code/helper.py").open("a") as file:
            file.write("# another version\n")
    elif problem == "missing-source":
        (sent / "code/helper.py").unlink()
    elif problem == "forge":
        with (sent / "forge/mivern_forge/__main__.py").open("a") as file:
            file.write("# another version\n")
    project.provider.change(hold_start=False)
    assert project.provider.wait(call).succeeded is False
    (outcome,) = project.outcomes(launch)
    assert project.ran() == 0 and project.receipts(launch) == []
    if problem == "gpu":
        assert outcome.outcome_class == "infrastructure-failure"
        assert outcome.message == "The worker has 1 x t4, and the plan has 1 x l4"
        assert (outcome.device.device_type, outcome.device.count) == ("t4", 1)
    else:
        assert outcome.outcome_class == "code-failure"
        name = "forge/mivern_forge/__main__.py" if problem == "forge" else "code/helper.py"
        assert name in outcome.message


def test_step_gets_the_planned_gpus(project: Project) -> None:
    project.provider.gpus("L4", "L4")
    step = project.step("look", inputs={"folder": str(project.shared)})
    launch = project.launch(step, gpus_per_node=2, device_type="l4")
    receipt = project.run(launch)
    assert (receipt.device.device_type, receipt.device.count) == ("l4", 2)
    value = project.value(launch)
    assert isinstance(value, dict)
    assert value["environment"]["CUDA_VISIBLE_DEVICES"] == "GPU-0,GPU-1"
    assert value["environment"]["FORGE_WORLD_SIZE"] == "2"


def test_identity_image(project: Project, tmp_path: Path) -> None:
    """An installed module that hides a sent one stops the attempt before step code runs."""
    project.write("tools/shape.py", "def side() -> int:\n    return 3\n")
    project.write(
        "square.py",
        "from pathlib import Path\n\nfrom tools.shape import side\n\n\n"
        "def area(folder: str) -> int:\n"
        "    Path(folder, 'x.ran').touch()\n    return side() ** 2\n",
    )
    step = project.step("area", "square.py", inputs={"folder": str(project.shared)})
    launch = project.launch(step)
    project.run(launch)
    assert project.value(launch) == 9 and project.ran() == 1

    # Python prefers a package with an __init__.py to a sent folder without one.
    installed = tmp_path / "image/tools"
    installed.mkdir(parents=True)
    (installed / "__init__.py").touch()
    (installed / "shape.py").write_text("def side() -> int:\n    return 5\n")
    project.provider.change(environment={"PYTHONPATH": str(installed.parent)})
    launch = project.launch(step)
    assert not project.provider.wait(project.submit(launch)).succeeded
    (outcome,) = project.outcomes(launch)
    assert outcome.outcome_class == "code-failure" and project.ran() == 1
    assert "Module tools.shape leads to" in outcome.message


@pytest.mark.parametrize("replay_safe", [True, False])
@pytest.mark.parametrize("stop", [signal.SIGKILL, signal.SIGINT])
def test_g9_provider_restart_follows_replay_rule(
    project: Project, replay_safe: bool, stop: signal.Signals
) -> None:
    project.provider.change(restarts=1)
    launch = project.launch(project.waiting(replay_safe=replay_safe))
    call = project.submit(launch)
    until(lambda: project.ran() == 1)
    (child,) = project.children()
    project.provider.signal(call, stop)
    if replay_safe:
        until(lambda: project.ran() == 2)
    project.go()
    status = project.provider.wait(call)
    assert not alive(child) and project.provider.containers(call) == 2
    # An interrupt leaves time for an outcome, and a kill does not.
    first = [] if stop == signal.SIGKILL else ["infrastructure-failure"]
    reason = "ended without a result. infrastructure-failure. The provider stopped the worker"
    assert (reason in project.provider.output(call)) == bool(first)
    if replay_safe:
        assert status.succeeded and project.classes(launch) == first
        marker = project.provider.marker(launch.attempt.execution_key)
        assert marker is not None and marker.provider_job_id == call
        assert project.receipt(launch).generation != marker.generation
    else:
        assert not status.succeeded and project.ran() == 1
        assert project.receipts(launch) == []
        assert project.classes(launch) == [*first, "replay-refused"]


def test_g9_restart_after_the_receipt_ends_with_success(project: Project) -> None:
    project.provider.change(restarts=1, hold_end=True)
    launch = project.launch(project.step("look", inputs={"folder": str(project.shared)}))
    call = project.submit(launch)
    until(lambda: project.receipts(launch) != [])
    receipt = project.receipt(launch)
    directory = f"attempts/{launch.attempt.execution_key}/gen-{receipt.generation}"
    project.provider.change(
        hidden_from_mount=f"{directory}/receipt.json", worker_list_failures={directory: 1}
    )
    project.provider.signal(call, signal.SIGKILL)
    until(lambda: project.provider.containers(call) == 2)
    project.provider.change(hold_end=False)
    assert project.provider.wait(call).succeeded
    assert project.receipt(launch) == receipt
    assert project.ran() == 1 and project.outcomes(launch) == []


def test_worker_retries_receipt_discovery_and_input_listing(project: Project) -> None:
    receipt, _ = project.input()
    ref = receipt.outputs["result"].ref
    launch = project.launch(project.reader("total"), {"values": ref})
    project.provider.change(
        worker_list_failures={
            f"attempts/{launch.attempt.execution_key}": 1,
            f"{ref.path}/payload": 1,
        }
    )
    project.run(launch)
    assert project.value(launch) == 4


def test_slow_successful_receipt_listing_allows_the_first_start(project: Project) -> None:
    launch = project.launch(project.step("numbers"))
    project.provider.change(worker_list_delays={f"attempts/{launch.attempt.execution_key}": 11})
    project.run(launch)
    assert project.value(launch) == [1, 2]


@pytest.mark.parametrize("fault", ["read", "late-list", "slow-list", "no-read", "no-list"])
def test_restart_confirms_a_receipt_before_claiming(project: Project, fault: str) -> None:
    project.provider.change(restarts=1, hold_end=True)
    step = project.step("look", inputs={"folder": str(project.shared)}, replay_safe=True)
    launch = project.launch(step)
    call = project.submit(launch)
    until(lambda: project.receipts(launch) != [])
    receipt = project.receipt(launch)
    directory = f"attempts/{launch.attempt.execution_key}/gen-{receipt.generation}"
    path = f"{directory}/receipt.json"
    project.provider.change(
        worker_read_failures={path: 10 if fault == "no-read" else int(fault == "read")},
        worker_list_failures={directory: 10 if fault == "no-list" else int(fault == "late-list")},
        worker_list_delays={f"attempts/{launch.attempt.execution_key}": 11}
        if fault == "slow-list"
        else {},
        clock_offset=5000 if fault == "late-list" else 0,
    )
    project.provider.signal(call, signal.SIGKILL)
    until(lambda: project.provider.containers(call) == 2)
    project.provider.change(hold_end=False)
    assert project.provider.wait(call).succeeded == (not fault.startswith("no-"))
    assert project.receipts(launch) == [receipt]
    assert project.ran() == 1
    assert project.classes(launch) == (
        ["infrastructure-failure"] if fault.startswith("no-") else []
    )


def test_listing_retry_stops_at_the_attempt_limit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    elapsed = 0.0
    attempts: list[float] = []

    def sleep(seconds: float) -> None:
        nonlocal elapsed
        elapsed += seconds

    def list_files(path: str) -> dict[str, int]:
        attempts.append(elapsed)
        raise ProviderUnavailable(path)

    files = cast(
        WorkerFiles, SimpleNamespace(mount=tmp_path, read=None, fetch=None, list=list_files)
    )
    monkeypatch.setattr("mivern_forge.compute.remote_worker.time.sleep", sleep)
    with pytest.raises(SearchStopped):
        _WorkerFileReads(files, _RetryWindow(lambda: 2 - elapsed, SearchStopped)).list(
            "attempts/one"
        )
    assert attempts == [0, 1]
    assert elapsed == 2


def test_step_listing_still_rejects_an_answer_after_its_deadline(tmp_path: Path) -> None:
    elapsed = 0.0

    def list_files(path: str) -> dict[str, int]:
        nonlocal elapsed
        elapsed += 3
        return {path: 0}

    files = cast(
        WorkerFiles, SimpleNamespace(mount=tmp_path, read=None, fetch=None, list=list_files)
    )
    with pytest.raises(SearchStopped):
        _WorkerFileReads(files, _RetryWindow(lambda: 2 - elapsed, SearchStopped)).list(
            "inputs/payload"
        )


def test_input_fetch_stops_at_the_attempt_limit(project: Project) -> None:
    receipt, _ = project.input()
    ref = receipt.outputs["result"].ref
    launch = project.launch(project.reader("mark"), {"values": ref})
    project.provider.change(hold_fetch=f"{ref.path}/payload/")
    call = project.submit(launch)
    until(lambda: (project.provider.root / "fetch-held").is_file())
    project.provider.change(clock_offset=61)
    assert not project.provider.wait(call).succeeded
    (outcome,) = project.outcomes(launch)
    assert outcome.outcome_class == "timed-out" and outcome.exit_code is None
    assert project.receipts(launch) == []


def test_input_fetch_without_an_answer_is_an_infrastructure_failure(project: Project) -> None:
    receipt, _ = project.input()
    ref = receipt.outputs["result"].ref
    launch = project.launch(project.reader("mark"), {"values": ref})
    project.provider.change(silent=("fetch",))
    assert not project.provider.wait(project.submit(launch)).succeeded
    (outcome,) = project.outcomes(launch)
    assert outcome.outcome_class == "infrastructure-failure" and outcome.exit_code is None
    assert "Input values failed its check" in outcome.message


@pytest.mark.parametrize("replay_safe", [True, False])
@pytest.mark.parametrize("late", [6, 5000])
def test_g9_late_first_start_runs_no_step_code(
    project: Project, replay_safe: bool, late: int
) -> None:
    project.provider.change(hold_end=True)
    step = project.step("look", inputs={"folder": str(project.shared)}, replay_safe=replay_safe)
    launch = project.launch(step, max_queue_time=5.0)
    project.provider.change(clock_offset=late)
    call = project.submit(launch)
    until(lambda: len(project.outcomes(launch)) == 1)
    project.provider.start_again(call)
    until(lambda: len(project.outcomes(launch)) == 2)
    project.provider.change(hold_end=False)
    assert not project.provider.wait(call).succeeded
    assert project.classes(launch) == ["infrastructure-failure"] * 2
    assert project.ran() == 0 and project.receipts(launch) == []


@pytest.mark.parametrize("replay_safe", [True, False])
def test_g9_overlapping_starts(project: Project, replay_safe: bool) -> None:
    launch = project.launch(project.waiting(replay_safe=replay_safe))
    call = project.submit(launch)
    until(lambda: project.ran() == 1)
    project.provider.start_again(call)
    if replay_safe:
        until(lambda: project.ran() == 2)
    else:
        until(lambda: project.classes(launch) == ["replay-refused"])
    project.go()
    status = project.provider.wait(call)
    # The container that refused settled the call first, and the receipt still counts.
    assert status.succeeded is replay_safe
    assert len(project.receipts(launch)) == project.ran() == (2 if replay_safe else 1)


def test_g9_start_without_a_readable_marker(project: Project) -> None:
    project.provider.change(silent=("claim",))
    launch = project.launch(project.step("look", inputs={"folder": str(project.shared)}))
    project.provider.wait(project.submit(launch))
    assert project.classes(launch) == ["infrastructure-failure"] and project.ran() == 0


def test_record_versions(project: Project) -> None:
    """A start marker of an unknown version runs no step code."""
    launch = project.launch(project.step("look", inputs={"folder": str(project.shared)}))
    path = project.provider.root / "markers" / f"{launch.attempt.execution_key}.json"
    path.write_text(json.dumps({"api_version": "mivern.start/v2", "generation": "first"}))
    project.provider.wait(project.submit(launch))
    (outcome,) = project.outcomes(launch)
    assert outcome.outcome_class == "infrastructure-failure"
    assert outcome.message == "Cannot read the start marker" and project.ran() == 0


def test_g11_attempt_limits(project: Project) -> None:
    """A trainer that ignores signals ends at the stop time, long before the queue limit."""
    launch = project.launch(project.waiting(), max_duration=5.0)
    call = project.submit(launch, margin=1)
    assert not project.provider.wait(call).succeeded
    (outcome,) = project.outcomes(launch)
    (child,) = project.children()
    assert outcome.outcome_class == "timed-out" and project.receipts(launch) == []
    assert 4 <= (outcome.finished_at - outcome.started_at).total_seconds() < 5
    assert not alive(child)


@pytest.mark.parametrize("left", [10, 0])
def test_g11_restart_shares_the_stop_time(project: Project, left: int) -> None:
    project.provider.change(restarts=1)
    launch = project.launch(project.waiting(replay_safe=True), max_queue_time=30.0)
    call = project.submit(launch)
    until(lambda: project.ran() == 1)
    # The restart comes after start_by, and the first start was in time.
    project.provider.change(clock_offset=60 - left)
    project.provider.signal(call, signal.SIGKILL)
    assert not project.provider.wait(call).succeeded
    (outcome,) = project.outcomes(launch)
    assert outcome.outcome_class == "timed-out" and project.receipts(launch) == []
    assert project.ran() == (2 if left else 1)
    marker = project.provider.marker(launch.attempt.execution_key)
    assert marker is not None
    # A fresh stop time could run until the overall queue and run deadline.
    assert (outcome.finished_at - marker.started_at).total_seconds() < 75
    assert not any(map(alive, project.children()))


@pytest.mark.parametrize("ended_by", ["function-timeout", "cancel"])
def test_g11_hung_wrapper_is_ended_by_the_provider(project: Project, ended_by: str) -> None:
    launch = project.launch(project.waiting())
    call = project.submit(launch)
    until(lambda: project.ran() == 1)
    project.provider.signal(call, signal.SIGSTOP)
    if ended_by == "cancel":
        project.provider.cancel({CALL_KIND: call})
    else:
        project.provider.change(function_timeout=0.1)
    project.provider.wait(call)
    status = project.provider.status({CALL_KIND: call}, ended_by == "cancel")
    assert status.status == ("cancelled" if ended_by == "cancel" else "timed_out")
    assert not any(map(alive, project.children()))
    assert project.receipts(launch) == [] and project.outcomes(launch) == []


def test_limits_need_a_queue_time_and_room_for_the_last_upload() -> None:
    now = datetime(2030, 1, 1, tzinfo=UTC)
    request = ComputeRequest(max_queue_time=60.0, max_duration=100.0)
    limits = AttemptLimits.at_submit(now, request, finish_margin=10)
    assert limits.stop_time(now) == now + timedelta(seconds=90)
    # The deadline wins over a first start at the last moment.
    assert limits.stop_time(now + timedelta(seconds=70)) == now + timedelta(seconds=150)
    for field in ("max_queue_time", "max_duration"):
        with pytest.raises(ValueError, match="needs max_queue_time and max_duration"):
            changed = request.model_copy(update={field: None})
            AttemptLimits.at_submit(now, changed, finish_margin=10)
    with pytest.raises(ValueError, match="longer than the 100 seconds"):
        AttemptLimits.at_submit(now, request, finish_margin=100)


def test_g13_worker_access_confined(project: Project) -> None:
    receipt, first = project.input()
    before = project.volume()
    launch = project.launch(project.reader("vandal"), {"values": receipt.outputs["result"].ref})
    project.run(launch)
    # Each value is the error that one attempt to change the file location gave.
    assert project.value(launch) == ["PermissionError"] * 4
    after = project.volume()
    assert {path: after[path] for path in before} == before
    prefix = f"attempts/{launch.attempt.execution_key}/gen-"
    assert all(path.startswith(prefix) for path in after.keys() - before.keys())

    path = f"attempts/{first.attempt.execution_key}/gen-{receipt.generation}/receipt.json"
    with pytest.raises(FileExistsError):
        project.files.upload({path: b"{}"})
    assert project.receipt(first) == receipt


def test_g13_job_holds_no_token_and_no_workspace_path(
    project: Project, monkeypatch: pytest.MonkeyPatch
) -> None:
    token = "hf_abcdefghijklmnop"
    monkeypatch.setenv("HF_TOKEN", token)
    step = project.step("look", inputs={"folder": "data"})
    job = project.build(project.launch(step))
    # The job keeps what Forge checked, whatever happens to the files after that.
    project.write("steps.py", f"{_STEPS}\nKEY = '{token}'\n")
    assert not any(token.encode() in value for value in (job.task.encode(), *job.files.values()))
    project.write("steps.py", _STEPS)
    for path in (project.workspace, project.root):
        assert str(path) not in job.task

    def refused(folder: str) -> str:
        launch = project.launch(project.step("look", inputs={"folder": folder}))
        with pytest.raises(ValueError) as error:
            project.build(launch)
        return str(error.value)

    message = refused(f"Bearer {token}")
    assert "holds the value of HF_TOKEN" in message and token not in message
    assert "from a Modal Secret, which you name in secrets of the profile" in message
    assert "holds a path in the workspace" in refused(str(project.workspace / "artifacts"))
    # A folder with a longer name is another folder.
    neighbor = project.step("look", inputs={"folder": f"{project.workspace}-old/x"})
    project.build(project.launch(neighbor))

    project.write(
        "helper.py", f"KEY = '{token}'\n\n\ndef add(a: int, b: int) -> int:\n    return a\n"
    )
    message = refused("data")
    assert "code/helper.py holds the value of HF_TOKEN" in message and token not in message


def test_g13_source_file_in_the_workspace_is_not_sent(project: Project) -> None:
    inside = project.workspace / "snapshot.py"
    inside.write_text("VALUE = 1\n")
    step = project.step("numbers", code_dependencies=[str(inside)])
    with pytest.raises(ValueError, match="does not send .*snapshot.py"):
        project.build(project.launch(step))
    # A project can also be its own workspace.
    project.workspace = project.root
    project.write("listed.txt", "1")
    step = project.step("numbers", code_dependencies=["./listed.txt"])
    assert "code/listed.txt" in project.build(project.launch(step)).files


def test_g14_no_partial_records(project: Project) -> None:
    """A truncated receipt reads as missing, for Forge and for the next start."""
    project.provider.change(truncate="receipt.json", restarts=1)
    launch = project.launch(
        project.step("look", inputs={"folder": str(project.shared)}, replay_safe=True)
    )
    call = project.submit(launch)
    until(lambda: any(path.endswith("receipt.json") for path in project.volume()))
    (attempt,) = project.attempts(launch)
    assert project.accept(launch, attempt).state == "not-written"
    project.provider.change(truncate=None)
    project.provider.signal(call, signal.SIGKILL)
    assert project.provider.wait(call).succeeded
    assert project.ran() == 2
    assert project.accept(launch, attempt).state == "not-written"
    assert project.receipt(launch).generation != attempt.generation


def test_worker_that_cannot_confirm_its_receipt_reports_no_success(project: Project) -> None:
    project.provider.change(truncate="receipt.json")
    launch = project.launch(project.step("numbers"))
    call = project.submit(launch)
    assert not project.provider.wait(call).succeeded
    output = project.provider.output(call)
    assert "Cannot confirm that" in output
    assert "forge: This worker cannot confirm that step numbers saved a result\n" in output
    assert project.receipts(launch) == [] and project.outcomes(launch) == []


def test_receipt_checks(project: Project) -> None:
    """Each rule holds over a file location, with the result that it must give."""
    receipt, launch = project.input()
    attempt = launch.attempt.model_copy(update={"generation": receipt.generation})
    folder = project.provider.root / "volume" / attempt.directory
    record = folder / "receipt.json"
    whole = record.read_bytes()

    def check() -> tuple[str, int | None]:
        found = project.accept(launch, attempt)
        return found.state, found.check

    def check_body(**changes: object) -> tuple[str, int | None]:
        body = receipt.model_dump(mode="json") | changes
        record.write_bytes(canonical_bytes({"body": body, "sha256": digest(body)}))
        found = check()
        record.write_bytes(whole)
        return found

    output = receipt.model_dump(mode="json")["outputs"]["result"]
    manifest = output["manifest"] | {
        "producer": output["manifest"]["producer"] | {"operation": "y@1"}
    }
    assert check() == ("accepted", None)
    assert check_body(api_version="mivern.receipt/v2") == ("unknown", 1)
    assert check_body(generation="other") == ("receipt-invalid", 2)
    assert check_body(outputs={}) == ("receipt-invalid", 3)
    assert check_body(outputs={"result": output | {"manifest": manifest}}) == ("receipt-invalid", 4)
    assert check_body(image="sha256:" + "b" * 64) == ("receipt-invalid", 5)
    request = launch.request.model_copy(update={"image": f"mirror.example/copy@{DIGEST}"})
    mirror = replace(launch, compute=replace(launch.compute, request=request))
    assert project.accept(mirror, attempt).state == "accepted"
    record.write_bytes(whole[:-1])
    assert check() == ("not-written", 1)
    record.write_bytes(whole)

    (payload,) = (folder / "outputs/result/payload").iterdir()
    for path in (payload, folder / "outputs/result/artifact.json"):
        content = path.read_bytes()
        path.write_bytes(content + b" ")
        assert check() == ("unknown", 6)
        path.unlink()
        assert check() == ("unknown", 6)
        path.write_bytes(content)
        # An upload that has not shown up yet.
        project.provider.change(delays={path.name: None})
        assert check() == ("unknown", 6)
        project.provider.change(delays={})
    project.provider.change(delays={"receipt.json": None})
    assert check() == ("not-written", 1)
    project.provider.change(delays={}, silent=("list",))
    assert check() == ("unknown", 6)
    project.provider.change(silent=("read",))
    assert check() == ("unknown", 1)
    assert read_outcome(project.files, attempt).state == "unknown"
    project.provider.change(silent=())
    assert check() == ("accepted", None)


@pytest.mark.parametrize(
    "problem", ["changed", "manifest", "extra-file", "missing", "unreadable", "changed-by-step"]
)
def test_input_that_differs_from_its_digest(project: Project, problem: str) -> None:
    # Only the contract of a file rejects another file next to it.
    source = "save" if problem == "extra-file" else "numbers"
    receipt, _ = project.input(source)
    ref = receipt.outputs["result"].ref
    folder = project.provider.root / "volume" / ref.path
    (payload,) = (folder / "payload").iterdir()
    if problem == "changed":
        payload.write_text("[1,3]")
    elif problem == "manifest":
        # A whole manifest that names a file which does not exist.
        manifest = json.loads((folder / "artifact.json").read_bytes())
        manifest["payloads"][0]["path"] = "other.json"
        (folder / "artifact.json").write_text(json.dumps(manifest))
    elif problem == "extra-file":
        (folder / "payload/extra.txt").write_text("1")
    elif problem == "unreadable":
        project.provider.change(unreadable=payload.name)
    elif problem == "missing":
        project.provider.change(delays={payload.name: None})
    reader = {"changed-by-step": "change_input", "extra-file": "mark_file"}.get(problem, "mark")
    step = project.reader(reader, source)
    launch = project.launch(step, {"values": ref})
    call = project.submit(launch)
    assert not project.provider.wait(call).succeeded
    (outcome,) = project.outcomes(launch)
    assert project.receipts(launch) == []
    ending = f"ended without a result. {outcome.outcome_class}. {outcome.message}"
    assert ending in project.provider.output(call)
    if problem in ("missing", "unreadable"):
        # Neither proves that the file is damaged, so this must not discard the saved result.
        assert outcome.outcome_class == "infrastructure-failure" and "values" in outcome.message
        assert outcome.input is None
    else:
        assert (outcome.outcome_class, outcome.input) == ("input-corrupt", "values")
    assert outcome.message.startswith("Input values failed its check.")
    assert outcome.exit_code == 1
    if problem != "changed-by-step":
        log = f"attempts/{launch.attempt.execution_key}/gen-{outcome.generation}/log.txt"
        printed = project.files.read(log) or b""
        assert b"step code runs" not in printed
        # The check of a contract needs the registry, which the file of the step can hold.
        assert (b"step file loads" in printed) is (problem == "extra-file")
        assert b"Traceback" in printed
    if problem == "manifest":
        requests = (project.provider.root / "jobs" / call).glob("containers/*-requested.json")
        for path in requests:
            assert json.loads(path.read_text()) == [f"{ref.path}/artifact.json"]


@pytest.mark.parametrize(
    ("error", "unavailable"),
    [(FileNotFoundError(), True), (PermissionError(), True), (ValueError("wrong"), False)],
)
def test_contract_that_cannot_read_an_input(
    project: Project, error: Exception, unavailable: bool
) -> None:
    """A file that went away after the digest check must not discard the saved result."""
    output = project.input()[0].outputs["result"]

    def fail(root: Path, manifest: ArtifactManifest) -> None:
        raise error

    contracts = ContractRegistry()
    contracts.register(output.manifest.contract, fail)
    for sent in (SentCode(folder=project.root, modules={}), None):
        task = StepTask.model_construct(inputs={"values": output.ref}, sent=sent)
        with pytest.raises(_InputFailed) as raised:
            _check_contracts(task, {"values": (project.root, output.manifest)}, contracts)
        assert raised.value.unavailable is (unavailable and sent is not None)


def test_step_that_fails(project: Project) -> None:
    launch = project.launch(project.step("fail"))
    assert not project.provider.wait(project.submit(launch)).succeeded
    (outcome,) = project.outcomes(launch)
    assert (outcome.outcome_class, outcome.exit_code) == ("code-failure", 1)
    assert outcome.message == "ValueError: The loss is not a number"
    log = f"attempts/{launch.attempt.execution_key}/gen-{outcome.generation}/log.txt"
    assert b"Traceback" in (project.files.read(log) or b"")


def test_provider_log_shows_the_step_while_it_runs(project: Project) -> None:
    launch = project.launch(project.waiting())
    call = project.submit(launch)
    until(lambda: "the step waits" in project.provider.output(call))
    project.go()
    assert project.provider.wait(call).succeeded
    lines = [line for line in project.provider.output(call).splitlines() if "step" in line.lower()]
    key = launch.attempt.execution_key
    assert lines == [
        f"forge: Mivern Forge {version('mivern-forge')}, run one, step wait, attempt {key}",
        "step file loads",
        "the step waits",
        "the step goes on \u00e9",
        "forge: Step wait has a saved result",
    ]


def test_provider_log_says_why_a_step_failed(project: Project) -> None:
    call = project.submit(project.launch(project.step("fail")))
    assert not project.provider.wait(call).succeeded
    output = project.provider.output(call)
    assert "ValueError: The loss is not a number" in output
    assert "forge: Step fail ended without a result. code-failure. " in output


_LIVE_LOG = """
import sys
from pathlib import Path

from mivern_forge.compute import remote_worker

remote_worker._LOG_END_SECONDS = float(sys.argv[2])
with remote_worker._LiveLog(Path(sys.argv[1]), "heading") as log:
    log.ending = "ending"
print("the worker goes on", file=sys.stderr)
"""


def test_log_that_nobody_reads_does_not_hold_up_the_worker(tmp_path: Path) -> None:
    log = tmp_path / "log.txt"
    log.write_bytes(b"x" * 1024 * 1024)
    command = [sys.executable, "-c", _LIVE_LOG, str(log), "0.1"]
    # Only an output with a buffer can make Python abort at its exit.
    env = {name: value for name, value in os.environ.items() if name != "PYTHONUNBUFFERED"}
    pipe = subprocess.PIPE
    with subprocess.Popen(command, env=env, stdout=pipe, stderr=pipe) as worker:
        try:
            assert worker.wait(30) == 0
        finally:
            worker.kill()
        assert worker.stderr is not None
        assert worker.stderr.read() == b"the worker goes on\n"


def test_last_line_of_the_log_starts_on_a_new_line(tmp_path: Path) -> None:
    log = tmp_path / "log.txt"
    log.write_text("one\n50%")
    command = [sys.executable, "-c", _LIVE_LOG, str(log), "30"]
    output = subprocess.run(command, check=True, capture_output=True, text=True).stdout
    assert output == "forge: heading\none\n50%\nforge: ending\n"


def test_outputs_that_cannot_be_saved(project: Project) -> None:
    project.provider.change(refuse="artifact.json")
    launch = project.launch(project.step("numbers"))
    project.provider.wait(project.submit(launch))
    assert project.classes(launch) == ["code-failure"]
    project.provider.change(refuse="log.txt")
    project.run(project.launch(project.step("numbers")))
    project.provider.change(refuse=None, silent=("worker-upload",))
    launch = project.launch(project.step("numbers"))
    assert not project.provider.wait(project.submit(launch)).succeeded
    assert project.attempts(launch) == []


@pytest.mark.parametrize("saved", ["all", "half"])
def test_lost_answer_to_an_upload_keeps_the_result(project: Project, saved: str) -> None:
    project.provider.change(lose_upload_answer=saved)
    launch = project.launch(project.step("look", inputs={"folder": str(project.shared)}))
    project.run(launch)
    assert project.ran() == 1 and project.outcomes(launch) == []


@pytest.mark.parametrize(
    ("elapsed_on_release", "saved"),
    [(35, "all"), (55, "all"), (55, "half")],
    ids=["within-window", "past-window-all", "past-window-partial"],
)
def test_lost_output_upload_answer_in_the_finish_margin(
    project: Project, elapsed_on_release: int, saved: str
) -> None:
    project.provider.change(hold_upload="/outputs/", lose_upload_answer=saved)
    launch = project.launch(project.step("numbers"))
    call = project.submit(launch, margin=30)
    until(lambda: (project.provider.root / "held").is_file())
    marker = project.provider.marker(launch.attempt.execution_key)
    assert marker is not None
    elapsed = (datetime.now(UTC) - marker.started_at).total_seconds()
    offset = elapsed_on_release - elapsed
    project.provider.change(clock_offset=offset, hold_upload=None)
    assert project.provider.wait(call).succeeded == (saved == "all")
    if saved == "all":
        assert project.value(launch) == [1, 2]
        assert project.outcomes(launch) == []
    else:
        (outcome,) = project.outcomes(launch)
        assert outcome.outcome_class == "infrastructure-failure"
        assert outcome.message == "Cannot confirm that the output files were saved"
        assert project.receipts(launch) == []


@pytest.mark.parametrize("listing", ["listed", "empty", "reload-unavailable", "no-answer"])
def test_output_recovery_confirms_each_listed_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, listing: str
) -> None:
    start = object.__new__(_Start)
    start.attempt = new_attempt("one", "step", "a" * 64, "work")
    start.clock = lambda: datetime.now(UTC)
    start.stop_time = start.clock() + timedelta(minutes=1)
    start.task = cast(RemoteTask, SimpleNamespace(limits=SimpleNamespace(finish_margin=30)))
    start.store = tmp_path / "output"
    start.store.mkdir()
    keys = [f"{start.attempt.directory}/{name}" for name in ("unreadable", "saved")]
    outputs = {key: start.store / key for key in keys}
    mount = tmp_path / "mounted"
    for key, path in outputs.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"x")
        target = mount / key
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(b"x")
    uploads: list[list[str]] = []
    fetched: list[str] = []
    listings: list[str] = []
    waits: list[float] = []

    def upload(files: Mapping[str, Content]) -> None:
        uploads.append(list(files))
        if listing == "no-answer" or len(uploads) <= (2 if listing == "reload-unavailable" else 1):
            raise ProviderUnavailable("The answer to the upload is lost")

    def list_files(path: str) -> dict[str, int]:
        listings.append(path)
        if listing == "no-answer":
            raise ProviderUnavailable("The listing had no answer")
        return {} if listing == "empty" else dict.fromkeys(keys, 1)

    def fetch(paths: list[str], check: Callable[[], None] | None) -> None:
        if check is not None:
            check()
        fetched.extend(paths)
        if listing == "reload-unavailable" and len(fetched) == 1:
            raise ProviderUnavailable("The first reload had no answer")
        if keys[0] in paths:
            raise PermissionError(keys[0])

    start.files = cast(
        WorkerFiles,
        SimpleNamespace(mount=mount, upload=upload, read=None, list=list_files, fetch=fetch),
    )
    monkeypatch.setattr("mivern_forge.compute.remote_worker.time.sleep", waits.append)
    if listing == "no-answer":
        with pytest.raises(
            ProviderUnavailable, match="^Cannot confirm that the output files were saved$"
        ):
            start._upload_outputs(outputs)
        assert len(listings) == 3 and waits == [1, 5]
        assert fetched == [] and uploads == [keys, keys, keys]
        return
    start._upload_outputs(outputs)
    if listing == "reload-unavailable":
        assert len(listings) == 2
        assert fetched == [keys[0], *keys]
        assert uploads == [keys, keys, keys[:1]]
    else:
        assert len(listings) == 1
        assert fetched == ([] if listing == "empty" else keys)
        assert uploads == [keys, keys if listing == "empty" else keys[:1]]


@pytest.mark.parametrize(
    "probe",
    [
        "path.exists()",
        "path.is_file()",
        "path.stat()",
        "path.lstat()",
        "os.access(path, os.R_OK)",
        "list(root.glob(path.name))",
        "glob.glob(path.name, root_dir=root)",
        "path.read_bytes()",
    ],
)
def test_unmounted_guard_catches_worker_file_probes(tmp_path: Path, probe: str) -> None:
    root = tmp_path / "store"
    root.mkdir()
    (root / "known").write_bytes(b"known")
    (tmp_path / "store-requested.json").write_text('["known"]')
    script = tmp_path / "probe.py"
    script.write_text(
        "import glob, os, sys\nfrom pathlib import Path\n"
        "root = Path(sys.argv[1])\npath = root / 'unfetched'\n"
        "assert (root / 'known').is_file()\n"
        f"{probe}\n"
    )
    guard = Path(__file__).with_name("remote_file_guard.py")
    result = subprocess.run(
        [sys.executable, "-P", str(guard), str(root), "probe", str(root)],
        env={**os.environ, "PYTHONPATH": str(tmp_path)},
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 1
    failure = (tmp_path / "store-unfetched.txt").read_text()
    assert str(root / "unfetched") in failure and "without fetching it" in failure
    assert failure in result.stderr


def test_download_gives_the_content_of_a_folder(project: Project, tmp_path: Path) -> None:
    receipt, _ = project.input()
    path = receipt.outputs["result"].ref.path
    project.files.download(path, tmp_path / "copy")
    found = {
        file.relative_to(tmp_path / "copy").as_posix()
        for file in (tmp_path / "copy").rglob("*")
        if file.is_file()
    }
    assert found == {name.removeprefix(f"{path}/") for name in project.files.list(path)}
    assert "artifact.json" in found


def test_files_and_import_path_of_a_job(project: Project, monkeypatch: pytest.MonkeyPatch) -> None:
    """Files outside the project keep their places below the closest common folder."""
    library = project.root.parent / "library"
    (library / "shapes").mkdir(parents=True)
    (library / "shapes/__init__.py").write_text("from shapes.side import side\n")
    (library / "shapes/side.py").write_text("def side() -> int:\n    return 4\n")
    monkeypatch.syspath_prepend(str(library))
    project.write("data/table.txt", "5")
    project.write(
        "square.py",
        "from pathlib import Path\n\nfrom shapes import side\n\n\n"
        "def area() -> int:\n    return side() * int(Path('data/table.txt').read_text())\n",
    )
    step = project.step("area", "square.py", code_dependencies=["./data/table.txt"])
    launch = project.launch(step)
    job = project.build(launch)
    assert {name for name in job.files if name.startswith("code/")} == {
        "code/project/square.py",
        "code/project/data/table.txt",
        "code/library/shapes/__init__.py",
        "code/library/shapes/side.py",
    }
    task = json.loads(job.task)
    assert (task["base_dir"], task["import_path"]) == ("project", ["project", "library"])
    project.run(launch)
    assert project.value(launch) == 20

    project.write("data/table.txt", "6")
    with pytest.raises(ValueError, match="data/table.txt changed after planning"):
        project.build(launch)


def test_registered_operation_on_a_worker(project: Project) -> None:
    fixture = (Path(__file__).parent / "forge_number_fixture.py").read_text()
    # The worker needs no pytest.
    fixture = fixture.replace("import pytest\n", "").partition("def unexpected_execution")[0]
    project.write("numbers_fixture.py", fixture)
    project.write(
        "registry.py",
        "from numbers_fixture import fixture_registry\n\n\n"
        "def make():\n    return fixture_registry(lambda: None)\n",
    )
    number: dict[str, object] = {
        "operation": "example.number@1",
        "params": {"value": 7},
        "code_dependencies": ["./numbers_fixture.py"],
        "compute": {},
    }
    step = project.plan({"number": number}, registry="./registry.py:make")
    launch = project.launch(step)
    project.run(launch)
    assert project.value(launch, "number") == {"value": 7}


_TRAINER = """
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
# Python runs this file at its start. The step with a compute request then goes to the provider.
_ROUTE = """
from mivern_forge.compute.steps import LocalCompute


def run(self, launch, *args, **kwargs):
    from test_remote_worker import run_on_provider

    run_on_provider(launch, {provider!r}, {workspace!r})
    raise SystemExit(0)


LocalCompute.run = run
"""


def run_on_provider(launch: StepLaunch, provider_folder: str, workspace: str) -> None:
    """Run the attempt of a real Forge process on the fake provider, with its inputs."""
    provider = FakeProvider(Path(provider_folder))
    for name, ref in launch.inputs.items():
        root = launch.input_stores[name]
        paths = [path for path in (root / ref.path).rglob("*") if path.is_file()]
        provider.files.upload({path.relative_to(root).as_posix(): path for path in paths})
    request = launch.request.model_copy(update={"max_queue_time": 60.0, "max_duration": 60.0})
    launch = replace(launch, compute=replace(launch.compute, request=request))
    limits = AttemptLimits.at_submit(datetime.now(UTC), request, finish_margin=0)
    ids: dict[str, str] = {}
    job = build_remote_job(launch, limits, workspace=Path(workspace))
    provider.submit(job, ids.__setitem__, print)
    status = provider.wait(ids[CALL_KIND])
    print(provider.output(ids[CALL_KIND]))
    assert status.succeeded


@pytest.mark.parametrize("authored", ["yaml", "module", "script"])
def test_training_step_on_a_worker(project: Project, authored: str) -> None:
    pytest.importorskip("pandas")
    main = f"build({str(project.workspace)!r})"
    arguments: tuple[str, ...]
    if authored == "script":
        arguments = ("trainer.py",)
        project.write("trainer.py", f"{_TRAINER}\n\nif __name__ == '__main__':\n    {main}\n")
    else:
        arguments = ("-c", f"import trainer; trainer.{main}")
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
            "adapters": {"trainer": {"python": "./trainer.py:Trainer", "config": {"scale": 2}}},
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
        workspace = ("--workspace", str(project.workspace))
        arguments = ("-m", "mivern_forge", "run", "pipeline.yaml", *workspace)
    route = project.shared / "sitecustomize.py"
    route.write_text(
        _ROUTE.format(provider=str(project.provider.root), workspace=str(project.workspace))
    )
    search = (str(project.shared), str(Path(__file__).parent))
    done = subprocess.run(
        (sys.executable, "-B", *arguments),
        cwd=project.root,
        env={**os.environ, "PYTHONPATH": os.pathsep.join(search)},
        capture_output=True,
        text=True,
        timeout=90,
    )
    assert done.returncode == 0, (done.stdout, done.stderr)
    (receipt,) = (path for path in project.volume() if path.endswith("/receipt.json"))
    body = json.loads(project.volume()[receipt])["body"]
    assert body["step"] == "train" and "untraced_files" not in body
    model = f"{body['outputs']['result']['ref']['path']}/payload/"
    (content,) = (
        content
        for path, content in project.volume().items()
        if path.startswith(model) and path.endswith("model.txt")
    )
    assert content == b"['A', 'B'] 6"


def test_fake_provider_follows_a_job_of_another_process(project: Project) -> None:
    """The runner relies on these answers when it submits, follows and cancels."""
    provider = project.provider
    provider.change(hold_start=True, drop_submit="after-call")
    launch = project.launch(project.waiting())
    key = launch.attempt.execution_key
    ids: dict[str, str] = {}
    with pytest.raises(ProviderUnavailable):
        provider.submit(project.build(launch), ids.__setitem__, print)
    assert ids.keys() == {APP_KIND}

    other = FakeProvider(provider.root)
    (call,) = other.jobs(key)
    assert other.lookup(key) == () and other.status({CALL_KIND: call}, False).status == "queued"
    # The ID of the app alone does not name the job.
    assert other.status(ids, False).status == "unknown"
    provider.change(hold_start=False)
    until(lambda: project.ran() == 1)
    assert other.lookup(key) == (call,)
    assert other.status({CALL_KIND: call}, False).status == "running"
    provider.change(hidden_from_lookup=True, extra_matches=("fc-other",), silent=("status",))
    assert other.lookup(key) == ("fc-other",)
    with pytest.raises(ProviderUnavailable):
        other.status(ids, False)
    provider.change(silent=())
    other.cancel(ids)
    assert other.status(ids, True).status in {"cancelling", "cancelled"}
    other.wait(call)
    assert other.status(ids, True).status == "cancelled"
    assert not any(map(alive, project.children()))

    provider.change(drop_submit="before-call")
    ids.clear()
    launch = project.launch(project.waiting())
    with pytest.raises(ProviderUnavailable):
        provider.submit(project.build(launch), ids.__setitem__, print)
    assert ids.keys() == {APP_KIND} and other.jobs(launch.attempt.execution_key) == []
    assert other.status(ids, False).status == "unknown"


def test_wrapper_that_succeeds_leaves_no_upload_behind(project: Project) -> None:
    project.write(
        "steps.py",
        "import os, time\nfrom pathlib import Path\nfrom mivern_forge import complete_checkpoint\n\n"
        "def train(held: str) -> int:\n"
        "    folder = Path(os.environ['FORGE_CHECKPOINT_DIR'], 'a')\n    folder.mkdir()\n"
        "    (folder / 'model').write_text('1')\n    complete_checkpoint(folder)\n"
        "    while not Path(held).exists():\n        time.sleep(0.02)\n    return 1\n",
    )
    project.provider.change(hold_upload="/checkpoints/")
    root = project.provider.root
    launch = project.launch(project.step("train", inputs={"held": str(root / "held")}))
    assert project.provider.wait(project.submit(launch)).succeeded
    assert (root / "upload-ended").exists()
    assert not [name for name in project.volume() if "/checkpoints/" in name]


@pytest.mark.parametrize("project", [False], indirect=True)
def test_tracked_source_path_stays_out_of_the_downstream_remote_job(
    project: Project, monkeypatch: pytest.MonkeyPatch
) -> None:
    from mivern_forge import Pipeline, Step, Workspace
    from mivern_forge.adapters.files import FilesAdapter

    monkeypatch.setattr("mivern_forge.compute.remote_job.saved_keys", lambda: iter(()))
    source = project.write("private-tracked-source/rows.txt", "synthetic input")
    data = Step("data", FilesAdapter().read, inputs={"path": str(source)})
    Pipeline("tracked-local", [data], base_dir=project.root).run(project.workspace, run_id="local")
    record = Workspace(project.workspace).run("local")
    assert str(source) in json.dumps(record.source)
    result = record.steps["data"].result
    assert result is not None

    project.write(
        "tracked_steps.py",
        "from pathlib import Path\ndef inspect(data: Path) -> str:\n    return data.read_text()\n",
    )
    step = project.plan(
        {
            "data": {
                "operation": "files.read",
                "inputs": {"path": str(source)},
            },
            "inspect": {
                "operation": {"python": "./tracked_steps.py:inspect"},
                "inputs": {"data": "step://data/result"},
                "compute": {},
            },
        },
        adapters={"files": {"type": "files"}},
    )
    job = project.build(project.launch(step, {"data": result.outputs["result"]}))
    assert "private-tracked-source" not in job.task
    assert all(
        b"private-tracked-source" not in content
        for name, content in job.files.items()
        if name.startswith("code/") and isinstance(content, bytes)
    )
