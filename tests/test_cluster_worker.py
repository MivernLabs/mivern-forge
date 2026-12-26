"""One step on several nodes. Each node runs the real wrapper as a process on this machine."""

from __future__ import annotations

import json
import os
import signal
import time
from collections.abc import Mapping
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace
from typing import cast

import pytest
from pydantic import ValidationError
from remote_fakes import CALL_KIND
from test_remote_worker import Project, alive, until
from test_remote_worker import project as project

from mivern_forge.compute.cluster import ClusterRecords
from mivern_forge.compute.modal_limits import FINISH_MARGIN_SECONDS
from mivern_forge.compute.modal_logs import LogView, _volume_logs
from mivern_forge.compute.records import (
    AttemptIdentity,
    AttemptRecord,
    CheckpointFile,
    CheckpointPart,
    CheckpointRef,
    CheckpointSave,
    ClusterStart,
    Device,
    NodeReport,
    Outcome,
    SavedCheckpoint,
    Topology,
    decode_record,
    encode_record,
)
from mivern_forge.compute.remote import (
    ProviderRefused,
    ProviderUnavailable,
    RemoteTarget,
    generations,
)
from mivern_forge.compute.remote_follow import read_records
from mivern_forge.compute.remote_worker import run_attempt
from mivern_forge.compute.steps import StepLaunch
from mivern_forge.pipeline.artifacts import digest
from mivern_forge.pruning import _remote_checkpoints

# Each node follows its own line of actions in ``script.json``, by its rank.
_STEPS = """
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

from mivern_forge import FileExport, complete_checkpoint
from mivern_forge.adapters.base import current_task_context


def train(folder: str) -> FileExport:
    shared, rank = Path(folder), os.environ["FORGE_NODE_RANK"]
    child = subprocess.Popen([sys.executable, "-S", "-c", "import time; time.sleep(600)"])
    names = [name for name in os.environ if name.startswith("FORGE_")]
    resume = os.environ.get("FORGE_RESUME_DIR")
    mark = shared / f"{rank}-{os.getpid()}.new"
    mark.write_text(
        json.dumps(
            {
                "rank": int(rank),
                "child": child.pid,
                "environment": {name: os.environ[name] for name in names},
                "resumed": None if resume is None else sorted(os.listdir(resume)),
            }
        )
    )
    mark.rename(mark.with_suffix(".ran"))
    print(f"part {rank} starts")
    for line in json.loads((shared / "script.json").read_text()).get(rank, []):
        action, _, value = line.partition(" ")
        if action == "until":
            while not (shared / value).exists():
                time.sleep(0.02)
        elif action == "touch":
            (shared / value).touch()
        elif action == "load":  # A module that Forge did not send, so that no digest covers it.
            Path(f"{value}.py").touch()
            __import__(value)
        elif action == "checkpoint":
            save = Path(os.environ["FORGE_CHECKPOINT_DIR"], value)
            save.mkdir()
            (save / f"rank-{rank}").write_text(f"{value}{rank}")
            complete_checkpoint(save)
        elif action == "file":  # Such as ``file a/model=text``, without the end of a checkpoint.
            name, _, text = value.partition("=")
            path = Path(os.environ["FORGE_CHECKPOINT_DIR"], name)
            path.parent.mkdir(exist_ok=True)
            path.write_text(text)
        elif action == "complete":
            complete_checkpoint(Path(os.environ["FORGE_CHECKPOINT_DIR"], value))
        elif action == "delete":
            shutil.rmtree(Path(os.environ["FORGE_CHECKPOINT_DIR"], value))
        elif action == "damage":
            (path,) = Path(current_task_context().inputs["values"]).iterdir()
            path.chmod(0o644)
            path.write_text("[1,3]")
        else:
            raise ValueError(line)
    child.kill()
    model = current_task_context().workdir / "model.pt"
    if rank == "0":
        model.write_text("weights")
    return FileExport(model)


def train_on(values: list[int], folder: str) -> FileExport:
    return train(folder)
"""


class Cluster:
    """A step on several nodes, and what its nodes left."""

    def __init__(self, project: Project) -> None:
        self.project = project
        self.provider = project.provider
        project.write("train_job.py", _STEPS)
        self.script()
        self.launch = self.plan()
        self.call = ""

    def script(self, **nodes: list[str]) -> None:
        """Say what each node does, such as ``n1=["fail"]``."""
        actions = {name.removeprefix("n"): lines for name, lines in nodes.items()}
        (self.project.shared / "script.json").write_text(json.dumps(actions))

    def plan(
        self, *, nodes: int = 2, settings: Mapping[str, object] | None = None, **request: object
    ) -> StepLaunch:
        inputs = {"folder": str(self.project.shared)}
        step = self.project.step("train", "train_job.py", inputs=inputs, **(settings or {}))
        self.launch = self.project.launch(step, None, nodes=nodes, **request)
        return self.launch

    def plan_with_input(self, **request: object) -> StepLaunch:
        """Plan a step that also reads the output of another one, which it can ``damage``."""
        receipt, _ = self.project.input()
        step: dict[str, object] = {
            "operation": {"python": "./train_job.py:train_on"},
            "inputs": {"values": "step://numbers/result", "folder": str(self.project.shared)},
            "compute": {},
        }
        first = {"operation": {"python": "./steps.py:numbers"}, "compute": {}}
        planned = self.project.plan({"numbers": first, "train": step})
        inputs = {"values": receipt.outputs["result"].ref}
        self.launch = self.project.launch(planned, inputs, **{"nodes": 2, **request})
        return self.launch

    def submit(self, *, margin: float = 0, late: float = 0) -> str:
        self.call = self.project.submit(self.launch, margin=margin, late=late)
        return self.call

    def finish(self, *, succeeded: bool) -> None:
        status = self.provider.wait(self.call)
        assert status.succeeded is succeeded, self.provider.output(self.call)

    def touch(self, name: str) -> None:
        (self.project.shared / name).touch()

    def parts(self, rank: int | None = None) -> list[dict[str, object]]:
        """Return what each process that ran step code said about itself, in order of its start."""
        paths = sorted(
            self.project.shared.glob("*.ran" if rank is None else f"{rank}-*.ran"),
            key=lambda path: path.stat().st_mtime_ns,
        )
        return [json.loads(path.read_text()) for path in paths]

    def running(self, count: int = 2) -> None:
        until(lambda: len(self.parts()) == count)

    def alive(self) -> list[int]:
        children = [part["child"] for part in self.parts()]
        return [child for child in children if isinstance(child, int) and alive(child)]

    def files(self) -> dict[str, bytes]:
        """Return the files of the attempt, by their path below the only generation."""
        (generation,) = generations(self.project.files, self.launch.attempt.execution_key)
        return self.files_of(generation)

    def files_of(self, generation: str) -> dict[str, bytes]:
        folder = f"attempts/{self.launch.attempt.execution_key}/gen-{generation}/"
        volume = self.project.volume()
        return {
            path.removeprefix(folder): content
            for path, content in volume.items()
            if path.startswith(folder)
        }

    def calls(self, container: int) -> list[str]:
        """Return the calls of a container to the storage, with short names for its folders."""
        key = self.launch.attempt.execution_key
        folder = self.provider.root / "jobs" / self.call / "containers"
        text = (folder / f"{container}-mount.calls").read_text()
        for generation in generations(self.project.files, key):
            text = text.replace(f"gen-{generation}", "GEN")
        return text.replace(f"attempts/{key}", "ATTEMPT").splitlines()

    def stop_time(self) -> datetime:
        until(lambda: _seen(self, "cluster.json"))
        start = decode_record(self.files()["cluster.json"], ClusterStart).record
        assert start is not None
        return start.stop_time

    def report(self, rank: int = 1) -> NodeReport:
        record = decode_record(self.files()[f"nodes/{rank}/report.json"], NodeReport).record
        assert record is not None
        return record

    def outcome(self) -> Outcome:
        (outcome,) = self.project.outcomes(self.launch)
        assert self.project.receipts(self.launch) == []
        return outcome


@pytest.fixture
def cluster(project: Project) -> Cluster:
    return Cluster(project)


def _seen(cluster: Cluster, name: str) -> bool:
    return any(path.endswith(name) for path in cluster.project.volume())


# Rule 1. One generation.


def test_two_nodes_give_one_result(cluster: Cluster) -> None:
    """Only node 0 has the file that the step returns, and the receipt waits for node 1."""
    cluster.script(n0=["touch zero"], n1=["until go"])
    launch = cluster.launch
    call = cluster.submit()
    cluster.running()
    until((cluster.project.shared / "zero").exists)
    time.sleep(1)
    assert cluster.files().keys() == {"cluster.json"}
    cluster.touch("go")
    cluster.finish(succeeded=True)

    receipt = cluster.project.receipt(launch)
    assert receipt.device == Device(device_type="cpu", count=0, world_size=2)
    assert cluster.files().keys() == {
        "cluster.json",
        "nodes/1/log.txt",
        "nodes/1/report.json",
        "log.txt",
        "outputs/result/artifact.json",
        "outputs/result/payload/model.pt",
        "receipt.json",
    }
    assert cluster.files()["outputs/result/payload/model.pt"] == b"weights"
    report = cluster.report()
    assert (report.failure, report.interrupted, report.rank) == (None, False, 1)
    assert receipt.finished_at > report.finished_at
    assert b"part 0" in cluster.files()["log.txt"]
    assert b"part 1" in cluster.files()["nodes/1/log.txt"]

    lines = cluster.provider.output(call).splitlines()
    assert "part 0 starts" in lines and "[node 1] part 1 starts" in lines
    assert "[node 1] forge: Node 1 finished its part of step train" in lines
    assert "forge: Step train has a saved result" in lines
    assert not any("part 1" in line and not line.startswith("[node 1] ") for line in lines)


def test_topology_of_each_node(cluster: Cluster) -> None:
    launch = cluster.plan(nodes=3)
    cluster.submit()
    cluster.finish(succeeded=True)
    parts = [part["environment"] for rank in range(3) for part in cluster.parts(rank)]
    assert len(parts) == 3
    ports = set()
    for rank, environment in enumerate(parts):
        assert isinstance(environment, dict)
        ports.add(environment["FORGE_MAIN_PORT"])
        assert {
            name: environment[f"FORGE_{name}"]
            for name in ("NODE_RANK", "NUM_NODES", "NODE_ADDRS", "MAIN_ADDR", "WORLD_SIZE")
        } == {
            "NODE_RANK": str(rank),
            "NUM_NODES": "3",
            "NODE_ADDRS": "::1,fd00::1,fd00::2",
            "MAIN_ADDR": "::1",
            "WORLD_SIZE": "3",
        }
    assert len(ports) == 1
    assert len(cluster.project.receipts(launch)) == 1


def test_untraced_files_of_every_node_count(cluster: Cluster) -> None:
    """They decide whether another run may reuse the result."""
    cluster.script(n0=["load both", "load zero"], n1=["load both", "load one"])
    cluster.submit()
    cluster.finish(succeeded=True)
    receipt = cluster.project.receipt(cluster.launch)
    assert receipt.untraced_files == ("both.py", "one.py", "zero.py")
    assert cluster.report().untraced_files == ("both.py", "one.py")


def test_topology_has_one_generation() -> None:
    nodes = [
        Topology(rank=rank, addresses=("a", "b"), cluster_id="cu-1", container_ids=("x", "y"))
        for rank in range(2)
    ]
    assert nodes[0].generation == nodes[1].generation == digest(["cu-1", "x", "y"])[:12]
    other = nodes[0].model_copy(update={"container_ids": ("x", "z")})
    assert other.generation != nodes[0].generation
    for change in (
        {"rank": 2},
        {"addresses": ("a",)},
        {"container_ids": ("x",)},
        {"container_ids": ("x", "x")},
    ):
        with pytest.raises(ValidationError):
            Topology.model_validate(nodes[0].model_dump() | change)


def test_number_of_nodes_has_to_match_the_plan(cluster: Cluster) -> None:
    task = cluster.project.build(cluster.launch).task
    topology = Topology(
        rank=0, addresses=("a", "b", "c"), cluster_id="cu-1", container_ids=("x", "y", "z")
    )
    for given, found in ((topology, 3), (None, 1)):
        with pytest.raises(ValueError, match=f"started {found} nodes, and the plan has 2"):
            run_attempt(
                task,
                None,  # type: ignore[arg-type]  # The check comes before any use of the storage.
                None,  # type: ignore[arg-type]
                "fc-1",
                clock=lambda: datetime.now(UTC),
                environment={},
                topology=given,
            )


@pytest.mark.parametrize("replay_safe", [True, False])
def test_g9_lost_node_restarts_the_cluster(cluster: Cluster, replay_safe: bool) -> None:
    """All nodes of the restart share one new generation, and Forge accepts one result."""
    cluster.script(n0=["until go"], n1=["until go"])
    launch = cluster.plan(settings={"replay_safe": replay_safe})
    cluster.provider.change(restarts=1)
    call = cluster.submit()
    cluster.running()
    cluster.provider.signal(call, signal.SIGKILL, rank=1)
    if replay_safe:
        cluster.running(4)
    cluster.touch("go")
    cluster.finish(succeeded=replay_safe)
    assert cluster.provider.containers(call) == 4 and cluster.alive() == []
    found = generations(cluster.project.files, launch.attempt.execution_key)
    assert len(found) == 2 and len(cluster.parts()) == (4 if replay_safe else 2)
    if replay_safe:
        assert len(cluster.project.receipts(launch)) == 1
        assert cluster.project.outcomes(launch) == []
    else:
        assert cluster.outcome().outcome_class == "replay-refused"


def test_node_of_an_old_cluster_stays_in_its_own_folder(cluster: Cluster) -> None:
    cluster.script(n0=["until go"], n1=["until go"])
    launch = cluster.plan(settings={"replay_safe": True})
    cluster.provider.change(restarts=1, surviving_nodes=(1,))
    call = cluster.submit()
    cluster.running()
    (old,) = generations(cluster.project.files, launch.attempt.execution_key)
    cluster.provider.signal(call, signal.SIGKILL, rank=0)
    cluster.running(4)
    cluster.touch("go")
    cluster.finish(succeeded=True)
    receipt = cluster.project.receipt(launch)
    assert receipt.generation != old
    assert cluster.files_of(old).keys() == {
        "cluster.json",
        "nodes/1/log.txt",
        "nodes/1/report.json",
    }
    report = decode_record(cluster.files_of(receipt.generation)["nodes/1/report.json"], NodeReport)
    assert report.record is not None and report.record.generation == receipt.generation


def test_g9_restart_after_the_receipt_runs_no_node(cluster: Cluster) -> None:
    cluster.provider.change(restarts=1, hold_end=True)
    call = cluster.submit()
    until(lambda: cluster.project.receipts(cluster.launch) != [])
    receipt = cluster.project.receipt(cluster.launch)
    cluster.provider.signal(call, signal.SIGKILL)
    until(lambda: cluster.provider.containers(call) == 4)
    cluster.provider.change(hold_end=False)
    cluster.finish(succeeded=True)
    assert cluster.project.receipts(cluster.launch) == [receipt]
    assert len(cluster.parts()) == 2 and cluster.project.outcomes(cluster.launch) == []
    (new,) = set(generations(cluster.project.files, cluster.launch.attempt.execution_key)) - {
        receipt.generation
    }
    start = decode_record(cluster.files_of(new)["cluster.json"], ClusterStart).record
    assert start is not None and not start.run


# Rules 2 and 3. Everybody reports, and one failure ends the attempt.


def test_failure_on_another_node_ends_the_step_on_node_0(cluster: Cluster) -> None:
    cluster.script(n0=["until never"], n1=["fail"])
    cluster.provider.change(
        failure_wait=60
    )  # With two nodes, a report is all there is to wait for.
    cluster.submit()
    cluster.finish(succeeded=False)
    outcome = cluster.outcome()
    assert (outcome.outcome_class, outcome.exit_code) == ("code-failure", 1)
    assert outcome.message == "Node 1: ValueError: fail"
    assert outcome.device.world_size == 2 and cluster.alive() == []
    assert "nodes/1/log.txt" in cluster.files()
    assert b"The step failed. code-failure. Node 1: " in cluster.files()["log.txt"]


@pytest.mark.parametrize("asked", [True, False])
def test_failure_on_node_0_ends_the_step_on_the_others(cluster: Cluster, asked: bool) -> None:
    """A healthy node says that it stopped. One that does not get the request changes no class."""
    cluster.script(n0=["until ready", "fail"], n1=["touch ready", "until never"])
    if asked:
        cluster.provider.change(failure_wait=60)  # The report ends the wait.
    else:
        cluster.provider.change(delays={"saves/1.json": None})
    call = cluster.submit()
    cluster.finish(succeeded=False)
    outcome = cluster.outcome()
    assert outcome.outcome_class == "code-failure"
    if asked:
        assert outcome.message == "ValueError: fail"
        report = cluster.report()
        assert report.stopped and report.failure is None and not report.interrupted
    else:
        assert outcome.message == "ValueError: fail. No report came from node 1"
        assert "nodes/1/report.json" not in cluster.files()
    assert cluster.alive() == []
    assert b"part 1" in cluster.files()["nodes/1/log.txt"]
    ending = "[node 1] forge: Node 1 stopped, because node 0 ended the attempt"
    assert ending in cluster.provider.output(call).splitlines()


@pytest.mark.parametrize(
    ("first", "later", "outcome_class"),
    [("first", "damage", "code-failure"), ("damage", "later", "input-corrupt")],
)
def test_first_failure_gives_the_class(
    cluster: Cluster, first: str, later: str, outcome_class: str
) -> None:
    cluster.script(n0=["until late", later], n1=["until late", later], n2=[first])
    cluster.plan_with_input(nodes=3)
    # Node 1 has to fail by itself, and not stop because node 0 asks for the last checkpoint.
    cluster.provider.change(failure_wait=60, look_seconds=1, delays={"saves/1.json": None})
    cluster.submit()
    until(lambda: _seen(cluster, "nodes/2/report.json"))
    cluster.touch("late")
    cluster.finish(succeeded=False)
    outcome = cluster.outcome()
    assert outcome.outcome_class == outcome_class and outcome.message.startswith("Node 2: ")
    assert cluster.report().failure is not None and "No report" not in outcome.message


@pytest.mark.parametrize("late", [0, 1])
def test_late_node_runs_no_code_after_a_failure(cluster: Cluster, late: int) -> None:
    """The files of one node take so long that the other one has failed before they are there."""
    cluster.script(**{f"n{1 - late}": ["fail"]})
    cluster.plan_with_input()
    # A look during the step comes too late to hide that the step has started.
    cluster.provider.change(hold_fetch="payload", held_node=late, look_seconds=3)
    cluster.submit()
    record = "outcome.json" if late else "nodes/1/report.json"
    until(lambda: _seen(cluster, record))
    cluster.provider.change(hold_fetch=None)
    cluster.finish(succeeded=False)
    assert cluster.parts(late) == [] and len(cluster.parts(1 - late)) == 1
    assert cluster.outcome().outcome_class == "code-failure"


def test_outcome_wins_over_the_start_record(cluster: Cluster) -> None:
    """A node whose container comes late sees both records at its first look."""
    cluster.script(n0=["fail"])
    cluster.provider.change(delays={"cluster.json": None, "outcome.json": None}, look_seconds=3)
    call = cluster.submit()
    until(lambda: _seen(cluster, "outcome.json"))
    cluster.provider.change(delays={})
    cluster.finish(succeeded=False)
    assert cluster.parts(1) == []
    assert not any(line.startswith("fetch") for line in cluster.calls(2))
    assert "[node 1] forge: Node 1 stopped, because node 0" in cluster.provider.output(call)


@pytest.mark.parametrize(
    ("failure", "interrupted", "outcome_class"),
    [
        ("damage", 1, "input-corrupt"),
        ("damage", 0, "input-corrupt"),
        ("connection", 1, "infrastructure-failure"),
        ("connection", 0, "infrastructure-failure"),
    ],
)
def test_interruption_wins_only_over_a_failure_of_the_code(
    cluster: Cluster, failure: str, interrupted: int, outcome_class: str
) -> None:
    cluster.script(n0=["until go", failure], n1=["until never"])
    cluster.plan_with_input()
    # Node 1 does not see that node 0 asks it to stop.
    cluster.provider.change(failure_wait=8, cluster_end_delay=30, delays={"saves/1.json": None})
    call = cluster.submit()
    cluster.running()
    cluster.touch("go")
    until(lambda: len(cluster.alive()) == 1)
    time.sleep(1)  # Node 0 has seen how its step ended, and waits for node 1.
    cluster.provider.signal(call, signal.SIGINT, rank=interrupted)
    cluster.finish(succeeded=False)
    outcome = cluster.outcome()
    assert outcome.outcome_class == outcome_class
    assert outcome.input == ("values" if failure == "damage" else None)
    assert cluster.alive() == []


@pytest.mark.parametrize(
    ("ending", "outcome_class"),
    [([], None), (["fail"], "infrastructure-failure"), (["damage"], "input-corrupt")],
)
def test_interruption_during_the_report_leaves_a_report(
    cluster: Cluster, ending: list[str], outcome_class: str | None
) -> None:
    """Only a failure of the code gives way to the interruption. A finished part stays finished."""
    cluster.script(n0=["until go"], n1=ending)
    cluster.plan_with_input()
    cluster.provider.change(hold_upload="report.json", cluster_end_delay=30)
    call = cluster.submit()
    until(lambda: _sent(cluster, 2, "report.json") == 1)
    cluster.provider.signal(call, signal.SIGINT, rank=1)
    until(lambda: _sent(cluster, 2, "report.json") == 2)
    cluster.provider.change(hold_upload=None)
    cluster.touch("go")
    cluster.provider.wait(call)
    report = cluster.report()
    assert report.interrupted == (ending == ["fail"])
    if outcome_class is None:
        assert report.failure is None and len(cluster.project.receipts(cluster.launch)) == 1
    else:
        assert cluster.outcome().outcome_class == outcome_class


def test_interruption_after_the_report_leaves_it_alone(cluster: Cluster) -> None:
    cluster.script(n0=["until never"], n1=["until go", "fail"])
    cluster.provider.change(cluster_end_delay=30)
    call = cluster.submit()
    cluster.running()
    cluster.provider.change(silent=("worker-read",))
    cluster.touch("go")
    until(lambda: _seen(cluster, "nodes/1/report.json"))
    saved = cluster.files()["nodes/1/report.json"]
    cluster.provider.signal(call, signal.SIGINT, rank=1)
    until(lambda: "KeyboardInterrupt" in cluster.provider.output(call))
    cluster.provider.change(silent=())
    cluster.finish(succeeded=False)
    assert cluster.files()["nodes/1/report.json"] == saved
    assert cluster.outcome().outcome_class == "code-failure"


def test_interruption_during_the_outcome_still_ends_the_others(cluster: Cluster) -> None:
    cluster.script(n0=["fail"], n1=["until never"])
    cluster.provider.change(hold_upload="outcome.json", cluster_end_delay=30)
    call = cluster.submit()
    until(lambda: _sent(cluster, 1, "outcome.json") == 1)
    cluster.provider.signal(call, signal.SIGINT, rank=0)
    until(lambda: _sent(cluster, 1, "outcome.json") == 2)
    cluster.provider.change(hold_upload=None)
    cluster.finish(succeeded=False)
    assert cluster.outcome().outcome_class == "code-failure" and cluster.alive() == []
    ending = "[node 1] forge: Node 1 stopped, because node 0 ended the attempt"
    assert ending in cluster.provider.output(call).splitlines()


def _sent(cluster: Cluster, container: int, name: str) -> int:
    """Count how often a container has begun to upload a record."""
    journal = cluster.provider.root / "jobs" / cluster.call / f"containers/{container}-mount.calls"
    if not journal.exists():
        return 0
    lines = journal.read_text().splitlines()
    return sum(line.startswith("upload ") and line.endswith(name) for line in lines)


@pytest.mark.parametrize("interrupted", [True, False])
def test_lost_node_is_no_failure_of_the_code(cluster: Cluster, interrupted: bool) -> None:
    """The trainer of node 0 loses its connection before the provider stops node 0."""
    cluster.script(n0=["until never", "connection"], n1=["until never"])
    cluster.provider.change(failure_wait=2, cluster_end_delay=30)
    call = cluster.submit()
    cluster.running()
    cluster.provider.signal(call, signal.SIGKILL, rank=1)
    cluster.touch("never")
    time.sleep(1)
    assert cluster.project.outcomes(cluster.launch) == []
    if interrupted:
        cluster.provider.signal(call, signal.SIGINT, rank=0)
    cluster.finish(succeeded=False)
    outcome = cluster.outcome()
    if interrupted:
        assert outcome.outcome_class == "infrastructure-failure"
        assert outcome.message == "The provider stopped the worker"
    else:
        assert outcome.outcome_class == "code-failure"
        assert outcome.message == "ValueError: connection. No report came from node 1"


def test_lost_node_of_three_is_no_failure_of_the_code(cluster: Cluster) -> None:
    """Node 1 reports the lost connection too, and node 0 still waits for node 2."""
    cluster.script(n0=["until lost", "a"], n1=["until lost", "b"], n2=["until never"])
    cluster.plan(nodes=3)
    cluster.provider.change(failure_wait=60, cluster_end_delay=60)
    call = cluster.submit()
    cluster.running(3)
    cluster.provider.signal(call, signal.SIGKILL, rank=2)
    cluster.touch("lost")
    until(lambda: _seen(cluster, "nodes/1/report.json"))
    time.sleep(1)
    assert cluster.project.outcomes(cluster.launch) == []
    cluster.provider.signal(call, signal.SIGINT, rank=0)
    cluster.finish(succeeded=False)
    assert cluster.outcome().outcome_class == "infrastructure-failure"


def test_interrupted_node_gives_the_class_after_the_whole_wait(cluster: Cluster) -> None:
    cluster.script(n0=["until never"], n1=["until never"])
    cluster.provider.change(failure_wait=2, cluster_end_delay=30)
    call = cluster.submit()
    cluster.running()
    cluster.provider.signal(call, signal.SIGINT, rank=1)
    cluster.finish(succeeded=False)
    outcome, report = cluster.outcome(), cluster.report()
    assert report.interrupted and report.failure is not None
    assert outcome.outcome_class == "infrastructure-failure"
    assert outcome.message == "Node 1: The provider stopped the worker"
    assert (outcome.finished_at - report.finished_at).total_seconds() >= 2
    assert cluster.alive() == []


def test_node_with_other_gpus_runs_no_step_code(cluster: Cluster) -> None:
    tools = cluster.project.shared / "bin"
    tools.mkdir()
    (tools / "nvidia-smi").write_text(
        '#!/bin/sh\n[ "$FAKE_NODE" = 1 ] && model=T4 || model=L4\necho "0, GPU-0, NVIDIA $model"\n'
    )
    (tools / "nvidia-smi").chmod(0o755)
    path = f"{tools}{os.pathsep}{os.environ['PATH']}"
    cluster.provider.change(environment={"PATH": path})
    cluster.script(n0=["until never"])
    cluster.plan(gpus_per_node=1, device_type="l4")
    cluster.submit()
    cluster.finish(succeeded=False)
    outcome = cluster.outcome()
    assert outcome.outcome_class == "infrastructure-failure"
    assert outcome.message == "Node 1: The worker has 1 x t4, and the plan has 1 x l4"
    assert cluster.parts(1) == [] and cluster.alive() == []


# The waits.


@pytest.mark.parametrize("hidden", ["cluster.json", "report.json", "outcome.json"])
def test_nodes_wait_for_a_late_record(cluster: Cluster, hidden: str) -> None:
    failing = hidden == "outcome.json"
    cluster.script(n0=["fail"] if failing else [], n1=["until never"] if failing else [])
    cluster.provider.change(delays={hidden: None, "saves/1.json": None})
    cluster.submit()
    until(lambda: any(_uploaded(cluster, hidden)))
    time.sleep(1)
    assert cluster.project.receipts(cluster.launch) == []
    assert len(cluster.parts(1)) == (0 if hidden == "cluster.json" else 1)
    if failing:
        assert len(cluster.alive()) == 1
    cluster.provider.change(delays={})
    cluster.finish(succeeded=not failing)
    assert cluster.alive() == []


def _uploaded(cluster: Cluster, name: str) -> list[Path]:
    return list((cluster.provider.root / "volume").rglob(name))


@pytest.mark.parametrize("hidden", ["cluster.json", "report.json", "outcome.json"])
def test_g11_every_wait_ends_at_the_stop_time(cluster: Cluster, hidden: str) -> None:
    failing = hidden == "outcome.json"
    cluster.script(n0=["fail"] if failing else [], n1=["until never"] if failing else [])
    cluster.plan(max_duration=30.0)
    # The outcome of node 0 would end the wait of node 1 for the start record.
    names = {hidden, "outcome.json"} if hidden == "cluster.json" else {hidden}
    cluster.provider.change(delays=dict.fromkeys(names))
    began = time.monotonic()
    cluster.submit(margin=22)
    status = cluster.provider.wait(cluster.call)
    # The stop time comes after 8 seconds, and a last upload can take 6 more. The provider kills a
    # container only after 52 seconds, so each wrapper has ended by itself.
    assert status.status == "exited" and time.monotonic() - began < 40
    assert cluster.alive() == [] and cluster.project.receipts(cluster.launch) == []
    cluster.provider.change(delays={})
    outcome = cluster.outcome()
    assert outcome.outcome_class == ("code-failure" if failing else "timed-out")
    if hidden == "report.json":
        assert outcome.message.endswith("No report came from node 1")


def test_g11_step_ends_on_every_node_at_the_stop_time(cluster: Cluster) -> None:
    cluster.script(n0=["until never"], n1=["until never"])
    cluster.plan(max_duration=8.0)
    cluster.provider.change(delays={"report.json": None})
    cluster.submit(margin=2)
    cluster.finish(succeeded=False)
    outcome = cluster.outcome()
    assert outcome.outcome_class == "timed-out" and cluster.alive() == []
    limit = "The step reached its time limit. Raise max_duration if it needs more time"
    assert outcome.message == f"{limit}. No report came from node 1"
    report = cluster.report()
    assert report.failure is not None and report.failure.outcome_class == "timed-out"


def test_g11_report_after_the_stop_time_saves_a_finished_step(cluster: Cluster) -> None:
    """Both nodes ended their step in time, and only the report of node 1 shows up late."""
    cluster.plan(max_duration=30.0)
    cluster.provider.change(delays={"report.json": None})
    cluster.submit(margin=22)
    stop_time = cluster.stop_time()
    until(lambda: datetime.now(UTC) > stop_time + timedelta(seconds=1))
    assert cluster.project.outcomes(cluster.launch) == []
    cluster.provider.change(delays={})
    cluster.finish(succeeded=True)
    assert cluster.project.receipt(cluster.launch).finished_at > stop_time


@pytest.mark.parametrize(("problem", "failing"), [("silent", True), ("refused", False)])
def test_records_are_sent_until_the_storage_answers(
    cluster: Cluster, problem: str, failing: bool
) -> None:
    """The other node waits for them until the stop time, so three tries are not enough."""
    if failing:
        cluster.script(n0=["until go", "fail"], n1=["until never"])
    else:
        cluster.script(n0=["until go"], n1=["until go"])
    cluster.submit()
    cluster.running()
    cluster.provider.change(**{problem: ("worker-upload",)})
    cluster.touch("go")
    time.sleep(9)  # The three tries of a single node end after 6 seconds.
    assert not (cluster.provider.root / "jobs" / cluster.call / "result.json").exists()
    cluster.provider.change(**{problem: ()})
    cluster.finish(succeeded=not failing)
    assert cluster.alive() == []
    if failing:
        assert cluster.outcome().outcome_class == "code-failure"
    else:
        assert len(cluster.project.receipts(cluster.launch)) == 1


@pytest.mark.parametrize("error", [ProviderUnavailable, ProviderRefused])
def test_look_without_an_answer_changes_nothing(error: type[Exception]) -> None:
    class Silent:
        def read(self, path: str) -> bytes | None:
            raise error(path)

        def list(self, path: str) -> dict[str, int]:
            raise error(path)

    topology = Topology(rank=0, addresses=("a", "b"), cluster_id="c", container_ids=("x", "y"))
    records = ClusterRecords(Silent(), _attempt(), topology)
    assert (records.start(), records.outcome(), records.reports()) == (None, None, [])
    assert records.missing() == [1] and records.new_saves() == []
    with pytest.raises(error):  # A part that cannot be seen is not a part that is lost.
        records.parts("a")


@pytest.mark.parametrize("other", ["generation", "run_id", "execution_key", "rank"])
def test_look_ignores_a_record_of_another_start(other: str) -> None:
    now, attempt = datetime(2030, 1, 1, tzinfo=UTC), _attempt()
    named = attempt.model_copy(update={} if other == "rank" else {other: "other"})
    fields = AttemptRecord(
        **named.model_dump(),
        device=Device(device_type="cpu", count=0, world_size=2),
        started_at=now,
        finished_at=now,
        forge_version="1",
    )
    failure = Outcome(**fields.model_dump(), outcome_class="code-failure", message="x")
    report = NodeReport(**fields.model_dump(), rank=2 if other == "rank" else 1)
    start = ClusterStart(**named.model_dump(), run=True, stop_time=now, main_port=1)
    save = CheckpointSave(**named.model_dump(), number=1, checkpoint_id="a")
    part = CheckpointPart(**named.model_dump(), checkpoint_id="a", rank=2 if other == "rank" else 1)
    saved = {
        f"{attempt.directory}/saves/1.json": encode_record(save),
        f"{attempt.directory}/checkpoints/a/parts/1.json": encode_record(part),
        f"{attempt.directory}/cluster.json": encode_record(start),
        f"{attempt.directory}/outcome.json": encode_record(failure),
        f"{attempt.directory}/nodes/1/report.json": encode_record(report),
    }

    class Saved:
        def read(self, path: str) -> bytes | None:
            return saved.get(path)

        def list(self, path: str) -> dict[str, int]:
            return {name: len(content) for name, content in saved.items()}

    topology = Topology(
        rank=0, addresses=("a", "b", "c"), cluster_id="c", container_ids=("x", "y", "z")
    )
    records = ClusterRecords(Saved(), attempt, topology)
    assert records.reports() == [] and records.missing() == [1, 2]
    assert records.parts("a") == {}
    if other == "rank":
        assert records.new_saves() == [save] and records.new_saves() == []
        assert records.start() == start and records.outcome() == failure
    else:
        assert records.start() is None and records.outcome() is None and records.new_saves() == []


def test_report_of_an_interrupted_node_has_a_failure() -> None:
    now = datetime(2030, 1, 1, tzinfo=UTC)
    with pytest.raises(ValidationError, match="needs its failure"):
        NodeReport(
            **_attempt().model_dump(),
            device=Device(device_type="cpu", count=0, world_size=2),
            started_at=now,
            finished_at=now,
            forge_version="1",
            rank=1,
            interrupted=True,
        )


def test_g14_half_a_record_counts_as_missing() -> None:
    now = datetime(2030, 1, 1, tzinfo=UTC)
    attempt = _attempt()
    fields = AttemptRecord(
        **attempt.model_dump(),
        device=Device(device_type="cpu", count=0, world_size=2),
        started_at=now,
        finished_at=now + timedelta(seconds=1),
        forge_version="1",
    )
    failure = Outcome(**fields.model_dump(), outcome_class="input-corrupt", message="x", input="a")
    report = NodeReport(**fields.model_dump(), rank=1, failure=failure, untraced_files=("a.py",))
    start = ClusterStart(**attempt.model_dump(), run=True, stop_time=now, main_port=1)
    content = encode_record(report)
    assert decode_record(content, NodeReport).record == report
    assert decode_record(content[:-1], NodeReport).state == "not-written"
    assert decode_record(encode_record(start), ClusterStart).record == start
    assert decode_record(encode_record(start)[:-1], ClusterStart).state == "not-written"


def _attempt() -> AttemptIdentity:
    return AttemptIdentity(
        run_id="one", step="train", result_key="a" * 64, execution_key="key", generation="1"
    )


# Checkpoints. The other tests are in ``test_cluster_checkpoints.py``.


@pytest.mark.parametrize("damaged", [False, True])
def test_every_node_resumes_from_the_same_checkpoint(cluster: Cluster, damaged: bool) -> None:
    """One node with the same number of GPUs has the same result key, so it can have saved it."""
    launch = cluster.launch
    identity = launch.attempt.model_copy(update={"execution_key": "earlier", "generation": "1"})
    saved = SavedCheckpoint(
        **identity.model_dump(),
        checkpoint_id="a",
        saved_at=datetime.now(UTC),
        files=(CheckpointFile(path="rank-0", size_bytes=1, sha256=sha256(b"x").hexdigest()),),
    )
    folder = cluster.provider.root / "volume" / saved.path
    (folder / "files").mkdir(parents=True)
    (folder / "files/rank-0").write_text("y" if damaged else "x")
    (folder / "checkpoint.json").write_bytes(encode_record(saved))
    chosen = CheckpointRef(location=launch.checkpoints.location, path=saved.path)
    cluster.launch = replace(launch, resume_checkpoint=chosen)
    cluster.submit()
    cluster.finish(succeeded=not damaged)
    if damaged:
        assert "The content of rank-0 is wrong" in cluster.outcome().message
        assert cluster.parts() == [] and "cluster.json" not in cluster.files()
        return
    assert [part["resumed"] for part in cluster.parts()] == [["rank-0"], ["rank-0"]]
    assert cluster.project.receipt(cluster.launch).resumed_from == chosen
    # The first fetch prepares the local files, which have to include all that node 0 saw.
    calls = cluster.calls(2)
    start = max(number for number, call in enumerate(calls) if call.endswith("/cluster.json"))
    assert calls.index("fetch") > start


# What reads the folder of an attempt.


def test_cancel_ends_every_node(cluster: Cluster) -> None:
    cluster.script(n0=["until never"], n1=["until never"])
    call = cluster.submit()
    cluster.running()
    cluster.provider.cancel({CALL_KIND: call})
    cluster.provider.wait(call)
    assert cluster.provider.status({CALL_KIND: call}, True).status == "cancelled"
    assert cluster.alive() == [] and cluster.files().keys() == {"cluster.json"}


def test_readers_skip_the_files_of_the_nodes(cluster: Cluster) -> None:
    """A restart after a kill leaves a generation that has only the files of a cluster."""
    cluster.script(n0=["until go"], n1=["until go"])
    launch = cluster.plan(settings={"replay_safe": True})
    cluster.provider.change(restarts=1)
    call = cluster.submit()
    cluster.running()
    cluster.provider.signal(call, signal.SIGKILL, rank=1)
    cluster.running(4)
    until(lambda: len(_uploaded(cluster, "cluster.json")) == 2)

    def read() -> tuple[bool, int, bool]:
        records = read_records(
            cluster.project.files,
            launch.attempt,
            launch.request,
            outputs=launch.step.operation.outputs,
            producer=launch.producer,
        )
        return records.accepted is not None, len(records.outcomes), records.outcome_unknown

    assert read() == (False, 0, False)
    cluster.touch("go")
    cluster.finish(succeeded=True)
    assert read() == (True, 0, False)
    key = launch.attempt.execution_key
    assert _remote_checkpoints(key, cluster.project.files.list(f"attempts/{key}")) == []

    # ``forge logs`` shows the log of node 0 in the generation that has the receipt.
    receipt = cluster.project.receipt(launch)
    target = RemoteTarget(cluster.provider, cluster.project.files, FINISH_MARGIN_SECONDS)
    attempt = SimpleNamespace(attempt_id=key, outcome=None)
    view = SimpleNamespace(attempt=attempt, receipt=receipt.model_dump(mode="json"))
    folder = f"attempts/{key}/gen-{receipt.generation}"
    logs = ([f"{folder}/log.txt"], [f"{folder}/nodes/1/log.txt"])
    assert _volume_logs(target, cast(LogView, view)) == logs
    view.receipt = None
    assert _volume_logs(target, cast(LogView, view)) == logs


# One node.


def test_one_node_leaves_what_it_left_before(cluster: Cluster) -> None:
    """These are the files, the records and the calls to the storage of the version before."""
    cluster.plan(nodes=1)
    cluster.submit()
    cluster.finish(succeeded=True)
    receipt = json.loads(cluster.files()["receipt.json"])["body"]
    assert cluster.files().keys() == {
        "log.txt",
        "outputs/result/artifact.json",
        "outputs/result/payload/model.pt",
        "receipt.json",
    }
    assert cluster.calls(1) == [
        "fetch",
        "list ATTEMPT",
        "list ATTEMPT",
        "upload ATTEMPT/GEN/outputs/result/artifact.json ATTEMPT/GEN/outputs/result/payload/model.pt",
        "upload ATTEMPT/GEN/log.txt",
        "upload ATTEMPT/GEN/receipt.json",
        "read ATTEMPT/GEN/receipt.json",
    ]
    assert receipt.keys() == {
        "api_version",
        "code_sha256",
        "device",
        "execution_key",
        "finished_at",
        "forge_version",
        "generation",
        "image",
        "outputs",
        "result_key",
        "resumed_from",
        "run_id",
        "started_at",
        "step",
    }


def test_one_node_saves_a_checkpoint_as_before(cluster: Cluster) -> None:
    cluster.script(n0=["checkpoint a", "until go"])
    cluster.plan(nodes=1)
    cluster.submit()
    until(lambda: any(path.endswith("a/checkpoint.json") for path in cluster.project.volume()))
    cluster.touch("go")
    cluster.finish(succeeded=True)
    assert {name for name in cluster.files() if "checkpoints" in name} == {
        "checkpoints/a/checkpoint.json",
        "checkpoints/a/files/rank-0",
    }
    assert cluster.calls(1)[:5] == [
        "fetch",
        "list ATTEMPT",
        "list ATTEMPT",
        "upload ATTEMPT/GEN/checkpoints/a/files/rank-0",
        "upload ATTEMPT/GEN/checkpoints/a/checkpoint.json",
    ]
    assert len(cluster.calls(1)) == 9  # The other four are those of a step without a checkpoint.


def test_one_node_that_fails_leaves_what_it_left_before(cluster: Cluster) -> None:
    cluster.script(n0=["fail"])
    cluster.plan(nodes=1)
    cluster.submit()
    cluster.finish(succeeded=False)
    outcome = json.loads(cluster.files()["outcome.json"])["body"]
    assert cluster.files().keys() == {"log.txt", "outcome.json"}
    assert cluster.calls(1) == [
        "fetch",
        "list ATTEMPT",
        "list ATTEMPT",
        "upload ATTEMPT/GEN/log.txt",
        "upload ATTEMPT/GEN/outcome.json",
        "read ATTEMPT/GEN/outcome.json",
    ]
    assert (outcome["class"], outcome["message"]) == ("code-failure", "ValueError: fail")
    assert outcome.keys() == {
        "api_version",
        "class",
        "device",
        "execution_key",
        "exit_code",
        "finished_at",
        "forge_version",
        "generation",
        "input",
        "message",
        "result_key",
        "run_id",
        "started_at",
        "step",
    }
