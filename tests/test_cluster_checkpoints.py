"""Checkpoints of a step on several nodes, whose wrappers run as processes on this machine."""

from __future__ import annotations

import signal
import time
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from test_cluster_worker import Cluster, _sent
from test_cluster_worker import cluster as cluster
from test_remote_worker import project as project
from test_remote_worker import until

from mivern_forge.compute.records import (
    CheckpointRef,
    CheckpointSave,
    NodeReport,
    SavedCheckpoint,
    decode_record,
)
from mivern_forge.compute.remote import generations
from mivern_forge.compute.remote_worker import _MainNode
from mivern_forge.pruning import _remote_checkpoints

BOTH = ["rank-0", "rank-1"]


def _saved(cluster: Cluster) -> dict[str, list[str]]:
    """Return the files of each checkpoint that has a record, in any generation."""
    found = {}
    for path, content in cluster.project.volume().items():
        if path.endswith("/checkpoint.json"):
            record = decode_record(content, SavedCheckpoint).record
            assert record is not None and path == f"{record.path}/checkpoint.json"
            found[record.checkpoint_id] = [file.path for file in record.files]
    return found


def _has(cluster: Cluster, end: str) -> bool:
    return any(path.endswith(end) for path in cluster.project.volume())


def _log(cluster: Cluster, rank: int = 0) -> str:
    """Return what a node of the first start has printed."""
    folder = cluster.provider.root / "jobs" / cluster.call / "containers"
    return (folder / f"{rank + 1}.txt").read_text()


def _resumed(cluster: Cluster, start: int) -> list[object]:
    """Return the files that each node of a start resumed from."""
    return [cluster.parts(rank)[start]["resumed"] for rank in range(2)]


def _written(cluster: Cluster, end: str) -> float:
    (path,) = (cluster.provider.root / "volume").rglob(end)
    return path.stat().st_mtime


# A new start.


def test_g12_every_node_resumes_from_the_files_of_all(cluster: Cluster) -> None:
    cluster.script(n0=["checkpoint a", "until go"], n1=["checkpoint a", "until go"])
    launch = cluster.plan(settings={"replay_safe": True})
    cluster.provider.change(restarts=1)
    call = cluster.submit()
    until(lambda: "a" in _saved(cluster))
    assert _saved(cluster) == {"a": BOTH}
    until(lambda: "forge: Saved checkpoint attempts/" in _log(cluster))
    cluster.script()
    cluster.provider.signal(call, signal.SIGKILL, rank=1)
    cluster.finish(succeeded=True)
    assert _resumed(cluster, 1) == [BOTH, BOTH]
    resumed = cluster.project.receipt(launch).resumed_from
    assert resumed is not None and resumed.path.endswith("/checkpoints/a")
    assert f"forge: Saved checkpoint {resumed.path}\n" in _log(cluster)


def test_g12_lost_node_leaves_the_older_checkpoint(cluster: Cluster) -> None:
    """The newer one has all files of node 0, and none of the node that is gone."""
    actions = ["checkpoint a", "until b", "checkpoint b", "until go"]
    cluster.script(n0=actions, n1=actions)
    launch = cluster.plan(settings={"replay_safe": True})
    cluster.provider.change(restarts=1, hold_upload="b/files/", held_node=1)
    call = cluster.submit()
    until(lambda: "a" in _saved(cluster))
    cluster.touch("b")
    until(lambda: _has(cluster, "/b/files/rank-0"))
    cluster.script()
    cluster.provider.signal(call, signal.SIGKILL, rank=1)
    cluster.finish(succeeded=True)
    assert _saved(cluster) == {"a": BOTH} and _resumed(cluster, 1) == [BOTH, BOTH]

    # ``forge prune`` counts the incomplete folder, and a retry from it is refused.
    key = launch.attempt.execution_key
    folders = _remote_checkpoints(key, cluster.project.files.list(f"attempts/{key}"))
    assert [folder.path.rpartition("/")[2] for folder in folders] == ["a", "b"]
    assert [folder.files for folder in folders] == [4, 1]
    chosen = CheckpointRef(location=launch.checkpoints.location, path=folders[1].path)
    cluster.launch = replace(cluster.plan(), resume_checkpoint=chosen)
    cluster.submit()
    cluster.finish(succeeded=False)
    assert "There is no complete checkpoint in that folder" in cluster.outcome().message


def test_part_of_a_lost_node_still_counts(cluster: Cluster) -> None:
    cluster.script(n0=["checkpoint a", "until go"], n1=["checkpoint a", "until go"])
    cluster.provider.change(hold_upload="a/files/", held_node=0, cluster_end_delay=60)
    call = cluster.submit()
    until(lambda: _has(cluster, "parts/1.json"))
    cluster.provider.signal(call, signal.SIGKILL, rank=1)
    until(lambda: len(cluster.alive()) == 1)
    cluster.provider.change(hold_upload=None)
    until(lambda: "a" in _saved(cluster))
    assert _saved(cluster) == {"a": BOTH}


def test_only_node_0_of_the_same_start_joins_the_parts(cluster: Cluster) -> None:
    """The files of all nodes are there, and the old node 1 even goes on."""
    cluster.script(n0=["checkpoint a", "until go"], n1=["checkpoint a", "until go"])
    launch = cluster.plan(settings={"replay_safe": True})
    cluster.provider.change(restarts=1, hold_upload="/checkpoint.json", surviving_nodes=(1,))
    call = cluster.submit()
    until((cluster.provider.root / "held").exists)
    assert _has(cluster, "parts/1.json")
    (old,) = generations(cluster.project.files, launch.attempt.execution_key)
    before = cluster.files_of(old).keys()
    cluster.script(n0=["until go"], n1=["until go"])
    cluster.provider.signal(call, signal.SIGKILL, rank=0)
    cluster.running(4)
    cluster.touch("go")
    cluster.finish(succeeded=True)
    assert _saved(cluster) == {} and _resumed(cluster, 1) == [None, None]
    assert cluster.files_of(old).keys() - before == {"nodes/1/log.txt", "nodes/1/report.json"}


def test_one_node_resumes_from_the_files_of_two(cluster: Cluster) -> None:
    """Forge compares the result key, which has the number of processes and not that of nodes."""
    cluster.script(n0=["checkpoint a", "until never"], n1=["checkpoint a", "until go", "fail"])
    first = cluster.launch
    cluster.submit()
    until(lambda: "a" in _saved(cluster))
    cluster.touch("go")
    cluster.finish(succeeded=False)
    (path,) = (path for path in cluster.project.volume() if path.endswith("/checkpoint.json"))
    chosen = CheckpointRef(
        location=first.checkpoints.location, path=path.removesuffix("/checkpoint.json")
    )
    for key, resumes in ((first.attempt.result_key, True), ("b" * 64, False)):
        cluster.script()
        launch = replace(cluster.plan(nodes=1), resume_checkpoint=chosen)
        attempt = launch.attempt.model_copy(update={"result_key": key})
        cluster.launch = replace(launch, attempt=attempt)
        ran = len(cluster.parts())
        cluster.submit()
        cluster.finish(succeeded=resumes)
        if resumes:
            assert cluster.parts()[-1]["resumed"] == BOTH
        else:
            assert "It belongs to a step with other code" in cluster.outcome().message
            assert len(cluster.parts()) == ran


# A healthy step.


@pytest.mark.parametrize("refused", ["/files/", "parts/", "saves/", "/checkpoint.json"])
def test_save_that_fails_does_not_fail_the_step(cluster: Cluster, refused: str) -> None:
    ends = {
        "/files/": "a/files/rank-1",
        "parts/": "parts/1.json",
        "saves/": "saves/1.json",
        "/checkpoint.json": "a/checkpoint.json",
    }
    cluster.script(n0=["checkpoint a", "until go"], n1=["checkpoint a", "until go"])
    cluster.provider.change(refuse=ends[refused])
    call = cluster.submit()
    until(lambda: "save checkpoint a" in cluster.provider.output(call))
    time.sleep(1)
    cluster.touch("go")
    cluster.finish(succeeded=True)
    assert _saved(cluster) == {} and len(cluster.project.receipts(cluster.launch)) == 1
    assert _log(cluster, 1 if refused == "parts/" else 0).count("save checkpoint a") == 1


def test_success_does_not_wait_for_a_save(cluster: Cluster) -> None:
    cluster.script(n0=["checkpoint a", "until go"], n1=["checkpoint a", "until go"])
    cluster.provider.change(hold_upload="a/files/", held_node=1)
    cluster.submit()
    until((cluster.provider.root / "held").exists)
    cluster.touch("go")
    cluster.finish(succeeded=True)
    assert _saved(cluster) == {} and len(cluster.project.receipts(cluster.launch)) == 1


# The last checkpoint after a failure.


def test_failed_node_saves_the_last_checkpoint_before_the_outcome(cluster: Cluster) -> None:
    """The upload takes longer than the wait for the class, and node 2 stops its healthy step."""
    actions = ["checkpoint a", "until b", "checkpoint b", "touch done"]
    cluster.script(
        n0=[*actions, "until never"],
        n1=[*actions, "until go", "fail"],
        n2=[*actions, "until never"],
    )
    cluster.plan(nodes=3)
    cluster.provider.change(hold_upload="a/files/", held_node=1, failure_wait=3)
    cluster.submit()
    until((cluster.provider.root / "held").exists)
    cluster.touch("b")
    until((cluster.project.shared / "done").exists)
    time.sleep(1)
    cluster.touch("go")
    until(lambda: _has(cluster, "nodes/1/report.json") and _has(cluster, "nodes/2/report.json"))
    assert cluster.alive() == [] and cluster.report(2).stopped
    time.sleep(5)
    assert not _has(cluster, "outcome.json")
    cluster.provider.change(hold_upload=None)
    cluster.finish(succeeded=False)
    files = ["rank-0", "rank-1", "rank-2"]
    assert _saved(cluster) == {"a": files, "b": files}
    assert _written(cluster, "b/checkpoint.json") <= _written(cluster, "outcome.json")
    assert cluster.outcome().message == "Node 1: ValueError: fail"


@pytest.mark.parametrize("held", [0, 1])
def test_dead_node_ends_the_last_save_after_the_wait_for_the_class(
    cluster: Cluster, held: int
) -> None:
    """Node 0 then waits neither for that node nor for a long upload of its own."""
    other = ["checkpoint a"] if held else []
    cluster.script(n0=["checkpoint a", "until lost", "fail"], n1=[*other, "until never"])
    cluster.provider.change(
        hold_upload="a/files/", held_node=held, failure_wait=3, cluster_end_delay=100
    )
    call = cluster.submit()
    until((cluster.provider.root / "held").exists)
    cluster.provider.signal(call, signal.SIGKILL, rank=1)
    cluster.touch("lost")
    until(lambda: _has(cluster, "outcome.json"))
    assert _saved(cluster) == {}
    assert cluster.outcome().message == "ValueError: fail. No report came from node 1"
    until(lambda: "The files of node 1 did not arrive before the node ended" in _log(cluster))


def test_checkpoints_of_only_node_0_do_not_delay_the_outcome(cluster: Cluster) -> None:
    cluster.script(
        n0=["checkpoint a", "until b", "checkpoint b", "until never"], n1=["until go", "fail"]
    )
    cluster.provider.change(failure_wait=60)
    cluster.submit()
    until(lambda: _has(cluster, "a/files/rank-0"))
    time.sleep(1)
    cluster.touch("b")
    until(lambda: "Checkpoint a still needs the files of node 1" in _log(cluster))
    cluster.touch("go")
    cluster.finish(succeeded=False)
    log = _log(cluster)
    assert _saved(cluster) == {} and log.count("still needs the files") == 1
    for name in "ab":
        problem = "Its step ended before it completed this checkpoint"
        assert f"Forge did not save checkpoint {name}. Node 1: {problem}" in log


@pytest.mark.parametrize("ending", ["success", "interruption"])
def test_node_that_has_ended_does_not_delay_the_outcome(cluster: Cluster, ending: str) -> None:
    lines = [] if ending == "success" else ["until never"]
    cluster.script(n0=["checkpoint a", "until go", "fail"], n1=lines)
    # An interrupted node still has some seconds for an answer, and this one does not arrive.
    cluster.provider.change(
        failure_wait=60 if lines == [] else 3,
        cluster_end_delay=100,
        hold_upload="parts/1.json",
        held_node=1,
    )
    call = cluster.submit()
    until(lambda: _has(cluster, "a/files/rank-0"))
    if lines:
        cluster.provider.signal(call, signal.SIGINT, rank=1)
    until(lambda: _has(cluster, "nodes/1/report.json"))
    cluster.touch("go")
    until(lambda: _has(cluster, "outcome.json"))
    until(lambda: "The files of node 1 did not arrive before the node ended" in _log(cluster))
    assert _saved(cluster) == {}


def test_request_that_fails_does_not_hold_up_the_outcome(cluster: Cluster) -> None:
    cluster.script(n0=["fail"], n1=["until never"])
    cluster.provider.change(refuse="saves/1.json")
    cluster.submit()
    cluster.finish(succeeded=False)
    assert cluster.outcome().message == "ValueError: fail. No report came from node 1"
    assert "Forge could not ask the other nodes for the last checkpoint" in _log(cluster)


def test_last_request_that_fails_ends_the_wait_for_its_files(cluster: Cluster) -> None:
    """Node 1 has failed too and could still answer, but nobody has asked it for b."""
    actions = ["checkpoint a", "until b", "checkpoint b", "touch done", "until go", "fail"]
    cluster.script(n0=actions, n1=actions)
    cluster.provider.change(
        hold_upload="a/files/", held_node=1, refuse="saves/2.json", failure_wait=60
    )
    cluster.submit()
    until((cluster.provider.root / "held").exists)
    cluster.touch("b")
    until((cluster.project.shared / "done").exists)
    time.sleep(1)
    cluster.touch("go")
    until(lambda: "Forge could not ask the other nodes" in _log(cluster))
    cluster.provider.change(hold_upload=None)
    cluster.finish(succeeded=False)
    assert _saved(cluster) == {"a": BOTH}
    assert "Forge did not save checkpoint b. The other nodes did not get the request" in _log(
        cluster
    )


def test_wait_for_the_class_includes_the_last_request(cluster: Cluster) -> None:
    cluster.script(n0=["until go", "fail"], n1=["until never"])
    # The upload of the request takes 6 seconds, and node 1 never sees it.
    cluster.provider.change(
        failure_wait=8, hold_upload="saves/1.json", delays={"saves/1.json": None}
    )
    cluster.submit()
    cluster.running()
    cluster.touch("go")
    until((cluster.provider.root / "held").exists)
    began = time.monotonic()
    time.sleep(6)
    cluster.provider.change(hold_upload=None)
    until(lambda: _has(cluster, "outcome.json"))
    assert 7 < time.monotonic() - began < 12


def test_error_in_the_last_request_changes_no_class() -> None:
    class Broken:
        def ask_last(self) -> CheckpointSave:
            raise RuntimeError("Set changed size during iteration")

    notes: list[str] = []
    node = object.__new__(_MainNode)
    node.saver = Broken()  # type: ignore[assignment]  # It needs only this method.
    node.note = notes.append
    node._ask_for_last_checkpoint()
    assert notes == [
        "Forge could not ask the other nodes for the last checkpoint. Set changed size during "
        "iteration"
    ]


def test_last_request_stops_a_step_that_has_not_started(cluster: Cluster) -> None:
    """The inputs of node 1 arrive after node 0 has failed, and nothing runs for them."""
    cluster.script(n0=["fail"])
    cluster.plan_with_input()
    cluster.provider.change(
        hold_fetch="payload",
        held_node=1,
        failure_wait=20,
        delays={"outcome.json": None},
        look_seconds=3,
    )
    cluster.submit()
    until(lambda: _has(cluster, "saves/1.json"))
    cluster.provider.change(hold_fetch=None)
    until(lambda: _has(cluster, "nodes/1/report.json"))
    cluster.provider.change(delays={})
    cluster.finish(succeeded=False)
    assert cluster.parts(1) == [] and cluster.report().stopped


# The limits.


@pytest.mark.parametrize("arrives", [True, False])
def test_g11_save_at_the_stop_time_gets_half_of_the_margin(cluster: Cluster, arrives: bool) -> None:
    cluster.script(n0=["checkpoint a", "until never"], n1=["checkpoint a", "until never"])
    cluster.plan(max_duration=28.0)
    # Node 0 looks for reports only until the stop time, and node 1 has to count as alive then.
    cluster.provider.change(hold_upload="a/files/", held_node=1, delays={"report.json": 3})
    cluster.submit(margin=16)
    stop_time = cluster.stop_time()
    until((cluster.provider.root / "held").exists)
    until(lambda: datetime.now(UTC) > stop_time + timedelta(seconds=1), timeout=60)
    if arrives:
        cluster.provider.change(hold_upload=None)
    status = cluster.provider.wait(cluster.call)
    # The provider kills a container only after 44 seconds, so each wrapper has ended by itself.
    assert status.status == "exited" and cluster.alive() == []
    outcome = cluster.outcome()
    assert outcome.outcome_class == "timed-out"
    late = _written(cluster, "outcome.json") - stop_time.timestamp()
    if arrives:
        assert _saved(cluster) == {"a": BOTH} and late < 7
    else:
        assert _saved(cluster) == {} and 7 < late < 16
        assert "There was no time left to save the newest checkpoint" in _log(cluster)


@pytest.mark.parametrize("arrives", [True, False])
def test_interruption_gives_an_open_save_some_seconds(cluster: Cluster, arrives: bool) -> None:
    """The outcome goes first, because the provider can take the containers away at any time."""
    cluster.script(n0=["checkpoint a", "until never"], n1=["checkpoint a", "until never"])
    cluster.provider.change(hold_upload="a/files/", held_node=1, cluster_end_delay=60)
    call = cluster.submit()
    until((cluster.provider.root / "held").exists)
    began = time.monotonic()
    cluster.provider.signal(call, signal.SIGINT)
    until(lambda: _has(cluster, "outcome.json") and _has(cluster, "nodes/1/report.json"))
    assert _saved(cluster) == {}
    if arrives:
        cluster.provider.change(hold_upload=None)
    cluster.provider.wait(call)
    assert time.monotonic() - began < 25 and cluster.alive() == []
    assert _saved(cluster) == ({"a": BOTH} if arrives else {})
    assert cluster.outcome().outcome_class == "infrastructure-failure"
    report = decode_record(cluster.files()["nodes/1/report.json"], NodeReport).record
    assert report is not None and report.interrupted


def test_interrupted_node_ends_the_save_that_it_does_after_its_report(cluster: Cluster) -> None:
    cluster.script(n0=["checkpoint a", "until never"], n1=["checkpoint a", "until go", "fail"])
    cluster.provider.change(hold_upload="a/files/", held_node=1, cluster_end_delay=60)
    call = cluster.submit()
    until((cluster.provider.root / "held").exists)
    cluster.touch("go")
    until(lambda: _has(cluster, "nodes/1/report.json"))
    time.sleep(1)
    cluster.provider.signal(call, signal.SIGINT, rank=1)
    time.sleep(1)
    cluster.provider.change(hold_upload=None)
    cluster.finish(succeeded=False)
    assert _saved(cluster) == {"a": BOTH}
    # The report is there already, and another try would take seconds from the save.
    assert _sent(cluster, 2, "report.json") == 1 and not cluster.report().interrupted


def test_g11_failed_node_ends_without_an_outcome(cluster: Cluster) -> None:
    """Node 0 is gone, and node 1 waits for its requests no longer than node 0 could send them."""
    cluster.script(n0=["until never"], n1=["until go", "fail"])
    cluster.plan(max_duration=30.0)
    cluster.provider.change(surviving_nodes=(1,), cluster_end_delay=100)
    call = cluster.submit(margin=22)
    cluster.running()
    cluster.provider.signal(call, signal.SIGKILL, rank=0)
    cluster.touch("go")
    until(lambda: _has(cluster, "nodes/1/report.json"))
    status = cluster.provider.wait(call)
    assert status.status == "exited"
    assert "[node 1] forge: Step train failed on node 1" in cluster.provider.output(call)


# A trainer of PyTorch.


_TORCH = """
import os
import time
from datetime import timedelta
from pathlib import Path

import torch
import torch.distributed as dist
import torch.distributed.checkpoint as dcp

from mivern_forge import complete_checkpoint


def train(folder: str) -> list[float]:
    rank = int(os.environ["FORGE_NODE_RANK"])
    # The fake gives only node 0 an address that works on this machine.
    address = f"tcp://127.0.0.1:{os.environ['FORGE_MAIN_PORT']}"
    dist.init_process_group(
        "gloo", init_method=address, rank=rank, world_size=2, timeout=timedelta(seconds=60)
    )
    resume = os.environ.get("FORGE_RESUME_DIR")
    if resume is not None:
        # Each rank reads the values of both, and one of the files comes from the other node.
        state = {"rank_0": torch.zeros(3), "rank_1": torch.zeros(3)}
        dcp.load(state, checkpoint_id=resume)
        dist.barrier()
        dist.destroy_process_group()
        Path(folder, f"loaded-{rank}").write_text(str([*state["rank_0"], *state["rank_1"]]))
        return [float(value) for value in state["rank_1"]]
    save = Path(os.environ["FORGE_CHECKPOINT_DIR"], "step-1")
    dcp.save({f"rank_{rank}": torch.full((3,), rank + 1.0)}, checkpoint_id=save)
    dist.barrier()
    complete_checkpoint(save)
    time.sleep(600)
    return []
"""


@pytest.mark.parametrize("project", [False], indirect=True, ids=["mounted"])
def test_torch_checkpoint_of_two_nodes_loads_after_a_restart(cluster: Cluster) -> None:
    pytest.importorskip("torch", reason="The test needs PyTorch, which Forge does not install")
    cluster.project.write("train_job.py", _TORCH)
    launch = cluster.plan(settings={"replay_safe": True})
    cluster.provider.change(restarts=1)
    call = cluster.submit()
    until(lambda: _saved(cluster) != {}, timeout=60)
    names = [Path(name) for name in _saved(cluster)["step-1"]]
    assert [name.name for name in names] == [".metadata", "__0_0.distcp", "__1_0.distcp"]
    cluster.provider.signal(call, signal.SIGKILL, rank=1)
    cluster.finish(succeeded=True)
    assert cluster.project.value(launch) == [2.0, 2.0, 2.0]
    loaded = [(cluster.project.shared / f"loaded-{rank}").read_text() for rank in range(2)]
    assert loaded[0] == loaded[1] and loaded[0].count("tensor(1.)") == 3
