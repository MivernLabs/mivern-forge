"""Checkpoints of a step, saved while it runs and used by its next start (G12)."""

from __future__ import annotations

import errno
import json
import os
import shutil
import signal
import subprocess
import time
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Event
from types import SimpleNamespace
from typing import Any, cast

import pytest
from test_remote_steps import Forge, Project, until
from test_remote_steps import forge as forge
from test_remote_steps import project as project

import mivern_forge
from mivern_forge import Workspace, complete_checkpoint
from mivern_forge.compute import checkpoints
from mivern_forge.compute.checkpoints import CheckpointSaver, StoreFiles
from mivern_forge.compute.records import (
    AttemptIdentity,
    SavedCheckpoint,
    encode_record,
    read_record,
    write_atomic,
)
from mivern_forge.compute.remote import Content, ProviderUnavailable
from mivern_forge.compute.remote_worker import _Start
from mivern_forge.config import load_pipeline

# A trainer with two processes. Each start of the step follows its own list of actions.
_TRAINER = """
import glob
import json
import os
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

from mivern_forge import complete_checkpoint

RANK = "import pathlib, sys; pathlib.Path(sys.argv[1]).write_text(sys.argv[2])"


def train(folder: str) -> dict[str, str]:
    shared, saves = Path(folder), Path(os.environ["FORGE_CHECKPOINT_DIR"])
    assert not list(saves.iterdir())
    resume = os.environ.get("FORGE_RESUME_DIR")
    found = {}
    if resume is not None:
        found = {path.name: path.read_text() for path in Path(resume).iterdir()}
    number = 0
    while True:
        try:
            (shared / f"start-{number}").mkdir()
            break
        except FileExistsError:
            number += 1
    (shared / f"start-{number}/found.json").write_text(json.dumps(found))
    script = json.loads((shared / "script.json").read_text())
    for line in script["starts"][number]:
        action, _, name = line.partition(" ")
        if action == "save":
            write(saves / name, (0, 1))
            complete_checkpoint(saves / name)
        elif action in ("rank-0", "rank-1"):  # The other process died, so nobody completes it.
            write(saves / name, (int(action[-1]),))
        elif action == "rewrite":
            write(saves / name, (0,), name.upper())
        elif action == "delete":
            shutil.rmtree(saves / name)
        elif action == "touch":
            (shared / name).touch()
        elif action == "pid":
            (shared / "new").write_text(str(os.getpid()))
            (shared / "new").rename(shared / name)
        elif action == "until":
            until(name)
        elif action == "saved":
            until(f"{script['store']}/attempts/*/gen-*/checkpoints/{name}/checkpoint.json")
        elif action == "crash":
            end(os.getppid(), signal.SIGKILL)  # The process that reports how the step ended.
        elif action in ("SIGKILL", "SIGINT"):
            command = ("ps", "-o", "ppid=", "-p", str(os.getppid()))
            wrapper = int(subprocess.run(command, capture_output=True, check=True).stdout)
            end(wrapper, signal.Signals[action])
        else:
            raise ValueError("The loss is not a number")
    return found


def write(folder: Path, ranks: tuple[int, ...], text: str = "") -> None:
    folder.mkdir(exist_ok=True)
    processes = [
        subprocess.Popen(
            (sys.executable, "-S", "-c", RANK, str(folder / f"rank-{rank}"), text or folder.name)
        )
        for rank in ranks
    ]
    assert [process.wait() for process in processes] == [0] * len(ranks)


def until(pattern: str) -> None:
    while not glob.glob(pattern):
        time.sleep(0.02)


def end(pid: int, number: signal.Signals) -> None:
    os.kill(pid, number)
    time.sleep(60)
"""


class Training:
    """A run with one training step, on this machine or on the fake provider."""

    def __init__(self, project: Project, forge: Forge, *, remote: bool) -> None:
        self.project, self.forge, self.remote = project, forge, remote
        volume = project.provider.root / "volume"
        self.store = volume if remote else project.workspace / "artifacts"
        (project.root / "steps.py").write_text(_TRAINER)
        self.pipeline()

    def pipeline(self, *, replay_safe: bool = False, max_duration: int = 60) -> None:
        self.project.pipeline(
            fit={
                "operation": "train",
                "inputs": {"folder": str(self.project.shared)},
                "compute": {"max_duration": max_duration},
                "replay_safe": replay_safe,
            }
        )

    def script(self, *starts: list[str]) -> None:
        content = {"store": str(self.store), "starts": starts}
        (self.project.shared / "script.json").write_text(json.dumps(content))

    def run(self, *starts: list[str], code: int = 0) -> str:
        self.script(*starts)
        return self.forge.run(code=code, remote=self.remote)

    def start(self, *starts: list[str]) -> subprocess.Popen[str]:
        """Run in another process, so that the test can act while the step runs."""
        self.script(*starts)
        return self.project.start(*self.project.command("one", remote=self.remote))

    def found(self) -> list[str | None]:
        """Return the save that each start of the step resumed from."""
        found: list[str | None] = []
        while (path := self.project.shared / f"start-{len(found)}/found.json").exists():
            files = json.loads(path.read_text())
            assert files.keys() == ({"rank-0", "rank-1"} if files else set())
            # Every process has to get its part of the same save.
            assert len(set(files.values())) <= 1
            found.append(next(iter(files.values()), None))
        return found

    def folder(self, name: str) -> Path:
        (folder,) = self.store.glob(f"attempts/*/gen-*/checkpoints/{name}")
        return folder

    def path(self, name: str) -> str:
        return self.folder(name).relative_to(self.store).as_posix()

    def saved(self) -> list[str]:
        """Return the checkpoints that have a record."""
        return sorted(
            path.parent.name
            for path in self.store.glob("attempts/*/gen-*/checkpoints/*/checkpoint.json")
        )

    def damage(self, *names: str) -> None:
        for name in names:
            file = self.folder(name) / "files/rank-1"
            file.chmod(0o644)
            file.write_text("?" * file.stat().st_size)

    def resumed_from(self) -> str | None:
        receipt = self.project.result().receipt
        assert receipt is not None
        match receipt["resumed_from"]:
            case {"path": str(path)}:
                return path
            case _:
                return None

    def logs(self) -> str:
        """Return the logs of all starts."""
        paths = sorted(self.store.glob("attempts/*/gen-*/log.txt"))
        return "\n".join(path.read_text() for path in paths)

    def classes(self) -> list[str | None]:
        return [attempt.outcome_class for attempt in self.project.attempts()]


@pytest.fixture(params=["local", "mounted", "unmounted"])
def training(request: pytest.FixtureRequest, project: Project, forge: Forge) -> Training:
    project.provider.change(unmounted_files=request.param == "unmounted")
    return Training(project, forge, remote=request.param != "local")


@pytest.fixture(params=[False, True], ids=["mounted", "unmounted"])
def remote_training(request: pytest.FixtureRequest, project: Project, forge: Forge) -> Training:
    project.provider.change(unmounted_files=request.param)
    return Training(project, forge, remote=True)


FAIL, DONE = ["fail"], list[str]()


def saves(*names: str) -> list[str]:
    """Save checkpoints one after the other, and wait until Forge has each of them."""
    return [f"{action} {name}" for name in names for action in ("save", "saved")]


# G12. A checkpoint counts only with a verified completion manifest.


def test_g12_checkpoint_needs_completion_manifest(training: Training) -> None:
    """A crash before the manifest leaves no usable checkpoint."""
    training.pipeline(replay_safe=True)
    training.run(["rank-0 a", "crash"], DONE)
    assert training.found() == [None, None]
    assert training.project.causes() == [("first", "failed"), ("automatic", "succeeded")]
    assert training.classes()[0] == "infrastructure-failure"
    assert not list(training.store.glob("attempts/*/gen-*/checkpoints"))
    assert training.resumed_from() is None


def test_g12_checkpoint_needs_completion_manifest_from_forge(remote_training: Training) -> None:
    """A container that goes away between the files and the record leaves nothing usable."""
    training = remote_training
    training.pipeline(replay_safe=True)
    training.project.provider.change(hold_upload="checkpoint.json", restarts=1)
    held = training.project.provider.root / "held"
    training.run(["save a", f"until {held}", "SIGKILL"], DONE)
    assert training.found() == [None, None]
    files = [path.name for path in training.folder("a").rglob("*") if path.is_file()]
    assert sorted(files) == ["rank-0", "rank-1"]


def test_g12_checkpoint_needs_completion_manifest_of_one_save(training: Training) -> None:
    """Halves of the same save from two starts never form a checkpoint."""
    training.run(["rank-0 a", "fail"], ["rank-1 a", "fail"], DONE, code=1)
    training.forge.retry(code=1)
    training.forge.retry()
    assert training.found() == [None, None, None]


def test_g12_checkpoint_needs_completion_manifest_with_its_digests(
    remote_training: Training,
) -> None:
    """A trainer that writes the next save over a complete one leaves a mix of two saves."""
    training, provider = remote_training, remote_training.project.provider
    provider.change(hold_upload="/files/")
    held = provider.root / "held"
    actions = ["save a", f"until {held}", "rewrite a", "touch changed", "fail"]
    with training.start(actions, DONE) as process:
        until((training.project.shared / "changed").exists)
        provider.change(hold_upload=None)
        process.communicate(timeout=60)
    assert process.returncode == 1
    assert training.saved() == []
    assert "Forge did not save checkpoint a. rank-0 is not the file" in training.logs()
    training.forge.retry()
    assert training.found() == [None, None]


@pytest.mark.parametrize("damaged", [(), ("c",), ("b", "c"), ("a", "b", "c")])
def test_g12_checkpoint_needs_completion_manifest_at_a_retry(
    training: Training, damaged: tuple[str, ...]
) -> None:
    """``forge retry`` uses the newest checkpoint that verifies, or starts from the beginning."""
    training.run([*saves("a", "b", "c"), "fail"], DONE, code=1)
    assert training.classes() == ["code-failure"]
    training.damage(*damaged)
    training.forge.retry()
    newest = ("c", "b", "a", None)[len(damaged)]
    assert training.found() == [None, newest]
    assert training.resumed_from() == (None if newest is None else training.path(newest))
    log = training.logs()
    for name in damaged:
        problem = "The content of rank-1 is wrong"
        assert f"Forge skips checkpoint {training.path(name)}. {problem}" in log
    # The checkpoint is no part of the result key, so another run finds the result.
    keys = {
        json.loads(path.read_text())["body"]["result_key"]
        for path in training.store.glob("attempts/*/gen-*/*.json")
    }
    assert len(keys) == 1


@pytest.mark.parametrize("truncate", [None, "b/files/rank-1", "/files/rank-1"])
def test_g12_checkpoint_needs_completion_manifest_at_a_provider_restart(
    remote_training: Training, truncate: str | None
) -> None:
    """A new start of the same attempt checks the checkpoints of the start before it."""
    training = remote_training
    training.pipeline(replay_safe=True)
    training.project.provider.change(restarts=1, truncate=truncate)
    training.run([*saves("a", "bb"), "SIGKILL"], DONE)
    newest = {None: "bb", "b/files/rank-1": "a", "/files/rank-1": None}[truncate]
    assert training.found() == [None, newest]
    assert training.resumed_from() == (None if newest is None else training.path(newest))
    assert training.project.jobs() == 1


def test_g12_checkpoint_needs_completion_manifest_at_an_automatic_retry(
    training: Training,
) -> None:
    training.pipeline(replay_safe=True)
    training.run([*saves("a", "b"), "crash"], DONE)
    assert training.found() == [None, "b"]
    assert training.project.causes() == [("first", "failed"), ("automatic", "succeeded")]


def test_unmounted_worker_fetches_only_the_selected_checkpoint(
    project: Project, forge: Forge
) -> None:
    project.provider.change(unmounted_files=True)
    training = Training(project, forge, remote=True)
    training.run([*saves("a", "b"), "fail"], DONE, code=1)
    forge.retry()

    assert training.found() == [None, "b"]
    assert training.resumed_from() == training.path("b")
    first, second = (training.path(name) for name in ("a", "b"))
    roots = project.provider.root.glob("jobs/*/containers/*-mount")
    (resuming,) = (root for root in roots if (root / second / "checkpoint.json").is_file())
    assert (resuming / first / "checkpoint.json").is_file()
    assert not (resuming / first / "files").exists()
    assert sorted(path.name for path in (resuming / second / "files").iterdir()) == [
        "rank-0",
        "rank-1",
    ]


@pytest.mark.parametrize("wrong_size", [False, True])
def test_missing_checkpoint_file_preserves_the_file_diagnostic(
    remote_training: Training, wrong_size: bool
) -> None:
    training = remote_training
    training.run([*saves("a", "b"), "fail"], DONE, code=1)
    files = training.folder("b") / "files"
    (files / "rank-1").unlink()
    if wrong_size:
        (files / "rank-0").write_bytes(b"")
    training.forge.retry()

    assert training.found() == [None, "a"]
    problem = "rank-0 has the wrong size" if wrong_size else "rank-1 is missing"
    assert f"Forge skips checkpoint {training.path('b')}. {problem}" in training.logs()


def test_checkpoint_listing_retries_and_skips_a_record_missing_from_the_mount(
    project: Project, forge: Forge
) -> None:
    training = Training(project, forge, remote=True)
    training.run([*saves("a", "b"), "fail"], DONE, code=1)
    first_attempt = "/".join(training.path("b").split("/")[:2])
    project.provider.change(
        hidden_from_mount=f"{training.path('b')}/checkpoint.json",
        worker_list_failures={first_attempt: 1},
    )
    forge.retry()

    assert training.found() == [None, "a"]
    assert f"Forge skips checkpoint {training.path('b')}" not in training.logs()


def test_checkpoint_fetch_stops_at_the_attempt_limit(remote_training: Training) -> None:
    training = remote_training
    training.run([*saves("a"), "fail"], DONE, code=1)
    provider = training.project.provider
    provider.change(hold_fetch=f"{training.path('a')}/files/")
    with training.project.start(
        "retry", "one", "fit", "--workspace", str(training.project.workspace), "--allow-modal"
    ) as process:
        until(lambda: (provider.root / "fetch-held").is_file())
        provider.change(clock_offset=61)
        out, err = process.communicate(timeout=30)
    assert process.returncode == 1, (out, err)
    assert training.classes() == ["code-failure", "timed-out"]
    assert training.found() == [None]


def test_g12_checkpoint_needs_completion_manifest_from_any_attempt(training: Training) -> None:
    """The third attempt uses the checkpoint of the first, as the second left no good one."""
    training.run([*saves("a"), "fail"], [*saves("b"), "rank-0 c", "fail"], DONE, code=1)
    training.forge.retry(code=1)
    training.damage("b")
    training.forge.retry()
    assert training.found() == [None, "a", "a"]
    assert training.resumed_from() == training.path("a")


def test_g12_checkpoint_needs_completion_manifest_that_forge_can_read(training: Training) -> None:
    """The log says why Forge skips a checkpoint with a damaged record."""
    training.run([*saves("a", "b"), "fail"], DONE, code=1)
    record = training.folder("b") / "checkpoint.json"
    record.unlink()
    record.write_text("{")
    training.forge.retry()
    assert training.found() == [None, "a"]
    assert f"Forge skips checkpoint {training.path('b')}. " in training.logs()


@pytest.mark.parametrize("problem", ["damaged", "broken record"])
def test_g12_checkpoint_needs_completion_manifest_when_chosen(
    training: Training, problem: str
) -> None:
    """A checkpoint that the user chose and that fails its check stops the step."""
    training.pipeline(replay_safe=True)
    training.run([*saves("a", "b"), "fail"], DONE, code=1)
    path = training.path("a")
    if problem == "damaged":
        training.damage("a")
    else:
        record = training.folder("a") / "checkpoint.json"
        record.unlink()
        record.write_text("{")
    output = training.forge.retry("--checkpoint", path, code=1)
    reason = {
        "damaged": "The content of rank-1 is wrong",
        "broken record": "There is no complete checkpoint in that folder",
    }[problem]
    assert f"The step cannot resume from {path}. {reason}" in output
    # No step code ran, and Forge did not start the step again by itself.
    assert training.found() == [None]
    assert training.classes() == ["code-failure", "code-failure"]
    training.forge.retry()
    assert training.found() == [None, "b"]


@pytest.mark.parametrize("problem", ["missing", "no record"])
def test_chosen_checkpoint_that_is_not_there_starts_nothing(
    training: Training, problem: str
) -> None:
    training.run([*saves("a"), "fail"], DONE, code=1)
    path = training.path("a")
    if problem == "missing":
        path = f"{path}x"
    else:
        (training.folder("a") / "checkpoint.json").unlink()
    output = training.forge.retry("--checkpoint", path, code=1)
    assert f"There is no complete checkpoint in {path}" in output
    assert len(training.project.attempts()) == 1


def test_chosen_checkpoint_replaces_a_newer_one(training: Training) -> None:
    training.run([*saves("a", "b"), "fail"], DONE, code=1)
    training.forge.retry("--checkpoint", training.path("a"))
    assert training.found() == [None, "a"]
    assert training.resumed_from() == training.path("a")
    request = training.project.attempts()[1].request
    assert request is not None
    match request["resume_checkpoint"]:
        case {"path": path}:
            assert path == training.path("a")
        case _:
            pytest.fail("The request names no checkpoint")
    shown = training.forge("show", "one", "--workspace", str(training.project.workspace))
    place = " in fake-volume (" if training.remote else "\n"
    assert f"    resumed from  {training.path('a')}{place}" in shown


def test_step_goes_on_from_its_own_checkpoint_after_a_chosen_one(training: Training) -> None:
    """The chosen checkpoint counts until the step has saved a later one."""
    training.pipeline(replay_safe=True)
    first, second = [*saves("a", "b"), "fail"], [*saves("c"), "crash"]
    training.run(first, ["crash"], second, DONE, code=1)
    training.forge.retry("--checkpoint", training.path("a"))
    assert training.found() == [None, "a", "a", "c"]


_TORCHRUN = """
import os
import signal
import subprocess
import sys
from pathlib import Path


def train(folder: str) -> dict[str, str]:
    command = (
        *(sys.executable, "-m", "torch.distributed.run", "--nproc-per-node", "2"),
        *("--master-addr", os.environ["FORGE_MAIN_ADDR"]),
        *("--master-port", os.environ["FORGE_MAIN_PORT"]),
        *(__file__, folder),
    )
    subprocess.run(command, check=True)
    return {path.name: path.read_text() for path in sorted(Path(folder).glob("rank-*"))}


def train_rank(folder: Path) -> None:
    import torch
    import torch.distributed as dist

    from mivern_forge import complete_checkpoint

    dist.init_process_group("gloo")
    rank = dist.get_rank()
    torch.manual_seed(0)
    model = torch.nn.parallel.DistributedDataParallel(torch.nn.Linear(1, 1))
    optimizer = torch.optim.SGD(model.parameters(), lr=0.1, momentum=0.9)
    start = 0
    if resume := os.environ.get("FORGE_RESUME_DIR"):
        state = torch.load(Path(resume, f"rank-{rank}.pt"))
        model.load_state_dict(state["model"])
        optimizer.load_state_dict(state["optimizer"])
        start = state["step"]
    for step in range(start + 1, 11):
        if step == 7 and rank == 1 and (folder / "kill").exists():
            (folder / "kill").unlink()
            os.kill(os.getpid(), signal.SIGKILL)
        optimizer.zero_grad()
        x = torch.tensor([[float(rank + step)]])
        ((model(x) - 2 * x) ** 2).mean().mul(0.01).backward()
        optimizer.step()
        if step % 3 == 0:
            save = Path(os.environ["FORGE_CHECKPOINT_DIR"], f"step-{step}")
            save.mkdir(exist_ok=True)
            state = {"model": model.state_dict(), "optimizer": optimizer.state_dict(), "step": step}
            torch.save(state, save / f"rank-{rank}.pt")
            dist.barrier()
            if rank == 0:
                complete_checkpoint(save)
            # Rank 1 kills itself at step 7, so it waits until this checkpoint is complete.
            dist.barrier()
    (folder / f"rank-{rank}").write_text(f"{start} {model.module.weight.item()}")
    dist.barrier()
    # Now and then PyTorch aborts a process that shuts down normally, and torchrun reports that.
    os._exit(0)


if __name__ == "__main__":
    train_rank(Path(sys.argv[1]))
"""


def test_g12_checkpoint_needs_completion_manifest_with_torchrun(
    project: Project, forge: Forge
) -> None:
    """A killed job with two processes ends with the weight of a job that nobody killed."""
    pytest.importorskip("torch")
    training = Training(project, forge, remote=False)
    (project.root / "steps.py").write_text(_TORCHRUN)

    def ranks() -> list[list[str]]:
        return [(project.shared / f"rank-{rank}").read_text().split() for rank in (0, 1)]

    forge.run(remote=False, run_id="whole")
    whole = ranks()
    assert whole[0] == whole[1] and whole[0][0] == "0"
    (project.shared / "kill").touch()
    forge.run(remote=False, code=1)
    forge.retry()
    assert ranks() == [["6", whole[0][1]]] * 2
    assert (training.resumed_from() or "").endswith("/checkpoints/step-6")


# When the wrapper saves.


def test_only_the_newest_waiting_checkpoint_is_saved(remote_training: Training) -> None:
    training, provider = remote_training, remote_training.project.provider
    provider.change(hold_upload="a/files/")
    actions = ["save a", f"until {provider.root / 'held'}", "save b", "save c", "touch ready"]
    with training.start([*actions, "saved c"]) as process:
        until((training.project.shared / "ready").exists)
        provider.change(hold_upload=None)
        _, err = process.communicate(timeout=60)
    assert process.returncode == 0, err
    assert training.saved() == ["a", "c"]


def test_trainer_deletes_a_checkpoint_during_its_upload(remote_training: Training) -> None:
    training, provider = remote_training, remote_training.project.provider
    provider.change(hold_upload="a/files/")
    actions = ["save a", f"until {provider.root / 'held'}", "delete a", "touch ready"]
    with training.start([*actions, *saves("b")]) as process:
        until((training.project.shared / "ready").exists)
        provider.change(hold_upload=None)
        _, err = process.communicate(timeout=60)
    assert process.returncode == 0, err
    assert training.saved() == ["a", "b"]
    assert "did not save" not in training.logs()


def test_killed_wrapper_leaves_no_copy_of_a_checkpoint(project: Project, forge: Forge) -> None:
    training = Training(project, forge, remote=False)
    # The folder that a save in progress has next to the folder of the trainer.
    training.run(["save ../.saving-a", "SIGKILL"], code=1)
    (work,) = (project.workspace / "work").iterdir()
    assert (work / "checkpoints").is_dir()
    assert not list(work.glob(".saving-*"))


def test_success_does_not_wait_for_an_upload(remote_training: Training) -> None:
    training, provider = remote_training, remote_training.project.provider
    provider.change(hold_upload="/checkpoints/")
    training.run(["save a", f"until {provider.root / 'held'}"])
    # The upload still waits, and the result is there.
    assert training.saved() == []
    assert training.project.status() == "succeeded"


@pytest.mark.parametrize("ending", ["fail", "time limit"])
def test_ended_step_keeps_its_newest_checkpoint(training: Training, ending: str) -> None:
    # The wrapper looks for a checkpoint only now and then, so this one can still be unsaved.
    last = "fail"
    if ending == "time limit":
        training.pipeline(max_duration=36 if training.remote else 6)
        last = "until never"
    training.run([*saves("a"), "save b", last], DONE, code=1)
    assert training.classes() == ["code-failure" if ending == "fail" else "timed-out"]
    assert training.saved() == ["a", "b"]
    training.forge.retry()
    assert training.found() == [None, "b"]


def test_last_save_leaves_time_for_the_outcome(remote_training: Training) -> None:
    training, provider = remote_training, remote_training.project.provider
    training.pipeline(max_duration=36)
    provider.change(hold_upload="/checkpoints/")
    training.run(["save a", f"until {provider.root / 'held'}", "until never"], code=1)
    assert training.classes() == ["timed-out"]
    assert "There was no time left to save the newest checkpoint" in training.logs()


def test_interrupt_during_the_last_save_keeps_the_outcome(remote_training: Training) -> None:
    training, provider = remote_training, remote_training.project.provider
    provider.change(hold_upload="/checkpoints/")
    with training.start(
        ["save a", f"until {provider.root / 'held'}", "pid trainer", "fail"]
    ) as run:
        pid = training.project.shared / "trainer"
        until(pid.exists)
        until(lambda: not _runs(int(pid.read_text())))
        time.sleep(0.5)  # The wrapper starts to wait for the save.
        provider.signal(training.project.call(), signal.SIGINT)
        run.communicate(timeout=60)
    assert training.classes() == ["code-failure"]


def _runs(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def test_last_save_has_a_limit_of_its_own() -> None:
    """A step that fails early must not hold its GPU for the rest of its time limit."""
    now = datetime.now(UTC)
    start = object.__new__(_Start)
    start.clock = lambda: now
    start.task = cast(Any, SimpleNamespace(limits=SimpleNamespace(finish_margin=60)))
    start.stop_time = now + timedelta(hours=9)
    assert 590 < start._last_save_time()() <= 600
    start.stop_time = now + timedelta(seconds=100)
    assert start._last_save_time()() == pytest.approx(130)


def test_g9_interrupted_worker_saves_its_newest_checkpoint(remote_training: Training) -> None:
    """A step that is not replay-safe stops there, and an approved attempt goes on."""
    training = remote_training
    training.project.provider.change(restarts=1)
    training.run([*saves("a"), "save b", "SIGINT"], DONE, code=1)
    assert training.found() == [None]
    assert training.saved() == ["a", "b"]
    assert training.classes() == ["replay-refused"]
    training.forge.retry()
    assert training.found() == [None, "b"]


def test_g9_overlapping_starts_keep_their_checkpoints_apart(remote_training: Training) -> None:
    training, provider = remote_training, remote_training.project.provider
    training.pipeline(replay_safe=True)
    shared = training.project.shared
    first = [*saves("a"), "touch first", f"until {shared / 'second'}", "save b", "fail"]
    second = ["save b", f"until {shared / 'end'}", "fail"]
    with training.start(first, second, DONE) as process:
        until((shared / "first").exists)
        provider.start_again(training.project.call())
        pattern = "attempts/*/gen-*/checkpoints/b/checkpoint.json"
        until(lambda: len(list(training.store.glob(pattern))) == 1)
        (shared / "second").touch()
        until(lambda: len(list(training.store.glob(pattern))) == 2)
        (shared / "end").touch()
        process.communicate(timeout=60)
    assert training.found() == [None, "a"]
    assert training.saved() == ["a", "b", "b"]
    training.forge.retry()
    assert training.found() == [None, "a", "b"]


@pytest.mark.parametrize("saved", ["all", "half"])
def test_lost_answer_to_an_upload_keeps_the_checkpoint(
    remote_training: Training, saved: str
) -> None:
    training = remote_training
    training.project.provider.change(lose_upload_answer=saved)
    training.run([*saves("a"), "fail"], DONE, code=1)
    training.project.provider.change(lose_upload_answer=None)
    training.forge.retry()
    assert training.found() == [None, "a"]


# Where Forge looks.


def test_variable_of_the_caller_names_no_checkpoint(
    training: Training, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FORGE_RESUME_DIR", str(training.project.shared))
    training.project.provider.change(environment={"FORGE_RESUME_DIR": str(training.project.shared)})
    training.run(DONE)
    assert training.found() == [None]


def test_step_in_another_location_starts_without_a_checkpoint(remote_training: Training) -> None:
    training = remote_training
    training.run([*saves("a"), "fail"], ["fail"], DONE, code=1)
    first = training.path("a")
    training.project.volume("other")
    training.project.profile(volume="other")
    profile = ("--profile", str(training.project.root / "profile.yaml"))
    output = training.forge.retry(*profile, code=1)
    message = "Step fit starts without a checkpoint. Its earlier attempts used fake-volume ("
    # Forge says so before it submits the job.
    assert output.index(message) < output.index("fit  sent      on fake")
    assert any(message in detail for detail in training.project.events("warning"))
    training.project.profile(volume="data")
    output = training.forge.retry(*profile)
    assert "without a checkpoint" not in output
    assert training.found() == [None, None, "a"]
    assert training.resumed_from() == first


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ({"result_key": "0" * 64}, "It belongs to a step with other code, inputs or settings"),
        ({"run_id": "two"}, "It belongs to step fit of run two"),
        ({"step": "eval"}, "It belongs to step eval of run one"),
    ],
)
def test_checkpoint_of_another_step_cannot_be_chosen(
    training: Training, change: dict[str, str], reason: str
) -> None:
    training.run([*saves("a"), "fail"], DONE, code=1)
    record = training.folder("a") / "checkpoint.json"
    saved = read_record(record, SavedCheckpoint).record
    assert saved is not None
    record.unlink()
    write_atomic(record, encode_record(saved.model_copy(update=change)))
    output = training.forge.retry("--checkpoint", training.path("a"), code=1)
    assert reason in output
    training.forge.retry()
    assert training.found() == [None, None]


@pytest.mark.parametrize(
    "path", ["", "a", "/attempts/a/gen-b/checkpoints/c", "../x", "attempts/../gen-b/checkpoints/c"]
)
def test_path_that_names_no_checkpoint_starts_nothing(training: Training, path: str) -> None:
    training.run(["fail"], code=1)
    output = training.forge.retry("--checkpoint", path, code=1)
    assert "is not the folder of a checkpoint" in output
    assert len(training.project.attempts()) == 1


def test_checkpoint_needs_a_step_with_a_compute_request(project: Project, forge: Forge) -> None:
    project.pipeline(fit={"operation": "fail"})
    forge.run(remote=False, code=1)
    path = "attempts/a/gen-b/checkpoints/c"
    assert "has no compute request" in forge.retry("--checkpoint", path, code=1)
    assert len(project.attempts()) == 1


def test_python_retry_takes_a_checkpoint(project: Project, forge: Forge) -> None:
    training = Training(project, forge, remote=False)
    training.run([*saves("a", "b"), "fail"], DONE, code=1)
    pipeline = load_pipeline(project.root / "x.yaml")
    path = training.path("a")
    result = pipeline.retry("fit", project.workspace, run_id="one", checkpoint=path)
    assert result.status == "succeeded"
    assert training.found() == [None, "a"]
    assert Workspace(project.workspace).run("one").status == "succeeded"


# One checkpoint, without a run.


def _checkpoint(folder: Path, **files: str) -> Path:
    folder.mkdir(parents=True)
    for name, content in files.items():
        (folder / name).write_text(content)
    return folder


def test_complete_checkpoint_describes_every_file(tmp_path: Path) -> None:
    folder = _checkpoint(tmp_path / "a", model="12", state="")
    (folder / "ranks").mkdir()
    (folder / "ranks/0").write_text("x")
    mivern_forge.complete_checkpoint(str(folder))
    manifest = json.loads((folder / "checkpoint.json").read_text())
    assert manifest.keys() == {"api_version", "files"}
    assert manifest["api_version"] == "mivern.checkpoint/v1"
    assert [(file["path"], file["size_bytes"]) for file in manifest["files"]] == [
        ("model", 2),
        ("ranks/0", 1),
        ("state", 0),
    ]
    assert manifest["files"][0]["sha256"] == (
        "6b51d431df5d7f141cbececcf79edf3dd861c3b4069f0b11661a3eefacbba918"
    )
    assert sorted(path.name for path in folder.iterdir()) == [
        "checkpoint.json",
        "model",
        "ranks",
        "state",
    ]
    with pytest.raises(FileExistsError, match="complete already"):
        complete_checkpoint(folder)


def test_complete_checkpoint_refuses_what_forge_cannot_save(tmp_path: Path) -> None:
    empty = _checkpoint(tmp_path / "empty")
    with pytest.raises(ValueError, match="has no files"):
        complete_checkpoint(empty)
    linked = _checkpoint(tmp_path / "linked", model="1")
    (linked / "best").symlink_to("model")
    with pytest.raises(ValueError, match="is not a regular file"):
        complete_checkpoint(linked)
    assert not list(tmp_path.glob("*/checkpoint.json"))
    with pytest.raises(FileNotFoundError):
        complete_checkpoint(tmp_path / "missing")


ATTEMPT = AttemptIdentity(
    run_id="one", step="fit", result_key="a" * 64, execution_key="key", generation="first"
)


class Saves:
    """A saver of one attempt, with the folder of its trainer and the store."""

    def __init__(self, root: Path) -> None:
        self.trainer, self.store = root / "trainer", root / "store"
        self.trainer.mkdir()
        self.notes: list[str] = []
        self.target: checkpoints.SaveTarget = StoreFiles(self.store)

    def complete(self, name: str, **files: str) -> Path:
        folder = _checkpoint(self.trainer / name, **(files or {"model": name}))
        complete_checkpoint(folder)
        return folder

    def manifest(self, name: str, content: object) -> None:
        folder = _checkpoint(self.trainer / name, model="1")
        text = content if isinstance(content, str) else json.dumps(content)
        (folder / "checkpoint.json").write_text(text)

    def saver(self) -> CheckpointSaver:
        return CheckpointSaver(
            self.trainer,
            self.target,
            ATTEMPT,
            clock=lambda: datetime.now(UTC),
            note=self.notes.append,
            discard=StoreFiles(self.store).discard,
        )

    def run(self) -> None:
        """Save what is there now."""
        saver = self.saver()
        saver.start()
        saver.finish(lambda: 30)

    def saved(self) -> list[str]:
        folder = self.store / ATTEMPT.directory / "checkpoints"
        return sorted(path.parent.name for path in folder.glob("*/checkpoint.json"))


@pytest.fixture
def saves_of(tmp_path: Path) -> Saves:
    return Saves(tmp_path)


ONE = {"path": "model", "size_bytes": 1, "sha256": "a" * 64}


def _document(*files: Mapping[str, object]) -> dict[str, object]:
    return {"api_version": "mivern.checkpoint/v1", "files": files}


@pytest.mark.parametrize(
    ("manifest", "problem"),
    [
        ("{", "is not valid"),
        (_document(), "is not valid"),
        ({**_document(ONE), "api_version": "mivern.checkpoint/v2"}, "is not valid"),
        ({"files": [ONE]}, "is not valid"),
        (_document(ONE, ONE), "is not valid"),
        (_document({**ONE, "path": "../outside"}), "is not valid"),
        (_document({**ONE, "path": "/etc/hosts"}), "is not valid"),
        (_document({**ONE, "path": "link"}), "link is not a regular file"),
        (_document({**ONE, "path": "folder/secret"}), "folder/secret is not a regular file"),
        (_document({**ONE, "path": "absent"}), "absent is not a regular file"),
        (_document({**ONE, "size_bytes": 2}), "model has 1 bytes, not 2"),
        (_document(ONE), "model is not the file that its checkpoint.json describes"),
    ],
)
def test_manifest_that_does_not_fit_its_files(
    saves_of: Saves, tmp_path: Path, manifest: object, problem: str
) -> None:
    (tmp_path / "secret").write_text("1")
    saves_of.manifest("bad", manifest)
    (saves_of.trainer / "bad/link").symlink_to(tmp_path / "secret")
    (saves_of.trainer / "bad/folder").symlink_to(tmp_path, target_is_directory=True)
    saves_of.run()
    assert saves_of.saved() == []
    (note,) = saves_of.notes
    assert note.startswith("Forge did not save checkpoint bad.") and problem in note
    # A store on this machine keeps nothing of a checkpoint without a record.
    assert not [path for path in saves_of.store.rglob("*") if path.is_file()]


@pytest.mark.parametrize(
    ("links", "deletes", "saved"), [(True, True, ["a"]), (False, True, []), (False, False, ["a"])]
)
def test_trainer_deletes_a_checkpoint_before_its_copy(
    saves_of: Saves, monkeypatch: pytest.MonkeyPatch, links: bool, deletes: bool, saved: list[str]
) -> None:
    folder, store, link = saves_of.complete("a"), StoreFiles(saves_of.store), os.link

    class Late:
        def upload(self, files: Mapping[str, Content], check: Callable[[], None]) -> None:
            if deletes:
                shutil.rmtree(folder, ignore_errors=True)
            store.upload(files, check)

        def list(self, path: str) -> dict[str, int]:
            return store.list(path)

    def refuse(source: Path, target: Path) -> None:
        if source.is_relative_to(saves_of.trainer):
            raise OSError(errno.ENOTSUP, "This file system has no hard links")
        link(source, target)

    if not links:
        monkeypatch.setattr(os, "link", refuse)
    saves_of.target = Late()
    saves_of.run()
    assert saves_of.saved() == saved
    # What kept the files is gone, so they take no more space.
    assert {path.name for path in saves_of.store.parent.iterdir()} == {"trainer", "store"}


def test_save_without_a_place_for_the_links(
    saves_of: Saves, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(**_: object) -> None:
        raise OSError(errno.EACCES, "Permission denied")

    monkeypatch.setattr(checkpoints, "TemporaryDirectory", refuse)
    saves_of.complete("a")
    saves_of.run()
    assert saves_of.saved() == ["a"]


def test_saved_checkpoint_has_the_identity_of_its_attempt(saves_of: Saves) -> None:
    saves_of.complete("a", model="1", state="22")
    before = datetime.now(UTC)
    saves_of.run()
    folder = saves_of.store / ATTEMPT.directory / "checkpoints/a"
    record = read_record(folder / "checkpoint.json", SavedCheckpoint).record
    assert record is not None
    assert AttemptIdentity(**record.model_dump(include=set(AttemptIdentity.model_fields))) == (
        ATTEMPT
    )
    assert record.checkpoint_id == "a"
    assert before <= record.saved_at <= before + timedelta(seconds=30)
    assert [file.path for file in record.files] == ["model", "state"]
    assert (folder / "files/state").read_text() == "22"
    # The trainer keeps its own files, which it can delete at any time.
    assert (saves_of.trainer / "a/model").exists()


def test_names_that_are_no_checkpoint(saves_of: Saves) -> None:
    folder = saves_of.complete("a")
    os.utime(folder / "checkpoint.json", (1, 1))
    (saves_of.trainer / "latest").symlink_to(folder, target_is_directory=True)
    folder.rename(saves_of.trainer / ".hidden")
    (saves_of.trainer / "loose").touch()
    saves_of.run()
    assert (saves_of.saved(), saves_of.notes) == ([], [])
    saves_of.complete("epoch 1")
    saves_of.run()
    assert saves_of.saved() == []
    assert "Name its folder with letters" in saves_of.notes[0]


def test_name_that_the_trainer_uses_again(saves_of: Saves) -> None:
    folder = saves_of.complete("last", model="1")
    saver = saves_of.saver()
    saver.start()
    until(lambda: saves_of.saved() == ["last"])
    (folder / "checkpoint.json").unlink()
    (folder / "model").write_text("2")
    complete_checkpoint(folder)
    saver.finish(lambda: 30)
    assert "An earlier save has the same name" in saves_of.notes[-1]
    saved = saves_of.store / ATTEMPT.directory / "checkpoints/last/files/model"
    assert saved.read_text() == "1"


class Unreliable:
    """A location that gives an error a few times."""

    def __init__(self, target: checkpoints.SaveTarget, error: Exception, times: int) -> None:
        self._target, self._error, self.times = target, error, times

    def upload(self, files: Mapping[str, Content], check: Callable[[], None]) -> None:
        self._fail()
        self._target.upload(files, check)

    def list(self, path: str) -> dict[str, int]:
        self._fail()
        return self._target.list(path)

    def _fail(self) -> None:
        if self.times:
            self.times -= 1
            raise self._error


@pytest.mark.parametrize("error", [ProviderUnavailable("no answer"), RuntimeError("a new error")])
def test_save_that_fails_is_tried_again(
    saves_of: Saves, monkeypatch: pytest.MonkeyPatch, error: Exception
) -> None:
    monkeypatch.setattr(checkpoints, "_SAVE_WAITS", (0, 0))
    monkeypatch.setattr(checkpoints, "_RETRY_SECONDS", 0.01)
    saves_of.target = Unreliable(saves_of.target, error, 5)
    saves_of.complete("a")
    saver = saves_of.saver()
    saver.start()
    until(lambda: saves_of.saved() == ["a"])
    saver.finish(lambda: 30)
    assert saves_of.notes[0].startswith("Forge could not save checkpoint a yet.")
    assert saves_of.notes[-1] == f"Saved checkpoint {ATTEMPT.directory}/checkpoints/a"


def test_record_that_fails_is_sent_again_without_the_files(
    saves_of: Saves, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(checkpoints, "_SAVE_WAITS", (0,))
    monkeypatch.setattr(checkpoints, "_RETRY_SECONDS", 0.01)
    sent: list[str] = []

    class NoRecord(StoreFiles):
        def upload(self, files: Mapping[str, Content], check: Callable[[], None]) -> None:
            names = [path.rpartition("/")[2] for path in files]
            sent.extend(names)
            if sent.count("checkpoint.json") in (1, 2) and names == ["checkpoint.json"]:
                raise ProviderUnavailable("no answer")
            super().upload(files, check)

    saves_of.target = NoRecord(saves_of.store)
    saves_of.complete("a")
    saver = saves_of.saver()
    saver.start()
    until(lambda: saves_of.saved() == ["a"])
    saver.finish(lambda: 30)
    assert sent == ["model", *["checkpoint.json"] * 3]


def test_full_disk_leaves_no_part_of_a_checkpoint(saves_of: Saves) -> None:
    class Full(StoreFiles):
        def upload(self, files: Mapping[str, Content], check: Callable[[], None]) -> None:
            def full() -> None:
                # The first file is complete, and the second has an empty copy.
                if len([path for path in saves_of.store.rglob("*") if path.is_file()]) == 2:
                    raise OSError(28, "No space left on device")

            super().upload(files, full)

    saves_of.target = Full(saves_of.store)
    saves_of.complete("a", model="1", state="2")
    saves_of.run()
    assert "No space left on device" in saves_of.notes[0]
    assert not [path for path in saves_of.store.rglob("*") if path.is_file()]


@pytest.mark.parametrize("end", ["stop", "no time left"])
def test_save_that_ends_early_leaves_no_files(
    saves_of: Saves, monkeypatch: pytest.MonkeyPatch, end: str
) -> None:
    saves_of.complete("a")
    checking = Event()

    def digest(path: Path, check: Callable[[], None]) -> tuple[str, int]:
        checking.set()
        while True:
            check()
            time.sleep(0.01)

    monkeypatch.setattr(checkpoints, "file_digest", digest)
    saver = saves_of.saver()
    saver.start()
    assert checking.wait(30)
    if end == "stop":
        saver.pause()
        saver.stop()
    else:
        saver.finish(lambda: 0)
    assert not [path for path in saves_of.store.rglob("*") if path.is_file()]


def test_stop_keeps_a_saved_checkpoint(saves_of: Saves) -> None:
    saves_of.complete("a")
    saver = saves_of.saver()
    saver.start()
    until(lambda: bool(saves_of.notes))
    saver.stop()
    assert saves_of.saved() == ["a"]
    assert (saves_of.store / ATTEMPT.directory / "checkpoints/a/files/model").exists()


def test_failed_upload_makes_way_for_a_newer_checkpoint(saves_of: Saves) -> None:
    tries: list[str] = []

    class Stuck(StoreFiles):
        def upload(self, files: Mapping[str, Content], check: Callable[[], None]) -> None:
            tries.append(next(iter(files)).split("/checkpoints/")[1])
            if tries[-1].startswith("a/"):
                saves_of.complete("b")
                raise ProviderUnavailable("The upload took too long")
            super().upload(files, check)

    saves_of.target = Stuck(saves_of.store)
    saves_of.complete("a")
    saves_of.run()
    assert tries == ["a/files/model", "b/files/model", "b/checkpoint.json"]
    assert saves_of.saved() == ["b"]


def test_end_of_the_step_ends_a_copy_on_this_machine(saves_of: Saves) -> None:
    copying, go = Event(), Event()

    class Slow(StoreFiles):
        def upload(self, files: Mapping[str, Content], check: Callable[[], None]) -> None:
            def wait() -> None:
                copying.set()
                go.wait(30)
                check()

            super().upload(files, wait)

    saves_of.target = Slow(saves_of.store)
    saves_of.complete("a")
    saver = saves_of.saver()
    saver.start()
    assert copying.wait(30)
    saver.pause()
    go.set()
    until(lambda: not [path for path in saves_of.store.rglob("*") if path.is_file()])
    assert saves_of.notes == []
    # A step whose outputs are wrong has failed after all, and keeps its checkpoint.
    saver.finish(lambda: 30)
    assert saves_of.saved() == ["a"]


@pytest.mark.parametrize("earlier", [0, 5])
def test_change_of_the_clock_hides_no_checkpoint(saves_of: Saves, earlier: int) -> None:
    """The time of a file can go back, for example after the machine corrects its clock."""

    def complete(name: str, time_ns: int) -> None:
        folder = saves_of.complete(f".{name}")
        os.utime(folder / "checkpoint.json", ns=(time_ns, time_ns))
        folder.rename(saves_of.trainer / name)

    complete("b", 10)
    saver = saves_of.saver()
    saver.start()
    until(lambda: saves_of.saved() == ["b"])
    complete("a", 10 - earlier)
    saver.finish(lambda: 30)
    assert saves_of.saved() == ["a", "b"]


def test_bad_newest_checkpoint_hides_no_good_one(saves_of: Saves) -> None:
    for name in ("a", "b"):
        folder = saves_of.complete(name)
        os.utime(folder / "checkpoint.json", ns=(ord(name), ord(name)))
    saves_of.manifest("c", "{")
    saves_of.run()
    assert saves_of.saved() == ["b"]
    assert saves_of.notes[0].startswith("Forge did not save checkpoint c.")


def test_corrected_manifest_can_still_be_saved(saves_of: Saves) -> None:
    saves_of.manifest("a", "{")
    # Some kernels give two files written within a few milliseconds the same time.
    os.utime(saves_of.trainer / "a/checkpoint.json", ns=(0, 0))
    saver = saves_of.saver()
    saver.start()
    until(lambda: bool(saves_of.notes))
    (saves_of.trainer / "a/checkpoint.json").unlink()
    complete_checkpoint(saves_of.trainer / "a")
    saver.finish(lambda: 30)
    assert saves_of.saved() == ["a"]
