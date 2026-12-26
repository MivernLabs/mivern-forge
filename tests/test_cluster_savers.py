"""The savers of the nodes of one step, in threads of this process and with a folder as storage."""

from __future__ import annotations

import errno
import os
import shutil
import time
from collections.abc import Callable, Iterator, Mapping
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from typing import Any

import pytest
from test_remote_worker import until

from mivern_forge import complete_checkpoint
from mivern_forge.compute import checkpoints
from mivern_forge.compute.checkpoints import CheckpointSaver, MainSaver, NodeSaver, StoreFiles
from mivern_forge.compute.cluster import ClusterRecords
from mivern_forge.compute.records import (
    AttemptIdentity,
    CheckpointManifest,
    CheckpointPart,
    CheckpointSave,
    SavedCheckpoint,
    Topology,
    decode_record,
    encode_record,
    read_record,
)
from mivern_forge.compute.remote import Content, ProviderRefused, ProviderUnavailable
from mivern_forge.pipeline.artifacts import file_digest

ATTEMPT = AttemptIdentity(
    run_id="one", step="fit", result_key="a" * 64, execution_key="key", generation="first"
)


class Storage(StoreFiles):
    """The storage as one node sees it."""

    def __init__(self, root: Path) -> None:
        super().__init__(root)
        self.folder = root / ATTEMPT.directory
        # Uploads wait while one of their paths has this text.
        self.held: str | None = None
        # The storage gives this error to every upload of such a path.
        self.broken: tuple[str, Exception] | None = None
        self.silent = False
        # A listing leaves out the paths that have this text.
        self.hidden: str | None = None
        self.lists = 0

    def upload(self, files: Mapping[str, Content], check: Callable[[], None]) -> None:
        while self.held is not None and any(self.held in path for path in files):
            check()
            time.sleep(0.005)
        if self.broken is not None and any(self.broken[0] in path for path in files):
            raise self.broken[1]
        self.put(files, check)

    def put(self, files: Mapping[str, Content], check: Callable[[], None]) -> None:
        """Save files. They are written elsewhere, so that no other node sees half a file."""
        with TemporaryDirectory(dir=self._root.parent) as staging:
            StoreFiles(Path(staging)).upload(files, check)
            for path in files:
                (self._root / path).parent.mkdir(parents=True, exist_ok=True)
                os.link(Path(staging, path), self._root / path)

    def list(self, path: str) -> dict[str, int]:
        self.lists += 1
        if self.silent:
            raise ProviderUnavailable("no answer")
        return {
            name: size
            for name, size in super().list(path).items()
            if self.hidden is None or self.hidden not in name
        }

    def read(self, path: str) -> bytes | None:
        file = self._root / path
        return file.read_bytes() if file.is_file() else None


class Nodes:
    """One saver per node. ``until`` hands the requests on, which is what the wrapper does."""

    def __init__(self, root: Path, count: int = 2) -> None:
        self.root, self.count = root, count
        self.storage = [Storage(root / "store") for _ in range(count)]
        self.notes: list[list[str]] = [[] for _ in range(count)]
        for rank in range(count):
            self.trainer(rank).mkdir(parents=True)
        topology = Topology(
            rank=0,
            addresses=tuple("abc"[:count]),
            cluster_id="c",
            container_ids=tuple("xyz"[:count]),
        )
        self.records = ClusterRecords(self.storage[0], ATTEMPT, topology)
        self.main = MainSaver(
            self.trainer(0),
            self.storage[0],
            ATTEMPT,
            clock=lambda: datetime.now(UTC),
            note=self.notes[0].append,
            records=self.records,
            look_seconds=0.02,
        )
        self.others = [
            NodeSaver(
                self.trainer(rank),
                self.storage[rank],
                ATTEMPT,
                clock=lambda: datetime.now(UTC),
                note=self.notes[rank].append,
                rank=rank,
            )
            for rank in range(1, count)
        ]
        self.next = 1

    @property
    def savers(self) -> list[CheckpointSaver]:
        return [self.main, *self.others]

    def trainer(self, rank: int) -> Path:
        return self.root / f"node-{rank}/trainer"

    def write(self, rank: int, name: str, **files: str) -> Path:
        folder = self.trainer(rank) / name
        folder.mkdir()
        for file, text in files.items():
            (folder / file).write_text(text)
        return folder

    def complete(self, name: str, rank: int | None = None) -> None:
        """Complete a checkpoint on every node or on one, with one file per node."""
        for node in range(self.count) if rank is None else (rank,):
            complete_checkpoint(self.write(node, name, **{f"rank_{node}": f"{name}{node}"}))

    def start(self) -> None:
        for saver in self.savers:
            saver.start()

    def hand_on(self) -> None:
        for request in self.records.new_saves():
            for saver in self.others:
                saver.answer(request)
            self.next += 1

    def until(self, condition: Callable[[], bool]) -> None:
        def met() -> bool:
            self.hand_on()
            return condition()

        until(met)

    def wait(self, seconds: float) -> None:
        end = time.monotonic() + seconds
        self.until(lambda: time.monotonic() >= end)

    def saved(self) -> dict[str, list[str]]:
        """Return the files of each checkpoint that has a record."""
        found = {}
        for path in self.storage[0].folder.glob("checkpoints/*/checkpoint.json"):
            record = read_record(path, SavedCheckpoint).record
            assert record is not None and record.checkpoint_id == path.parent.name
            files = {file.path: file for file in record.files}
            assert list(files) == sorted(files)
            for name, file in files.items():
                assert file_digest(path.parent / "files" / name) == (
                    file.sha256,
                    file.size_bytes,
                )
            found[record.checkpoint_id] = list(files)
        return found

    def asked(self) -> list[tuple[str | None, bool]]:
        found = []
        for path in sorted(self.storage[0].folder.glob("saves/*.json")):
            save = decode_record(path.read_bytes(), CheckpointSave).record
            assert save is not None and path.name == f"{save.number}.json"
            found.append((save.checkpoint_id, save.last))
        return found

    def kept(self, rank: int) -> int:
        """Return how many checkpoints a node holds."""
        return len(list(self.trainer(rank).parent.glob(".saving-*")))

    def finish(self) -> None:
        """Wait for the saver of node 0, whose thread has to end by itself."""
        end = time.monotonic() + 20
        self.main.finish(lambda: end - time.monotonic())
        assert "There was no time left to save the newest checkpoint" not in self.notes[0]

    def ask_last(self) -> CheckpointSave:
        request = self.main.ask_last()
        name = f"{ATTEMPT.directory}/saves/{request.number}.json"
        self.storage[0].put({name: encode_record(request)}, lambda: None)
        self.main.last_sent(request, confirmed=True)
        return request


@pytest.fixture(autouse=True)
def quick_looks(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FORGE_NUM_NODES", "2")
    monkeypatch.setattr(checkpoints, "_POLL_SECONDS", 0.01)
    monkeypatch.setattr(checkpoints, "_RETRY_SECONDS", 0.05)
    monkeypatch.setattr(checkpoints, "_SAVE_WAITS", (0, 0.01, 0.01))
    monkeypatch.setattr(checkpoints, "_LATE_PART_SECONDS", 0.1)


@pytest.fixture
def make(tmp_path: Path) -> Iterator[Callable[[int], Nodes]]:
    made: list[Nodes] = []

    def nodes(count: int = 2) -> Nodes:
        made.append(Nodes(tmp_path / str(len(made)), count))
        return made[-1]

    yield nodes
    for found in made:
        for saver in found.savers:
            saver.stop()


@pytest.fixture
def nodes(make: Callable[[int], Nodes]) -> Nodes:
    return make(2)


# One record for all nodes.


def test_record_has_the_files_of_all_nodes(make: Callable[[int], Nodes]) -> None:
    nodes = make(3)
    nodes.start()
    nodes.complete("a")
    nodes.until(lambda: "a" in nodes.saved())
    nodes.complete("b")
    nodes.until(lambda: "b" in nodes.saved())
    files = ["rank_0", "rank_1", "rank_2"]
    assert nodes.saved() == {"a": files, "b": files}
    assert nodes.asked() == [("a", False), ("b", False)]
    folder = f"{ATTEMPT.directory}/checkpoints"
    until(lambda: len(nodes.notes[0]) == 2)
    assert nodes.notes == [[f"Saved checkpoint {folder}/{name}" for name in "ab"], [], []]


def test_no_record_before_the_last_part(make: Callable[[int], Nodes]) -> None:
    nodes = make(3)
    nodes.storage[2].held = "parts/2.json"
    nodes.start()
    nodes.complete("a")
    nodes.until(lambda: nodes.records.parts("a").keys() == {1})
    time.sleep(0.2)
    assert nodes.saved() == {}
    nodes.storage[2].held = None
    nodes.until(lambda: "a" in nodes.saved())


def test_part_comes_after_the_files(nodes: Nodes) -> None:
    """Node 0 counts the files of a node as soon as it sees the part."""
    nodes.storage[1].held = "/files/"
    nodes.start()
    nodes.complete("a")
    nodes.until(lambda: nodes.storage[0].list(f"{ATTEMPT.directory}/checkpoints/a") != {})
    time.sleep(0.1)
    assert nodes.records.parts("a") == {}
    nodes.storage[1].held = None
    nodes.until(lambda: "a" in nodes.saved())


def test_file_with_the_same_content_on_two_nodes_is_there_once(nodes: Nodes) -> None:
    nodes.start()
    for rank in range(2):
        complete_checkpoint(nodes.write(rank, "a", optimizer="same", **{f"by_{1 - rank}": "x"}))
    nodes.until(lambda: "a" in nodes.saved())
    assert nodes.saved() == {"a": ["by_0", "by_1", "optimizer"]}


@pytest.mark.parametrize("text", ["state 1", "a longer state"])
def test_file_with_different_content_on_two_nodes_gives_no_record(nodes: Nodes, text: str) -> None:
    """The second upload fails, and the reason still has to reach the log of node 0."""
    nodes.start()
    # Node 0 is the later one, so that both cases have one message.
    nodes.storage[0].held = "/files/"
    complete_checkpoint(nodes.write(0, "a", state="state 0"))
    complete_checkpoint(nodes.write(1, "a", state=text))
    nodes.until(lambda: nodes.records.parts("a") != {})
    nodes.storage[0].held = None
    nodes.until(lambda: nodes.notes[0] != [])
    assert nodes.saved() == {}
    (note,) = nodes.notes[0]
    reason = "Nodes 0, 1 have different content for state,"
    if len(text) != len("state 0"):
        reason = (
            "The storage has state with 14 bytes, and this node has it with 7. An upload was cut, "
            "or another node has different content for it,"
        )
    assert note.startswith(f"Forge did not save checkpoint a. {reason} and a checkpoint has each")
    assert "save_on_each_node=True" in note and "use_node_local_storage" in note
    nodes.complete("b")  # The next one can still be good.
    nodes.until(lambda: "b" in nodes.saved())


@pytest.mark.parametrize("missing", [True, False])
def test_node_without_files_completes_a_checkpoint_too(nodes: Nodes, missing: bool) -> None:
    nodes.start()
    nodes.complete("a", 0)
    folder = nodes.trainer(1) / "a" if missing else nodes.write(1, "a")
    complete_checkpoint(folder)
    nodes.until(lambda: "a" in nodes.saved())
    assert nodes.saved() == {"a": ["rank_0"]}


def test_checkpoint_without_files_gets_no_record(nodes: Nodes) -> None:
    nodes.start()
    for rank in range(2):
        complete_checkpoint(nodes.trainer(rank) / "a")
    nodes.until(lambda: nodes.notes[0] != [])
    assert nodes.notes[0] == ["Forge did not save checkpoint a. It has no files on any node"]
    assert nodes.saved() == {}


def test_one_node_still_refuses_a_checkpoint_without_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FORGE_NUM_NODES", "1")
    with pytest.raises(FileNotFoundError):
        complete_checkpoint(tmp_path / "a")
    (tmp_path / "a").mkdir()
    with pytest.raises(ValueError, match="has no files"):
        complete_checkpoint(tmp_path / "a")


# Which checkpoint the nodes save.


def test_slow_node_makes_the_others_skip_to_the_newest(nodes: Nodes) -> None:
    nodes.storage[1].held = "a/files/"
    nodes.start()
    for name in "abc":
        nodes.complete(name)
        time.sleep(0.05)
    nodes.until(lambda: nodes.notes[0] != [])
    assert nodes.saved() == {}
    nodes.storage[1].held = None
    nodes.until(lambda: "c" in nodes.saved())
    assert nodes.saved().keys() == {"a", "c"}
    assert nodes.asked() == [("a", False), ("c", False)]


def test_node_with_only_a_later_checkpoint_gives_a_reason(nodes: Nodes) -> None:
    nodes.start()
    nodes.complete("older", 1)
    until(lambda: nodes.kept(1) == 1)
    nodes.complete("a", 0)
    nodes.until(lambda: nodes.next == 2)
    time.sleep(0.1)
    assert nodes.notes == [[], []]  # Node 1 can still be about to complete it.
    nodes.complete("b", 1)
    nodes.until(lambda: nodes.notes[0] != [])
    assert nodes.notes[0] == [
        "Forge did not save checkpoint a. Node 1: It completed another checkpoint, but not this "
        "one. Every node has to call complete_checkpoint once for each checkpoint, with the same "
        "folder name"
    ]
    nodes.complete("b", 0)
    nodes.until(lambda: "b" in nodes.saved())


def test_node_0_asks_for_no_broken_checkpoint(nodes: Nodes) -> None:
    folder = nodes.write(0, "a", model="1")
    complete_checkpoint(folder)
    (folder / "model").write_text("longer")
    nodes.complete("a", 1)
    nodes.start()
    nodes.until(lambda: nodes.notes[0] != [])
    assert nodes.notes[0] == ["Forge did not save checkpoint a. model has 6 bytes, not 1"]
    assert nodes.asked() == []


def test_log_says_once_that_only_node_0_completes_checkpoints(nodes: Nodes) -> None:
    nodes.start()
    nodes.complete("a", 0)
    nodes.until(lambda: nodes.next == 2)
    assert nodes.notes[0] == []
    for name in "bcd":
        nodes.complete(name, 0)
        time.sleep(0.1)
    assert nodes.notes == [
        [
            "Checkpoint a still needs the files of node 1, and Forge saves no newer one until "
            "then. A slow upload ends by itself. Otherwise call complete_checkpoint once on every "
            "node, and not only on global rank 0"
        ],
        [],
    ]


def test_log_does_not_name_a_node_whose_files_come_soon(nodes: Nodes) -> None:
    """Fast steps complete the next checkpoint before the files of the first one have arrived."""
    nodes.main._look_seconds = 0.3
    nodes.start()
    nodes.complete("a", 0)
    nodes.until(lambda: nodes.next == 2)
    nodes.complete("b", 0)
    time.sleep(0.5)
    nodes.complete("a", 1)
    nodes.until(lambda: "a" in nodes.saved())
    assert not [note for note in nodes.notes[0] if "still needs the files" in note]


@pytest.mark.parametrize("twice", [0, 1])
def test_name_that_is_used_twice_is_refused(nodes: Nodes, twice: int) -> None:
    """One node could otherwise send the files of the first save, and another the later ones."""
    # A node looks for checkpoints while it waits, and not during an upload of its own.
    nodes.storage[1 - twice].held = "saves/" if twice else "first/files/"
    nodes.start()
    nodes.complete("first")
    nodes.wait(0.05)
    time.sleep(0.05)
    nodes.complete("a", twice)
    time.sleep(0.05)
    shutil.rmtree(nodes.trainer(twice) / "a")
    nodes.complete("a")
    time.sleep(0.05)
    nodes.storage[1 - twice].held = None
    nodes.until(lambda: any("a. " in note for note in nodes.notes[0]))
    who = "Node 1: " if twice else ""
    problem = f"{who}An earlier save has the same name. Use a new folder for each save"
    assert f"Forge did not save checkpoint a. {problem}" in nodes.notes[0]
    assert "a" not in nodes.saved()


def _uploaded(nodes: Nodes) -> set[str]:
    """Return the checkpoints that have a file of node 0 in the storage."""
    return {path.parts[-3] for path in nodes.storage[0].folder.glob("checkpoints/*/files/rank_0")}


def _replace(nodes: Nodes, name: str) -> None:
    """Delete a checkpoint on every node, and complete another one under its name."""
    for rank in range(2):
        shutil.rmtree(nodes.trainer(rank) / name)
    nodes.complete(name)


def test_node_that_sees_only_the_second_save_of_a_name(nodes: Nodes) -> None:
    nodes.main.start()
    nodes.complete("a")
    nodes.until(lambda: nodes.next == 2 and "a" in _uploaded(nodes))
    _replace(nodes, "a")
    nodes.others[0].start()
    nodes.until(lambda: any("did not save" in note for note in nodes.notes[0]))
    problem = "An earlier save has the same name. Use a new folder for each save"
    assert nodes.saved() == {} and nodes.records.parts("a")[1].problem is None
    assert f"Forge did not save checkpoint a. {problem}" in nodes.notes[0]


def test_name_that_is_used_again_before_the_part(nodes: Nodes) -> None:
    nodes.storage[1].held = "/files/"
    nodes.others[0].start()
    nodes.complete("a", 1)
    until(lambda: nodes.kept(1) == 1)
    nodes.others[0].answer(CheckpointSave(**ATTEMPT.model_dump(), number=1, checkpoint_id="a"))
    time.sleep(0.05)
    shutil.rmtree(nodes.trainer(1) / "a")
    nodes.complete("a", 1)
    nodes.storage[1].held = None
    until(lambda: nodes.records.parts("a") != {})
    part = nodes.records.parts("a")[1]
    assert part.files == () and part.problem is not None
    assert part.problem.startswith("An earlier save has the same name")


@pytest.mark.parametrize("there", [False, True])
def test_name_that_is_used_again_before_another_try(nodes: Nodes, there: bool) -> None:
    """A part that the storage refused must not name the files of the first save later."""
    nodes.storage[1].broken = ("parts/", ProviderRefused("too many requests"))
    nodes.others[0].start()
    nodes.complete("a")
    nodes.others[0].answer(CheckpointSave(**ATTEMPT.model_dump(), number=1, checkpoint_id="a"))
    until(lambda: "a" in nodes.others[0]._records)
    if there:  # The storage has saved it although its answer was an error.
        name = f"{ATTEMPT.directory}/checkpoints/a/parts/1.json"
        nodes.storage[1].put({name: nodes.others[0]._records["a"]}, lambda: None)
    _replace(nodes, "a")
    nodes.storage[1].broken = None
    until(lambda: not nodes.others[0]._requests)
    part = nodes.records.parts("a")[1]
    assert (part.problem is None) is there and (part.files != ()) is there


def test_deleted_checkpoint_without_a_second_save_counts(nodes: Nodes) -> None:
    nodes.storage[0].held = nodes.storage[1].held = "/files/"
    nodes.start()
    nodes.complete("a")
    nodes.until(lambda: nodes.next == 2 and nodes.kept(0) == nodes.kept(1) == 1)
    time.sleep(0.05)
    for rank in range(2):
        shutil.rmtree(nodes.trainer(rank) / "a")
    nodes.storage[0].held = nodes.storage[1].held = None
    nodes.until(lambda: "a" in nodes.saved())


def test_two_threads_look_for_checkpoints(nodes: Nodes) -> None:
    """The wrapper asks for the last checkpoint while the thread compares the names."""
    entered = Event()

    class Slow(set[Any]):
        def __iter__(self) -> Iterator[Any]:
            for found in super().__iter__():
                entered.set()
                time.sleep(0.05)
                yield found

    for name in "ab":
        nodes.complete(name, 0)
    nodes.main._look()
    first = nodes.main._waiting[0]
    nodes.main._seen = Slow(nodes.main._seen)
    with ThreadPoolExecutor() as pool:
        check = pool.submit(nodes.main._check_name, first)
        assert entered.wait(30)
        nodes.complete("c", 0)
        request = pool.submit(nodes.main.ask_last)
        check.result()
        assert request.result().checkpoint_id == "c"
    assert [found.checkpoint_id for found in nodes.main._waiting] == ["a", "b", "c"]


def test_two_looks_at_once_find_a_checkpoint_once(
    nodes: Nodes, monkeypatch: pytest.MonkeyPatch
) -> None:
    def slow(found: set[Any]) -> list[Any]:
        time.sleep(0.1)
        return sorted(found)

    monkeypatch.setattr(checkpoints, "sorted", slow, raising=False)
    nodes.complete("a", 0)
    with ThreadPoolExecutor() as pool:
        for look in [pool.submit(nodes.main._look) for _ in range(2)]:
            look.result()
    assert len(nodes.main._waiting) == 1


# Files that the trainer deletes.


def test_node_keeps_the_checkpoint_that_it_answers(nodes: Nodes) -> None:
    nodes.storage[1].broken = ("a/files/", ProviderUnavailable("no answer"))
    nodes.start()
    nodes.complete("a")
    nodes.until(lambda: nodes.notes[1] != [])
    shutil.rmtree(nodes.trainer(1) / "a")
    for name in "bcd":
        nodes.complete(name, 1)
        time.sleep(0.05)
    until(lambda: nodes.kept(1) == 3)
    nodes.storage[1].broken = None
    nodes.until(lambda: "a" in nodes.saved())
    until(lambda: nodes.kept(1) == 2)


def test_save_uses_the_links_that_are_there(nodes: Nodes) -> None:
    nodes.storage[1].held = "a/files/"
    nodes.start()
    nodes.complete("a")
    nodes.until(lambda: nodes.next == 2)
    time.sleep(0.1)
    assert nodes.kept(1) == 1
    assert os.stat(nodes.trainer(1) / "a" / "rank_1").st_nlink == 2


def test_node_keeps_a_checkpoint_until_the_request_comes(nodes: Nodes) -> None:
    nodes.start()
    nodes.complete("a", 1)
    until(lambda: nodes.kept(1) == 1)
    shutil.rmtree(nodes.trainer(1) / "a")
    nodes.complete("a", 0)
    nodes.until(lambda: "a" in nodes.saved())
    assert nodes.saved() == {"a": ["rank_0", "rank_1"]}
    until(lambda: nodes.kept(1) == 0)


def test_node_keeps_only_its_two_newest_checkpoints(nodes: Nodes) -> None:
    nodes.others[0].start()
    for name in "abc":
        nodes.complete(name, 1)
        time.sleep(0.05)
    until(lambda: nodes.kept(1) == 2)
    # The space of the first one is free, and the trainer can still delete the others.
    links = [os.stat(nodes.trainer(1) / name / "rank_1").st_nlink for name in "abc"]
    assert links == [1, 2, 2]
    for name in "abc":
        shutil.rmtree(nodes.trainer(1) / name)
    nodes.main.start()
    nodes.complete("a", 0)
    nodes.until(lambda: nodes.notes[0] != [])
    assert nodes.notes[0] == [
        "Forge did not save checkpoint a. Node 1: The trainer deleted it before Forge could save it"
    ]
    nodes.complete("b", 0)
    nodes.until(lambda: "b" in nodes.saved())
    until(lambda: nodes.kept(1) == 1)
    nodes.others[0].stop()
    assert nodes.kept(1) == 0


def test_checkpoint_folder_without_hard_links(
    nodes: Nodes, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The folder can be on another file system. A save then reads the files of the trainer."""
    link = os.link

    def no_link(source: Path, target: Path) -> None:
        if ".saving-" in str(target):
            raise OSError(errno.EXDEV, "Cross-device link")
        link(source, target)

    monkeypatch.setattr(os, "link", no_link)
    nodes.start()
    for name in "ab":
        nodes.complete(name)
        nodes.until(lambda name=name: name in nodes.saved())  # type: ignore[misc]  # A bound name.
    assert nodes.notes[1] == [
        "Forge cannot make hard links to the checkpoints. One that the trainer deletes before "
        "Forge has saved it is lost. Cross-device link"
    ]
    nodes.complete("c", 1)
    time.sleep(0.05)
    shutil.rmtree(nodes.trainer(1) / "c")
    nodes.complete("c", 0)
    nodes.until(lambda: len(nodes.notes[0]) == 3)
    assert nodes.notes[0][-1].endswith("The trainer deleted it before Forge could save it")
    assert nodes.kept(1) == 0


# Storage without an answer.


@pytest.mark.parametrize(
    ("rank", "path"),
    [(0, "saves/"), (0, "/files/"), (0, "checkpoint.json"), (1, "/files/"), (1, "parts/")],
)
@pytest.mark.parametrize("error", [ProviderUnavailable, ProviderRefused])
def test_upload_that_fails_is_tried_again(
    nodes: Nodes, rank: int, path: str, error: type[Exception]
) -> None:
    nodes.storage[rank].broken = (path, error("no answer"))
    nodes.start()
    nodes.complete("a")
    nodes.wait(0.5)
    assert nodes.saved() == {}
    (note,) = nodes.notes[rank]  # The log says it once, however often it fails.
    assert note.startswith("Forge could not save checkpoint a yet. ")
    nodes.storage[rank].broken = None
    nodes.until(lambda: "a" in nodes.saved())


@pytest.mark.parametrize(
    ("rank", "path"),
    [(0, "saves/1.json"), (0, "checkpoints/a/checkpoint.json"), (1, "checkpoints/a/parts/1.json")],
)
def test_cut_record_does_not_count_as_there(nodes: Nodes, rank: int, path: str) -> None:
    file = nodes.storage[0].folder / path
    file.parent.mkdir(parents=True)
    file.write_text("{")
    nodes.start()
    nodes.complete("a")
    nodes.until(lambda: nodes.notes[rank] != [])
    assert nodes.notes[rank][0].startswith("Forge could not save checkpoint a yet. ")
    assert file.read_text() == "{"


def test_cut_file_ends_the_save(nodes: Nodes) -> None:
    file = nodes.storage[0].folder / "checkpoints/a/files/rank_1"
    file.parent.mkdir(parents=True)
    file.write_text("a")
    nodes.start()
    nodes.complete("a")
    nodes.until(lambda: nodes.notes[0] != [])
    problem = "Node 1: The storage has rank_1 with 1 bytes, and this node has it with 2. An upload"
    assert nodes.notes[0][0].startswith(f"Forge did not save checkpoint a. {problem} was cut")


@pytest.mark.parametrize("error", [ValueError, ProviderRefused, ProviderUnavailable])
def test_request_that_fails_does_not_block_the_next_one(
    nodes: Nodes, error: type[Exception]
) -> None:
    nodes.storage[0].broken = ("saves/1.json", error("no answer"))
    nodes.start()
    nodes.complete("a")
    nodes.until(lambda: nodes.notes[0] != [])
    nodes.complete("b")
    nodes.until(lambda: "b" in nodes.saved())
    assert nodes.saved().keys() == {"b"} and nodes.asked() == [("b", False)]


@pytest.mark.parametrize("wake", ["answer", "end_step"])
def test_node_tries_again_when_node_0_or_the_step_says_something(
    nodes: Nodes, monkeypatch: pytest.MonkeyPatch, wake: str
) -> None:
    monkeypatch.setattr(checkpoints, "_RETRY_SECONDS", 1000)
    nodes.storage[1].broken = ("/files/", ProviderUnavailable("no answer"))
    nodes.start()
    nodes.complete("a")
    nodes.until(lambda: nodes.notes[1] != [])
    time.sleep(0.1)
    nodes.storage[1].broken = None
    if wake == "answer":
        nodes.ask_last()
    else:
        nodes.others[0].end_step()
    nodes.until(lambda: "a" in nodes.saved())


def test_node_waits_again_after_a_new_request(
    nodes: Nodes, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(checkpoints, "_RETRY_SECONDS", 1000)
    nodes.storage[1].broken = ("/files/", ProviderUnavailable("no answer"))
    nodes.start()
    nodes.complete("a")
    nodes.until(lambda: nodes.notes[1] != [])
    nodes.ask_last()
    nodes.wait(0.3)
    lists = nodes.storage[1].lists
    nodes.wait(0.2)
    assert nodes.storage[1].lists == lists


def test_lost_part_of_a_newer_checkpoint_does_not_end_an_older_one(nodes: Nodes) -> None:
    nodes.storage[0].broken = ("a/checkpoint.json", ProviderUnavailable("no answer"))
    nodes.start()
    nodes.complete("a")
    nodes.until(lambda: nodes.notes[0] != [])
    nodes.complete("b", 0)
    nodes.until(lambda: nodes.next == 3)
    nodes.others[0].end_step()
    until(lambda: any("checkpoint b. Node 1: Its step ended" in note for note in nodes.notes[0]))
    nodes.storage[0].held, nodes.storage[0].broken = "a/checkpoint.json", None
    nodes.main.give_up([1])
    time.sleep(0.3)
    nodes.storage[0].held = None
    nodes.until(lambda: "a" in nodes.saved())


def test_newer_checkpoint_does_not_end_the_tries_of_an_answer(
    nodes: Nodes, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(checkpoints, "_RETRY_SECONDS", 1000)
    monkeypatch.setattr(checkpoints, "_SAVE_WAITS", (0, 0.5, 0.5))
    nodes.start()
    nodes.storage[1].broken = ("/files/", ProviderUnavailable("no answer"))
    nodes.complete("a")
    nodes.until(lambda: nodes.next == 2)
    nodes.complete("b", 1)
    time.sleep(0.75)  # The second try has failed.
    nodes.storage[1].broken = None
    nodes.until(lambda: "a" in nodes.saved())
    assert nodes.notes[1] == []


def test_file_that_the_storage_refuses_gives_a_reason(nodes: Nodes) -> None:
    nodes.storage[1].broken = ("/files/", ValueError("The provider refuses rank_1"))
    nodes.start()
    nodes.complete("a")
    nodes.until(lambda: nodes.notes[0] != [])
    problem = "The provider refuses rank_1"
    assert nodes.notes[0] == [f"Forge did not save checkpoint a. Node 1: {problem}"]
    assert nodes.notes[1] == [f"Forge did not save checkpoint a. {problem}"]


# The last checkpoint.


def test_open_save_ends_before_the_last_one(nodes: Nodes) -> None:
    nodes.storage[1].held = "a/files/"
    nodes.start()
    nodes.complete("a")
    nodes.until(lambda: nodes.next == 2)
    nodes.complete("b")
    request = nodes.ask_last()
    assert (request.number, request.checkpoint_id, request.last) == (2, "b", True)
    nodes.hand_on()
    nodes.others[0].end_step()
    nodes.storage[1].held = None
    nodes.finish()
    assert nodes.saved().keys() == {"a", "b"}


def test_last_request_names_no_checkpoint_that_is_open_or_saved(nodes: Nodes) -> None:
    nodes.storage[1].held = "a/files/"
    nodes.start()
    nodes.complete("a")
    nodes.until(lambda: nodes.next == 2)
    assert nodes.ask_last().checkpoint_id is None
    nodes.hand_on()
    nodes.storage[1].held = None
    nodes.finish()
    assert nodes.saved().keys() == {"a"} and nodes.asked() == [("a", False), (None, True)]


def test_last_request_without_an_upload_ends_the_save(nodes: Nodes) -> None:
    """Nobody was asked for b, so node 0 does not wait for its files."""
    nodes.storage[1].held = "a/files/"
    nodes.start()
    nodes.complete("a")
    nodes.until(lambda: nodes.next == 2)
    nodes.complete("b")
    request = nodes.main.ask_last()
    assert request.checkpoint_id == "b"
    nodes.main.last_sent(request, confirmed=False)
    nodes.storage[1].held = None
    nodes.finish()
    assert nodes.saved().keys() == {"a"} and nodes.asked() == [("a", False)]
    problem = "The other nodes did not get the request for it"
    assert nodes.notes[0][-1] == f"Forge did not save checkpoint b. {problem}"


def test_only_the_wrapper_sends_the_last_request(nodes: Nodes) -> None:
    """The thread tries the last checkpoint only once, so a second upload could lose it."""
    nodes.start()
    nodes.main.pause()  # Before the checkpoint, so that the thread cannot ask for it.
    nodes.complete("a")
    until(lambda: len(nodes.main._waiting) == 1)
    nodes.storage[0].broken = ("saves/", ProviderRefused("too many requests"))
    nodes.ask_last()
    nodes.hand_on()
    nodes.others[0].end_step()
    nodes.finish()
    assert nodes.saved().keys() == {"a"} and nodes.asked() == [("a", True)]


def test_no_request_comes_after_the_last_one(nodes: Nodes, monkeypatch: pytest.MonkeyPatch) -> None:
    """The other nodes would never read it, and node 0 would wait for them in vain."""
    read, reading, go = checkpoints._read_manifest, Event(), Event()

    def slow(folder: Path, model: type[CheckpointManifest]) -> CheckpointManifest:
        if folder == nodes.trainer(0) / "a":
            reading.set()
            go.wait(30)
        return read(folder, model)

    monkeypatch.setattr(checkpoints, "_read_manifest", slow)
    nodes.start()
    nodes.complete("a")
    assert reading.wait(30)
    nodes.complete("b")
    assert nodes.ask_last().checkpoint_id == "b"
    nodes.hand_on()
    go.set()
    nodes.finish()
    assert nodes.saved().keys() == {"b"} and nodes.asked() == [("b", True)]


def test_last_request_skips_a_bad_name(nodes: Nodes) -> None:
    nodes.complete("a")
    nodes.complete("not good")
    assert nodes.ask_last().checkpoint_id == "a"
    nodes.start()
    nodes.hand_on()
    nodes.finish()
    assert nodes.saved().keys() == {"a"}
    assert nodes.notes[0][:1] == [
        "Forge did not save checkpoint not good. Name its folder with letters, digits, dots, "
        "dashes and underscores"
    ]


def test_node_whose_step_has_ended_answers_at_once(nodes: Nodes) -> None:
    nodes.start()
    nodes.complete("a", 0)
    nodes.until(lambda: nodes.next == 2)
    time.sleep(0.1)
    assert nodes.records.parts("a") == {}
    nodes.others[0].end_step()
    until(lambda: nodes.notes[0] != [])
    assert (
        "Node 1: Its step ended before it completed this checkpoint. Every node"
        in (nodes.notes[0][0])
    )


def test_node_answers_although_its_step_has_not_run(nodes: Nodes) -> None:
    nodes.main.start()
    nodes.complete("a", 0)
    nodes.until(lambda: nodes.next == 2)
    nodes.others[0].end_step()
    until(lambda: nodes.notes[0] != [])
    assert "Node 1: Its step ended" in nodes.notes[0][0]


@pytest.mark.parametrize("busy", [True, False])
def test_node_that_has_ended_ends_the_save(nodes: Nodes, busy: bool) -> None:
    """Node 0 also ends an upload of its own, which can take minutes."""
    if busy:
        nodes.storage[0].held = "/files/"
    nodes.main.start()
    nodes.complete("a", 0)
    nodes.until(lambda: nodes.next == 2)
    nodes.main.give_up([1])
    began = time.monotonic()
    nodes.finish()
    assert time.monotonic() - began < 5
    problem = "The files of node 1 did not arrive before the node ended"
    assert nodes.notes[0] == [f"Forge did not save checkpoint a. {problem}"]


def test_part_of_a_node_that_has_ended_still_counts(nodes: Nodes) -> None:
    nodes.storage[0].held = "/files/"
    nodes.start()
    nodes.complete("a")
    nodes.until(lambda: nodes.records.parts("a") != {})
    nodes.others[0].stop()
    nodes.main.give_up([1])
    time.sleep(0.1)
    nodes.storage[0].held = None
    nodes.finish()
    assert nodes.saved() == {"a": ["rank_0", "rank_1"]}


@pytest.mark.parametrize("sent", [True, False])
def test_listing_without_an_answer_says_nothing_about_a_node(nodes: Nodes, sent: bool) -> None:
    """Node 0 asks again. A part still counts, and a lost one ends the upload of node 0."""
    nodes.storage[0].held = "/files/"
    (nodes.start if sent else nodes.main.start)()
    nodes.complete("a")
    nodes.until(lambda: nodes.next == 2)
    if sent:
        nodes.until(lambda: nodes.records.parts("a") != {})
        nodes.records._parts.clear()
    nodes.storage[0].silent = True
    nodes.main.give_up([1])
    time.sleep(0.3)
    assert nodes.notes[0] == []
    nodes.storage[0].silent = False
    if sent:
        nodes.storage[0].held = None
    nodes.finish()
    problem = "The files of node 1 did not arrive before the node ended"
    assert nodes.saved().keys() == ({"a"} if sent else set())
    assert sent or nodes.notes[0] == [f"Forge did not save checkpoint a. {problem}"]


def test_long_upload_does_not_look_for_a_lost_part_all_the_time(nodes: Nodes) -> None:
    nodes.storage[0].held = "/files/"
    nodes.start()
    nodes.complete("a")
    nodes.until(lambda: nodes.records.parts("a") != {})
    nodes.main._look_seconds = 1000
    nodes.main.give_up([1])
    lists = nodes.storage[0].lists
    time.sleep(0.3)
    assert nodes.storage[0].lists <= lists + 2


def test_look_for_a_lost_part_comes_as_soon_as_it_counts_as_lost(nodes: Nodes) -> None:
    nodes.main._look_seconds = 1000
    nodes.main.give_up([1])
    assert nodes.main._parts("a") == {}
    assert nodes.main._next_look == nodes.main._lost_after


def test_part_that_shows_up_after_the_report_counts(
    nodes: Nodes, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(checkpoints, "_LATE_PART_SECONDS", 10)
    nodes.storage[0].hidden = "parts/"
    nodes.start()
    nodes.complete("a")
    nodes.until((nodes.storage[0].folder / "checkpoints/a/parts/1.json").exists)
    nodes.main.give_up([1])
    time.sleep(0.2)
    assert nodes.notes[0] == []
    nodes.storage[0].hidden = None
    nodes.finish()
    assert nodes.saved().keys() == {"a"}


def test_wait_for_a_part_ends_with_the_time(nodes: Nodes) -> None:
    nodes.main.start()
    nodes.complete("a", 0)
    nodes.until(lambda: nodes.next == 2)
    end = time.monotonic() + 0.5
    nodes.main.finish(lambda: end - time.monotonic())
    assert time.monotonic() - end < 2
    assert nodes.notes[0] == ["There was no time left to save the newest checkpoint"]


def test_success_ends_the_wait_and_a_later_failure_goes_on(nodes: Nodes) -> None:
    nodes.storage[1].held = "/files/"
    nodes.start()
    nodes.complete("a")
    nodes.until(lambda: nodes.next == 2)
    nodes.main.pause()
    lists = nodes.storage[0].lists
    time.sleep(0.2)
    assert nodes.storage[0].lists <= lists + 1
    nodes.storage[1].held = None
    nodes.ask_last()  # The outputs of the step were wrong, for example.
    nodes.until(lambda: "a" in nodes.saved())  # The wrapper still waits for the reports.
    nodes.finish()
    assert nodes.saved().keys() == {"a"}


def test_interruption_asks_for_no_other_checkpoint(nodes: Nodes) -> None:
    nodes.storage[1].held = "a/files/"
    nodes.start()
    nodes.complete("a")
    nodes.until(lambda: nodes.next == 2)
    nodes.complete("b")
    nodes.storage[1].held = None
    nodes.finish()  # Without a last request before it.
    assert nodes.asked() == [("a", False)] and nodes.saved().keys() == {"a"}


# The records.


def test_g14_half_a_save_or_part_counts_as_missing() -> None:
    save = CheckpointSave(**ATTEMPT.model_dump(), number=1, checkpoint_id=None, last=True)
    part = CheckpointPart(**ATTEMPT.model_dump(), checkpoint_id="a", rank=1, problem="x")
    for content, model, record in (
        (encode_record(save), CheckpointSave, save),
        (encode_record(part), CheckpointPart, part),
    ):
        assert decode_record(content, model).record == record  # type: ignore[type-var]
        assert decode_record(content[:-1], model).state == "not-written"  # type: ignore[type-var]
