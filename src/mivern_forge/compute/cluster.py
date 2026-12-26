"""Read what the nodes of one start tell each other through the file location."""

from __future__ import annotations

from collections.abc import Iterable
from contextlib import suppress

from mivern_forge.compute.records import (
    AttemptIdentity,
    CheckpointPart,
    CheckpointSave,
    ClusterStart,
    NodeReport,
    Outcome,
    RecordModel,
    Topology,
    decode_record,
)
from mivern_forge.compute.remote import FileReader, ProviderRefused, ProviderUnavailable

START_FILE = "cluster.json"
NODES_FOLDER = "nodes"
SAVES_FOLDER = "saves"


def node_folder(rank: int) -> str:
    """Return the folder of a node other than 0, below the folder of the generation."""
    return f"{NODES_FOLDER}/{rank}"


def report_file(rank: int) -> str:
    return f"{node_folder(rank)}/report.json"


def save_name(number: int) -> str:
    return f"{number}.json"


def part_name(rank: int) -> str:
    """Return the path of a part below the folder of its checkpoint."""
    return f"parts/{rank}.json"


def name_nodes(ranks: Iterable[int]) -> str:
    """Return a text such as ``node 1`` or ``nodes 1, 2``."""
    names = [str(rank) for rank in sorted(ranks)]
    return f"{'node' if len(names) == 1 else 'nodes'} {', '.join(names)}"


class ClusterRecords:
    """The records of one generation. A record that cannot be read now counts as not there yet.

    A look must not end a healthy step, so no problem of the storage leaves this class, except where
    a method says so.
    """

    def __init__(self, files: FileReader, attempt: AttemptIdentity, topology: Topology) -> None:
        self._files = files
        self._attempt = attempt
        self._directory = attempt.directory
        self._reports: dict[int, NodeReport] = {}
        self.others = range(1, len(topology.addresses))
        self._saves: set[str] = set()
        self._parts: dict[tuple[str, int], CheckpointPart] = {}

    def start(self) -> ClusterStart | None:
        return self._read(START_FILE, ClusterStart)

    def outcome(self) -> Outcome | None:
        return self._read("outcome.json", Outcome)

    def reports(self) -> list[NodeReport]:
        """Return every report that has shown up, in rank order."""
        # One request says which reports are there, however many nodes the cluster has.
        listed = self._list(NODES_FOLDER)
        for rank in self.missing():
            if f"{self._directory}/{report_file(rank)}" not in listed:
                continue
            report = self._read(report_file(rank), NodeReport)
            if report is not None and report.rank == rank:
                self._reports[rank] = report
        return [self._reports[rank] for rank in sorted(self._reports)]

    def missing(self) -> list[int]:
        """Return the nodes whose report the last look did not find."""
        return [rank for rank in self.others if rank not in self._reports]

    def new_saves(self) -> list[CheckpointSave]:
        """Return the requests of node 0 for a checkpoint that no earlier look has found.

        A listing also finds a request after one that the storage has refused.
        """
        new = []
        for path in self._list(SAVES_FOLDER).keys() - self._saves:
            save = self._read(path.removeprefix(f"{self._directory}/"), CheckpointSave)
            if save is not None:
                self._saves.add(path)
                new.append(save)
        return sorted(new, key=lambda save: save.number)

    def parts(self, checkpoint_id: str) -> dict[int, CheckpointPart]:
        """Return every part of a checkpoint that has shown up, by its rank.

        Raise ProviderUnavailable or ProviderRefused if the storage does not say what is there. A
        missing part of a node that has ended is lost, so the caller has to know the difference.
        """
        folder = f"{self._directory}/checkpoints/{checkpoint_id}"
        listed = self._files.list(f"{folder}/parts")
        for rank in self.others:
            path = f"{folder}/{part_name(rank)}"
            if (checkpoint_id, rank) in self._parts or path not in listed:
                continue
            part = self._decode(self._files.read(path), CheckpointPart)
            if part is not None and (part.checkpoint_id, part.rank) == (checkpoint_id, rank):
                self._parts[checkpoint_id, rank] = part
        return {rank: part for (name, rank), part in self._parts.items() if name == checkpoint_id}

    def _list(self, folder: str) -> dict[str, int]:
        with suppress(ProviderUnavailable, ProviderRefused):
            return self._files.list(f"{self._directory}/{folder}")
        return {}

    def _read(self, name: str, model: type[RecordModel]) -> RecordModel | None:
        try:
            return self._decode(self._files.read(f"{self._directory}/{name}"), model)
        except (ProviderUnavailable, ProviderRefused):
            return None

    def _decode(self, content: bytes | None, model: type[RecordModel]) -> RecordModel | None:
        """Return a record of this start. One that names another start or attempt does not count."""
        record = None if content is None else decode_record(content, model).record
        if record is None or not isinstance(record, AttemptIdentity):
            return None
        same = AttemptIdentity.model_validate(record.model_dump()) == self._attempt
        return record if same else None
