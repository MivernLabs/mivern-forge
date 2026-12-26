"""Read what the nodes of one start tell each other through the file location."""

from __future__ import annotations

from contextlib import suppress

from mivern_forge.compute.records import (
    AttemptIdentity,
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


def node_folder(rank: int) -> str:
    """Return the folder of a node other than 0, below the folder of the generation."""
    return f"{NODES_FOLDER}/{rank}"


def report_file(rank: int) -> str:
    return f"{node_folder(rank)}/report.json"


class ClusterRecords:
    """The records of one generation. A record that cannot be read now counts as not there yet.

    A look must not end a healthy step, so no problem of the storage leaves this class.
    """

    def __init__(self, files: FileReader, attempt: AttemptIdentity, topology: Topology) -> None:
        self._files = files
        self._attempt = attempt
        self._directory = attempt.directory
        self._reports: dict[int, NodeReport] = {}
        self._others = range(1, len(topology.addresses))

    def start(self) -> ClusterStart | None:
        return self._read(START_FILE, ClusterStart)

    def outcome(self) -> Outcome | None:
        return self._read("outcome.json", Outcome)

    def reports(self) -> list[NodeReport]:
        """Return every report that has shown up, in rank order."""
        listed: dict[str, int] = {}
        with suppress(ProviderUnavailable, ProviderRefused):
            # One request says which reports are there, however many nodes the cluster has.
            listed = self._files.list(f"{self._directory}/{NODES_FOLDER}")
        for rank in self.missing():
            if f"{self._directory}/{report_file(rank)}" not in listed:
                continue
            report = self._read(report_file(rank), NodeReport)
            if report is not None and report.rank == rank:
                self._reports[rank] = report
        return [self._reports[rank] for rank in sorted(self._reports)]

    def missing(self) -> list[int]:
        """Return the nodes whose report the last look did not find."""
        return [rank for rank in self._others if rank not in self._reports]

    def _read(self, name: str, model: type[RecordModel]) -> RecordModel | None:
        """Return a record of this start. One that names another start or attempt does not count."""
        try:
            content = self._files.read(f"{self._directory}/{name}")
        except (ProviderUnavailable, ProviderRefused):
            return None
        record = None if content is None else decode_record(content, model).record
        if record is None or not isinstance(record, AttemptIdentity):
            return None
        same = AttemptIdentity.model_validate(record.model_dump()) == self._attempt
        return record if same else None
