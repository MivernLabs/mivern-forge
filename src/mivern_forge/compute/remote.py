"""What Forge and a provider of remote compute tell each other."""

from __future__ import annotations

import json
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from functools import cached_property
from pathlib import Path
from typing import TYPE_CHECKING, Literal, Protocol

from pydantic import AwareDatetime, Field, FiniteFloat, JsonValue

from mivern_forge.compute.records import (
    AttemptIdentity,
    CheckpointSource,
    ComputeRecord,
    ComputeRequest,
    PositiveSeconds,
    StartMarker,
    StepSource,
)
from mivern_forge.pipeline.artifacts import ArtifactRef, Producer
from mivern_forge.pipeline.operations import Port
from mivern_forge.pipeline.state import Location

if TYPE_CHECKING:
    from mivern_forge.compute.modal_image import BuildImage

# The folders of a job on the worker, below the folder that the provider chooses. The provider puts
# FORGE_FOLDER first on the import path of the process that runs the wrapper.
CODE_FOLDER = "code"
FORGE_FOLDER = "forge"

Content = Path | bytes
SaveId = Callable[[str, str], None]
Note = Callable[[str], None]
# Says whether an attempt of this workspace has ended, or None if the workspace does not know it.
AttemptEnded = Callable[[str], bool | None]
ProviderStatus = Literal[
    "queued",
    "running",
    "restarting",
    "cancelling",
    "exited",
    "timed_out",
    "cancelled",
    "unknown",
]


class ProviderUnavailable(RuntimeError):
    """The provider did not answer in time. The call may or may not have had an effect."""


class ProviderRefused(RuntimeError):
    """The provider answered with a refusal, such as one of an expired login."""


class JobNotStarted(RuntimeError):
    """The provider certainly has no job, although Forge saved an ID for it before it asked.

    ``again`` says whether the same request can work a moment later.
    """

    def __init__(self, message: str, *, again: bool) -> None:
        super().__init__(message)
        self.again = again


class AttemptLimits(ComputeRecord):
    """The time limits that Forge fixes before it submits an attempt."""

    start_by: AwareDatetime
    deadline: AwareDatetime
    max_duration: PositiveSeconds
    # What the wrapper keeps for the last upload.
    finish_margin: FiniteFloat = Field(ge=0)

    @classmethod
    def at_submit(
        cls, submitted_at: datetime, request: ComputeRequest, *, finish_margin: float
    ) -> AttemptLimits:
        if request.max_queue_time is None or request.max_duration is None:
            raise ValueError("A remote step needs max_queue_time and max_duration")
        if request.max_duration <= finish_margin:
            raise ValueError(
                f"max_duration must be longer than the {finish_margin:g} seconds that Forge keeps "
                "to save the files"
            )
        start_by = submitted_at + timedelta(seconds=request.max_queue_time)
        return cls(
            start_by=start_by,
            deadline=start_by + timedelta(seconds=request.max_duration),
            max_duration=request.max_duration,
            finish_margin=finish_margin,
        )

    def stop_time(self, first_start: datetime) -> datetime:
        """Return when step work ends. Every start of the attempt shares it."""
        end = min(self.deadline, first_start + timedelta(seconds=self.max_duration))
        return end - timedelta(seconds=self.finish_margin)


class RemoteTask(ComputeRecord):
    """Everything that a worker knows about one attempt.

    ``files`` has the SHA-256 of each file of the job, by its path below the job's folder. The other
    paths of code are relative to CODE_FOLDER, and those of ``counted`` to ``base_dir``.
    """

    # The wrapper replaces the generation at each start.
    attempt: AttemptIdentity
    request: ComputeRequest
    limits: AttemptLimits
    replay_safe: bool
    producer: Producer
    outputs: dict[str, Port]
    operation: dict[str, JsonValue]
    semantic_parameters: dict[str, JsonValue]
    source: StepSource
    # The path of each input is its folder in the file location.
    inputs: dict[str, ArtifactRef]
    files: dict[str, str]
    base_dir: str
    counted: dict[str, str]
    import_path: tuple[str, ...]
    # The file to which each module name must lead.
    modules: dict[str, str]
    checkpoints: CheckpointSource
    forge_version: str


@dataclass(frozen=True)
class RemoteJob:
    """All that a provider needs to start the worker of one attempt.

    ``files`` has the content of each file by its path below the job's folder. A provider has to
    keep those paths and may choose the folder. Forge has checked these bytes.
    """

    execution_key: str
    task: str
    request: ComputeRequest
    limits: AttemptLimits
    files: Mapping[str, bytes]
    image_id: str | None = None


@dataclass(frozen=True)
class JobStatus:
    status: ProviderStatus
    # What the provider itself said.
    provider: str
    # For ``exited`` only.
    succeeded: bool = False
    result_lost: bool = False


class FileReader(Protocol):
    """Read records and list sizes by path relative to the file location."""

    def read(self, path: str) -> bytes | None: ...

    def list(self, path: str) -> dict[str, int]: ...


class FileLocation(FileReader, Protocol):
    """Where a provider keeps files, seen from the Forge machine.

    Paths are relative to the root of the location. Each call has a time limit and raises
    ProviderUnavailable when the provider does not answer.
    """

    @property
    def kind(self) -> str: ...

    @property
    def identity(self) -> Mapping[str, JsonValue]: ...

    @property
    def settle_seconds(self) -> float | None:
        """How long an upload can take to show up. None means that nobody has measured it."""

    def list(self, path: str) -> dict[str, int]:
        """Return the size of each regular file below a folder, by its path from the root.

        A folder that does not exist has no files.
        """

    def read(self, path: str) -> bytes | None:
        """Return the content of a file, or None if there is none."""

    def upload(self, files: Mapping[str, Content], *, overwrite: bool = False) -> None:
        """Save files. Without ``overwrite``, raise FileExistsError if one exists."""

    def download(self, path: str, target: Path) -> None:
        """Copy the content of the folder ``path`` into ``target``."""

    def remove(self, path: str, *, recursive: bool = False) -> None:
        """Remove a file, or with ``recursive`` a folder and all in it. Nothing there is no error."""


class ComputeProvider(Protocol):
    """Start and follow jobs from the Forge machine.

    ``ids`` holds the IDs that Forge saved for an attempt, by their kind. A later Forge process
    passes the same ones. Each call has a time limit and raises ProviderUnavailable when the
    provider does not answer.
    """

    @property
    def name(self) -> str: ...

    @property
    def job_kind(self) -> str:
        """The kind of the IDs that ``lookup`` returns."""

    def submit(self, job: RemoteJob, save_id: SaveId, note: Note) -> None:
        """Start a job once. Call ``save_id(kind, id)`` for each ID as soon as it exists.

        ``note`` tells a person what the provider chose. Raise ProviderUnavailable if a job can
        exist without an answer. Raise OSError if the provider did not answer and certainly has no
        job, or JobNotStarted if an ID is already saved.
        """

    def lookup(self, execution_key: str) -> tuple[str, ...]:
        """Return the ID of each job that the provider has for an attempt."""

    def status(self, ids: Mapping[str, str], cancel_requested: bool) -> JobStatus:
        """Say what the provider knows. Without an ID of ``job_kind`` that is ``unknown``.

        After a cancel request the other IDs are enough.
        """

    def cancel(self, ids: Mapping[str, str]) -> None: ...


class WorkerReads(FileReader, Protocol):
    """Read the file location from the wrapper on a worker."""

    @property
    def mount(self) -> Path:
        """The local root where fetched files are readable. It may be a mount or local storage."""

    def fetch(self, paths: Sequence[str], check: Callable[[], None] | None = None) -> None:
        """Make each named file readable below the local root, or raise.

        An empty request lets the store prepare its local root at the start of an attempt.
        Raise FileNotFoundError for a missing file and ProviderUnavailable if storage does not
        answer. An exception from ``check`` ends the fetch. Callers still verify the content.
        """

    def read(self, path: str) -> bytes | None:
        """Read a record directly from the file location."""

    def list(self, path: str) -> dict[str, int]:
        """Return the size of each file below a folder of the location itself, by its path.

        This works while a step has fetched files open.
        """


class WorkerFiles(WorkerReads, Protocol):
    """The file location seen from the wrapper, which also publishes files."""

    def upload(self, files: Mapping[str, Content], check: Callable[[], None] | None = None) -> None:
        """Save files. Raise FileExistsError if one exists, and ValueError if one is refused.

        An upload that raises ProviderUnavailable can still have saved files. An upload with
        ``check`` does not hold up one without it, and an exception from ``check`` ends it.
        """


class StartMarkers(Protocol):
    def claim(self, execution_key: str, marker: StartMarker) -> StartMarker | None:
        """Add the marker, or return the one that is there. None means that it cannot be read."""


def generations(location: FileLocation, execution_key: str) -> list[str]:
    """Return the generations of an attempt that saved a file."""
    prefix = f"attempts/{execution_key}/gen-"
    paths = location.list(f"attempts/{execution_key}")
    return sorted({path[len(prefix) :].split("/")[0] for path in paths if path.startswith(prefix)})


@dataclass(frozen=True)
class RemoteTarget:
    provider: ComputeProvider
    files: FileLocation
    finish_margin: float
    # Whether the provider ends a job at its time limit by itself. If not, Forge has to do it.
    provider_ends_jobs: bool = True
    # Ends jobs of this workspace that should not run any more, and returns what a person has to know.
    clean_up: Callable[[AttemptEnded], Iterable[str]] | None = None
    # Raises if a new attempt cannot start. Forge calls it before it uploads anything for one.
    check_start: Callable[[], None] | None = None
    build_image: BuildImage | None = None

    @cached_property
    def location(self) -> Location:
        """What a later Forge process needs to find the files again. This can ask the provider."""
        return Location(self.files.kind, json.dumps(dict(self.files.identity), sort_keys=True))
