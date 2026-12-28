"""Compute records and their local file representation."""

from __future__ import annotations

import json
import os
import re
import stat
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Generic, Literal, TypeVar

from pydantic import (
    AfterValidator,
    AliasChoices,
    AwareDatetime,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    FiniteFloat,
    JsonValue,
    ValidationError,
    field_validator,
    model_validator,
)

from mivern_forge.compute.images import ImageSpec, LockedImage
from mivern_forge.pipeline.artifacts import (
    SHA256,
    ArtifactManifest,
    ArtifactRef,
    canonical_bytes,
    digest,
    relative_path,
)

PositiveSeconds = Annotated[FiniteFloat, Field(gt=0)]


def _duration_in_seconds(value: object) -> object:
    if not isinstance(value, str):
        return value
    match = re.fullmatch(r"([0-9]+(?:\.[0-9]+)?)([smhd])", value)
    if match is None:
        raise ValueError("Use a duration such as 30m or 4h")
    return float(match[1]) * {"s": 1, "m": 60, "h": 3600, "d": 86400}[match[2]]


RecordState = Literal["read", "not-written", "unknown"]
OutcomeClass = Literal[
    "infrastructure-failure",
    "code-failure",
    "timed-out",
    "replay-refused",
    "cancelled",
    "input-corrupt",
]
RetryClass = OutcomeClass | Literal["receipt-invalid", "unknown"]
Duration = Annotated[PositiveSeconds, BeforeValidator(_duration_in_seconds)]
PathPart = Annotated[str, Field(pattern=r"^[A-Za-z0-9_-][A-Za-z0-9_.-]*$")]


class ComputeRecord(BaseModel):
    model_config = ConfigDict(frozen=True, strict=True, extra="ignore", allow_inf_nan=False)


class Placement(ComputeRecord):
    provider: str | None = None
    region: str | None = None
    instance_type: str | None = None


class CheckpointLocation(ComputeRecord):
    kind: str
    identity_json: dict[str, JsonValue]


class CheckpointRef(ComputeRecord):
    location: CheckpointLocation
    path: str

    _path = field_validator("path")(relative_path)


class CheckpointSource(ComputeRecord):
    """Where a start of an attempt looks for the newest checkpoint.

    ``location`` is the file location of the attempt. ``earlier_attempts`` has the execution keys of
    the attempts whose checkpoints count too, and each names a folder in that location.
    """

    location: CheckpointLocation
    earlier_attempts: tuple[PathPart, ...] = ()


class CheckpointFile(ComputeRecord):
    path: str
    size_bytes: int = Field(ge=0)
    sha256: str = Field(pattern=SHA256)

    _path = field_validator("path")(relative_path)


def _unique_paths(files: tuple[CheckpointFile, ...]) -> tuple[CheckpointFile, ...]:
    if len({file.path for file in files}) != len(files):
        raise ValueError("Two entries have the same path")
    return files


NodeFiles = Annotated[tuple[CheckpointFile, ...], AfterValidator(_unique_paths)]
CheckpointFiles = Annotated[NodeFiles, Field(min_length=1)]


class CheckpointManifest(ComputeRecord):
    """What a trainer writes to ``checkpoint.json`` after every process finished a checkpoint."""

    api_version: Literal["mivern.checkpoint/v1"]
    files: CheckpointFiles


class NodeManifest(CheckpointManifest):
    """The same file on a node of a cluster, where all files can be on the other nodes."""

    files: NodeFiles


class ComputeRequest(ComputeRecord):
    api_version: Literal["mivern.compute/v1"] = "mivern.compute/v1"
    nodes: int = Field(default=1, ge=1)
    gpus_per_node: int = Field(default=0, ge=0)
    device_type: str | None = None
    precision: str | None = None
    cpu: FiniteFloat | None = Field(default=None, gt=0)
    memory: int | None = Field(default=None, gt=0)
    local_disk: int | None = Field(default=None, gt=0)
    image: str | None = None
    preemptible: bool | None = None
    placement: Placement | None = None
    max_queue_time: Duration | None = None
    max_duration: Duration | None = None
    inputs: dict[str, ArtifactRef] = Field(default_factory=dict)
    resume_checkpoint: CheckpointRef | None = None
    # The names of the Modal Secrets whose variables the step gets. Forge never has a value.
    secrets: tuple[str, ...] = Field(default=(), exclude_if=lambda value: not value)

    @property
    def world_size(self) -> int:
        return self.nodes * max(1, self.gpus_per_node)


class Compute(BaseModel):
    """Compute request for a step run in its own process or at a provider.

    ``nodes`` is the number of machines that run the step together. Every other amount is for one
    of them. ``cpu`` is in cores, ``memory`` is in MiB and ``local_disk`` is in GiB. Local
    planning checks them as lower limits on this machine, and a profile sends them to
    the provider. ``max_duration`` is a positive wall-clock limit in seconds or text
    such as ``4h``. ``image`` takes a registry digest or a locked project and needs a profile.
    Invalid values raise ``ValidationError``.
    """

    model_config = ConfigDict(frozen=True, strict=True, extra="forbid", allow_inf_nan=False)

    nodes: int = Field(default=1, ge=1)
    gpus: int = Field(default=0, ge=0)
    device_type: str | None = Field(default=None, min_length=1)
    precision: str | None = Field(default=None, min_length=1)
    cpu: float | None = Field(default=None, gt=0)
    memory: int | None = Field(default=None, gt=0)
    local_disk: int | None = Field(default=None, gt=0)
    max_duration: float | str | None = None
    image: ImageSpec | None = None

    @field_validator("max_duration")
    @classmethod
    def duration_can_be_read(cls, value: float | str | None) -> float | str | None:
        ComputeRequest.model_validate({"max_duration": value})
        return value

    def request(self) -> ComputeRequest:
        settings = self.model_dump(exclude={"gpus"})
        if isinstance(self.image, LockedImage):
            settings.pop("image")
        return ComputeRequest(gpus_per_node=self.gpus, **settings)


class Device(ComputeRecord):
    device_type: str
    count: int = Field(ge=0)
    world_size: int = Field(ge=1)


class Topology(ComputeRecord):
    """The nodes of one start, as one of them sees them. The addresses and IDs are in rank order."""

    rank: int = Field(ge=0)
    addresses: tuple[str, ...] = Field(min_length=2)
    cluster_id: str = Field(min_length=1)
    container_ids: tuple[str, ...]

    @model_validator(mode="after")
    def nodes_have_one_container_each(self) -> Topology:
        nodes = len(self.addresses)
        if (
            self.rank >= nodes
            or not len(set(self.container_ids)) == len(self.container_ids) == nodes
        ):
            raise ValueError("Each node needs a rank, an address and a container ID of its own")
        return self

    @property
    def generation(self) -> str:
        """The generation that every node of this start works out without a message."""
        return digest([self.cluster_id, *self.container_ids])[:12]


class AttemptIdentity(ComputeRecord):
    run_id: str = Field(min_length=1)
    step: str = Field(min_length=1)
    result_key: str = Field(pattern=SHA256)
    execution_key: PathPart
    generation: PathPart

    @property
    def directory(self) -> str:
        return f"attempts/{self.execution_key}/gen-{self.generation}"


class AttemptRecord(AttemptIdentity):
    device: Device
    started_at: AwareDatetime
    finished_at: AwareDatetime
    forge_version: str


class ReceiptOutput(ComputeRecord):
    ref: ArtifactRef
    manifest: ArtifactManifest


class Receipt(AttemptRecord):
    api_version: Literal["mivern.receipt/v1"] = "mivern.receipt/v1"
    outputs: dict[str, ReceiptOutput]
    code_sha256: str = Field(pattern=SHA256)
    image: str | None = None
    resumed_from: CheckpointRef | None = None
    # Files of the user that the step loaded and that its code digest does not cover.
    untraced_files: tuple[str, ...] = Field(default=(), exclude_if=lambda value: not value)


class SavedCheckpoint(AttemptIdentity):
    """The record that the wrapper adds after the last file of a checkpoint."""

    api_version: Literal["mivern.saved-checkpoint/v1"] = "mivern.saved-checkpoint/v1"
    checkpoint_id: PathPart
    saved_at: AwareDatetime
    files: CheckpointFiles

    @property
    def path(self) -> str:
        return f"{self.directory}/checkpoints/{self.checkpoint_id}"


class Outcome(AttemptRecord):
    api_version: Literal["mivern.outcome/v1"] = "mivern.outcome/v1"
    outcome_class: OutcomeClass = Field(
        validation_alias=AliasChoices("class", "outcome_class"), serialization_alias="class"
    )
    message: str
    exit_code: int | None = None
    input: str | None = None

    @model_validator(mode="after")
    def input_corruption_names_the_input(self) -> Outcome:
        if self.outcome_class == "input-corrupt" and not self.input:
            raise ValueError("An input-corrupt outcome must name its input")
        return self


class ClusterStart(AttemptIdentity):
    """What node 0 decided before the step. The other nodes wait for this record."""

    api_version: Literal["mivern.cluster-start/v1"] = "mivern.cluster-start/v1"
    # False if an earlier start saved the result already.
    run: bool
    stop_time: AwareDatetime
    main_port: int = Field(ge=1, le=65535)
    checkpoint: CheckpointRef | None = None


class CheckpointSave(AttemptIdentity):
    """What node 0 asks every node to save. A number is missing if its upload failed."""

    api_version: Literal["mivern.checkpoint-save/v1"] = "mivern.checkpoint-save/v1"
    number: int = Field(ge=1)
    # None if node 0 has no new checkpoint, which only the last request can say.
    checkpoint_id: PathPart | None
    # The attempt has failed. A node that still runs its step ends it.
    last: bool = False


class CheckpointPart(AttemptIdentity):
    """The files of one node in a checkpoint. A node other than 0 writes it after the last one."""

    api_version: Literal["mivern.checkpoint-part/v1"] = "mivern.checkpoint-part/v1"
    checkpoint_id: PathPart
    rank: int = Field(ge=1)
    files: NodeFiles = ()
    # Why this node cannot save its files.
    problem: str | None = None


class NodeReport(AttemptRecord):
    """How the step ended on a node other than 0. Only node 0 writes a receipt or an outcome."""

    api_version: Literal["mivern.node-report/v1"] = "mivern.node-report/v1"
    rank: int = Field(ge=1)
    failure: Outcome | None = None
    # The provider told this node to stop, so it probably ends or restarts the others too.
    interrupted: bool = False
    # Node 0 asked for the last checkpoint, so this node ended a step that had not failed.
    stopped: bool = False
    untraced_files: tuple[str, ...] = ()

    @model_validator(mode="after")
    def interruption_is_a_failure(self) -> NodeReport:
        if self.interrupted and self.failure is None:
            raise ValueError("The report of an interrupted node needs its failure")
        return self


class StepSource(ComputeRecord):
    """How a new process builds the call of one step.

    ``document`` names the function or operation and its settings, without the inputs. The process
    gets the artifacts of the inputs separately, and ``arguments`` has the other values.
    ``code_dependencies`` has the files that the whole pipeline declares.
    """

    document: dict[str, JsonValue]
    code_dependencies: tuple[Path, ...]
    arguments: dict[str, JsonValue]
    # The input with the validation report of each dataset input.
    dataset_checks: dict[str, str]
    # The number of entries of each input that is a list of step outputs.
    input_lists: dict[str, int]
    # A training request is split into its dataset and its recipe.
    training: bool


class StepReport(ComputeRecord):
    """What the step process tells the wrapper. ``input`` names an input that failed its check."""

    message: str = ""
    input: str | None = None
    # The process could not read the input, which proves nothing about its files.
    input_unavailable: bool = False
    untraced_files: tuple[str, ...] = ()


class StartMarker(ComputeRecord):
    api_version: Literal["mivern.start/v1"] = "mivern.start/v1"
    run_id: str
    step: str
    result_key: str = Field(pattern=SHA256)
    generation: PathPart
    started_at: AwareDatetime
    provider_job_id: str


Recorded = (
    ComputeRequest
    | Receipt
    | Outcome
    | StartMarker
    | SavedCheckpoint
    | ClusterStart
    | CheckpointSave
    | CheckpointPart
    | NodeReport
)
RecordModel = TypeVar(
    "RecordModel",
    ComputeRequest,
    Receipt,
    Outcome,
    StartMarker,
    SavedCheckpoint,
    ClusterStart,
    CheckpointSave,
    CheckpointPart,
    NodeReport,
)


@dataclass(frozen=True)
class RecordRead(Generic[RecordModel]):
    state: RecordState
    record: RecordModel | None = None
    reason: str | None = None


def read_record(path: Path, model: type[RecordModel]) -> RecordRead[RecordModel]:
    try:
        if not stat.S_ISREG(path.lstat().st_mode):
            return RecordRead("unknown", reason="The record path is not a regular file")
        content = path.read_bytes()
    except FileNotFoundError:
        return RecordRead("not-written")
    except OSError:
        return RecordRead("unknown", reason="Cannot read the record")
    return decode_record(content, model)


def decode_record(content: bytes, model: type[RecordModel]) -> RecordRead[RecordModel]:
    """Check the wire record before decoding it into the current schema."""
    try:
        raw: object = json.loads(content)
        if model is StartMarker:
            body = raw
        else:
            match raw:
                case {"body": dict(body), "sha256": str(checksum)} if checksum == digest(body):
                    pass
                case _:
                    return RecordRead("not-written")
        encoded = canonical_bytes(body)
    except (UnicodeError, ValueError, RecursionError):
        return RecordRead("not-written")

    if not isinstance(body, dict) or not isinstance(body.get("api_version"), str):
        return RecordRead("unknown", reason="The record has no valid api_version")
    if body["api_version"] != model.model_fields["api_version"].default:
        return RecordRead("unknown", reason="The record needs a newer Forge version")
    try:
        return RecordRead("read", model.model_validate_json(encoded))
    except ValidationError:
        return RecordRead("unknown", reason="The record does not match its schema")


def encode_record(record: Recorded) -> bytes:
    body = record.model_dump(mode="json", by_alias=True)
    wire = body if isinstance(record, StartMarker) else {"body": body, "sha256": digest(body)}
    return canonical_bytes(wire)


def write_record(path: Path, record: Recorded, *, claim: bool = False) -> None:
    write_atomic(path, encode_record(record), claim=claim)


def write_atomic(path: Path, content: bytes, *, claim: bool = False) -> None:
    """Publish a flushed file within its directory. A claim never replaces a winner."""
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
            if claim:
                os.link(temporary, path)
            else:
                os.replace(temporary, path)
            directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        finally:
            temporary.unlink(missing_ok=True)
