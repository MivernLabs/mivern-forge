"""Bounded checkpoint publication through real local and mounted artifact stores."""

from __future__ import annotations

import os
import shutil
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event
from typing import BinaryIO

import pytest
from pydantic import BaseModel, ValidationError

from mivern_forge.execution.modal_worker import GuardedVolumeIO
from mivern_forge.execution.tasks import OperationTaskAdapter
from mivern_forge.pipeline import checkpoint_publication as checkpoint_module
from mivern_forge.pipeline import storage as storage_module
from mivern_forge.pipeline.artifacts import (
    ArtifactDraft,
    ArtifactManifest,
    ContractRegistry,
    Producer,
    Record,
)
from mivern_forge.pipeline.checkpoint_publication import (
    AttemptCheckpointPublisher,
    CheckpointLimits,
    CheckpointPublication,
)
from mivern_forge.pipeline.operations import (
    BoundParameters,
    Operation,
    OperationRegistry,
    Port,
    TaskContext,
)
from mivern_forge.pipeline.planning import PipelineSpec, StepSpec
from mivern_forge.pipeline.runner import LocalRunner
from mivern_forge.pipeline.storage import FileArtifactStore, PublicationLimits
from mivern_forge.storage.modal_volume import ModalVolumeArtifactStore

CONTRACT = "fixture.checkpoint/v1"
PRODUCER = Producer(
    operation="fixture.train@1",
    code_sha256="a" * 64,
    environment_sha256="b" * 64,
    task_key="c" * 64,
)


def validate(root: Path, manifest: ArtifactManifest) -> None:
    if {payload.path for payload in manifest.payloads} != {"state.bin"}:
        raise ValueError("Expected exactly state.bin")
    if not (root / "state.bin").is_file():
        raise ValueError("Missing state.bin")


@pytest.fixture
def contracts() -> ContractRegistry:
    registry = ContractRegistry()
    registry.register(CONTRACT, validate)
    return registry


def payload(source: Path, data: bytes = b"opaque-state") -> ArtifactDraft:
    source.mkdir(parents=True, exist_ok=True)
    (source / "state.bin").write_bytes(data)
    return ArtifactDraft(
        kind="checkpoint", contract=CONTRACT, files={"state.bin": "application/octet-stream"}
    )


def publisher(
    store: FileArtifactStore,
    *,
    attempt: str = "owner",
    limits: CheckpointLimits | None = None,
    check_cancelled: Callable[[], None] = lambda: None,
) -> AttemptCheckpointPublisher:
    return AttemptCheckpointPublisher(
        store=store,
        producer=PRODUCER,
        attempt_id=attempt,
        limits=limits if limits is not None else CheckpointLimits(),
        check_cancelled=check_cancelled,
    )


class MountedFake:
    """Each mount sees only committed backing files after a reload."""

    def __init__(self, mount: Path, durable: Path) -> None:
        self.mount = mount
        self.durable = durable
        mount.mkdir()
        durable.mkdir(exist_ok=True)
        self.commits: list[tuple[str, ...]] = []
        self.fail_at: int | None = None
        self.persist_before_failure = False

    def commit(self) -> None:
        files = sorted(
            path.relative_to(self.mount) for path in self.mount.rglob("*") if path.is_file()
        )
        self.commits.append(tuple(path.as_posix() for path in files))
        failing = len(self.commits) == self.fail_at
        if not failing or self.persist_before_failure:
            for relative in files:
                destination = self.durable / relative
                destination.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(self.mount / relative, destination)
        if failing:
            raise OSError("uncertain mounted commit")

    def reload(self) -> None:
        shutil.rmtree(self.mount)
        shutil.copytree(self.durable, self.mount)


def test_local_publisher_retains_immutable_generations_and_unique_attempts(
    tmp_path: Path, contracts: ContractRegistry
) -> None:
    store = FileArtifactStore(tmp_path / "artifacts", contracts)
    source = tmp_path / "source"
    draft = payload(source, b"first")
    owner = publisher(store)
    first = owner.publish(draft, source)
    payload(source, b"second")
    second = owner.publish(draft, source)
    other = publisher(store, attempt="different-owner").publish(draft, source)
    assert len({first.ref.path, second.ref.path, other.ref.path}) == 3
    assert first.source_root == store.root
    root, manifest = store.read(first.ref)
    assert (root / "state.bin").read_bytes() == b"first"
    assert manifest.producer == PRODUCER
    assert manifest.lineage == ()
    assert (store.read(second.ref)[0] / "state.bin").read_bytes() == b"second"


@pytest.mark.parametrize("field", list(CheckpointLimits.model_fields))
@pytest.mark.parametrize("invalid", [0, -1, True, "1"])
def test_checkpoint_allocations_require_positive_strict_integers(
    field: str, invalid: object
) -> None:
    with pytest.raises(ValidationError):
        CheckpointLimits.model_validate({field: invalid})


@pytest.mark.parametrize("field", list(CheckpointLimits.model_fields))
def test_checkpoint_allocations_are_frozen_and_have_no_experiment_ceiling(field: str) -> None:
    limits = CheckpointLimits(max_generations=100, max_payload_bytes=16 * 1024**3)
    assert limits.max_generations == 100
    with pytest.raises(ValidationError, match="frozen"):
        setattr(limits, field, 101)


@pytest.mark.parametrize("allocation", ["generations", "bytes"])
def test_allocation_exhaustion_retains_prior_publication_and_stops_publisher(
    tmp_path: Path, contracts: ContractRegistry, allocation: str
) -> None:
    store = FileArtifactStore(tmp_path / "artifacts", contracts)
    source = tmp_path / "source"
    draft = payload(source, b"first")
    limits = CheckpointLimits(
        max_generations=1 if allocation == "generations" else 2,
        max_payload_bytes=100 if allocation == "generations" else 5,
    )
    owner = publisher(store, limits=limits)
    first = owner.publish(draft, source)
    before = {
        path.relative_to(store.root): path.read_bytes()
        for path in store.root.rglob("*")
        if path.is_file()
    }
    with pytest.raises(ValueError, match="allocation"):
        owner.publish(draft, source)
    with pytest.raises(ValueError, match="publisher failed"):
        owner.publish(draft, source)
    after = {
        path.relative_to(store.root): path.read_bytes()
        for path in store.root.rglob("*")
        if path.is_file()
    }
    assert before == after
    assert (store.read(first.ref)[0] / "state.bin").read_bytes() == b"first"
    assert owner.remaining_payload_bytes == limits.max_payload_bytes - 5


@pytest.mark.parametrize("fail_first", [False, True])
def test_overlapping_publication_is_rejected_before_preflight_and_cannot_pass_failure(
    tmp_path: Path,
    contracts: ContractRegistry,
    monkeypatch: pytest.MonkeyPatch,
    fail_first: bool,
) -> None:
    store = FileArtifactStore(tmp_path / "artifacts", contracts)
    source = tmp_path / "source"
    draft = payload(source, b"first")
    owner = publisher(store, limits=CheckpointLimits(max_generations=1, max_payload_bytes=5))
    entered = Event()
    release = Event()
    preflight_calls = 0
    original_preflight = storage_module.preflight_publication

    def paused_preflight(
        draft: ArtifactDraft, source: Path, limits: PublicationLimits
    ) -> dict[str, int]:
        nonlocal preflight_calls
        preflight_calls += 1
        if preflight_calls == 1:
            entered.set()
            if not release.wait(timeout=5):
                raise RuntimeError("First publication was not released")
            if fail_first:
                raise RuntimeError("First publication failed")
        return original_preflight(draft, source, limits)

    monkeypatch.setattr(checkpoint_module, "preflight_publication", paused_preflight)
    with ThreadPoolExecutor(max_workers=1) as executor:
        first = executor.submit(owner.publish, draft, source)
        try:
            assert entered.wait(timeout=5)
            with pytest.raises(ValueError, match="already in progress"):
                owner.publish(draft, source)
            assert preflight_calls == 1
            assert owner.remaining_payload_bytes == 5
        finally:
            release.set()
        if fail_first:
            with pytest.raises(RuntimeError, match="First publication failed"):
                first.result(timeout=5)
        else:
            publication = first.result(timeout=5)
            assert (store.read(publication.ref)[0] / "state.bin").read_bytes() == b"first"

    assert owner.remaining_payload_bytes == (5 if fail_first else 0)
    assert len(list(store.root.rglob("artifact.json"))) == (0 if fail_first else 1)
    if fail_first:
        with pytest.raises(ValueError, match="publisher failed"):
            owner.publish(draft, source)
        assert preflight_calls == 1
    else:
        with pytest.raises(ValueError, match="generation allocation exhausted"):
            owner.publish(draft, source)


def test_cancelled_publisher_does_not_write_or_retry(
    tmp_path: Path, contracts: ContractRegistry
) -> None:
    store = FileArtifactStore(tmp_path / "artifacts", contracts)
    source = tmp_path / "source"
    draft = payload(source)

    def cancel() -> None:
        raise RuntimeError("cancelled")

    owner = publisher(store, check_cancelled=cancel)
    with pytest.raises(RuntimeError, match="cancelled"):
        owner.publish(draft, source)
    with pytest.raises(ValueError, match="publisher failed"):
        owner.publish(draft, source)
    assert not store.root.exists()


def test_cancellation_after_commit_retains_snapshot_without_returning_acceptance(
    tmp_path: Path, contracts: ContractRegistry
) -> None:
    store = FileArtifactStore(tmp_path / "artifacts", contracts)
    source = tmp_path / "source"
    draft = payload(source, b"first")
    checks = 0

    def cancel_after_commit() -> None:
        nonlocal checks
        checks += 1
        if checks == 2:
            raise RuntimeError("cancelled after commit")

    owner = publisher(store, check_cancelled=cancel_after_commit)
    with pytest.raises(RuntimeError, match="cancelled after commit"):
        owner.publish(draft, source)
    assert len(list(store.root.rglob("artifact.json"))) == 1
    assert owner.remaining_payload_bytes == CheckpointLimits().max_payload_bytes - 5
    with pytest.raises(ValueError, match="publisher failed"):
        owner.publish(draft, source)


def test_mounted_checkpoint_survives_writer_mount_loss(
    tmp_path: Path, contracts: ContractRegistry
) -> None:
    durable = tmp_path / "durable"
    writer = MountedFake(tmp_path / "writer", durable)
    guard = GuardedVolumeIO(writer, after_reload=lambda: None)
    store = ModalVolumeArtifactStore(writer.mount / "artifacts", contracts, guard, volume_version=1)
    source = tmp_path / "source"
    draft = payload(source)
    publication = publisher(store).publish(draft, source)
    assert len(writer.commits) == 2
    assert all(not name.endswith("artifact.json") for name in writer.commits[0])
    assert any(name.endswith("artifact.json") for name in writer.commits[1])
    shutil.rmtree(writer.mount)
    shutil.rmtree(source)

    reader = MountedFake(tmp_path / "reader", durable)
    other = ModalVolumeArtifactStore(
        reader.mount / "artifacts", contracts, reader, volume_version=1
    )
    root, _ = other.read(publication.ref)
    assert (root / "state.bin").read_bytes() == b"opaque-state"


@pytest.mark.parametrize("failed_commit", [3, 4])
@pytest.mark.parametrize("persist_before_failure", [False, True])
def test_uncertain_later_generation_preserves_prior_and_stops_all_commits(
    tmp_path: Path,
    contracts: ContractRegistry,
    failed_commit: int,
    persist_before_failure: bool,
) -> None:
    durable = tmp_path / "durable"
    volume = MountedFake(tmp_path / "writer", durable)
    guard = GuardedVolumeIO(volume, after_reload=lambda: None)
    store = ModalVolumeArtifactStore(volume.mount / "artifacts", contracts, guard, volume_version=1)
    source = tmp_path / "source"
    draft = payload(source, b"first")
    owner = publisher(store, limits=CheckpointLimits(max_payload_bytes=100))
    accepted = owner.publish(draft, source)
    prior = {
        path.relative_to(durable): path.read_bytes()
        for path in durable.rglob("*")
        if path.is_file()
    }
    payload(source, b"next")
    volume.fail_at = failed_commit
    volume.persist_before_failure = persist_before_failure
    with pytest.raises(OSError, match="uncertain mounted commit"):
        owner.publish(draft, source)
    assert guard.uncertain
    assert owner.remaining_payload_bytes == 91
    with pytest.raises(ValueError, match="publisher failed"):
        owner.publish(draft, source)
    with pytest.raises(RuntimeError, match="uncertain"):
        guard.commit()
    assert len(volume.commits) == failed_commit
    assert all((durable / path).read_bytes() == data for path, data in prior.items())

    reader = MountedFake(tmp_path / "reader", durable)
    other = ModalVolumeArtifactStore(
        reader.mount / "artifacts", contracts, reader, volume_version=1
    )
    assert (other.read(accepted.ref)[0] / "state.bin").read_bytes() == b"first"


@pytest.mark.parametrize("failure", ["files", "bytes", "symlink", "fifo"])
def test_storage_bounds_reject_before_creating_destination(
    tmp_path: Path, contracts: ContractRegistry, failure: str
) -> None:
    store = FileArtifactStore(tmp_path / "artifacts", contracts)
    source = tmp_path / "source"
    draft = payload(source, b"12345")
    if failure == "files":
        (source / "other.bin").write_bytes(b"x")
        draft = draft.model_copy(
            update={"files": {**draft.files, "other.bin": "application/octet-stream"}}
        )
    elif failure in {"symlink", "fifo"}:
        (source / "state.bin").unlink()
        if failure == "symlink":
            (source / "state.bin").symlink_to(source / "missing")
        else:
            os.mkfifo(source / "state.bin")
    limits = PublicationLimits(
        max_files=1, max_payload_bytes=4 if failure == "bytes" else 10, max_manifest_bytes=4096
    )
    with pytest.raises(ValueError):
        store.publish(draft, source, PRODUCER, (), "attempt", "checkpoint", limits=limits)
    assert not store.root.exists()


def test_source_growth_after_preflight_is_bounded_and_never_completed(
    tmp_path: Path, contracts: ContractRegistry, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = FileArtifactStore(tmp_path / "artifacts", contracts)
    source = tmp_path / "source"
    draft = payload(source, b"12345")
    original_copy = storage_module._copy_pinned

    def grow_then_copy(original: Path, target: Path, size: int) -> tuple[str, int]:
        original.write_bytes(b"123456789")
        return original_copy(original, target, size)

    monkeypatch.setattr(storage_module, "_copy_pinned", grow_then_copy)
    with pytest.raises(ValueError, match="grew during publication"):
        store.publish(
            draft,
            source,
            PRODUCER,
            (),
            "attempt",
            "checkpoint",
            limits=PublicationLimits(max_files=1, max_payload_bytes=5, max_manifest_bytes=4096),
        )
    copied = store.root / "attempts/attempt/checkpoint/payload/state.bin"
    assert copied.read_bytes() == b"12345"
    assert not list(store.root.rglob("artifact.json"))


@pytest.mark.parametrize(
    ("mutated", "message"),
    [(b"123456", "grew"), (b"1234", "shrank"), (b"other", "changed")],
)
def test_source_mutation_after_copy_is_rejected_before_completion(
    tmp_path: Path,
    contracts: ContractRegistry,
    monkeypatch: pytest.MonkeyPatch,
    mutated: bytes,
    message: str,
) -> None:
    store = FileArtifactStore(tmp_path / "artifacts", contracts)
    source = tmp_path / "source"
    draft = payload(source, b"12345")
    original_read = storage_module._read_pinned

    def mutate_after_copy(stream: BinaryIO, size: int, writer: BinaryIO | None = None) -> str:
        checksum = original_read(stream, size, writer)
        if writer is not None:
            (source / "state.bin").write_bytes(mutated)
        return checksum

    monkeypatch.setattr(storage_module, "_read_pinned", mutate_after_copy)
    with pytest.raises(ValueError, match=message):
        store.publish(
            draft,
            source,
            PRODUCER,
            (),
            "attempt",
            "checkpoint",
            limits=PublicationLimits(max_files=1, max_payload_bytes=5, max_manifest_bytes=4096),
        )
    assert not list(store.root.rglob("artifact.json"))
    assert (store.root / "attempts/attempt/checkpoint/payload/state.bin").read_bytes() == b"12345"


def test_manifest_encoding_is_canonical_and_bounded(
    tmp_path: Path, contracts: ContractRegistry
) -> None:
    source = tmp_path / "source"
    draft = payload(source).model_copy(update={"metadata": {"label": "é漢字"}})
    store = FileArtifactStore(tmp_path / "artifacts", contracts)
    limits = PublicationLimits(max_files=1, max_payload_bytes=100, max_manifest_bytes=4096)
    ref = store.publish(draft, source, PRODUCER, (), "good", "checkpoint", limits=limits)
    _, manifest = store.read(ref)
    assert (store.root / ref.path / "artifact.json").read_bytes() == manifest.encode()
    with pytest.raises(ValueError, match="manifest allocation"):
        store.publish(
            draft,
            source,
            PRODUCER,
            (),
            "oversized",
            "checkpoint",
            limits=limits.model_copy(update={"max_manifest_bytes": 10}),
        )
    assert not (store.root / "attempts/oversized/checkpoint/artifact.json").exists()


class Params(Record):
    value: int = 1


def make_registry(action: Callable[[TaskContext], None]) -> OperationRegistry:
    contracts = ContractRegistry()
    contracts.register(CONTRACT, validate)
    registry = OperationRegistry(contracts)

    def bind(raw: BaseModel, base: Path) -> BoundParameters:
        return BoundParameters(raw, raw.model_dump(mode="json"))

    def execute(context: TaskContext, raw: BaseModel) -> dict[str, ArtifactDraft]:
        action(context)
        return {"output": payload(context.workdir / "output", b"completed")}

    registry.register(
        Operation(
            name=PRODUCER.operation,
            parameters=Params,
            bind=bind,
            execute=execute,
            inputs={},
            outputs={"output": Port(kind="checkpoint", contract=CONTRACT)},
            code_sha256=PRODUCER.code_sha256,
            environment_sha256=PRODUCER.environment_sha256,
        )
    )
    return registry


def test_runner_uses_exact_store_and_retains_checkpoint_after_task_failure(tmp_path: Path) -> None:
    publications: list[CheckpointPublication] = []
    contexts: list[TaskContext] = []

    def interrupt(context: TaskContext) -> None:
        contexts.append(context)
        assert context.checkpoints is not None
        source = context.workdir / "staged"
        draft = payload(source)
        publications.append(context.checkpoints.publish(draft, source))
        context.log("accepted checkpoint")
        raise RuntimeError("interrupted after checkpoint")

    registry = make_registry(interrupt)
    events: list[str] = []

    class RecordingStore(FileArtifactStore):
        def _commit(self, directory: Path) -> None:
            super()._commit(directory)
            events.append("manifest" if (directory / "artifact.json").exists() else "payload")

    store = RecordingStore(tmp_path / "shared-artifacts", registry.contracts)
    limits = CheckpointLimits()
    runner = LocalRunner(tmp_path / "workspace", registry, store, checkpoint_limits=limits)
    spec = PipelineSpec(
        apiVersion="mivern.pipeline/v1",
        kind="Pipeline",
        name="checkpoint failure",
        steps={"train": StepSpec(operation=PRODUCER.operation)},
    )
    with pytest.raises(RuntimeError, match="interrupted after checkpoint"):
        runner.run_spec(spec, base_dir=tmp_path, run_id="failed", log=events.append)
    assert events == ["payload", "manifest", "accepted checkpoint"]
    assert runner.checkpoint_limits is limits
    assert publications[0].source_root == store.root
    root, manifest = store.read(publications[0].ref)
    assert (root / "state.bin").read_bytes() == b"opaque-state"
    task = runner.state.task("failed", "train")
    assert manifest.producer == registry.require(PRODUCER.operation).producer(task["task_key"])
    assert task["status"] == "failed"
    assert task["outputs_json"] is None
    assert len(contexts) == 1
    assert len(list(store.root.rglob("artifact.json"))) == 1


def test_none_preserves_missing_checkpoint_capability_and_budget_binds_worker_key(
    tmp_path: Path,
) -> None:
    contexts: list[TaskContext] = []
    registry = make_registry(contexts.append)
    runner = LocalRunner(tmp_path / "workspace", registry)
    spec = PipelineSpec(
        apiVersion="mivern.pipeline/v1",
        kind="Pipeline",
        name="local fallback",
        steps={"train": StepSpec(operation=PRODUCER.operation)},
    )
    assert runner.run_spec(spec, base_dir=tmp_path)["status"] == "succeeded"
    assert runner.checkpoint_limits is None
    assert contexts[0].checkpoints is None

    def worker_key(limits: CheckpointLimits | None) -> str:
        selected = LocalRunner(tmp_path / "key-workspace", registry, checkpoint_limits=limits)
        return OperationTaskAdapter(
            operation_name=PRODUCER.operation,
            parameters_model=Params,
            registry=registry,
            runner=selected,
        ).worker_key

    assert worker_key(None) != worker_key(CheckpointLimits())
    assert worker_key(CheckpointLimits()) == worker_key(CheckpointLimits())
    assert worker_key(CheckpointLimits()) != worker_key(CheckpointLimits(max_payload_bytes=100))
