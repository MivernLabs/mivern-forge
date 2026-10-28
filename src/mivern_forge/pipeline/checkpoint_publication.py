"""Attempt-owned publication of bounded, application-defined checkpoint payloads."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from threading import Lock
from typing import Protocol

from pydantic import ConfigDict, Field

from mivern_forge.pipeline.artifacts import ArtifactDraft, ArtifactRef, Producer, Record
from mivern_forge.pipeline.storage import (
    FileArtifactStore,
    PublicationLimits,
    preflight_publication,
)


class CheckpointLimits(Record):
    """Trusted per-attempt allocations; applications may select different allocations."""

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    max_generations: int = Field(default=16, gt=0)
    max_payload_bytes: int = Field(default=8 * 1024**3, gt=0)
    max_files: int = Field(default=4096, gt=0)
    max_manifest_bytes: int = Field(default=4 * 1024**2, gt=0)


@dataclass(frozen=True)
class CheckpointPublication:
    source_root: Path
    ref: ArtifactRef


class CheckpointPublisher(Protocol):
    @property
    def remaining_payload_bytes(self) -> int: ...

    def publish(self, draft: ArtifactDraft, source: Path) -> CheckpointPublication: ...


class AttemptCheckpointPublisher:
    """Reserve capacity before publication and permanently stop after any failure.

    Publication uses the runner's exact store, including any mounted persistence guard.
    Checkpoint acceptance and native payload construction belong to the application.
    Overlapping calls are rejected before preflight; only the active call owns state.
    """

    def __init__(
        self,
        *,
        store: FileArtifactStore,
        producer: Producer,
        attempt_id: str,
        limits: CheckpointLimits,
        check_cancelled: Callable[[], None],
    ) -> None:
        self._store = store
        self._producer = producer
        self._attempt_id = attempt_id
        self._limits = limits
        self._check_cancelled = check_cancelled
        self._generations = 0
        self._reserved_bytes = 0
        self._failed = False
        self._publication_lock = Lock()

    @property
    def remaining_payload_bytes(self) -> int:
        return self._limits.max_payload_bytes - self._reserved_bytes

    def publish(self, draft: ArtifactDraft, source: Path) -> CheckpointPublication:
        if not self._publication_lock.acquire(blocking=False):
            raise ValueError("Checkpoint publication is already in progress")
        try:
            if self._failed:
                raise ValueError("Checkpoint publisher failed; no further publication is permitted")
            self._check_cancelled()
            if self._generations >= self._limits.max_generations:
                raise ValueError("Checkpoint generation allocation exhausted")
            limits = PublicationLimits(
                max_payload_bytes=self.remaining_payload_bytes,
                max_files=self._limits.max_files,
                max_manifest_bytes=self._limits.max_manifest_bytes,
            )
            sizes = preflight_publication(draft, source, limits)
            reserved_bytes = sum(sizes.values())
            generation = self._generations
            self._generations += 1
            self._reserved_bytes += reserved_bytes
            ref = self._store.publish(
                draft,
                source,
                self._producer,
                (),
                f"checkpoint-{self._attempt_id}-{generation:04d}",
                "checkpoint",
                limits=limits.model_copy(update={"max_payload_bytes": reserved_bytes}),
            )
            self._check_cancelled()
            return CheckpointPublication(source_root=self._store.root, ref=ref)
        except BaseException:
            self._failed = True
            raise
        finally:
            self._publication_lock.release()
