"""Graph execution adapters compose existing execution engines and ownership protocols."""

from __future__ import annotations

from abc import ABC, abstractmethod
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from mivern_forge.pipeline.authoring import Pipeline, PipelineResult


class ExecutionAdapter(ABC):
    @abstractmethod
    def run(
        self, pipeline: Pipeline, *, workspace: str | Path, run_id: str | None, resume: bool
    ) -> PipelineResult:
        """Execute a graph and return only verified completed outputs."""


class LocalExecutor(ExecutionAdapter):
    def __init__(self, concurrency: int = 1) -> None:
        if type(concurrency) is not int or not 1 <= concurrency <= 64:
            raise ValueError("Local concurrency must be an integer between 1 and 64")
        self.concurrency = concurrency

    def run(
        self, pipeline: Pipeline, *, workspace: str | Path, run_id: str | None, resume: bool
    ) -> PipelineResult:
        return pipeline._run_local(
            workspace, concurrency=self.concurrency, run_id=run_id, resume=resume
        )
