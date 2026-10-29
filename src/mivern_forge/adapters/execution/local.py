"""Bounded local graph execution through the existing runner."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from mivern_forge.adapters.execution.base import ExecutionAdapter

if TYPE_CHECKING:
    from mivern_forge.pipeline.authoring import Pipeline, PipelineResult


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
