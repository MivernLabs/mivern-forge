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
