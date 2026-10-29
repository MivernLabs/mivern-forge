"""Graph execution adapters compose existing execution engines and ownership protocols."""

from __future__ import annotations

from abc import ABC, abstractmethod
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from mivern_forge.pipeline.authoring import Pipeline, PipelineResult
    from mivern_forge.pipeline.planning import CompiledPlan


class ExecutionAdapter(ABC):
    def plan(self, pipeline: Pipeline, *, workspace: str | Path) -> CompiledPlan:
        """Plan in this executor's environment; local execution is the default."""
        return pipeline._plan_local(workspace)

    @abstractmethod
    def run(
        self, pipeline: Pipeline, *, workspace: str | Path, run_id: str | None, resume: bool
    ) -> PipelineResult:
        """Execute a graph and return only verified completed outputs."""
