"""Graph execution adapters compose existing execution engines and ownership protocols."""

from __future__ import annotations

from abc import ABC, abstractmethod
from pathlib import Path
from typing import TYPE_CHECKING

from pydantic import JsonValue

if TYPE_CHECKING:
    from mivern_forge.pipeline.authoring import Pipeline, PipelineResult
    from mivern_forge.pipeline.planning import CompiledPlan


def single_worker_document(pipeline: Pipeline) -> dict[str, JsonValue]:
    """Export a pipeline that runs as a whole in one worker, which has one size for all steps."""
    document = pipeline.to_document()
    steps = document["steps"]
    assert isinstance(steps, dict)
    for name, step in steps.items():
        if isinstance(step, dict) and step.get("compute") is not None:
            raise ValueError(
                f"Step {name} asks for its own compute. The Modal executor runs the whole pipeline "
                "in one CPU container and cannot provide it. Remove compute from the step, or run "
                "the pipeline with the local executor."
            )
    return document


class ExecutionAdapter(ABC):
    def plan(self, pipeline: Pipeline, *, workspace: str | Path) -> CompiledPlan:
        """Plan in this executor's environment; local execution is the default."""
        return pipeline._plan_local(workspace)

    @abstractmethod
    def run(
        self, pipeline: Pipeline, *, workspace: str | Path, run_id: str | None, resume: bool
    ) -> PipelineResult:
        """Execute a graph and return only verified completed outputs."""
