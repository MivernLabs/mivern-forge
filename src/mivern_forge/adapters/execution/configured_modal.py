"""A YAML-selected Modal executor that delays ownership setup until plan or run."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING

from pydantic import JsonValue

from mivern_forge.adapters.execution.base import ExecutionAdapter, single_worker_document
from mivern_forge.execution.modal_application import open_profiled_executor
from mivern_forge.execution.modal_profile import ModalProfile
from mivern_forge.pipeline.artifacts import digest

if TYPE_CHECKING:
    from mivern_forge.pipeline.authoring import Pipeline, PipelineResult
    from mivern_forge.pipeline.planning import CompiledPlan


@dataclass(frozen=True)
class _LaunchAuthority:
    document_sha256: str
    profile_key: str
    deadline: datetime
    run_id: str | None


class ConfiguredModalExecutor(ExecutionAdapter):
    """Keep declarative placement distinct from fresh caller-supplied launch authority."""

    def __init__(self, profile: ModalProfile, *, deadline: datetime) -> None:
        if deadline.utcoffset() is None:
            raise ValueError("Modal executor deadline requires a timezone")
        self.profile = ModalProfile.model_validate_json(profile.model_dump_json(warnings="error"))
        self.deadline = deadline
        self._authority: _LaunchAuthority | None = None
        self._planned_run_id: str | None = None

    @property
    def planned_run_id(self) -> str | None:
        """Logical run selected by the last successful hosted planning call."""
        return self._planned_run_id

    def authorize_launch(self, pipeline: Pipeline, *, run_id: str | None = None) -> None:
        """Authorize one call for this exact graph, profile, deadline and logical run."""
        if pipeline.executor is not self:
            raise ValueError("Launch authority requires the pipeline's selected executor")
        self._authority = _LaunchAuthority(
            digest(single_worker_document(pipeline)), self.profile.key, self.deadline, run_id
        )

    def _consume_authority(self, pipeline: Pipeline, run_id: str | None) -> bool:
        authority, self._authority = self._authority, None
        if authority is None:
            return False
        expected = _LaunchAuthority(
            digest(single_worker_document(pipeline)), self.profile.key, self.deadline, run_id
        )
        if authority != expected:
            raise ValueError("Pipeline selection changed after Modal launch authorization")
        return True

    def declaration(self) -> dict[str, JsonValue]:
        return {
            "type": "modal",
            "profile": self.profile.model_dump(mode="json"),
            "deadline": self.deadline.isoformat(),
        }

    def plan(self, pipeline: Pipeline, *, workspace: str | Path) -> CompiledPlan:
        executor = open_profiled_executor(
            self.profile,
            document=single_worker_document(pipeline),
            deadline=self.deadline,
            workspace=Path(workspace),
            allow_launch=self._consume_authority(pipeline, None),
        )
        plan = executor.plan(pipeline, workspace=workspace)
        self._planned_run_id = executor.run_id
        return plan

    def run(
        self, pipeline: Pipeline, *, workspace: str | Path, run_id: str | None, resume: bool
    ) -> PipelineResult:
        if resume:
            raise ValueError("Modal resume cannot restore discarded worker SQLite state")
        executor = open_profiled_executor(
            self.profile,
            document=single_worker_document(pipeline),
            deadline=self.deadline,
            workspace=Path(workspace),
            allow_launch=self._consume_authority(pipeline, run_id),
            run_id=run_id,
        )
        return executor.run(pipeline, workspace=workspace, run_id=run_id, resume=False)
