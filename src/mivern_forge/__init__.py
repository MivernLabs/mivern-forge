"""Mivern Forge: callable pipelines backed by verified artifacts and explicit execution."""

from typing import TYPE_CHECKING

from mivern_forge.comparison import RunComparison, ScoreComparison, StepComparison
from mivern_forge.compute.records import Compute
from mivern_forge.evaluation import Evaluation, Metric, Score
from mivern_forge.pipeline.authoring import Pipeline, PipelineResult, Step
from mivern_forge.pipeline.bindings import DatasetBinding, DatasetMetadata, Preparation, Resolve
from mivern_forge.pipeline.files import ArtifactLimits, DirectoryExport, FileExport
from mivern_forge.pipeline.runner import ReplayRefused, UnsettledStep
from mivern_forge.pruning import PrunePreview
from mivern_forge.pruning_delete import PruneReport
from mivern_forge.publishing import PublishPreview, PublishReceipt
from mivern_forge.release import ReleaseBundle
from mivern_forge.workspace import Workspace

if TYPE_CHECKING:
    from mivern_forge.compute.checkpoints import complete_checkpoint

__all__ = [
    "ArtifactLimits",
    "Compute",
    "DatasetBinding",
    "DatasetMetadata",
    "DirectoryExport",
    "Evaluation",
    "FileExport",
    "Metric",
    "Pipeline",
    "PipelineResult",
    "Preparation",
    "PrunePreview",
    "PruneReport",
    "PublishPreview",
    "PublishReceipt",
    "ReleaseBundle",
    "ReplayRefused",
    "Resolve",
    "RunComparison",
    "Score",
    "ScoreComparison",
    "Step",
    "StepComparison",
    "UnsettledStep",
    "Workspace",
    "complete_checkpoint",
]


def __getattr__(name: str) -> object:
    if name == "complete_checkpoint":
        from mivern_forge.compute.checkpoints import complete_checkpoint

        return complete_checkpoint
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
