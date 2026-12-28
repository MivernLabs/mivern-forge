"""Mivern Forge: callable pipelines backed by verified artifacts and explicit execution."""

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from mivern_forge.adapters.base import Adapter, ModelExport, current_task_context
    from mivern_forge.comparison import RunComparison, ScoreComparison, StepComparison
    from mivern_forge.compute.checkpoints import complete_checkpoint
    from mivern_forge.compute.images import LockedImage
    from mivern_forge.compute.profile import load_profile
    from mivern_forge.compute.records import Compute
    from mivern_forge.evaluation import Evaluation, Metric, Score
    from mivern_forge.pipeline.authoring import Pipeline, PipelineResult, Step
    from mivern_forge.pipeline.bindings import DatasetBinding, DatasetMetadata, Preparation, Resolve
    from mivern_forge.pipeline.carry import (
        CarriedGroup,
        CarriedStep,
        CarriedStepParts,
        CarryNotConfirmed,
        CarryPreview,
    )
    from mivern_forge.pipeline.files import ArtifactLimits, DirectoryExport, FileExport
    from mivern_forge.pipeline.runner import ReplayRefused, UnsettledStep
    from mivern_forge.pruning import PrunePreview
    from mivern_forge.pruning_delete import PruneReport
    from mivern_forge.publishing import PublishPreview, PublishReceipt
    from mivern_forge.ranking import RankedEntry, RankingCarry, RunRanking
    from mivern_forge.release import ReleaseBundle
    from mivern_forge.workspace import Workspace

__all__ = [
    "Adapter",
    "ArtifactLimits",
    "CarriedGroup",
    "CarriedStep",
    "CarriedStepParts",
    "CarryNotConfirmed",
    "CarryPreview",
    "Compute",
    "DatasetBinding",
    "DatasetMetadata",
    "DirectoryExport",
    "Evaluation",
    "FileExport",
    "LockedImage",
    "Metric",
    "ModelExport",
    "Pipeline",
    "PipelineResult",
    "Preparation",
    "PrunePreview",
    "PruneReport",
    "PublishPreview",
    "PublishReceipt",
    "RankedEntry",
    "RankingCarry",
    "ReleaseBundle",
    "ReplayRefused",
    "Resolve",
    "RunComparison",
    "RunRanking",
    "Score",
    "ScoreComparison",
    "Step",
    "StepComparison",
    "UnsettledStep",
    "Workspace",
    "complete_checkpoint",
    "current_task_context",
    "load_profile",
]

_EXPORT_MODULES = {
    "Adapter": "mivern_forge.adapters.base",
    "ArtifactLimits": "mivern_forge.pipeline.files",
    "CarriedGroup": "mivern_forge.pipeline.carry",
    "CarriedStep": "mivern_forge.pipeline.carry",
    "CarriedStepParts": "mivern_forge.pipeline.carry",
    "CarryNotConfirmed": "mivern_forge.pipeline.carry",
    "CarryPreview": "mivern_forge.pipeline.carry",
    "Compute": "mivern_forge.compute.records",
    "DatasetBinding": "mivern_forge.pipeline.bindings",
    "DatasetMetadata": "mivern_forge.pipeline.bindings",
    "DirectoryExport": "mivern_forge.pipeline.files",
    "Evaluation": "mivern_forge.evaluation",
    "FileExport": "mivern_forge.pipeline.files",
    "LockedImage": "mivern_forge.compute.images",
    "Metric": "mivern_forge.evaluation",
    "ModelExport": "mivern_forge.adapters.base",
    "Pipeline": "mivern_forge.pipeline.authoring",
    "PipelineResult": "mivern_forge.pipeline.authoring",
    "Preparation": "mivern_forge.pipeline.bindings",
    "PrunePreview": "mivern_forge.pruning",
    "PruneReport": "mivern_forge.pruning_delete",
    "PublishPreview": "mivern_forge.publishing",
    "PublishReceipt": "mivern_forge.publishing",
    "RankedEntry": "mivern_forge.ranking",
    "RankingCarry": "mivern_forge.ranking",
    "ReleaseBundle": "mivern_forge.release",
    "ReplayRefused": "mivern_forge.pipeline.runner",
    "Resolve": "mivern_forge.pipeline.bindings",
    "RunComparison": "mivern_forge.comparison",
    "RunRanking": "mivern_forge.ranking",
    "Score": "mivern_forge.evaluation",
    "ScoreComparison": "mivern_forge.comparison",
    "Step": "mivern_forge.pipeline.authoring",
    "StepComparison": "mivern_forge.comparison",
    "UnsettledStep": "mivern_forge.pipeline.runner",
    "Workspace": "mivern_forge.workspace",
    "complete_checkpoint": "mivern_forge.compute.checkpoints",
    "current_task_context": "mivern_forge.adapters.base",
    "load_profile": "mivern_forge.compute.profile",
}


def __getattr__(name: str) -> object:
    module_name = _EXPORT_MODULES.get(name)
    if module_name is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")

    from importlib import import_module

    try:
        value = getattr(import_module(module_name), name)
    except AttributeError as error:
        # AttributeError means a missing public name to Python's import machinery.
        raise ImportError(f"Cannot load {__name__}.{name} from {module_name}") from error
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | _EXPORT_MODULES.keys())
