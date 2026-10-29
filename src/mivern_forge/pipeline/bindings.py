"""Dataset input declarations shared by Python and file-based authoring."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Literal

if TYPE_CHECKING:
    from mivern_forge.datasets.contracts import DatasetRequirement


@dataclass(frozen=True)
class Preparation:
    operation: Callable[..., object]
    inputs: Mapping[str, object] = field(default_factory=dict)
    input_name: str = "dataset"
    code_dependencies: Sequence[Path] = ()
    packages: Sequence[str] = ()
    cache: Literal["reuse", "never"] | None = None
    replay_safe: bool = False
    _source_identity: tuple[tuple[Path, ...], str] = field(init=False, repr=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "_source_identity", _pin(self.operation, self.code_dependencies))


@dataclass(frozen=True)
class Resolve:
    operation: Callable[..., object]
    inputs: Mapping[str, object] = field(default_factory=dict)
    input_name: str = "info"
    code_dependencies: Sequence[Path] = ()
    packages: Sequence[str] = ()
    cache: Literal["reuse", "never"] | None = None
    replay_safe: bool = False
    _source_identity: tuple[tuple[Path, ...], str] = field(init=False, repr=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "_source_identity", _pin(self.operation, self.code_dependencies))


@dataclass(frozen=True)
class DatasetMetadata:
    source: object


@dataclass(frozen=True)
class DatasetBinding:
    source: object
    fields: Mapping[str, str] | Resolve | object | None = None
    prepare: Sequence[Preparation] = ()
    requirement: DatasetRequirement | None = None


def _pin(
    operation: Callable[..., object], dependencies: Sequence[Path]
) -> tuple[tuple[Path, ...], str]:
    from mivern_forge.pipeline.authoring import _source_paths
    from mivern_forge.pipeline.operations import code_identity

    paths = _source_paths(operation, dependencies)
    return paths, code_identity(*paths)


def verify_stage(stage: Preparation | Resolve) -> None:
    if _pin(stage.operation, stage.code_dependencies) != stage._source_identity:
        raise ValueError("Dataset stage source changed since declaration; reload the pipeline")
