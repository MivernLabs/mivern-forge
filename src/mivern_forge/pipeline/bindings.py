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
    # The folder of the Python file that a YAML document names for the function.
    _source_folder: Path | None = field(default=None, repr=False, kw_only=True)

    def __post_init__(self) -> None:
        # A relative path starts at the current folder, as for a step.
        paths = tuple(path.resolve() for path in self.code_dependencies)
        object.__setattr__(self, "code_dependencies", paths)


@dataclass(frozen=True)
class Resolve:
    operation: Callable[..., object]
    inputs: Mapping[str, object] = field(default_factory=dict)
    input_name: str = "info"
    code_dependencies: Sequence[Path] = ()
    packages: Sequence[str] = ()
    cache: Literal["reuse", "never"] | None = None
    replay_safe: bool = False
    # The folder of the Python file that a YAML document names for the function.
    _source_folder: Path | None = field(default=None, repr=False, kw_only=True)

    def __post_init__(self) -> None:
        # A relative path starts at the current folder, as for a step.
        paths = tuple(path.resolve() for path in self.code_dependencies)
        object.__setattr__(self, "code_dependencies", paths)


@dataclass(frozen=True)
class DatasetMetadata:
    source: object


@dataclass(frozen=True)
class DatasetBinding:
    source: object
    fields: Mapping[str, str] | Resolve | object | None = None
    prepare: Sequence[Preparation] = ()
    requirement: DatasetRequirement | None = None
