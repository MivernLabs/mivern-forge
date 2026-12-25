"""Requests shared by Python authoring and resolved training adapter calls."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field

from pydantic import BaseModel, JsonValue


@dataclass(frozen=True)
class TrainingRequest:
    """Bind a dataset declaration and recipe; execution receives a resolved DatasetInput.

    The dataset is intentionally broad at the authoring boundary: it may refer to
    an upstream task or a dataset binding. The compiler resolves those references
    before invoking a training adapter, which validates its execution input.

    ``model`` is the output of a step that gives a model, or the ArtifactRef of one. The trainer
    gets a ModelExport with its verified files.
    """

    dataset: object
    recipe: Mapping[str, JsonValue] | BaseModel = field(default_factory=dict)
    model: object = None
