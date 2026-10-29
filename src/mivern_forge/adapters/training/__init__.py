"""Public training adapter integrations; implementations live in separate modules."""

from typing import TYPE_CHECKING

from mivern_forge.adapters.training.request import TrainingRequest

if TYPE_CHECKING:
    from mivern_forge.adapters.training.sentence_transformers import (
        SentenceTransformersAdapter,
        SentenceTransformersTrainConfig,
    )

__all__ = ["SentenceTransformersAdapter", "SentenceTransformersTrainConfig", "TrainingRequest"]


def __getattr__(name: str) -> object:
    if name in {"SentenceTransformersAdapter", "SentenceTransformersTrainConfig"}:
        from mivern_forge.adapters.training import sentence_transformers

        return getattr(sentence_transformers, name)
    raise AttributeError(name)
