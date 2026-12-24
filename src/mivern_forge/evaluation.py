"""Declare the scores and protocol of a callable evaluation step."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import KW_ONLY
from typing import Annotated

from pydantic import ConfigDict, Field, JsonValue, model_validator
from pydantic.dataclasses import dataclass

from mivern_forge.pipeline.artifacts import canonical_bytes

_STRICT = ConfigDict(extra="forbid", strict=True, revalidate_instances="always")
_Nonempty = Annotated[str, Field(pattern=r"\S")]


@dataclass(frozen=True, config=_STRICT)
class Metric:
    """A name and version identify the definition. The direction determines which value wins."""

    name: _Nonempty
    version: _Nonempty
    higher_is_better: bool


@dataclass(frozen=True, config=_STRICT)
class Score:
    """A value and the coverage for one metric and scope."""

    metric: Metric
    value: Annotated[float, Field(allow_inf_nan=False)] | None
    _: KW_ONLY
    evaluated: Annotated[int, Field(ge=0)]
    expected: Annotated[int, Field(ge=0)]
    scope: _Nonempty = "all"
    reason: _Nonempty | None = None

    @model_validator(mode="after")
    def check_coverage(self) -> Score:
        if self.evaluated > self.expected:
            raise ValueError("Evaluated count exceeds expected count")
        if self.value is not None and self.evaluated == 0:
            raise ValueError("A score with a value requires at least one evaluated item")
        if (self.evaluated < self.expected or self.value is None) and self.reason is None:
            raise ValueError("A partial or unmeasured score requires a reason")
        return self


@dataclass(frozen=True, config=_STRICT)
class Evaluation:
    """Scores for a benchmark artifact input, under the protocol declared in settings."""

    benchmark: _Nonempty
    settings: Mapping[str, JsonValue]
    scores: Annotated[Sequence[Score], Field(min_length=1)]

    @model_validator(mode="after")
    def check_definitions(self) -> Evaluation:
        canonical_bytes(self.settings)
        definitions: dict[str, Metric] = {}
        seen: set[tuple[str, str]] = set()
        for score in self.scores:
            metric = score.metric
            if definitions.setdefault(metric.name, metric) != metric:
                raise ValueError(f"Conflicting definitions for metric {metric.name!r}")
            pair = (metric.name, score.scope)
            if pair in seen:
                raise ValueError(
                    f"Duplicate score for metric {metric.name!r}, scope {score.scope!r}"
                )
            seen.add(pair)
        object.__setattr__(self, "scores", tuple(self.scores))
        return self
