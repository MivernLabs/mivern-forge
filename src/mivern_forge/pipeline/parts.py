"""The parts of a step with ``each``, which runs once for every value of a list.

Each different value has a hidden step in the run, with its own attempts and its own result.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import dataclass

from pydantic import JsonValue

from mivern_forge.pipeline.artifacts import canonical_bytes

# The most values that ``each`` takes for one step.
MAX_PARTS = 10_000


def part_name(step: str, position: int) -> str:
    """Name the hidden step of a part. The name of a user's step cannot have a colon."""
    return f"{step}:{position}"


def is_part(name: str) -> bool:
    return ":" in name


def owning_step(name: str) -> str:
    """Return the step that a part belongs to. Any other step belongs to itself."""
    return name.partition(":")[0]


def part_position(name: str) -> int:
    return int(name.partition(":")[2])


@dataclass(frozen=True)
class PartList:
    """The values of ``each`` in order. Equal values share the part at their first position."""

    values: tuple[JsonValue, ...]
    first: tuple[int, ...]

    @classmethod
    def of(cls, values: Sequence[JsonValue]) -> PartList:
        seen: dict[bytes, int] = {}
        first = tuple(
            seen.setdefault(canonical_bytes(value), index) for index, value in enumerate(values)
        )
        return cls(tuple(values), first)

    @classmethod
    def load(cls, values: str, first: str) -> PartList:
        return cls(tuple(json.loads(values)), tuple(json.loads(first)))

    @property
    def encoded(self) -> str:
        """Return the values as JSON text, which also tells 1 from 1.0 and true."""
        return canonical_bytes(list(self.values)).decode()

    @property
    def positions(self) -> tuple[int, ...]:
        """Return the position of each different value."""
        return tuple(dict.fromkeys(self.first))

    def names(self, step: str) -> list[str]:
        """Return the part of every position. A part can be there more than once."""
        return [part_name(step, position) for position in self.first]
