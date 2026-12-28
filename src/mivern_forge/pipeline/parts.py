"""The parts of a step with ``each``, which runs once for every value of a list.

Each different value has a hidden step in the run, with its own attempts and its own result.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from pydantic import JsonValue

from mivern_forge.pipeline.artifacts import ordered_bytes

# The most values that ``each`` takes for one step.
MAX_PARTS = 10_000
# After this many different parts have failed, Forge starts no more and stops the running ones.
MAX_FAILED_PARTS = 10
# How many characters of a long value a message shows at each end. The end can name the file.
_SHOWN_END = 40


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


def belongs_to(name: str, step: str) -> bool:
    """Say whether ``name`` is this step or part, or a part of this step."""
    return step in (name, owning_step(name))


def part_reference(reference: str, position: int) -> str:
    """Refer to the result of one part, where ``reference`` names the output of its step."""
    step, slash, output = reference.removeprefix("step://").partition("/")
    return f"step://{part_name(step, position)}{slash}{output}"


def linked_inputs(steps: Mapping[str, Any], name: str) -> dict[str, str]:
    """Return the parameter of ``each`` that takes the results of another step with ``each``.

    ``steps`` has the entries of a plan. Part 3 of the step then reads the result of part 3 of the
    other one. A list, or a reference to a step that returns one list, links no parts.
    """
    each = steps[name].get("each") or {}
    return {
        parameter: value
        for parameter, value in each.items()
        if isinstance(value, str)
        and steps[value.removeprefix("step://").partition("/")[0]].get("each")
    }


def first_list(steps: Mapping[str, Any], name: str) -> tuple[str, str, JsonValue]:
    """Return the step and the parameter that have the list of a step with ``each``.

    A step that is linked to the parts of another one has the list of that one. The last item is
    the list, or the reference to the step that returns it.
    """
    while linked := linked_inputs(steps, name):
        (reference,) = linked.values()
        name = reference.removeprefix("step://").partition("/")[0]
    ((parameter, values),) = steps[name]["each"].items()
    return name, parameter, values


def refuse_part_name(name: str) -> None:
    """Refuse the hidden name of a part where the user has to name a step."""
    step, colon, position = name.partition(":")
    if colon and position.isdecimal():
        raise ValueError(f"{name} is a part, not a step. Choose step {step} with --part {position}")


def choose_part(
    step: str, position: int, names: Sequence[str] | None, *, run_id: str, has_each: bool
) -> str:
    """Return the name of the part at a position of the list.

    ``names`` has the part of every position, or is None while the run does not know the list.
    """
    if not has_each:
        raise ValueError(f"Step {step} has no parts, because it does not use each")
    if names is None:
        raise ValueError(f"The list of step {step} is not known yet in run {run_id}")
    if not names:
        raise ValueError(f"The list of step {step} is empty, so the step has no parts")
    if type(position) is not int or not 0 <= position < len(names):
        raise ValueError(
            f"Step {step} has no part {position}. The positions in its list go from 0 to "
            f"{len(names) - 1}"
        )
    return names[position]


def equal_part_note(position: int, name: str) -> str | None:
    """Say which part stands for a position whose value is equal to an earlier one."""
    first = part_position(name)
    if first == position:
        return None
    return f"Position {position} has the same value as position {first}, so part {first} stands for both"


def shown_value(value: JsonValue, *, end: int = _SHOWN_END) -> str:
    """Write the value of a part for a message, without the middle of a long one."""
    text = ordered_bytes(value).decode()
    if end > 0 and len(text) > 2 * end + len("..."):
        return f"{text[:end]}...{text[-end:]}"
    return text


def step_names(names: Iterable[str]) -> list[str]:
    """Name steps for a message, with several parts of one step as a count."""
    parts: dict[str, list[str]] = {}
    for name in names:
        parts.setdefault(owning_step(name), []).append(name)
    return [
        f"{step} ({len(group)} parts)" if len(group) > 1 else group[0]
        for step, group in parts.items()
    ]


@dataclass(frozen=True)
class PartList:
    """The values of ``each`` in order. Equal values share the part at their first position.

    Two dictionaries are equal only if their entries have the same order.
    """

    values: tuple[JsonValue, ...]
    first: tuple[int, ...]

    @classmethod
    def of(cls, values: Sequence[JsonValue]) -> PartList:
        seen: dict[bytes, int] = {}
        first = tuple(
            seen.setdefault(ordered_bytes(value), index) for index, value in enumerate(values)
        )
        return cls(tuple(values), first)

    @classmethod
    def load(cls, values: str, first: str) -> PartList:
        return cls(tuple(json.loads(values)), tuple(json.loads(first)))

    @property
    def encoded(self) -> str:
        """Return the values as JSON text, which also tells 1 from 1.0 and true."""
        return ordered_bytes(list(self.values)).decode()

    @property
    def positions(self) -> tuple[int, ...]:
        """Return the position of each different value."""
        return tuple(dict.fromkeys(self.first))

    def names(self, step: str) -> list[str]:
        """Return the part of every position. A part can be there more than once."""
        return [part_name(step, position) for position in self.first]
