"""Match a misspelled name without changing the requested input."""

from __future__ import annotations

from collections.abc import Iterable


def _distance(left: str, right: str) -> int:
    """Count insertions, deletions, substitutions and adjacent transpositions."""
    previous_previous: list[int] = []
    previous = list(range(len(right) + 1))
    for i, char in enumerate(left, 1):
        row = [i]
        for j, other in enumerate(right, 1):
            distance = min(previous[j] + 1, row[j - 1] + 1, previous[j - 1] + (char != other))
            if i > 1 and j > 1 and char == right[j - 2] and other == left[i - 2]:
                distance = min(distance, previous_previous[j - 2] + 1)
            row.append(distance)
        previous_previous, previous = previous, row
    return previous[-1]


def suggest(name: str, choices: Iterable[str]) -> str | None:
    if not name:
        return None
    matches: list[tuple[int, str]] = []
    for choice in choices:
        if not choice or choice == name:
            continue
        difference = abs(len(choice) - len(name))
        if choice.startswith(name) or name.startswith(choice):
            matches.append((difference, choice))
            continue
        limit = 1 if min(len(name), len(choice)) <= 3 else 2
        if difference <= limit:
            distance = _distance(name, choice)
            if distance <= limit:
                matches.append((distance, choice))
    return min(matches)[1] if matches else None


class UnknownRun(ValueError):
    def __init__(self, run_id: str) -> None:
        super().__init__(f"Unknown pipeline run: {run_id}")
        self.run_id = run_id

    def __reduce__(self) -> tuple[type[UnknownRun], tuple[str]]:
        return type(self), (self.run_id,)


class UnknownStep(ValueError):
    def __init__(self, message: str, step: str, choices: Iterable[str]) -> None:
        super().__init__(message)
        self.step = step
        self.choices = tuple(choices)

    def __reduce__(self) -> tuple[type[UnknownStep], tuple[str, str, tuple[str, ...]]]:
        return type(self), (str(self), self.step, self.choices)
