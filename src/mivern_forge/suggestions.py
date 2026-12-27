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
    """Return the closest choice, or nothing if several are equally close."""
    matches: list[tuple[int, bool, str]] = []
    longer = 0
    for choice in set(choices) - {name, ""}:
        shortest = min(len(name), len(choice))
        difference = abs(len(choice) - len(name))
        if choice.startswith(name) and shortest < 3:
            continue
        if shortest >= 3 and (choice.startswith(name) or name.startswith(choice)):
            longer += choice.startswith(name)
            matches.append((difference, False, choice))
            continue
        limit = 1 if shortest <= 3 else 2
        if difference <= limit:
            distance = _distance(name, choice)
            if distance <= limit:
                matches.append((distance, True, choice))
    matches.sort()
    if not matches or longer > 1 or [item[:2] for item in matches[:2]] == [matches[0][:2]] * 2:
        return None
    return matches[0][2]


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


class UnknownInput(ValueError):
    def __init__(self, message: str, name: str, choices: Iterable[str]) -> None:
        super().__init__(message)
        self.name = name
        self.choices = tuple(choices)

    def __reduce__(self) -> tuple[type[UnknownInput], tuple[str, str, tuple[str, ...]]]:
        return type(self), (str(self), self.name, self.choices)
