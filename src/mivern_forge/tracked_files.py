"""Read local tracked-file labels from saved runs and compare their content pins."""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

from mivern_forge.pipeline.artifacts import SHA256, Record
from mivern_forge.pipeline.planning import step_reference

if TYPE_CHECKING:
    from collections.abc import Mapping

    from mivern_forge.workspace import RunRecord

# Older readers accept an open map of strings in run_details.source_json.
TRACKED_FILE_PREFIX = "tracked-file:"
_READERS = {
    ("mivern_forge.adapters.files", "FilesAdapter.read"),
    ("mivern_forge.adapters.files", "FilesAdapter.read_folder"),
    ("mivern_forge.adapters.datasets.pandas", "PandasAdapter.read_csv"),
    ("mivern_forge.adapters.datasets.pandas", "PandasAdapter.read_parquet"),
}


class TrackedFile(Record):
    path: str | None
    sha256: str


class TrackedFileChange(Record):
    step: str
    before: TrackedFile | None
    after: TrackedFile | None


def tracked_files(run: RunRecord, step: str | None = None) -> dict[str, TrackedFile]:
    """Read pins from the plan and path labels from the run that declared them."""
    found: dict[str, TrackedFile] = {}
    seen: set[str] = set()
    pending = list(run.steps) if step is None else [step]
    source = run.source or {}
    while pending:
        name = pending.pop()
        if name in seen:
            continue
        seen.add(name)
        entry = run.plan_entry(name) or {}
        for field in ("inputs", "each"):
            inputs = entry.get(field)
            if isinstance(inputs, dict):
                pending.extend(
                    step_reference(value)[0]
                    for value in inputs.values()
                    if isinstance(value, str) and value.startswith("step://")
                )
        params = entry.get("params")
        if not isinstance(params, dict):
            continue
        binding = params.get("binding")
        pinned = binding if isinstance(binding, dict) else {}
        # PandasAdapter keeps its pin next to the size of the file.
        nested = pinned.get("source")
        pin = (nested if isinstance(nested, dict) else pinned).get("sha256")
        if not isinstance(pin, str) or not re.fullmatch(SHA256, pin):
            continue
        path = source.get(TRACKED_FILE_PREFIX + name)
        callable_state = params.get("callable")
        # The callable is already identified in plans from before paths were saved.
        if path is not None or (
            isinstance(callable_state, dict)
            and (callable_state.get("origin"), callable_state.get("function")) in _READERS
        ):
            found[name] = TrackedFile(path=path, sha256=pin)
    return dict(sorted(found.items()))


def changed_tracked_files(
    before: Mapping[str, TrackedFile], after: Mapping[str, TrackedFile]
) -> tuple[TrackedFileChange, ...]:
    changes = []
    for step in sorted(before.keys() | after.keys()):
        left, right = before.get(step), after.get(step)
        if left is None or right is None or left.sha256 != right.sha256:
            changes.append(TrackedFileChange(step=step, before=left, after=right))
    return tuple(changes)
