"""Runner-owned metadata and full-input validation stages for dataset bindings."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Literal

from pydantic import JsonValue

from mivern_forge.adapters.base import Adapter, CallBinding, current_task_context
from mivern_forge.datasets.contracts import (
    DatasetDescription,
    DatasetRequirement,
    validate_dataset,
)
from mivern_forge.datasets.table import DatasetInput
from mivern_forge.pipeline.artifacts import canonical_bytes


class DatasetChecks(Adapter):
    cache: Literal["reuse", "never"] = "reuse"
    replay_safe = True
    packages = ("pyarrow",)

    def configuration(self) -> dict[str, JsonValue]:
        return {}

    def bind(self, method: str, arguments: Mapping[str, JsonValue], base_dir: Path) -> CallBinding:
        return CallBinding(
            dict(arguments),
            {"arguments": dict(arguments), "checks": "deferred_until_input_artifacts"},
        )

    def describe(self, dataset: DatasetInput) -> DatasetDescription:
        """Expose measured schema without exposing row values to a resolver."""
        current_task_context().check_cancelled()
        return dataset.describe()

    def validate(
        self,
        dataset: DatasetInput,
        fields: dict[str, str] | None,
        requirements: list[dict[str, JsonValue]],
    ) -> dict[str, JsonValue]:
        """Validate the prepared source before projection or trainer allocation."""
        context = current_task_context()
        context.check_cancelled()
        selected = dict(fields or {})
        reports: list[JsonValue] = []
        for specification in requirements:
            requirement = DatasetRequirement.model_validate_json(canonical_bytes(specification))
            report = validate_dataset(
                dataset, selected or None, requirement, check_cancelled=context.check_cancelled
            )
            mapping = report["fields"]
            if not isinstance(mapping, dict) or any(
                not isinstance(value, str) for value in mapping.values()
            ):
                raise ValueError("Dataset validation returned an invalid field mapping")
            selected.update({name: str(value) for name, value in mapping.items()})
            reports.append(report)
        if not selected:
            selected = {name: name for name in dataset.describe().columns}
        dataset.select(selected)  # Check mapping even without semantic requirements.
        unused = sorted(set(dataset.physical_schema.names) - set(selected.values()))
        context.log(f"Dataset binding fields={selected!r}; unused_columns={unused!r}")
        return {"fields": dict(selected), "reports": reports, "unused_columns": unused}
