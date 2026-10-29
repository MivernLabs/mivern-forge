"""Consumer requirements describe roles, independently of physical table storage."""

from __future__ import annotations

import math
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Literal

from pydantic import BaseModel, ConfigDict, Field, JsonValue, model_validator

if TYPE_CHECKING:
    import pyarrow as pa

    from mivern_forge.datasets.table import DatasetInput


class _Record(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)


class RoleRequirement(_Record):
    kind: Literal["text", "text_list", "id", "number", "nonnull"] = "text"
    min_items: int = Field(default=1, ge=0)
    max_items: int | None = Field(default=None, ge=0)

    @model_validator(mode="after")
    def ordered_cardinality(self) -> RoleRequirement:
        if self.max_items is not None and self.max_items < self.min_items:
            raise ValueError("Role maximum cardinality must be at least its minimum")
        return self


class DatasetRequirement(_Record):
    roles: dict[str, RoleRequirement] = Field(min_length=1)
    required_splits: tuple[str, ...] = ()
    disjoint_groups: bool = False

    @model_validator(mode="after")
    def named_roles_and_splits(self) -> DatasetRequirement:
        if any(not name.strip() for name in self.roles):
            raise ValueError("Dataset roles must have nonempty names")
        if any(not name.strip() for name in self.required_splits):
            raise ValueError("Required splits must have nonempty names")
        if len(set(self.required_splits)) != len(self.required_splits):
            raise ValueError("Required split names must be unique")
        return self


class DatasetDescription(_Record):
    columns: dict[str, str]
    rows: int | None = Field(ge=0)
    shards: int = Field(ge=0)
    split_names: tuple[str, ...] = ()


def _valid_value(value: object, role: RoleRequirement) -> bool:
    if value is None:
        return False
    if isinstance(value, float) and not math.isfinite(value):
        return False
    if role.kind == "nonnull":
        return True
    if role.kind == "text":
        return isinstance(value, str) and bool(value.strip())
    if role.kind == "text_list":
        return (
            isinstance(value, list)
            and len(value) >= role.min_items
            and (role.max_items is None or len(value) <= role.max_items)
            and all(isinstance(item, str) and item.strip() for item in value)
        )
    if role.kind == "id":
        return (isinstance(value, str) and bool(value.strip())) or type(value) is int
    return type(value) in {int, float}


def _validate_physical_type(column: pa.DataType, role: RoleRequirement, name: str) -> None:
    import pyarrow as pa

    valid = True
    if role.kind == "text":
        valid = pa.types.is_string(column) or pa.types.is_large_string(column)
    elif role.kind == "text_list":
        valid = (
            pa.types.is_list(column)
            or pa.types.is_large_list(column)
            or pa.types.is_fixed_size_list(column)
        ) and (pa.types.is_string(column.value_type) or pa.types.is_large_string(column.value_type))
    elif role.kind == "id":
        valid = (
            pa.types.is_string(column)
            or pa.types.is_large_string(column)
            or pa.types.is_integer(column)
        )
    elif role.kind == "number":
        valid = pa.types.is_integer(column) or pa.types.is_floating(column)
    if not valid:
        raise ValueError(f"Dataset role {name!r} has incompatible physical type {column}")


def validate_dataset(
    dataset: DatasetInput,
    fields: Mapping[str, str] | None,
    requirement: DatasetRequirement,
    *,
    check_cancelled: Callable[[], None] | None = None,
) -> dict[str, JsonValue]:
    """Check every row, retaining physical columns for explicit split/group checks.

    ``split`` and ``group`` are special only when split/group policies are requested.
    No sampling, coercion, row dropping or negative-quality inference occurs. Group
    disjointness keeps an exact group index in memory, bounded by MAX_VALIDATION_GROUPS.
    """
    from mivern_forge.datasets.table import MAX_VALIDATION_GROUPS

    if check_cancelled is not None:
        check_cancelled()
    selected = dict(dataset.fields if fields is None else fields)
    for role_name in requirement.roles:
        selected.setdefault(role_name, role_name)
    if requirement.required_splits or requirement.disjoint_groups:
        selected.setdefault("split", "split")
    if requirement.disjoint_groups:
        selected.setdefault("group", "group")
    if len(set(selected.values())) != len(selected):
        raise ValueError("Dataset roles must select distinct physical columns")
    schema = dataset.physical_schema
    missing = sorted(set(selected.values()) - set(schema.names))
    if missing:
        raise ValueError(f"Dataset is missing selected columns: {', '.join(missing)}")
    for name, role in requirement.roles.items():
        _validate_physical_type(schema.field(selected[name]).type, role, name)
    observed_splits: set[str] = set()
    group_splits: dict[str | int, str] = {}
    checked_rows = 0
    for batch in dataset.scan_physical(columns=tuple(selected.values())):
        if check_cancelled is not None:
            check_cancelled()
        columns = batch.to_pydict()
        for index in range(batch.num_rows):
            checked_rows += 1
            for name, role in requirement.roles.items():
                if not _valid_value(columns[selected[name]][index], role):
                    raise ValueError(f"Invalid dataset role {name!r} at row {checked_rows}")
            if not (requirement.required_splits or requirement.disjoint_groups):
                continue
            split = columns[selected["split"]][index]
            if not isinstance(split, str) or not split.strip():
                raise ValueError(f"Invalid split at row {checked_rows}")
            observed_splits.add(split)
            if not requirement.disjoint_groups:
                continue
            group = columns[selected["group"]][index]
            if not ((isinstance(group, str) and group.strip()) or type(group) is int):
                raise ValueError(f"Invalid group at row {checked_rows}")
            previous = group_splits.get(group)
            if previous is not None and previous != split:
                raise ValueError("Dataset group occurs in multiple splits")
            group_splits[group] = split
            if len(group_splits) > MAX_VALIDATION_GROUPS:
                raise ValueError("Dataset disjointness index exceeds its group allowance")
    missing_splits = set(requirement.required_splits) - observed_splits
    if missing_splits:
        raise ValueError(f"Dataset is missing required splits: {', '.join(sorted(missing_splits))}")
    if check_cancelled is not None:
        check_cancelled()
    mapped: dict[str, JsonValue] = dict(selected)
    unused: list[JsonValue] = sorted(set(schema.names) - set(selected.values()))
    validated_roles: list[JsonValue] = []
    validated_roles.extend(sorted(requirement.roles))
    split_evidence: list[JsonValue] = []
    if requirement.required_splits:
        split_evidence.extend(sorted(observed_splits))
    return {
        "fields": mapped,
        "unused_columns": unused,
        "checked_rows": checked_rows,
        "checks": {
            "physical_schema": "verified",
            "required_values": "all_rows",
            "validated_roles": validated_roles,
            "required_splits": split_evidence,
            "disjoint_groups": requirement.disjoint_groups,
        },
    }
