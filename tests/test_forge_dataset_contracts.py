from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pydantic import ValidationError

from mivern_forge.datasets import (
    DatasetInput,
    DatasetRequirement,
    RoleRequirement,
    TableExport,
    validate_dataset,
)
from mivern_forge.datasets.table import dump_table, open_table


def _pairs() -> DatasetRequirement:
    return DatasetRequirement(roles={"query": RoleRequirement(), "positive": RoleRequirement()})


def test_pair_requirement_accepts_extra_fields_without_retagging() -> None:
    source = DatasetInput.from_dataframe(
        pd.DataFrame({"question": ["q"], "answer": ["a"], "negative": ["n"], "group": [1]})
    )
    original = source.describe()
    view = source.select({"query": "question", "positive": "answer"})
    evidence = validate_dataset(view, None, _pairs())
    assert evidence["fields"] == {"query": "question", "positive": "answer"}
    assert evidence["unused_columns"] == ["group", "negative"]
    assert evidence["checked_rows"] == 1
    assert source.describe() == original
    assert set(original.columns) == {"question", "answer", "negative", "group"}


def test_exact_role_names_are_the_default_convention() -> None:
    source = DatasetInput.from_dataframe(pd.DataFrame({"query": ["q"], "positive": ["p"]}))
    assert validate_dataset(source, None, _pairs())["checked_rows"] == 1


@pytest.mark.parametrize("value", [None, "", "  ", 9, False, float("nan")])
def test_invalid_text_values_are_not_coerced(value: object) -> None:
    source = DatasetInput.from_dataframe(pd.DataFrame({"query": [value], "positive": ["p"]}))
    with pytest.raises(ValueError, match="role"):
        validate_dataset(source, None, _pairs())


@pytest.mark.parametrize("fields", [None, {"query": "query", "positive": "query"}])
def test_missing_and_duplicate_role_assignments_fail(fields: Mapping[str, str] | None) -> None:
    source = DatasetInput.from_dataframe(pd.DataFrame({"query": ["q"]}))
    with pytest.raises(ValueError, match="missing|distinct"):
        validate_dataset(source, fields, _pairs())


@pytest.mark.parametrize("negative", [[], [""], ["n", None], ["n", "n2", "n3"]])
def test_negative_lists_require_all_items_and_requested_cardinality(negative: list[object]) -> None:
    source = DatasetInput.from_dataframe(pd.DataFrame({"negatives": [negative]}))
    requirement = DatasetRequirement(
        roles={"negatives": RoleRequirement(kind="text_list", min_items=1, max_items=2)}
    )
    with pytest.raises(ValueError):
        validate_dataset(source, None, requirement)


def test_list_values_and_numeric_ids_are_validated_without_shape_inheritance() -> None:
    source = DatasetInput.from_dataframe(
        pd.DataFrame({"negatives": [["n", "other"]], "id": [7], "weight": [0.5]})
    )
    requirement = DatasetRequirement(
        roles={
            "negatives": RoleRequirement(kind="text_list"),
            "id": RoleRequirement(kind="id"),
            "weight": RoleRequirement(kind="number"),
        }
    )
    assert validate_dataset(source, None, requirement)["checked_rows"] == 1


def test_physical_schema_is_checked_for_empty_datasets() -> None:
    source = DatasetInput.from_dataframe(pd.DataFrame({"query": pd.Series([], dtype="int64")}))
    with pytest.raises(ValueError, match="physical type"):
        validate_dataset(source, None, DatasetRequirement(roles={"query": RoleRequirement()}))


def test_validation_scans_all_shards_and_calls_cancellation(tmp_path: Path) -> None:
    work = tmp_path.resolve() / "work"
    root = work / "source"
    root.mkdir(parents=True)
    for index, query in enumerate(["valid", "also valid", ""]):
        pq.write_table(pa.table({"query": [query], "positive": ["p"]}), root / f"{index}.parquet")
    dump_table(TableExport(root), work / "dataset", work)
    checks: list[int] = []
    with pytest.raises(ValueError, match="row 3"):
        validate_dataset(
            open_table(work / "dataset"), None, _pairs(), check_cancelled=lambda: checks.append(1)
        )
    assert len(checks) == 4


def test_cancellation_stops_before_any_scan() -> None:
    source = DatasetInput.from_dataframe(pd.DataFrame({"query": ["q"], "positive": ["p"]}))

    def cancel() -> None:
        raise RuntimeError("cancelled")

    with pytest.raises(RuntimeError, match="cancelled"):
        validate_dataset(source, None, _pairs(), check_cancelled=cancel)


def test_explicit_group_policy_reads_unprojected_columns() -> None:
    source = DatasetInput.from_dataframe(
        pd.DataFrame(
            {
                "query": ["q1", "q2"],
                "positive": ["p1", "p2"],
                "partition": ["train", "dev"],
                "cluster": [1, 2],
            }
        )
    )
    requirement = DatasetRequirement(
        roles=_pairs().roles, required_splits=("train", "dev"), disjoint_groups=True
    )
    fields = {"query": "query", "positive": "positive", "split": "partition", "group": "cluster"}
    assert validate_dataset(source, fields, requirement)["checked_rows"] == 2
    source = DatasetInput.from_dataframe(
        pd.DataFrame(
            {
                "query": ["q1", "q2"],
                "positive": ["p1", "p2"],
                "partition": ["train", "dev"],
                "cluster": [1, 1],
            }
        )
    )
    with pytest.raises(ValueError, match="multiple splits"):
        validate_dataset(
            source.select({"query": "query", "positive": "positive"}), fields, requirement
        )


def test_split_and_group_checks_are_not_inferred_from_extra_column_names() -> None:
    source = DatasetInput.from_dataframe(
        pd.DataFrame(
            {
                "query": ["q1", "q2"],
                "positive": ["p1", "p2"],
                "split": ["train", "dev"],
                "group": [1, 1],
            }
        )
    )
    assert validate_dataset(source, None, _pairs())["checked_rows"] == 2
    requirement = DatasetRequirement(roles=_pairs().roles, required_splits=("test",))
    with pytest.raises(ValueError, match="required splits"):
        validate_dataset(source, None, requirement)


def test_requirements_are_strict_and_frozen() -> None:
    with pytest.raises(ValidationError):
        RoleRequirement.model_validate({"min_items": "1"})
    with pytest.raises(ValidationError):
        RoleRequirement(min_items=2, max_items=1)
    with pytest.raises(ValidationError):
        DatasetRequirement.model_validate(
            {"roles": {"query": RoleRequirement()}, "required_splits": ["train"]}
        )
    requirement = _pairs()
    with pytest.raises(ValidationError):
        requirement.disjoint_groups = True
