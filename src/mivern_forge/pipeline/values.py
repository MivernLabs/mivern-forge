"""Contract-backed values for callable steps; arbitrary Python objects are never pickled."""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import Literal, get_args

from pydantic import BaseModel, JsonValue

from mivern_forge.adapters.base import ModelExport
from mivern_forge.datasets.table import (
    TABLE_CONTRACT,
    DatasetInput,
    TableExport,
    dump_table,
    open_table,
    validate_table,
)
from mivern_forge.evaluation import Evaluation
from mivern_forge.pipeline.artifacts import (
    ArtifactDraft,
    ArtifactManifest,
    ContractRegistry,
    ordered_bytes,
)
from mivern_forge.pipeline.evaluation import EVALUATION_PORT, read_evaluation, validate_evaluation
from mivern_forge.pipeline.files import (
    DIRECTORY_CONTRACT,
    FILE_CONTRACT,
    ArtifactLimits,
    DirectoryExport,
    FileExport,
    open_file,
    stage_directory,
    stage_file,
    validate_closed,
    validate_directory,
    validate_file,
)
from mivern_forge.pipeline.json_values import (
    JSON_VALUE,
    entries,
    not_finite_message,
    place,
    sort_sets,
)
from mivern_forge.pipeline.operations import Port

ValueKind = Literal["json", "dataframe", "model", "table", "file", "directory", "evaluation"]
LIMITED_KINDS: frozenset[ValueKind] = frozenset({"model", "file", "directory", "table"})
MAX_VALUE_BYTES = 1024 * 1024
PORTS: dict[ValueKind, Port] = {
    "json": Port(kind="value", contract="mivern.forge.json/v1"),
    "dataframe": Port(kind="dataset", contract="mivern.forge.dataframe/v1"),
    "model": Port(kind="model", contract="mivern.forge.model/v1"),
    "table": Port(kind="dataset", contract=TABLE_CONTRACT),
    "file": Port(kind="file", contract=FILE_CONTRACT),
    "directory": Port(kind="directory", contract=DIRECTORY_CONTRACT),
    "evaluation": EVALUATION_PORT,
}


# The output of a step with ``each`` names the result of each part. No function returns one.
PARTS_PORT = Port(kind="parts", contract="mivern.forge.parts/v1")


def value_kind(annotation: object) -> ValueKind:
    if annotation is Evaluation:
        return "evaluation"
    if annotation in (DatasetInput, TableExport):
        return "table"
    if annotation is ModelExport:
        return "model"
    if annotation is FileExport:
        return "file"
    if annotation is DirectoryExport:
        return "directory"
    module = getattr(annotation, "__module__", "")
    if (module == "pandas" or module.startswith("pandas.")) and getattr(
        annotation, "__name__", ""
    ) == "DataFrame":
        return "dataframe"
    return "json"


# Values whose files need an artifact of their own. JSON would hold only a path, or nothing.
_EXPORTS = (FileExport, DirectoryExport, ModelExport, TableExport, DatasetInput)


def output_kind(annotation: object) -> ValueKind:
    """Select a return codec, refusing nested values that require their own artifact."""
    pending = [annotation]
    seen: dict[int, object] = {}
    while pending:
        item = pending.pop()
        if id(item) in seen:  # The name of a recursive type stands for a type that has this name.
            continue
        seen[id(item)] = item
        name = _artifact_type(item)
        if name is not None and item is not annotation:
            raise ValueError(
                f"{name} must be the whole return annotation, without None, a list or another "
                "type around it. Return one from a step of its own"
            )
        if item is DatasetInput:
            raise ValueError("A step returns a table as TableExport or DataFrame, not DatasetInput")
        if name is not None and value_kind(item) == "json":
            raise ValueError(
                f"The return annotation {getattr(item, '__name__', item)} is a kind of {name}. "
                f"Annotate the function with {name} itself"
            )
        pending.extend((*get_args(item), *_named_type(item)))
    return value_kind(annotation)


def _named_type(item: object) -> tuple[object, ...]:
    """Return the type behind a name from the ``type`` statement or from ``NewType``."""
    return tuple(
        found
        for attribute in ("__value__", "__supertype__")
        if (found := getattr(item, attribute, None)) is not None
    )


def _artifact_type(item: object) -> str | None:
    """Name the type of an artifact that an annotation or the class of a value stands for."""
    if item is Evaluation:
        return "Evaluation"
    if not isinstance(item, type) or get_args(item):
        return None
    for known in _EXPORTS:
        if issubclass(item, known):
            return known.__name__
    return "DataFrame" if any(value_kind(base) == "dataframe" for base in item.__mro__) else None


def held_artifact(value: object, at: tuple[int, ...] = ()) -> tuple[str, str] | None:
    """Find a value inside a JSON result that needs an artifact of its own.

    Return its place, which is empty for the result itself, and its type. ``at`` leads from the
    result to ``value``.
    """
    pending: list[tuple[tuple[object, ...], object]] = [(at, value)]
    seen: set[int] = set()
    while pending:
        path, item = pending.pop()
        name = _artifact_type(type(item))
        if name is not None and name != "Evaluation":
            return place(path), name
        if id(item) not in seen:
            seen.add(id(item))
            pending.extend(((*path, key), entry) for key, entry in entries(item))
    return None


def json_value(value: object, label: str = "") -> JsonValue:
    """Check that JSON can hold a value. ``label`` names it in an error."""
    if isinstance(value, BaseModel):
        value = sort_sets(value, value.model_dump(mode="json"))
    result = JSON_VALUE.validate_python(value, strict=True)
    if message := not_finite_message(result, label):
        raise ValueError(message)
    encoded = ordered_bytes(result)
    if len(encoded) > MAX_VALUE_BYTES:
        raise ValueError("Callable JSON value exceeds 1 MiB; use a dataset artifact")
    return result


def dump_value(
    value: object,
    kind: ValueKind,
    destination: Path,
    workdir: Path,
    limits: ArtifactLimits | None = None,
) -> ArtifactDraft:
    if kind == "table":
        if not isinstance(value, TableExport):
            raise ValueError("A table-producing function must return a closed TableExport")
        return dump_table(value, destination, workdir, limits=limits)
    limits = limits or ArtifactLimits()
    if kind == "model":
        if not isinstance(value, ModelExport):
            raise ValueError("Model step must return ModelExport")
        files = stage_directory(
            value.path, destination, workdir, limits=limits, label="Model export"
        )
        return ArtifactDraft(kind=PORTS[kind].kind, contract=PORTS[kind].contract, files=files)
    if kind == "directory":
        if not isinstance(value, DirectoryExport):
            raise ValueError("Directory step must return DirectoryExport")
        files = stage_directory(
            value.path, destination, workdir, limits=limits, label="Directory export"
        )
        return ArtifactDraft(kind=PORTS[kind].kind, contract=PORTS[kind].contract, files=files)
    if kind == "file":
        if not isinstance(value, FileExport):
            raise ValueError("File step must return FileExport")
        files = stage_file(value.path, destination, workdir, limits=limits)
        return ArtifactDraft(kind=PORTS[kind].kind, contract=PORTS[kind].contract, files=files)
    destination.mkdir()
    if kind == "dataframe":
        import pandas as pd

        if not isinstance(value, pd.DataFrame):
            raise ValueError("DataFrame step returned a different Python type")
        value.to_parquet(destination / "data.parquet")
        return ArtifactDraft(
            kind=PORTS[kind].kind,
            contract=PORTS[kind].contract,
            files={"data.parquet": "application/vnd.apache.parquet"},
        )
    (destination / "value.json").write_bytes(ordered_bytes(json_value(value)))
    return ArtifactDraft(
        kind=PORTS[kind].kind,
        contract=PORTS[kind].contract,
        files={"value.json": "application/json"},
    )


def load_value(root: Path, kind: ValueKind) -> object:
    if kind == "evaluation":
        return read_evaluation(root).evaluation
    if kind == "table":
        return open_table(root)
    if kind == "dataframe":
        import pandas as pd

        return pd.read_parquet(root / "data.parquet")
    if kind == "model":
        return ModelExport(root)
    if kind == "file":
        return open_file(root)
    if kind == "directory":
        return DirectoryExport(root)
    with (root / "value.json").open("rb") as source:
        payload = source.read(MAX_VALUE_BYTES + 1)
    if len(payload) > MAX_VALUE_BYTES:
        raise ValueError("Callable JSON artifact exceeds 1 MiB")
    return json_value(json.loads(payload))


def _validate_json(root: Path, manifest: ArtifactManifest) -> None:
    if {item.path for item in manifest.payloads} != {"value.json"}:
        raise ValueError("JSON value requires exactly value.json")
    load_value(root, "json")


def _validate_parts(root: Path, manifest: ArtifactManifest) -> None:
    if {item.path for item in manifest.payloads} != {"parts.json"}:
        raise ValueError("A list of parts requires exactly parts.json")


def _validate_dataframe(root: Path, manifest: ArtifactManifest) -> None:
    if {item.path for item in manifest.payloads} != {"data.parquet"}:
        raise ValueError("DataFrame requires exactly data.parquet")
    load_value(root, "dataframe")


def _validate_model(root: Path, manifest: ArtifactManifest) -> None:
    # Stored models may hold empty directories, which earlier versions accepted.
    validate_closed(
        root,
        manifest,
        "Model manifest must inventory the complete inference export",
        extra_directories=True,
    )


def register_value_contracts(registry: ContractRegistry) -> None:
    validators: tuple[tuple[ValueKind, Callable[[Path, ArtifactManifest], None]], ...] = (
        ("json", _validate_json),
        ("dataframe", _validate_dataframe),
        ("model", _validate_model),
        ("table", validate_table),
        ("file", validate_file),
        ("directory", validate_directory),
        ("evaluation", validate_evaluation),
    )
    for kind, validator in validators:
        registry.ensure(PORTS[kind].contract, validator)
    registry.ensure(PARTS_PORT.contract, _validate_parts)
