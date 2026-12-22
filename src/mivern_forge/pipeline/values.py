"""Contract-backed values for callable steps; arbitrary Python objects are never pickled."""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any, Literal, get_args

from pydantic import BaseModel, JsonValue, TypeAdapter

from mivern_forge.adapters.base import ModelExport
from mivern_forge.datasets.table import (
    TABLE_CONTRACT,
    DatasetInput,
    TableExport,
    dump_table,
    open_table,
    validate_table,
)
from mivern_forge.pipeline.artifacts import (
    ArtifactDraft,
    ArtifactManifest,
    ContractRegistry,
    canonical_bytes,
)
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
from mivern_forge.pipeline.operations import Port

ValueKind = Literal["json", "dataframe", "model", "table", "file", "directory"]
LIMITED_KINDS: frozenset[ValueKind] = frozenset({"model", "file", "directory"})
MAX_VALUE_BYTES = 1024 * 1024
JSON_VALUE: TypeAdapter[JsonValue] = TypeAdapter(JsonValue)
PORTS: dict[ValueKind, Port] = {
    "json": Port(kind="value", contract="mivern.forge.json/v1"),
    "dataframe": Port(kind="dataset", contract="mivern.forge.dataframe/v1"),
    "model": Port(kind="model", contract="mivern.forge.model/v1"),
    "table": Port(kind="dataset", contract=TABLE_CONTRACT),
    "file": Port(kind="file", contract=FILE_CONTRACT),
    "directory": Port(kind="directory", contract=DIRECTORY_CONTRACT),
}


def value_kind(annotation: object) -> ValueKind:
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


def output_kind(annotation: object) -> ValueKind:
    """Select a return codec, refusing file exports that JSON would store as a bare path."""
    pending = list(get_args(annotation))
    while pending:
        item = pending.pop()
        if item in (FileExport, DirectoryExport):
            raise ValueError("FileExport or DirectoryExport must be the whole return annotation")
        pending.extend(get_args(item))
    return value_kind(annotation)


def json_value(value: object) -> JsonValue:
    if isinstance(value, BaseModel):
        value = _with_ordered_sets(value, value.model_dump(mode="json"))
    result = JSON_VALUE.validate_python(value, strict=True)
    encoded = canonical_bytes(result)
    if len(encoded) > MAX_VALUE_BYTES:
        raise ValueError("Callable JSON value exceeds 1 MiB; use a dataset artifact")
    return result


def dump_typed(value: object, annotation: Any) -> object:
    """Write a value as JSON. The items of a set get one order, which Python does not give them."""
    dumped = TypeAdapter(annotation).dump_python(value, mode="json", warnings="error")
    return _with_ordered_sets(value, dumped)


def _with_ordered_sets(value: object, dumped: object) -> object:
    # Pydantic writes the items of a container in the order of the container.
    if isinstance(dumped, list) and isinstance(value, (list, tuple, set, frozenset)):
        if len(value) != len(dumped):
            return dumped
        items = [_with_ordered_sets(*pair) for pair in zip(value, dumped, strict=True)]
        return items if isinstance(value, (list, tuple)) else sorted(items, key=canonical_bytes)
    if isinstance(dumped, dict) and isinstance(value, Mapping):
        if len(value) != len(dumped):
            return dumped
        pairs = zip(value.values(), dumped.items(), strict=True)
        return {name: _with_ordered_sets(item, written) for item, (name, written) in pairs}
    if isinstance(dumped, dict):
        return {
            name: _with_ordered_sets(getattr(value, name, None), written)
            for name, written in dumped.items()
        }
    return dumped


def dump_value(
    value: object,
    kind: ValueKind,
    destination: Path,
    workdir: Path,
    limits: ArtifactLimits | None = None,
) -> ArtifactDraft:
    limits = limits or ArtifactLimits()
    if kind == "table":
        if not isinstance(value, TableExport):
            raise ValueError("A table-producing function must return a closed TableExport")
        return dump_table(value, destination, workdir)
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
    (destination / "value.json").write_bytes(canonical_bytes(json_value(value)))
    return ArtifactDraft(
        kind=PORTS[kind].kind,
        contract=PORTS[kind].contract,
        files={"value.json": "application/json"},
    )


def load_value(root: Path, kind: ValueKind) -> object:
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
    )
    for kind, validator in validators:
        registry.ensure(PORTS[kind].contract, validator)
