"""Contract-backed values for callable steps; arbitrary Python objects are never pickled."""

from __future__ import annotations

import json
import os
import stat
from collections.abc import Callable
from pathlib import Path
from typing import Literal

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
from mivern_forge.pipeline.operations import Port

ValueKind = Literal["json", "dataframe", "model", "table"]
MAX_VALUE_BYTES = 1024 * 1024
JSON_VALUE: TypeAdapter[JsonValue] = TypeAdapter(JsonValue)
PORTS: dict[ValueKind, Port] = {
    "json": Port(kind="value", contract="mivern.forge.json/v1"),
    "dataframe": Port(kind="dataset", contract="mivern.forge.dataframe/v1"),
    "model": Port(kind="model", contract="mivern.forge.model/v1"),
    "table": Port(kind="dataset", contract=TABLE_CONTRACT),
}


def value_kind(annotation: object) -> ValueKind:
    if annotation in (DatasetInput, TableExport):
        return "table"
    if annotation is ModelExport:
        return "model"
    module = getattr(annotation, "__module__", "")
    if (module == "pandas" or module.startswith("pandas.")) and getattr(
        annotation, "__name__", ""
    ) == "DataFrame":
        return "dataframe"
    return "json"


def json_value(value: object) -> JsonValue:
    if isinstance(value, BaseModel):
        value = value.model_dump(mode="json")
    result = JSON_VALUE.validate_python(value, strict=True)
    encoded = canonical_bytes(result)
    if len(encoded) > MAX_VALUE_BYTES:
        raise ValueError("Callable JSON value exceeds 1 MiB; use a dataset artifact")
    return result


def model_inventory(root: Path) -> dict[str, str]:
    pending = [root]
    files: dict[str, str] = {}
    entries = size = 0
    while pending:
        with os.scandir(pending.pop()) as children:
            for child in children:
                entries += 1
                if entries > 8192:
                    raise ValueError("Model export exceeds 8192 filesystem entries")
                details = child.stat(follow_symlinks=False)
                path = Path(child.path)
                if stat.S_ISDIR(details.st_mode):
                    pending.append(path)
                    continue
                if not stat.S_ISREG(details.st_mode):
                    raise ValueError("Model exports require ordinary files without symlinks")
                size += details.st_size
                files[path.relative_to(root).as_posix()] = "application/octet-stream"
                if len(files) > 4096 or size > 512 * 1024**2:
                    raise ValueError("Model export exceeds 4096 files or 512 MiB")
    if not files:
        raise ValueError("Model export is empty")
    return files


def dump_value(value: object, kind: ValueKind, destination: Path, workdir: Path) -> ArtifactDraft:
    if kind == "table":
        if not isinstance(value, TableExport):
            raise ValueError("A table-producing function must return a closed TableExport")
        return dump_table(value, destination, workdir)
    if kind == "model":
        if not isinstance(value, ModelExport):
            raise ValueError("Model step must return ModelExport")
        source = value.path
        resolved = source.resolve()
        if (
            source.is_symlink()
            or not source.is_dir()
            or resolved == workdir.resolve()
            or not resolved.is_relative_to(workdir.resolve())
        ):
            raise ValueError("Model export must be a private directory under the task workdir")
        files = model_inventory(source)
        if resolved != destination.resolve():
            source.rename(destination)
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
    if set(model_inventory(root)) != {item.path for item in manifest.payloads}:
        raise ValueError("Model manifest must inventory the complete inference export")


def register_value_contracts(registry: ContractRegistry) -> None:
    validators: tuple[tuple[ValueKind, Callable[[Path, ArtifactManifest], None]], ...] = (
        ("json", _validate_json),
        ("dataframe", _validate_dataframe),
        ("model", _validate_model),
        ("table", validate_table),
    )
    for kind, validator in validators:
        registry.ensure(PORTS[kind].contract, validator)
