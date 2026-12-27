"""Refuse an input whose type the annotation of its parameter can never take."""

from __future__ import annotations

import inspect
from pathlib import Path
from types import NoneType, UnionType
from typing import Any, Union, get_args, get_origin

from pydantic import TypeAdapter
from pydantic.errors import PydanticSchemaGenerationError

from mivern_forge.adapters.base import ModelExport
from mivern_forge.datasets.table import DatasetInput
from mivern_forge.evaluation import Evaluation
from mivern_forge.pipeline.files import DirectoryExport, FileExport
from mivern_forge.pipeline.values import ValueKind, value_kind

_UNKNOWN = (inspect.Signature.empty, Any, object)
_LISTS = (list, tuple, set, frozenset)
# Pydantic makes none of these from an artifact.
_PLAIN = (str, bytes, int, float, bool, dict, Path, NoneType, *_LISTS)
# A JSON object can become a dataclass such as ModelExport, and none of these is one.
_NO_OBJECT = (str, bytes, int, float, bool, Path, *_LISTS)
_EXPORTS: dict[ValueKind, type] = {
    "file": FileExport,
    "directory": DirectoryExport,
    "model": ModelExport,
}
# What a step gets for each kind, and the annotations that take it.
_KINDS: dict[ValueKind, tuple[str, str]] = {
    "file": ("a file", "FileExport or Path"),
    "directory": ("a folder", "DirectoryExport or Path"),
    "model": ("a model", "ModelExport or Path"),
    "table": ("a table", "DatasetInput or pandas.DataFrame"),
    "dataframe": ("a DataFrame", "pandas.DataFrame or DatasetInput"),
    "evaluation": ("an evaluation", "Evaluation"),
}


def refuse_input_type(
    step: str, name: str, kind: ValueKind, annotation: Any, *, made_with: Any, checked: bool
) -> None:
    """Raise ValueError if the step would fail on every input of this kind.

    ``made_with`` is the return annotation of the step that makes the input, if there is one.
    ``checked`` says that a dataset binding turns the input into a DatasetInput. An annotation that
    this function does not know passes, and the step then checks the value.
    """
    if annotation in _UNKNOWN:
        return
    label = f"Input {name} of step {step}"
    shown = inspect.formatannotation(annotation)
    if kind == "json":
        wanted = _artifact_kinds(annotation)
        if wanted and (get_origin(made_with) or made_with) in _NO_OBJECT:
            raise ValueError(
                f"{label} is a JSON value of type {inspect.formatannotation(made_with)}, and its "
                f"parameter takes {shown}. Annotate the parameter with the type of the value, or "
                "return that artifact from the earlier step"
            )
        if not _has_schema(annotation):
            raise ValueError(
                f"{label} is a JSON value, and its parameter has the type {shown}, which Pydantic "
                "cannot make from JSON. Annotate the parameter with the type of the value, such "
                "as list[int]"
            )
        return
    if _can_take("table" if checked and kind == "dataframe" else kind, annotation):
        return
    gets, types = _KINDS[kind]
    raise ValueError(
        f"{label} is {gets}, and its parameter has the type {shown}. Annotate the parameter with "
        f"{types}"
    )


def _artifact_kinds(annotation: Any) -> bool:
    """Say whether a parameter takes only artifacts, or None in their place."""
    kinds = [value_kind(arm) for arm in _arms(annotation) if arm is not NoneType]
    return bool(kinds) and "json" not in kinds


def _can_take(kind: ValueKind, annotation: Any) -> bool:
    if annotation is Path:
        return kind in _EXPORTS
    if annotation is DatasetInput:
        return kind in ("table", "dataframe")
    if value_kind(annotation) == "dataframe":
        return kind in ("table", "dataframe")
    return any(_arm_can_take(kind, arm) for arm in _arms(annotation)) and _has_schema(annotation)


def _has_schema(annotation: Any) -> bool:
    """Say whether Pydantic can check the type. It knows no DataFrame, also not in a union."""
    try:
        TypeAdapter(annotation)
    except PydanticSchemaGenerationError:
        return False
    except Exception:  # noqa: BLE001 - the step reports any other problem of the annotation
        return True
    return True


def _arms(annotation: Any) -> tuple[Any, ...]:
    """Return the types of a union, or the type itself."""
    return get_args(annotation) if get_origin(annotation) in (Union, UnionType) else (annotation,)


def _arm_can_take(kind: ValueKind, arm: Any) -> bool:
    if (get_origin(arm) or arm) in _PLAIN:
        return False
    if value_kind(arm) == "json":
        return True
    if arm is Evaluation:
        return kind == "evaluation"
    if arm is DatasetInput:
        return kind == "table"
    return arm is _EXPORTS.get(kind)
