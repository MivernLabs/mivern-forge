"""Write Python values as JSON, and say which value JSON cannot hold."""

from __future__ import annotations

import dataclasses
import json
import math
from collections import deque
from collections.abc import Callable, Generator, Iterator, Mapping
from typing import Any

from pydantic import BaseModel, JsonValue, RootModel, TypeAdapter, ValidationError
from pydantic_core import PydanticSerializationError, to_jsonable_python

JSON_VALUE: TypeAdapter[JsonValue] = TypeAdapter(JsonValue)
_LISTS = (list, tuple, set, frozenset, deque)


def dump_json(value: object, annotation: Any) -> JsonValue:
    """Write a value the way its annotation says."""
    adapter: TypeAdapter[object] = TypeAdapter(annotation)
    if not isinstance(value, Iterator):
        return sort_sets(value, adapter.dump_python(value, mode="json", warnings="error"))
    values: list[object] = []

    def read() -> Iterator[object]:
        for item in value:
            values.append(item)
            yield item

    # A generator can change an object that it gave before, so Pydantic writes each value at once.
    encoded = adapter.dump_python(read(), mode="json", warnings="error")
    return sort_sets(values, encoded)


def sort_sets(value: object, encoded: JsonValue) -> JsonValue:
    """Sort what came from a set, whose order Python changes with every process.

    ``encoded`` is the JSON form of ``value``.
    """
    if isinstance(value, RootModel):
        return sort_sets(value.root, encoded)
    if isinstance(value, _LISTS) and isinstance(encoded, list):
        if len(value) == len(encoded):
            encoded = [sort_sets(item, entry) for item, entry in zip(value, encoded, strict=True)]
        if isinstance(value, (set, frozenset)):
            # The check for numbers that JSON cannot hold comes later and names their place.
            return sorted(
                encoded,
                key=lambda item: json.dumps(
                    item, sort_keys=True, separators=(",", ":"), ensure_ascii=False
                ),
            )
        return encoded
    if not isinstance(encoded, dict):
        return encoded
    if isinstance(value, Mapping):
        if len(value) != len(encoded):
            return encoded
        entries = zip(value.values(), encoded.items(), strict=True)
        return {name: sort_sets(item, entry) for item, (name, entry) in entries}
    fields = _fields(value)
    return {
        name: sort_sets(fields[name], entry) if name in fields else entry
        for name, entry in encoded.items()
    }


def _fields(value: object) -> dict[str, object]:
    """Return the fields of a dataclass or a Pydantic model, also under the names for JSON."""
    if isinstance(value, BaseModel):
        names = [*type(value).model_fields, *type(value).model_computed_fields]
        found = {name: getattr(value, name) for name in names} | (value.model_extra or {})
    elif dataclasses.is_dataclass(value) and not isinstance(value, type):
        # A field can be without a value.
        names = [field.name for field in dataclasses.fields(value) if hasattr(value, field.name)]
        found = {name: getattr(value, name) for name in names}
    else:
        return {}
    described: Mapping[str, Any] = {
        **getattr(type(value), "__pydantic_fields__", {}),
        **getattr(type(value), "__pydantic_computed_fields__", {}),
    }
    for name, field in described.items():
        alias = getattr(field, "serialization_alias", None) or getattr(field, "alias", None)
        if isinstance(alias, str) and name in found:
            found.setdefault(alias, found[name])
    return found


def entries(value: object) -> Iterator[tuple[object, object]]:
    """Return each value directly inside another one, with its key, position or field."""
    if isinstance(value, Mapping):
        yield from value.items()
    elif isinstance(value, _LISTS):
        yield from enumerate(value)
    else:
        yield from _fields(value).items()


def _json_entries(value: object) -> Iterator[tuple[object, object]]:
    """The same for the types that JSON has. Any other type is a problem of its own."""
    return entries(value) if isinstance(value, (dict, list)) else iter(())


def place(path: tuple[object, ...]) -> str:
    """Write the keys and positions that lead to a value, such as ``epochs[2].loss``."""
    text = "".join(f"[{key}]" if isinstance(key, int) else f".{key}" for key in path)
    return text.removeprefix(".")


def _innermost(
    value: object,
    fits: Callable[[object], bool],
    inside: Callable[[object], Iterator[tuple[object, object]]] = entries,
) -> tuple[tuple[object, ...], object]:
    """Find the smallest value inside this one that does not fit, and the way to it."""
    for key, item in inside(value):
        if not fits(item):
            path, found = _innermost(item, fits, inside)
            return (key, *path), found
    return (), value


def not_json(value: object) -> tuple[tuple[object, ...], object]:
    """Find the innermost value that JSON cannot hold, and the keys that lead to it."""
    return _innermost(value, is_json, _json_entries)


def _is_finite(value: object) -> bool:
    if isinstance(value, float):
        return math.isfinite(value)
    return all(_is_finite(item) for _, item in entries(value))


def _pydantic_writes(value: object) -> bool:
    try:
        to_jsonable_python(value)
    except (PydanticSerializationError, TypeError):
        return False
    return True


def not_finite_message(value: JsonValue, label: str) -> str | None:
    """Name the first number in a JSON value that JSON cannot hold, and say what to do.

    ``label`` names the value itself, and is empty for the result of a step.
    """
    if _is_finite(value):
        return None
    path, number = _innermost(value, _is_finite)
    subject = label + "".join(f"[{key!r}]" for key in path) if label else place(path)
    return (
        f"{subject or 'The value'} is {number}, and JSON has no such number. Use None or a text in its "
        "place, or leave it out"
    )


def not_json_message(value: object, *, annotated: bool) -> str:
    """Say which part of the result of a step JSON cannot hold, and what to return instead.

    ``annotated`` says that Pydantic wrote the value by the return annotation of the function.
    """
    path, item = _innermost(value, _pydantic_writes) if annotated else not_json(value)
    subject, kind = place(path) or "The value", type(item).__name__
    if isinstance(item, Mapping):
        for key in item:
            if not isinstance(key, str):
                kind = type(key).__name__
                return (
                    f"{subject} has the key {key!r} of type {kind}, and JSON has only text keys. "
                    "Use text keys, or annotate the function with its return type, such as "
                    f"dict[{kind}, float]"
                )
    if type(item).__module__ == "numpy":
        method = "tolist" if getattr(item, "ndim", 0) else "item"
        return (
            f"{subject} is a NumPy {kind}, which JSON cannot hold. Return the plain Python value "
            f"that its method {method}() gives"
        )
    problem = f"{subject} has the type {kind}, which JSON cannot hold"
    if isinstance(item, Generator):
        return f"{problem} without a return annotation. Collect its values in a list and return it"
    if isinstance(item, (tuple, set, frozenset)):
        example = "tuple[str, ...]" if isinstance(item, tuple) else f"{kind}[str]"
        return (
            f"{problem} without a return annotation. Return a list, or annotate the function with "
            f"its return type, such as {example}"
        )
    if _fields(item):
        return (
            f"{problem} without a return annotation. Return a dictionary, or annotate the function "
            f"with its return type, such as {kind}"
        )
    return (
        f"{problem}. Return numbers, text, lists or dictionaries, or write a file and return a "
        "FileExport"
    )


def is_json(value: object) -> bool:
    try:
        JSON_VALUE.validate_python(value, strict=True)
    except ValidationError:
        return False
    return True
