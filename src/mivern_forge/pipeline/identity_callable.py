"""Describe the function of a step for the result key."""

from __future__ import annotations

import inspect
from collections.abc import Callable, Iterable, Mapping
from pathlib import Path
from types import FunctionType, ModuleType
from typing import Any, get_type_hints

from pydantic import JsonValue, TypeAdapter, ValidationError
from pydantic.errors import PydanticSchemaGenerationError
from pydantic_core import PydanticSerializationError

from mivern_forge.adapters.base import Adapter
from mivern_forge.pipeline.identity_code import (
    callable_index,
    declared_modules,
    definition_index,
    plain_step,
    python_function,
)
from mivern_forge.pipeline.identity_environment import SourceInventory
from mivern_forge.pipeline.values import JSON_VALUE, json_value

# A Pydantic model can hold an object that it cannot write.
_NOT_JSON = (ValidationError, PydanticSerializationError)


def callable_state(
    function: Callable[..., object], inventory: SourceInventory, *, advice: str | None = None
) -> dict[str, JsonValue]:
    """Return what the source files do not say about a function, such as its default values."""
    target = python_function(function)
    declared = declared_modules(target)
    advice = advice or plain_step(target.__qualname__)
    describe = _Description(target.__qualname__, inventory, declared, advice)
    hints = get_type_hints(function)
    defaults: dict[str, JsonValue] = {
        name: describe.default(name, parameter.default, hints.get(name, Any))
        for name, parameter in inspect.signature(function).parameters.items()
        if parameter.default is not inspect.Parameter.empty
    }
    owner = getattr(function, "__self__", None)
    configuration: object = {}
    if isinstance(owner, Adapter):
        configuration = owner.configuration()
    elif owner is not None and not isinstance(owner, type):
        configuration = describe.settings(owner)
    # An inherited method can use what the class of the object defines.
    owner_class = owner if owner is None or isinstance(owner, type) else type(owner)
    source = Path(target.__code__.co_filename).resolve()
    state: dict[str, JsonValue] = {
        "origin": inventory.origin(source, str(target.__globals__.get("__name__"))),
        "function": target.__qualname__,
        "index": callable_index(function),
        "owner": None if owner_class is None else inventory.class_name(owner_class, declared),
        "defaults": defaults,
        "configuration": describe.value("the configuration of its adapter", configuration),
    }
    closure = _json_closure(target)
    # A public signature can hide the default values of a wrapper.
    if closure is None or not vars(target).keys().isdisjoint(("__wrapped__", "__signature__")):
        state["wrapper"] = describe.wrapper(target)
    else:
        state["closure"] = closure
    json_value(state)
    return state


def _json_closure(function: FunctionType) -> dict[str, JsonValue] | None:
    """Return the values that a function captured, or None if JSON cannot hold one of them."""
    try:
        return {
            name: {"class": value.__qualname__}
            if name == "__class__" and isinstance(value, type)
            else json_value(value)
            for name, value in inspect.getclosurevars(function).nonlocals.items()
        }
    except _NOT_JSON:
        return None


def _is_json(value: object) -> bool:
    try:
        JSON_VALUE.validate_python(value, strict=True)
    except ValidationError:
        return False
    return True


def _not_json(place: str, value: object) -> tuple[str, object]:
    """Find the innermost value that JSON cannot hold, so that an error can name it."""
    entries: Iterable[tuple[object, object]] = ()
    if isinstance(value, dict):
        entries = value.items()
    elif isinstance(value, list):
        entries = enumerate(value)
    for key, item in entries:
        if not _is_json(item):
            return _not_json(f"{place}[{key!r}]", item)
    return place, value


class _Description:
    """Describe values that a step function holds, or say why Forge cannot."""

    def __init__(
        self, step: str, inventory: SourceInventory, declared: Mapping[str, ModuleType], advice: str
    ) -> None:
        self.step = step
        self.inventory = inventory
        self.declared = declared
        self.advice = advice
        self.seen: dict[int, int] = {}

    def _refuse(self, place: str, value: object) -> ValueError:
        return ValueError(
            f"Step function {self.step} uses {place}, which has the type {type(value).__name__}. "
            f"Forge cannot tell when such a value changes. {self.advice}"
        )

    def value(self, place: str, value: object) -> JsonValue:
        try:
            return json_value(value)
        except _NOT_JSON as error:
            raise self._refuse(*_not_json(place, value)) from error

    def settings(self, owner: object) -> JsonValue:
        """Return the attributes of an object that is not an adapter."""
        attributes = getattr(owner, "__dict__", None)
        if attributes is None:
            raise self._refuse("an object without __dict__", owner)
        try:
            return json_value(dict(attributes))
        except ValidationError as error:
            for name, value in attributes.items():
                if not _is_json(value):
                    raise self._refuse(*_not_json(f"the attribute {name!r}", value)) from error
            raise

    def default(self, name: str, value: object, annotation: Any) -> JsonValue:
        return self._default(f"the default value of {name!r}", value, annotation)

    def _default(self, place: str, value: object, annotation: Any) -> JsonValue:
        try:
            serialized = TypeAdapter(annotation).dump_python(value, mode="json", warnings="error")
        except (PydanticSchemaGenerationError, PydanticSerializationError) as error:
            raise self._refuse(place, value) from error
        return {
            "value": self.value(place, serialized),
            "type": self.inventory.class_name(type(value), self.declared),
        }

    def wrapper(self, function: FunctionType) -> JsonValue:
        """Describe a function and, through what it holds, the functions that it calls."""
        self._once(function)
        return self._function(function)

    def _once(self, value: object) -> JsonValue:
        """Number a function, list or dict. A second place that holds it gets only the number."""
        if id(value) in self.seen:
            return {"same": self.seen[id(value)]}
        self.seen[id(value)] = len(self.seen)
        return None

    def _function(self, function: FunctionType) -> JsonValue:
        source = Path(function.__code__.co_filename).resolve()
        if source.suffix != ".py" or not source.is_file():
            raise ValueError(
                f"Step function {self.step} uses {function.__code__.co_qualname}, which has no .py "
                f"file. {self.advice}"
            )
        # inspect.signature() can hide the default values of a wrapper. A wrapper gets them from its
        # decorator, so they follow the rules of captured values.
        own = "__wrapped__" not in vars(function)
        defaults = [
            self._encode("a default value", value, default=own)
            for value in function.__defaults__ or ()
        ]
        keyword_defaults: dict[str, JsonValue] = {
            name: self._encode(f"the default value of {name!r}", value, default=own)
            for name, value in (function.__kwdefaults__ or {}).items()
        }
        closure: dict[str, JsonValue] = {
            name: self._encode(repr(name), value)
            for name, value in inspect.getclosurevars(function).nonlocals.items()
        }
        return {
            "origin": self.inventory.origin(source, str(function.__globals__.get("__name__"))),
            "function": function.__code__.co_qualname,
            "index": definition_index(function),
            "defaults": defaults,
            "keyword_defaults": keyword_defaults,
            "closure": closure,
            "wrapped": self._encode("'__wrapped__'", vars(function).get("__wrapped__")),
        }

    def _encode(self, place: str, value: object, *, default: bool = False) -> JsonValue:
        """Tag a value with its form, so that two values that differ in Python differ here."""
        if value is None or type(value) in (str, bool, int):
            return {"value": self.value(place, value)}
        if type(value) is float:
            # JSON has no infinity.
            return {"float": repr(value)}
        if isinstance(value, FunctionType):
            return self._once(value) or {"function": self._function(value)}
        if isinstance(value, type):
            return {"class": self.inventory.class_name(value, self.declared)}
        if type(value) in (list, dict) and (same := self._once(value)):
            return same
        if type(value) is tuple or type(value) is list:
            items = [self._encode(place, item, default=default) for item in value]
            return {type(value).__name__: items}
        if type(value) is dict:
            # Code can depend on the order of the entries.
            entries: list[JsonValue] = [
                [self._encode(place, part, default=default) for part in entry]
                for entry in value.items()
            ]
            return {"dict": entries}
        if default:
            return self._default(place, value, Any)
        raise self._refuse(place, value)
