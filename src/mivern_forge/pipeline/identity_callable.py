"""Describe the function of a step for the result key."""

from __future__ import annotations

import inspect
from collections.abc import Callable, Mapping
from pathlib import Path
from types import FunctionType
from typing import Any, get_type_hints

from pydantic import JsonValue, TypeAdapter, ValidationError
from pydantic_core import PydanticSerializationError

from mivern_forge.adapters.base import Adapter
from mivern_forge.pipeline.identity_code import (
    DECLARED_MODULES,
    PLAIN_STEP,
    callable_index,
    definition_index,
    function_wrappers,
    python_function,
)
from mivern_forge.pipeline.identity_environment import SourceInventory
from mivern_forge.pipeline.values import json_value


def callable_state(
    function: Callable[..., object], inventory: SourceInventory
) -> dict[str, JsonValue]:
    """Return what the source files do not say about a function, such as its default values."""
    target = python_function(function)
    scopes = (wrapper.__globals__ for wrapper in function_wrappers(target))
    declared = next(
        (scope[DECLARED_MODULES] for scope in scopes if DECLARED_MODULES in scope), None
    )
    describe = _Description(target.__qualname__, inventory, declared)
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
        configuration = vars(owner)
    # An inherited method can use what the class of the object defines.
    owner_class = owner if owner is None or isinstance(owner, type) else type(owner)
    source = Path(target.__code__.co_filename).resolve()
    state: dict[str, JsonValue] = {
        "origin": inventory.origin(source, str(target.__globals__.get("__name__"))),
        "function": target.__qualname__,
        "index": callable_index(function),
        "owner": None if owner_class is None else inventory.class_name(owner_class),
        "defaults": defaults,
        "configuration": describe.value("the settings of its object", configuration),
    }
    held = inspect.getclosurevars(target).nonlocals
    holds_code = any(
        isinstance(value, (FunctionType, type, tuple))
        for name, value in held.items()
        if name != "__class__"
    )
    if holds_code or "__wrapped__" in vars(target):
        state["wrapper"] = describe.function(target)
    else:
        state["closure"] = {
            name: {"class": value.__qualname__}
            if name == "__class__" and isinstance(value, type)
            else describe.value(repr(name), value)
            for name, value in held.items()
        }
    json_value(state)
    return state


class _Description:
    """Describe values that a step function holds, or say why Forge cannot."""

    def __init__(self, step: str, inventory: SourceInventory, declared: object) -> None:
        self.step = step
        self.inventory = inventory
        self.declared = declared
        self.seen: dict[FunctionType, int] = {}

    def _refuse(self, place: str, value: object) -> ValueError:
        return ValueError(
            f"Forge cannot describe {place}, which step function {self.step} uses, so it cannot "
            f"tell when a saved result is out of date. The value has the type {type(value).__name__}. "
            f"{PLAIN_STEP}"
        )

    def value(self, place: str, value: object) -> JsonValue:
        try:
            return json_value(value)
        except ValidationError as error:
            raise self._refuse(place, value) from error

    def default(self, name: str, value: object, annotation: Any = Any) -> JsonValue:
        place = f"the default value of {name!r}"
        try:
            serialized = TypeAdapter(annotation).dump_python(value, mode="json", warnings="error")
        except PydanticSerializationError as error:
            raise self._refuse(place, value) from error
        return {
            "value": self.value(place, serialized),
            "type": self.inventory.class_name(type(value), self.declared),
        }

    def function(self, function: FunctionType) -> JsonValue:
        """Describe a wrapper and, through what it holds, the functions that it calls."""
        if function in self.seen:
            return {"same": self.seen[function]}
        self.seen[function] = len(self.seen)
        source = Path(function.__code__.co_filename).resolve()
        if source.suffix != ".py" or not source.is_file():
            raise ValueError(
                f"Step function {self.step} uses {function.__qualname__}, which has no .py file. "
                f"{PLAIN_STEP}"
            )
        # inspect.signature() shows the parameters of the wrapped function, not those of a wrapper.
        parameters = inspect.signature(function, follow_wrapped=False).parameters.values()
        defaults = {
            parameter.name: parameter.default
            for parameter in parameters
            if parameter.default is not inspect.Parameter.empty
        }
        return {
            "origin": self.inventory.origin(source, str(function.__globals__.get("__name__"))),
            "function": function.__code__.co_qualname,
            "index": definition_index(function),
            "defaults": self._held(defaults, is_default=True),
            "closure": self._held(inspect.getclosurevars(function).nonlocals),
        }

    def _held(self, values: Mapping[str, object], *, is_default: bool = False) -> JsonValue:
        return {
            name: self.default(name, value)
            if is_default and not isinstance(value, (FunctionType, type))
            else self._tagged(repr(name), value)
            for name, value in values.items()
        }

    def _tagged(self, place: str, value: object) -> JsonValue:
        """Name the form of a value, so that no text or list equals a function or a class."""
        if isinstance(value, FunctionType):
            return {"function": self.function(value)}
        if isinstance(value, type):
            return {"class": self.inventory.class_name(value, self.declared)}
        if type(value) is tuple:
            return {"tuple": [self._tagged(place, item) for item in value]}
        return {"value": self.value(place, value)}
