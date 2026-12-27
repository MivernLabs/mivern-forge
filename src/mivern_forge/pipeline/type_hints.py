"""Read the annotations of a step function, and say which types do not exist in the run."""

from __future__ import annotations

import inspect
import sys
from collections.abc import Callable, Collection
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any, get_type_hints


@dataclass(frozen=True)
class FunctionHints:
    """The type of each annotation, and the unknown name in each one that Python cannot evaluate."""

    found: dict[str, Any]
    missing: dict[str, str]


def function_hints(function: Callable[..., object]) -> FunctionHints:
    """Evaluate each annotation alone, so that a missing type fails only where Forge needs it."""
    try:
        return FunctionHints(get_type_hints(function), {})
    except NameError:
        pass
    target = inspect.unwrap(function)
    names = getattr(target, "__globals__", {})
    parameters = getattr(target, "__type_params__", ())
    found: dict[str, Any] = {}
    missing: dict[str, str] = {}
    for name, annotation in _annotations(function).items():
        alone: Any = SimpleNamespace(__annotations__={name: annotation}, __type_params__=parameters)
        try:
            found |= get_type_hints(alone, globalns=names)
        except NameError as error:
            missing[name] = error.name or str(annotation)
    return FunctionHints(found, missing)


def function_signature(function: Callable[..., object]) -> inspect.Signature:
    """Read the parameters. Python 3.14 would evaluate the annotations too, and one can be missing."""
    if sys.version_info >= (3, 14):
        import annotationlib

        return inspect.signature(function, annotation_format=annotationlib.Format.FORWARDREF)
    return inspect.signature(function)


def _annotations(function: Callable[..., object]) -> dict[str, Any]:
    if sys.version_info >= (3, 14):
        import annotationlib

        return annotationlib.get_annotations(function, format=annotationlib.Format.FORWARDREF)
    return inspect.get_annotations(function)


def needed_hints(
    function: Callable[..., object], step: str, names: Collection[str]
) -> dict[str, Any]:
    """Return the types of a step function. Raise ValueError if one of ``names`` has none.

    ``names`` has parameters and ``return``. Any other annotation can have a missing type.
    """
    hints = function_hints(function)
    for name, missing in hints.missing.items():
        if name in names:
            where = "the return value" if name == "return" else f"the parameter {name}"
            raise ValueError(
                f"Step {step} has the type {missing} in the annotation of {where}, and Python "
                "does not find it in the run. Import or define it outside if TYPE_CHECKING:, "
                "because that block runs only in a type checker"
            )
    return hints.found
