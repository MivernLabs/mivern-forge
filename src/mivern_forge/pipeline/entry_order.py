"""Count the order of dictionary entries in the values of the user.

A digest of Forge sorts every dictionary. A step gets the entries in the order in which the user
wrote them, so the plan also has a digest of each value whose order is not the sorted one. The
values themselves keep their form, so a plan of Forge 0.1, which has no order, still compares.
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from typing import Any

from pydantic import JsonValue

from mivern_forge.pipeline.artifacts import canonical_bytes, ordered_bytes

# The semantic parameters of a callable step have this field if a value is not in sorted order. The
# plan entry of such a step always has it, for the list of ``each``. It shows that Forge looked.
ORDER = "order"


def entry_order(values: Mapping[str, Any]) -> dict[str, JsonValue]:
    """Return a digest of each value that has a dictionary whose entries are not sorted."""
    found: dict[str, JsonValue] = {}
    for name, value in values.items():
        ordered = ordered_bytes(value)
        if ordered != canonical_bytes(value):
            found[name] = hashlib.sha256(ordered).hexdigest()
    return found


def with_order(semantic: Mapping[str, JsonValue]) -> dict[str, JsonValue]:
    """Add the order to the semantic parameters of a callable step."""
    order = entry_order(_user_values(semantic))
    return {**semantic, ORDER: order} if order else dict(semantic)


def _user_values(semantic: Mapping[str, Any]) -> dict[str, Any]:
    """Name the values that a step gets. The order of the names themselves has no effect."""
    state = semantic["callable"]
    groups = {
        "binding": semantic["binding"],
        "callable.defaults": state["defaults"],
        "callable.closure": state.get("closure", {}),
        "callable": {name: state[name] for name in ("configuration", "wrapper") if name in state},
    }
    return {
        f"{group}.{name}": value
        for group, values in groups.items()
        for name, value in values.items()
    }


def keeps_order(entry: Mapping[str, Any]) -> bool:
    """Say whether a plan entry has the order. A registered operation and Forge 0.1 have none."""
    return ORDER in entry


def without_order(entry: Mapping[str, Any]) -> dict[str, Any]:
    """Return a plan entry of a callable step that says nothing about the order."""
    params = entry.get("params")
    if isinstance(params, dict) and {"binding", "callable"} <= params.keys():
        params = {name: value for name, value in params.items() if name != ORDER}
    kept = {name: value for name, value in entry.items() if name != ORDER}
    return kept | {"params": params} if "params" in entry else kept


def reordered(before: Mapping[str, Any], after: Mapping[str, Any]) -> dict[str, tuple[str, ...]]:
    """Name the values of two plan entries that differ only in the order of their entries.

    The key is the field of the plan entry that has the values. The result is empty if one of the
    two entries does not have the order.
    """
    if not (keeps_order(before) and keeps_order(after)):
        return {}
    found = {
        "params": _reordered(
            _user_values(before["params"]),
            _user_values(after["params"]),
            before["params"].get(ORDER, {}),
            after["params"].get(ORDER, {}),
        ),
        "each": _reordered(
            before.get("each", {}), after.get("each", {}), before[ORDER], after[ORDER]
        ),
    }
    return {field: names for field, names in found.items() if names}


def _reordered(
    before: Mapping[str, Any],
    after: Mapping[str, Any],
    order_before: Mapping[str, Any],
    order_after: Mapping[str, Any],
) -> tuple[str, ...]:
    return tuple(
        name
        for name in sorted(before.keys() & after.keys())
        if order_before.get(name) != order_after.get(name)
        and canonical_bytes(before[name]) == canonical_bytes(after[name])
    )
