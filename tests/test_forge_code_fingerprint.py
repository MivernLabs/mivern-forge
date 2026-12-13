"""Code fingerprints identify source code, not the interpreter's object references."""

from __future__ import annotations

import sys
from collections.abc import Iterator
from types import CodeType, FunctionType
from typing import cast

from mivern_forge.pipeline.callables import code_fingerprint

SOURCE = """
def step(path):
    def nested(value):
        return value, 1.5, -0.0, 2j, b"raw", frozenset({"a", "b"}), ...
    return nested(path + "/payload/number.json"), None, True
"""


def _step(source: str, filename: str) -> FunctionType:
    namespace: dict[str, object] = {}
    exec(compile(source, filename, "exec"), namespace)
    return cast(FunctionType, namespace["step"])


def _strings(code: CodeType) -> Iterator[str]:
    for constant in code.co_consts:
        if isinstance(constant, str):
            yield constant
        elif isinstance(constant, CodeType):
            yield from _strings(constant)


def test_fingerprint_ignores_later_interning_of_its_strings() -> None:
    step = _step(SOURCE, "first.py")
    before = code_fingerprint(step)
    interned = [sys.intern(text) for text in _strings(step.__code__)]
    assert "/payload/number.json" in interned
    assert code_fingerprint(step) == before


def test_fingerprint_ignores_extra_references_to_constants() -> None:
    step = _step(SOURCE, "first.py")
    before = code_fingerprint(step)
    held = list(step.__code__.co_consts) * 3
    assert held
    assert code_fingerprint(step) == before


def test_fingerprint_ignores_the_file_name() -> None:
    assert code_fingerprint(_step(SOURCE, "first.py")) == code_fingerprint(
        _step(SOURCE, "second.py")
    )


def test_fingerprint_changes_with_a_constant() -> None:
    changed = SOURCE.replace("1.5", "2.5")
    assert code_fingerprint(_step(SOURCE, "first.py")) != code_fingerprint(
        _step(changed, "first.py")
    )


def test_fingerprint_separates_negative_zero() -> None:
    changed = SOURCE.replace("-0.0", "0.0")
    assert code_fingerprint(_step(SOURCE, "first.py")) != code_fingerprint(
        _step(changed, "first.py")
    )
