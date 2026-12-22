"""The comparison of loaded code with its file ignores the interpreter's object references."""

from __future__ import annotations

import math
import os
import struct
import subprocess
import sys
from collections.abc import Iterator
from types import CodeType, FunctionType
from typing import cast

import pytest

from mivern_forge.pipeline.identity_loaded import _encoded_code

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


def test_encoded_code_ignores_later_interning_of_its_strings() -> None:
    step = _step(SOURCE, "first.py")
    before = _encoded_code(step.__code__)
    interned = [sys.intern(text) for text in _strings(step.__code__)]
    assert "/payload/number.json" in interned
    assert _encoded_code(step.__code__) == before


def test_encoded_code_ignores_extra_references_to_constants() -> None:
    step = _step(SOURCE, "first.py")
    before = _encoded_code(step.__code__)
    held = list(step.__code__.co_consts) * 3
    assert held
    assert _encoded_code(step.__code__) == before


def test_encoded_code_ignores_the_file_name_and_line_numbers() -> None:
    assert _encoded_code(_step(SOURCE, "first.py").__code__) == _encoded_code(
        _step("\n" + SOURCE, "second.py").__code__
    )


def test_encoded_code_changes_with_a_constant() -> None:
    changed = SOURCE.replace("1.5", "2.5")
    assert _encoded_code(_step(SOURCE, "first.py").__code__) != _encoded_code(
        _step(changed, "first.py").__code__
    )


def _encoded_with(constant: object) -> bytes:
    """Encode one compiled function with a single constant swapped in place."""
    code = _step("def step():\n    return 0.5\n", "first.py").__code__
    position = code.co_consts.index(0.5)
    constants = code.co_consts[:position] + (constant,) + code.co_consts[position + 1 :]
    return _encoded_code(code.replace(co_consts=constants))


@pytest.mark.parametrize(
    ("first", "second"),
    [
        (0.0, -0.0),
        (math.nan, math.copysign(math.nan, -1.0)),
        (math.nan, struct.unpack(">d", bytes.fromhex("7ff8000000000001"))[0]),
        (1, True),
        (0, False),
        (5, -5),
        (1, 1.0),
        (1j, -1j),
        ("a", b"a"),
        ("\ud800", "\ud801"),
        (("a", "b"), ("a", ("b",))),
        (("ab",), ("a", "b")),
        (frozenset({"a"}), frozenset({"b"})),
        (slice(None, 2), slice(2, None)),
        (slice(1, 2), slice(1, 2, 3)),
        (slice(1, 2, None), (1, 2, None)),
        (10**5000, 10**5000 + 1),
    ],
    ids=[
        "signed-zero",
        "nan-sign",
        "nan-payload",
        "bool-int",
        "false-zero",
        "int-sign",
        "int-float",
        "complex",
        "str-bytes",
        "lone-surrogate",
        "tuple-nesting",
        "tuple-split",
        "frozenset",
        "slice",
        "slice-step",
        "slice-tuple",
        "long-int",
    ],
)
def test_encoded_code_separates_distinct_constants(first: object, second: object) -> None:
    assert _encoded_with(first) != _encoded_with(second)


def test_encoded_code_rejects_unsupported_constants() -> None:
    with pytest.raises(ValueError, match="Unsupported code constant type: object"):
        _encoded_with(object())


MEMBERSHIP = """
import sys
from typing import cast
from types import FunctionType
from mivern_forge.pipeline.identity_loaded import _encoded_code

namespace: dict[str, object] = {}
exec("def step(value):\\n    return value in {'alpha', 'beta', 'gamma', 'delta'}\\n", namespace)
step = cast(FunctionType, namespace["step"])
assert any(isinstance(item, frozenset) for item in step.__code__.co_consts)
print(_encoded_code(step.__code__).hex())
"""


def test_encoded_code_ignores_frozenset_iteration_order() -> None:
    encodings = {
        subprocess.run(
            [sys.executable, "-c", MEMBERSHIP],
            env={**os.environ, "PYTHONHASHSEED": seed},
            capture_output=True,
            text=True,
            check=True,
        ).stdout
        for seed in ("0", "1", "2", "3")
    }
    assert len(encodings) == 1
