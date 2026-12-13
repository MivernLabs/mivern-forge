"""Identify selected Python code and reject loaded implementations with stale source."""

from __future__ import annotations

import hashlib
import inspect
import sys
from collections.abc import Callable, Iterator, Sequence
from pathlib import Path
from types import CodeType, FunctionType, ModuleType


def _normalized(code: CodeType) -> CodeType:
    return code.replace(
        co_filename="",
        co_consts=tuple(
            _normalized(item) if isinstance(item, CodeType) else item for item in code.co_consts
        ),
    )


def _field(tag: bytes, payload: bytes) -> bytes:
    return tag + len(payload).to_bytes(8, "big") + payload


def _encoded(value: object) -> bytes:
    """Encode a code constant without marshal.

    marshal records whether a string is interned, so interning a constant later
    gave the same function a second fingerprint within one process.
    """
    if value is None:
        return _field(b"N", b"")
    if value is Ellipsis:
        return _field(b"E", b"")
    if isinstance(value, bool):
        return _field(b"T" if value else b"F", b"")
    if isinstance(value, int):
        return _field(b"I", str(value).encode())
    if isinstance(value, float):
        return _field(b"D", value.hex().encode())
    if isinstance(value, complex):
        return _field(b"C", _encoded(value.real) + _encoded(value.imag))
    if isinstance(value, str):
        return _field(b"S", value.encode("utf-8", "surrogatepass"))
    if isinstance(value, bytes):
        return _field(b"B", value)
    if isinstance(value, tuple):
        return _field(b"(", b"".join(_encoded(item) for item in value))
    if isinstance(value, frozenset):
        return _field(b"{", b"".join(sorted(_encoded(item) for item in value)))
    if isinstance(value, CodeType):
        return _field(b"K", _encoded_code(value))
    raise ValueError(f"Unsupported code constant type: {type(value).__name__}")


def _encoded_code(code: CodeType) -> bytes:
    """Encode the fields marshal wrote, except the file name."""
    fields: tuple[object, ...] = (
        code.co_argcount,
        code.co_posonlyargcount,
        code.co_kwonlyargcount,
        code.co_stacksize,
        code.co_flags,
        code.co_code,
        code.co_consts,
        code.co_names,
        code.co_varnames,
        code.co_freevars,
        code.co_cellvars,
        code.co_name,
        code.co_qualname,
        code.co_firstlineno,
        code.co_linetable,
        code.co_exceptiontable,
    )
    return b"".join(_encoded(field) for field in fields)


def code_fingerprint(function: Callable[..., object]) -> str:
    target = getattr(function, "__func__", function)
    if not isinstance(target, FunctionType):
        raise ValueError("Step callables must be Python functions or bound methods")
    return hashlib.sha256(_encoded_code(target.__code__)).hexdigest()


def _definitions(code: CodeType) -> Iterator[CodeType]:
    for item in code.co_consts:
        if isinstance(item, CodeType):
            yield item
            yield from _definitions(item)


def verify_loaded_sources(function: Callable[..., object], paths: Sequence[Path]) -> None:
    """Compare loaded functions with source without executing imports or user code."""
    allowed = set(paths)
    target = getattr(function, "__func__", function)
    if not isinstance(target, FunctionType):
        raise ValueError("Step callables must have Python source")
    pins = target.__globals__.get("__mivern_forge_source_pins__", {})
    if not isinstance(pins, dict):
        raise ValueError("Invalid loaded Python source pins")
    for name, expected in pins.items():
        if not isinstance(name, str) or not isinstance(expected, str):
            raise ValueError("Invalid loaded Python source pins")
        source_path = Path(name).resolve()
        if (
            source_path in allowed
            and hashlib.sha256(source_path.read_bytes()).hexdigest() != expected
        ):
            raise ValueError(f"Loaded Python dependency source changed; reload it: {source_path}")
    candidates = [target]
    owner = getattr(function, "__self__", None)
    if owner is not None:
        for cls in type(owner).__mro__:
            for value in vars(cls).values():
                if isinstance(value, (staticmethod, classmethod)):
                    value = value.__func__
                elif isinstance(value, property):
                    value = value.fget
                if isinstance(value, FunctionType):
                    candidates.append(value)
    for value in inspect.getclosurevars(target).globals.values():
        if isinstance(value, FunctionType):
            candidates.append(value)
        elif isinstance(value, ModuleType):
            location = getattr(value, "__file__", None)
            if location is not None and Path(location).resolve() in allowed:
                candidates.extend(
                    item for item in vars(value).values() if isinstance(item, FunctionType)
                )
    compiled: dict[Path, tuple[CodeType, ...]] = {}
    for candidate in candidates:
        path = Path(candidate.__code__.co_filename).resolve()
        if path not in allowed:
            continue
        if path not in compiled:
            source = compile(
                path.read_bytes(), str(path), "exec", dont_inherit=True, optimize=sys.flags.optimize
            )
            compiled[path] = tuple(_definitions(source))
        matches = [
            code
            for code in compiled[path]
            if code.co_qualname == candidate.__code__.co_qualname
            and code.co_firstlineno == candidate.__code__.co_firstlineno
        ]
        if not any(_normalized(code) == _normalized(candidate.__code__) for code in matches):
            raise ValueError(
                f"Loaded Python code has changed source; reload it before planning: {path}"
            )
