"""Check optional transport imports without a provider SDK or network access."""

from __future__ import annotations

import importlib
import importlib.abc
import importlib.machinery
import sys
from collections.abc import Sequence
from pathlib import Path
from types import ModuleType

BLOCKED = frozenset({"mivern_embed", "modal", "modal_proto", "torch", "numpy", "datasets"})


class BlockImports(importlib.abc.MetaPathFinder):
    def find_spec(
        self, fullname: str, path: Sequence[str] | None = None, target: ModuleType | None = None
    ) -> importlib.machinery.ModuleSpec | None:
        if fullname.split(".", 1)[0] in BLOCKED:
            raise ModuleNotFoundError(f"Forbidden optional dependency: {fullname}")
        return None


def block_network(event: str, args: tuple[object, ...]) -> None:
    if event in {"socket.connect", "socket.getaddrinfo", "socket.bind"}:
        raise RuntimeError(f"Forbidden network operation: {event}")


def main() -> None:
    sys.path.insert(0, str(Path(sys.argv[1]).resolve()))
    sys.meta_path.insert(0, BlockImports())
    sys.addaudithook(block_network)
    for name in ("_modal_contracts", "modal", "modal_worker", "_modal_sdk"):
        importlib.import_module(f"mivern_forge.execution.{name}")
    from mivern_forge.execution._modal_sdk import _SdkBoundary

    try:
        _SdkBoundary.require_sdk()
    except RuntimeError as error:
        if "optional Modal SDK" not in str(error):
            raise
    else:
        raise RuntimeError("Missing optional SDK was not reported")
    if any(name.split(".", 1)[0] in BLOCKED for name in sys.modules):
        raise RuntimeError("A forbidden dependency was imported")
    print("SDK-free Forge Modal imports verified")


if __name__ == "__main__":
    main()
