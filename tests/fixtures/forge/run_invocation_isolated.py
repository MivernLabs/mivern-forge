"""Run invocation examples with domain/ML/provider imports and network access blocked."""

from __future__ import annotations

import importlib.abc
import importlib.machinery
import runpy
import sys
from collections.abc import Sequence
from pathlib import Path
from types import ModuleType

BLOCKED = frozenset(
    {"mivern_embed", "torch", "transformers", "sentence_transformers", "datasets", "modal", "numpy"}
)


class BlockDomainImports(importlib.abc.MetaPathFinder):
    def find_spec(
        self,
        fullname: str,
        path: Sequence[str] | None = None,
        target: ModuleType | None = None,
    ) -> importlib.machinery.ModuleSpec | None:
        if fullname.split(".", 1)[0] in BLOCKED:
            raise ImportError(f"Forbidden standalone Forge import: {fullname}")
        return None


def block_network(event: str, args: tuple[object, ...]) -> None:
    if event in {"socket.connect", "socket.getaddrinfo", "socket.bind"}:
        raise RuntimeError(f"Forbidden standalone Forge network operation: {event}")


def main() -> None:
    source, example, workspace = (Path(value).resolve() for value in sys.argv[1:4])
    extra = sys.argv[4:]
    sys.meta_path.insert(0, BlockDomainImports())
    sys.addaudithook(block_network)
    sys.path[:0] = [str(source), str(example.parent)]
    sys.argv = [str(example), str(workspace), *extra]
    runpy.run_path(str(example), run_name="__main__")
    if any(name.split(".", 1)[0] in BLOCKED for name in sys.modules):
        raise RuntimeError("A forbidden library loaded during standalone execution")


if __name__ == "__main__":
    main()
