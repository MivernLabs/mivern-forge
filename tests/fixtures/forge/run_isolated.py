"""Run the Forge example with domain, ML, provider and network access blocked."""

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
    source, example, workspace = (Path(value).resolve() for value in sys.argv[1:])
    if any(name.split(".", 1)[0] in BLOCKED for name in sys.modules):
        raise RuntimeError("A forbidden library loaded before the import guard")
    sys.meta_path.insert(0, BlockDomainImports())
    sys.addaudithook(block_network)
    sys.path.insert(0, str(source))
    sys.argv = [str(example), str(workspace)]
    runpy.run_path(str(example), run_name="__main__")
    if any(name.split(".", 1)[0] in BLOCKED for name in sys.modules):
        raise RuntimeError("A forbidden library loaded during standalone execution")


if __name__ == "__main__":
    main()
