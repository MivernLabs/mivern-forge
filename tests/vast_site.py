"""Change one process of a test, before its own code runs. A test installs it as sitecustomize.

The supervisor and its worker run here with the arguments that Vast.ai gets. This file leads the
worker to the loopback server, and gives the supervisor a machine with other properties.
"""

from __future__ import annotations

import importlib.util
import os
import sys
import time
from importlib.abc import MetaPathFinder
from importlib.machinery import ModuleSpec
from types import ModuleType

R2 = "FORGE_TEST_R2"
CLOCK = "FORGE_TEST_CLOCK"
PYTHON = "FORGE_TEST_PYTHON"
FILE_BYTES = "FORGE_TEST_FILE_BYTES"


class _Endpoint(MetaPathFinder):
    """Set the address of R2 as soon as Forge has loaded the module that uses it."""

    def find_spec(self, name: str, path: object, target: object = None) -> ModuleSpec | None:
        if name != "mivern_forge.compute.r2_objects":
            return None
        sys.meta_path.remove(self)
        spec = importlib.util.find_spec(name)
        assert spec is not None and spec.loader is not None
        load = spec.loader.exec_module

        def load_and_change(module: ModuleType) -> None:
            load(module)
            module.R2Bucket.endpoint = os.environ[R2]

        spec.loader.exec_module = load_and_change  # type: ignore[method-assign]  # Only here.
        return spec


if R2 in os.environ:
    sys.meta_path.insert(0, _Endpoint())
if offset_file := os.environ.get(CLOCK):
    now = time.time

    def changed_clock(path: str = offset_file) -> float:
        with open(path) as offset:
            return now() + float(offset.read())

    time.time = changed_clock
if version := os.environ.get(PYTHON):
    sys.version_info = tuple(map(int, version.split(".")))  # type: ignore[assignment]  # A fake.
if limit := os.environ.get(FILE_BYTES):
    # A file that cannot grow fails its writes as a full disk does.
    import resource

    resource.setrlimit(resource.RLIMIT_FSIZE, (int(limit), resource.RLIM_INFINITY))
