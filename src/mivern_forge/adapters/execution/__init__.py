"""Public graph execution contracts and integrations."""

from typing import TYPE_CHECKING

from mivern_forge.adapters.execution.base import ExecutionAdapter
from mivern_forge.adapters.execution.local import LocalExecutor

if TYPE_CHECKING:
    from mivern_forge.adapters.execution.configured_modal import ConfiguredModalExecutor
    from mivern_forge.adapters.execution.modal import ModalExecutor, ModalPipelineClient

__all__ = [
    "ConfiguredModalExecutor",
    "ExecutionAdapter",
    "LocalExecutor",
    "ModalExecutor",
    "ModalPipelineClient",
]


def __getattr__(name: str) -> object:
    if name == "ConfiguredModalExecutor":
        from mivern_forge.adapters.execution.configured_modal import ConfiguredModalExecutor

        return ConfiguredModalExecutor
    if name in {"ModalExecutor", "ModalPipelineClient"}:
        from mivern_forge.adapters.execution import modal

        return getattr(modal, name)
    raise AttributeError(name)
