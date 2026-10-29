"""Public graph execution contracts and integrations."""

from typing import TYPE_CHECKING

from mivern_forge.adapters.execution.base import ExecutionAdapter
from mivern_forge.adapters.execution.local import LocalExecutor

if TYPE_CHECKING:
    from mivern_forge.adapters.execution.modal import ModalExecutor, ModalPipelineClient

__all__ = ["ExecutionAdapter", "LocalExecutor", "ModalExecutor", "ModalPipelineClient"]


def __getattr__(name: str) -> object:
    if name in {"ModalExecutor", "ModalPipelineClient"}:
        from mivern_forge.adapters.execution import modal

        return getattr(modal, name)
    raise AttributeError(name)
