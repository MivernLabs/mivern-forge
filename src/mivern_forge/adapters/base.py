"""Shared binding metadata; adapter families retain their own operational interfaces."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Literal

from pydantic import JsonValue

from mivern_forge.pipeline.operations import TaskContext

if TYPE_CHECKING:
    from mivern_forge.adapters.training.request import TrainingRequest
    from mivern_forge.compute.records import Compute
    from mivern_forge.datasets.contracts import DatasetRequirement


@dataclass(frozen=True)
class CallBinding:
    arguments: dict[str, JsonValue]
    semantic: dict[str, JsonValue]
    placement: dict[str, JsonValue] = field(default_factory=dict)
    # Some bindings can check their local files only after Forge picks the target.
    _check_local: Callable[[], None] | None = field(default=None, repr=False, compare=False)


@dataclass(frozen=True)
class ModelExport:
    """A directory with a closed set of inference files.

    A step returns one under its work directory, and receives one with verified store files.
    """

    path: Path


class Adapter(ABC):
    """Identity/binding metadata shared by integrations, separate from their operations."""

    cache: Literal["reuse", "never"] = "never"
    replay_safe: bool = False
    packages: tuple[str, ...] = ()

    @abstractmethod
    def configuration(self) -> dict[str, JsonValue]:
        """Return JSON configuration that affects this adapter's behavior."""

    def bind(self, method: str, arguments: Mapping[str, JsonValue], base_dir: Path) -> CallBinding:
        """Resolve external inputs before execution; semantic fields exclude placement."""
        return CallBinding(dict(arguments), dict(arguments))

    def requirements(
        self, method: str, arguments: Mapping[str, JsonValue]
    ) -> dict[str, DatasetRequirement]:
        """Declare dataset requirements for this configured call, without reading data."""
        return {}

    def declaration(self) -> dict[str, JsonValue]:
        """Provide an explicit factory/config for transporting a custom integration."""
        raise ValueError(
            f"{type(self).__name__} has to define declaration(), because another process builds "
            'this adapter. Return {"python": "module:Class", "config": {...}}'
        )


class DatasetAdapter(Adapter, ABC):
    """A dataset integration declares its value representation and reusable methods."""

    @property
    @abstractmethod
    def dataset_type(self) -> type[object]:
        """Python representation used by this dataset provider."""


class TrainingAdapter(Adapter, ABC):
    """Training integrations declare model capability and export inference files."""

    @property
    @abstractmethod
    def model_capability(self) -> str:
        """Capability of the models produced by this trainer."""

    def check_request(self, request: TrainingRequest, compute: Compute | None) -> None:
        """Refuse a request that this trainer cannot run, while Forge plans the step.

        ``compute`` is the compute request of the step. A trainer that reads ``request.model``
        overrides this method, so that no other trainer ignores a model.
        """
        if request.model is not None:
            raise ValueError(
                f"{type(self).__name__} does not take a model from its training request"
            )

    def train(self, request: TrainingRequest) -> ModelExport:
        """Execute a resolved request; family integrations opt into this workflow."""
        raise NotImplementedError("This training integration does not implement train requests")


_CONTEXT: ContextVar[TaskContext | None] = ContextVar("forge_task_context", default=None)
_BINDING: ContextVar[CallBinding | None] = ContextVar("forge_call_binding", default=None)


def current_task_context() -> TaskContext:
    """Return the context of the running step callable or adapter method.

    Raise ValueError outside a task.
    """
    context = _CONTEXT.get()
    if context is None:
        raise ValueError("This adapter operation must run inside a Forge task")
    return context


def current_call_binding() -> CallBinding:
    """Resolved placement is private to one call and excluded from semantic identity."""
    binding = _BINDING.get()
    if binding is None:
        raise ValueError("No bound adapter call is executing")
    return binding


@contextmanager
def task_context(context: TaskContext, binding: CallBinding | None = None) -> Iterator[None]:
    token = _CONTEXT.set(context)
    bound_token = _BINDING.set(binding)
    try:
        yield
    finally:
        _BINDING.reset(bound_token)
        _CONTEXT.reset(token)
