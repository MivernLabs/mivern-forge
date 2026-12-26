"""A small training pipeline of registered operations whose code and packages a test can change."""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping
from dataclasses import replace
from pathlib import Path
from typing import Any

from forge_state_fixture import Numbers, after, number, numbers
from pydantic import BaseModel

from mivern_forge.pipeline.artifacts import ArtifactDraft
from mivern_forge.pipeline.carry import CarryPreview, CarryRequest, preview_carry
from mivern_forge.pipeline.operations import Operation, OperationRegistry, TaskContext
from mivern_forge.pipeline.planning import CompiledPlan, PipelineSpec, StepSpec
from mivern_forge.pipeline.planning import compile_pipeline_spec as compile_spec
from mivern_forge.pipeline.runner import LocalRunner

REASON = "The change does not touch the training"


def step(operation: str, source: str, value: int, *, cache: str = "never") -> StepSpec:
    spec = after(source, value, cache=cache)
    return spec.model_copy(update={"operation": f"example.{operation}@1"})


def training(**changed: StepSpec) -> PipelineSpec:
    steps = {
        "prepare": number(1, cache="never"),
        "train": step("train", "prepare", 2),
        "evaluate": step("evaluate", "train", 3),
    }
    return numbers(**(steps | changed))


class Training:
    """One version of the pipeline. ``code`` and ``environment`` are digits of the digests.

    ``prepare`` is the code of the steps without an input, if it differs from ``code``. The step ``evaluate`` fails while its code is ``f``.
    """

    def __init__(
        self,
        workspace: Path,
        spec: PipelineSpec | None = None,
        *,
        code: str = "1",
        environment: str = "2",
        prepare: str | None = None,
        evaluate: str = "e",
        concurrency: int = 1,
    ) -> None:
        self.calls: Counter[str] = Counter()
        self.spec = spec or training()
        base = Numbers().registry
        registry = OperationRegistry(base.contracts)
        source = base.require("example.next@1")
        plain = base.require("example.number@1")
        for operation, name, digit in (
            (plain, "number", prepare or code),
            (source, "train", code),
            (source, "evaluate", evaluate),
        ):
            registry.register(self._counted(operation, name, digit, environment))
        self.runner = LocalRunner(workspace, registry, concurrency=concurrency)

    def _counted(self, operation: Operation, name: str, code: str, environment: str) -> Operation:
        def execute(context: TaskContext, raw: BaseModel) -> dict[str, ArtifactDraft]:
            self.calls[name] += 1
            if code == "f":
                raise ValueError("The metric is not defined")
            return operation.execute(context, raw)

        return replace(
            operation,
            name=f"example.{name}@1",
            execute=execute,
            code_sha256=code * 64,
            environment_sha256=environment * 64,
            replay_safe=name != "evaluate",
        )

    @property
    def plan(self) -> CompiledPlan:
        runner = self.runner
        return compile_spec(self.spec, runner.workspace, runner.registry, runner.store)

    def preview(self, steps: Mapping[str, str]) -> CarryPreview:
        runner = self.runner
        return preview_carry(self.plan, runner.state, steps, open_store=runner.open_store)

    def run(self, run_id: str | None, **options: Any) -> dict[str, Any]:
        return self.runner.run_spec(
            self.spec, base_dir=self.runner.workspace, run_id=run_id, **options
        )

    def run_first(self) -> None:
        assert self.run("first")["status"] == "succeeded"

    def carry(self, run_id: str | None, **steps: str) -> dict[str, Any]:
        """Preview the carry of ``train`` from ``first``, or of these steps, and start the run."""
        chosen = steps or {"train": "first"}
        code = self.preview(chosen).code
        return self.run(run_id, carry=CarryRequest(chosen, code, REASON))
