"""Workspaces that state version 1 wrote, and the operations that made them."""

from __future__ import annotations

import shutil
import sqlite3
from collections import Counter
from collections.abc import Callable
from contextlib import closing
from dataclasses import replace
from pathlib import Path

from forge_number_fixture import Number, fixture_registry
from pydantic import BaseModel

from mivern_forge.pipeline.artifacts import ArtifactDraft
from mivern_forge.pipeline.operations import OperationRegistry, Port, TaskContext
from mivern_forge.pipeline.planning import PipelineSpec, StepSpec
from mivern_forge.pipeline.runner import LocalRunner

STATE_V1 = Path(__file__).resolve().parent / "fixtures/state-v1"


class Numbers:
    """Operations that publish a number and count their executions by value."""

    def __init__(self, action: Callable[[int, TaskContext], None] | None = None) -> None:
        self.calls: Counter[int] = Counter()
        base = fixture_registry(lambda: None)
        number = base.require("example.number@1")

        def execute(context: TaskContext, raw: BaseModel) -> dict[str, ArtifactDraft]:
            value = Number.model_validate(raw.model_dump()).value
            self.calls[value] += 1
            if action is not None:
                action(value, context)
            return number.execute(context, raw)

        self.registry = OperationRegistry(base.contracts)
        self.registry.register(replace(number, execute=execute))
        self.registry.register(
            replace(number, name="example.once@1", execute=execute, replay_safe=False)
        )
        self.registry.register(
            replace(
                number,
                name="example.next@1",
                execute=execute,
                inputs={"source": Port(kind="number", contract="example.number/v1")},
            )
        )


def number(value: int, *, cache: str = "reuse", once: bool = False, needs: str = "") -> StepSpec:
    return StepSpec.model_validate(
        {
            "operation": "example.once@1" if once else "example.number@1",
            "params": {"value": value},
            "cache": cache,
            "needs": (needs,) if needs else (),
        }
    )


def after(source: str, value: int, *, cache: str = "never") -> StepSpec:
    return StepSpec.model_validate(
        {
            "operation": "example.next@1",
            "params": {"value": value},
            "cache": cache,
            "inputs": {"source": f"step://{source}/number"},
        }
    )


def numbers(**steps: StepSpec) -> PipelineSpec:
    return PipelineSpec(
        apiVersion="mivern.pipeline/v1", kind="Pipeline", name="numbers", steps=steps
    )


# The runs of the fixture. Its README says what happened to each.
VERSION_1_RUNS = {
    "executed": numbers(number=number(1)),
    "reused": numbers(number=number(1)),
    "first": numbers(number=number(2)),
    "second": numbers(number=number(2)),
    "twins": numbers(a=number(3, cache="never"), b=number(3, cache="never")),
    "half-twins": numbers(a=number(10, cache="never"), b=number(10, cache="never")),
    "failed-reuse": numbers(number=number(4)),
    "failed-never": numbers(number=number(5, cache="never")),
    "stuck": numbers(number=number(6)),
    "interrupted": numbers(a=number(7, cache="never"), b=number(70, once=True, needs="a")),
    "outside": numbers(a=number(8), b=number(80, needs="a")),
    "mixed": numbers(a=number(1), b=number(1, cache="never")),
    "cancelling": numbers(number=number(9)),
}


def version_1_workspace(path: Path) -> Path:
    """Copy the fixture. Its artifacts are under ``artifacts``, and one run used ``outside``."""
    shutil.copytree(STATE_V1, path, ignore=shutil.ignore_patterns("control.sql", "README.md"))
    with closing(sqlite3.connect(path / "control.sqlite")) as db:
        db.executescript((STATE_V1 / "control.sql").read_text(encoding="utf-8"))
    return path


def run_numbers(
    runner: LocalRunner, spec: PipelineSpec, run_id: str, *, resume: bool = False
) -> str:
    return str(
        runner.run_spec(spec, base_dir=runner.workspace, run_id=run_id, resume=resume)["status"]
    )
