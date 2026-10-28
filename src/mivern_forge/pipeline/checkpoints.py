"""Bind application-owned training checkpoints to explicit resume operations."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import replace
from pathlib import Path

from pydantic import ConfigDict, Field

from mivern_forge.pipeline.artifacts import (
    ArtifactDraft,
    ArtifactManifest,
    Record,
    canonical_bytes,
    digest,
)
from mivern_forge.pipeline.learning import TrainingProvenance, make_training_operation
from mivern_forge.pipeline.operations import Operation, Port, TaskContext, code_identity
from mivern_forge.resources.learning import (
    ADAPTER,
    SHA256,
    BoundResource,
    ModelResource,
    TrainingRecipe,
)

RESUME_PROVENANCE_KEY = "mivern.forge.resume/v1"


class TrainerIdentity(Record):
    """Logical fresh-training implementation, independent of its resume adapter."""

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    operation: str = Field(pattern=ADAPTER)
    code_sha256: str = Field(pattern=SHA256)
    environment_sha256: str = Field(pattern=SHA256)

    @classmethod
    def from_operation(cls, operation: Operation) -> TrainerIdentity:
        return cls(
            operation=operation.name,
            code_sha256=operation.code_sha256,
            environment_sha256=operation.environment_sha256,
        )


class TrainingCheckpointBinding(Record):
    """Exact training inputs and logical trainer required by a checkpoint."""

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    training: TrainingProvenance
    trainer: TrainerIdentity


def make_training_resume_operation(
    *,
    name: str,
    dataset: Port,
    checkpoint: Port,
    model: Port,
    model_capability: str,
    trainer: TrainerIdentity,
    read_checkpoint_binding: Callable[[Path, ArtifactManifest], TrainingCheckpointBinding],
    resume: Callable[
        [TaskContext, BoundResource[ModelResource], BoundResource[TrainingRecipe]], ArtifactDraft
    ],
    code_sha256: str,
    environment_sha256: str,
    max_model_input_bytes: int = 64 * 1024,
) -> Operation:
    """Resume only from an explicitly supplied, exactly matching checkpoint artifact.

    The recipe retains its fresh trainer's adapter. The application owns checkpoint
    layout, decoding and training-state validation; Forge verifies the binding before
    calling ``resume``. Publication and replay policy remain the ordinary runner's.
    """
    caller = TrainerIdentity(
        operation=name,
        code_sha256=code_sha256,
        environment_sha256=environment_sha256,
    )
    trainer = TrainerIdentity.model_validate(
        trainer.model_dump(mode="python", warnings="error"), strict=True
    )

    def checked_resume(
        context: TaskContext,
        bound_model: BoundResource[ModelResource],
        recipe: BoundResource[TrainingRecipe],
    ) -> ArtifactDraft:
        input_refs = {name: ref.model_copy(deep=True) for name, ref in context.input_refs.items()}
        checkpoint_identity = input_refs["checkpoint"].identity()
        returned = read_checkpoint_binding(
            context.inputs["checkpoint"], context.input_manifests["checkpoint"]
        )
        binding = TrainingCheckpointBinding.model_validate(
            returned.model_dump(mode="python", warnings="error"), strict=True
        )
        expected = TrainingCheckpointBinding(
            training=TrainingProvenance(
                dataset=input_refs["dataset"].identity(),
                model_key=bound_model.key,
                model_snapshot=bound_model.snapshot(),
                recipe_key=recipe.key,
                recipe_snapshot=recipe.snapshot(),
                model_capability=model_capability,
            ),
            trainer=trainer,
        )
        if canonical_bytes(binding.model_dump(mode="json")) != canonical_bytes(
            expected.model_dump(mode="json")
        ):
            raise ValueError("Checkpoint binding does not match current training inputs or trainer")
        context.check_cancelled()
        draft = resume(context, bound_model, recipe)
        if context.input_refs != input_refs:
            raise ValueError("Resume callback changed the accepted input references")
        draft = ArtifactDraft.model_validate(
            draft.model_dump(mode="python", warnings="error"), strict=True
        )
        if RESUME_PROVENANCE_KEY in draft.provenance:
            raise ValueError("Trainer supplied reserved resume provenance")
        return draft.model_copy(
            update={
                "provenance": {
                    **draft.provenance,
                    RESUME_PROVENANCE_KEY: {
                        "checkpoint": checkpoint_identity.model_dump(mode="json"),
                        "binding": binding.model_dump(mode="json"),
                    },
                }
            }
        )

    operation = make_training_operation(
        name=trainer.operation,
        dataset=dataset,
        model=model,
        model_capability=model_capability,
        train=checked_resume,
        code_sha256=digest(
            {
                "caller_sha256": caller.code_sha256,
                "checkpoints_sha256": code_identity(Path(__file__)),
                "trainer": trainer.model_dump(mode="json"),
            }
        ),
        environment_sha256=caller.environment_sha256,
        max_model_input_bytes=max_model_input_bytes,
    )
    return replace(operation, name=name, inputs={**operation.inputs, "checkpoint": checkpoint})
