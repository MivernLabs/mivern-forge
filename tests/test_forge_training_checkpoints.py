"""Authored bytes exercise explicit checkpoint binding through the real local runner."""

from __future__ import annotations

import hashlib
from pathlib import Path

import pytest
from pydantic import JsonValue, ValidationError

from mivern_forge.pipeline.artifacts import (
    ArtifactDraft,
    ArtifactManifest,
    ArtifactRef,
    ContractRegistry,
    Producer,
    canonical_bytes,
    digest,
)
from mivern_forge.pipeline.checkpoints import (
    RESUME_PROVENANCE_KEY,
    TrainerIdentity,
    TrainingCheckpointBinding,
    make_training_resume_operation,
)
from mivern_forge.pipeline.learning import (
    TRAINING_PROVENANCE_KEY,
    TrainingProvenance,
    make_training_operation,
)
from mivern_forge.pipeline.operations import Operation, OperationRegistry, Port, TaskContext
from mivern_forge.pipeline.planning import PipelineSpec, StepSpec
from mivern_forge.pipeline.runner import LocalRunner
from mivern_forge.resources.learning import BoundResource, ModelResource, TrainingRecipe

DATASET = Port(kind="dataset", contract="fixture.checkpoint_data/v1")
CHECKPOINT = Port(kind="training_checkpoint", contract="fixture.training_checkpoint/v1")
MODEL = Port(kind="model", contract="fixture.checkpoint_model/v1")
CAPABILITY = "fixture.checkpoint_prediction/v1"
TRAIN = "fixture.checkpoint_train@1"
RESUME = "fixture.checkpoint_resume@1"
CODE = digest("authored training implementation")
ENVIRONMENT = digest("authored environment")
MAX_BYTES = 16 * 1024


def read_bytes(path: Path) -> bytes:
    with path.open("rb") as stream:
        payload = stream.read(MAX_BYTES + 1)
    if len(payload) > MAX_BYTES:
        raise ValueError("Fixture exceeds byte limit")
    return payload


def validate_payload(root: Path, manifest: ArtifactManifest) -> None:
    expected = (
        {"binding.json", "state.bin"} if manifest.contract == CHECKPOINT.contract else {"data"}
    )
    if {item.path for item in manifest.payloads} != expected:
        raise ValueError("Unexpected fixture inventory")
    for name in expected:
        read_bytes(root / name)


class Harness:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.resources = root / "resources"
        self.resources.mkdir()
        initial = b"authored initialization\n"
        (self.resources / "initial.bin").write_bytes(initial)
        self.model: dict[str, JsonValue] = {
            "apiVersion": "mivern.forge.learning/v1",
            "kind": "Model",
            "name": "fixture model",
            "adapter": "fixture.checkpoint_loader@1",
            "source": {"id": "authored", "sha256": digest("source declaration")},
            "capability": CAPABILITY,
            "inputs": {
                "initialization": {
                    "path": "initial.bin",
                    "sha256": hashlib.sha256(initial).hexdigest(),
                }
            },
            "config": {"variant": 1},
        }
        self.recipe: dict[str, JsonValue] = {
            "apiVersion": "mivern.forge.learning/v1",
            "kind": "TrainingRecipe",
            "name": "fixture recipe",
            "adapter": TRAIN,
            "dataset_contract": DATASET.contract,
            "model_capability": CAPABILITY,
            "config": {"steps": 2},
        }
        self.write_resources()
        contracts = ContractRegistry()
        for port in (DATASET, CHECKPOINT, MODEL):
            contracts.register(port.contract, validate_payload)
        self.registry = OperationRegistry(contracts)
        self.fresh = make_training_operation(
            name=TRAIN,
            dataset=DATASET,
            model=MODEL,
            model_capability=CAPABILITY,
            train=self.train,
            code_sha256=CODE,
            environment_sha256=ENVIRONMENT,
        )
        self.registry.register(self.fresh)
        self.runner = LocalRunner(root / "pipeline", self.registry)
        self.dataset = self.publish(DATASET, {"data": b"authored dataset\n"}, "dataset")
        fresh_model = self.run(TRAIN, {"dataset": self.dataset}, "fresh")
        _, manifest = self.runner.store.read(fresh_model)
        self.binding = TrainingCheckpointBinding(
            training=TrainingProvenance.model_validate(
                manifest.provenance[TRAINING_PROVENANCE_KEY], strict=True
            ),
            trainer=TrainerIdentity.from_operation(self.fresh),
        )
        self.resume_calls = 0
        self.fail_resume = False
        self.reserved_key: str | None = None
        self.reader_result: TrainingCheckpointBinding | None = None
        self.reader_manifest: ArtifactManifest | None = None
        self.replacement_refs: dict[str, ArtifactRef] = {}

    def write_resources(self) -> None:
        for name, value in (("model", self.model), ("recipe", self.recipe)):
            (self.resources / f"{name}.json").write_bytes(canonical_bytes(value))

    def publish(self, port: Port, files: dict[str, bytes], label: str) -> ArtifactRef:
        source = self.root / label
        source.mkdir()
        for name, payload in files.items():
            assert len(payload) <= MAX_BYTES
            (source / name).write_bytes(payload)
        return self.runner.store.publish(
            ArtifactDraft(
                kind=port.kind,
                contract=port.contract,
                files=dict.fromkeys(files, "application/octet-stream"),
            ),
            source,
            Producer(
                operation="fixture.checkpoint_import@1",
                code_sha256=CODE,
                environment_sha256=ENVIRONMENT,
                task_key=digest(label),
            ),
            (),
            label,
            "artifact",
        )

    def checkpoint(self, *, label: str = "checkpoint") -> ArtifactRef:
        return self.publish(
            CHECKPOINT,
            {
                "binding.json": canonical_bytes(self.binding.model_dump(mode="json")),
                "state.bin": b"authored optimizer and sampling state\n",
            },
            label,
        )

    def read_binding(self, root: Path, manifest: ArtifactManifest) -> TrainingCheckpointBinding:
        self.reader_manifest = manifest
        if self.reader_result is not None:
            return self.reader_result
        return TrainingCheckpointBinding.model_validate_json(read_bytes(root / "binding.json"))

    def resume_operation(self, *, trainer: TrainerIdentity | None = None) -> Operation:
        return make_training_resume_operation(
            name=RESUME,
            dataset=DATASET,
            checkpoint=CHECKPOINT,
            model=MODEL,
            model_capability=CAPABILITY,
            trainer=self.binding.trainer if trainer is None else trainer,
            read_checkpoint_binding=self.read_binding,
            resume=self.resume,
            code_sha256=CODE,
            environment_sha256=ENVIRONMENT,
        )

    def register_resume(self) -> Operation:
        operation = self.resume_operation()
        self.registry.register(operation)
        return operation

    def train(
        self,
        context: TaskContext,
        model: BoundResource[ModelResource],
        recipe: BoundResource[TrainingRecipe],
    ) -> ArtifactDraft:
        assert model.input("initialization").payload == b"authored initialization\n"
        assert recipe.spec.adapter == TRAIN
        destination = context.workdir / "model"
        destination.mkdir()
        (destination / "data").write_bytes(b"authored model\n")
        return ArtifactDraft(
            kind=MODEL.kind,
            contract=MODEL.contract,
            files={"data": "application/octet-stream"},
            provenance={"application": "preserved"},
        )

    def resume(
        self,
        context: TaskContext,
        model: BoundResource[ModelResource],
        recipe: BoundResource[TrainingRecipe],
    ) -> ArtifactDraft:
        self.resume_calls += 1
        assert read_bytes(context.inputs["checkpoint"] / "state.bin") == (
            b"authored optimizer and sampling state\n"
        )
        if self.fail_resume:
            raise RuntimeError("Authored interruption")
        draft = self.train(context, model, recipe)
        context.input_refs.update(self.replacement_refs)
        if self.reserved_key is not None:
            return draft.model_copy(update={"provenance": {self.reserved_key: {}}})
        return draft

    def run(
        self,
        operation: str,
        inputs: dict[str, ArtifactRef],
        run_id: str,
        *,
        resume: bool = False,
    ) -> ArtifactRef:
        status = self.runner.run_spec(
            PipelineSpec(
                apiVersion="mivern.pipeline/v1",
                kind="Pipeline",
                name="authored checkpoint fixture",
                steps={
                    "train": StepSpec(
                        operation=operation,
                        params={"model": "model.json", "recipe": "recipe.json"},
                        inputs=dict(inputs),
                    )
                },
            ),
            base_dir=self.resources,
            run_id=run_id,
            resume=resume,
        )
        assert status["status"] == "succeeded"
        return ArtifactRef.model_validate(status["tasks"][0]["outputs"]["model"])


@pytest.fixture
def harness(tmp_path: Path) -> Harness:
    return Harness(tmp_path)


def test_exact_checkpoint_resumes_and_records_both_provenances(harness: Harness) -> None:
    checkpoint = harness.checkpoint()
    operation = harness.register_resume()
    output = harness.run(RESUME, {"dataset": harness.dataset, "checkpoint": checkpoint}, "resume")
    _, manifest = harness.runner.store.read(output)
    assert harness.resume_calls == 1
    assert harness.reader_manifest is not None
    assert harness.reader_manifest.contract == CHECKPOINT.contract
    assert manifest.producer.operation == RESUME
    assert manifest.lineage == (checkpoint.identity(), harness.dataset.identity())
    assert manifest.provenance[TRAINING_PROVENANCE_KEY] == harness.binding.training.model_dump(
        mode="json"
    )
    assert manifest.provenance[RESUME_PROVENANCE_KEY] == {
        "checkpoint": checkpoint.identity().model_dump(mode="json"),
        "binding": harness.binding.model_dump(mode="json"),
    }
    assert manifest.provenance["application"] == "preserved"
    assert operation.default_cache == "never"
    assert not operation.replay_safe


@pytest.mark.parametrize(
    "field",
    [
        "dataset",
        "model",
        "recipe",
        "model_key",
        "recipe_key",
        "model_snapshot",
        "recipe_snapshot",
        "capability",
        "code",
        "env",
        "trainer",
    ],
)
def test_binding_drift_is_rejected_before_resume(harness: Harness, field: str) -> None:
    checkpoint = harness.checkpoint()
    harness.register_resume()
    inputs = {"dataset": harness.dataset, "checkpoint": checkpoint}
    if field == "dataset":
        inputs["dataset"] = harness.publish(DATASET, {"data": b"different dataset\n"}, "other")
    elif field in {"model", "recipe"}:
        resource = harness.model if field == "model" else harness.recipe
        resource["config"] = {"changed": True}
        harness.write_resources()
    elif field in {"model_snapshot", "recipe_snapshot"}:
        snapshot = dict(getattr(harness.binding.training, field))
        snapshot["config"] = {"different": True}
        training = harness.binding.training.model_copy(update={field: snapshot})
        harness.reader_result = harness.binding.model_copy(update={"training": training})
    elif field in {"model_key", "recipe_key", "capability"}:
        name = "model_capability" if field == "capability" else field
        value = (
            "fixture.other/v1"
            if field == "capability"
            else field.removesuffix("_key") + "-" + "0" * 64
        )
        training = harness.binding.training.model_copy(update={name: value})
        harness.reader_result = harness.binding.model_copy(update={"training": training})
    else:
        name = {"code": "code_sha256", "env": "environment_sha256", "trainer": "operation"}[field]
        value = "fixture.other_train@1" if field == "trainer" else "0" * 64
        trainer = harness.binding.trainer.model_copy(update={name: value})
        harness.reader_result = harness.binding.model_copy(update={"trainer": trainer})
    with pytest.raises(ValueError, match="Checkpoint binding"):
        harness.run(RESUME, inputs, "rejected")
    assert harness.resume_calls == 0


def test_snapshot_comparison_distinguishes_boolean_from_integer(harness: Harness) -> None:
    checkpoint = harness.checkpoint()
    harness.register_resume()
    snapshot = {**harness.binding.training.model_snapshot, "config": {"variant": True}}
    training = harness.binding.training.model_copy(update={"model_snapshot": snapshot})
    harness.reader_result = harness.binding.model_copy(update={"training": training})
    with pytest.raises(ValueError, match="Checkpoint binding"):
        harness.run(RESUME, {"dataset": harness.dataset, "checkpoint": checkpoint}, "rejected")
    assert harness.resume_calls == 0


@pytest.mark.parametrize("payload", ["state.bin", "binding.json"])
def test_store_rejects_corrupt_checkpoint_before_resume(harness: Harness, payload: str) -> None:
    checkpoint = harness.checkpoint()
    harness.register_resume()
    root, _ = harness.runner.store.read(checkpoint)
    (root / payload).write_bytes(b"corruption")
    with pytest.raises(ValueError, match="digest/size mismatch"):
        harness.run(RESUME, {"dataset": harness.dataset, "checkpoint": checkpoint}, "rejected")
    assert harness.resume_calls == 0


@pytest.mark.parametrize("reserved", [RESUME_PROVENANCE_KEY, TRAINING_PROVENANCE_KEY])
def test_callback_cannot_overwrite_reserved_provenance(harness: Harness, reserved: str) -> None:
    checkpoint = harness.checkpoint()
    harness.register_resume()
    harness.reserved_key = reserved
    with pytest.raises(ValueError, match="reserved .* provenance"):
        harness.run(RESUME, {"dataset": harness.dataset, "checkpoint": checkpoint}, "rejected")
    assert harness.runner.state.status("rejected")["status"] == "failed"


def test_failed_resume_does_not_replay_or_claim_model_completion(harness: Harness) -> None:
    checkpoint = harness.checkpoint()
    harness.register_resume()
    inputs = {"dataset": harness.dataset, "checkpoint": checkpoint}
    harness.fail_resume = True
    with pytest.raises(RuntimeError, match="Authored interruption"):
        harness.run(RESUME, inputs, "interrupted")
    task = harness.runner.state.task("interrupted", "train")
    assert task["status"] == "failed"
    assert task["outputs_json"] is None
    with pytest.raises(ValueError, match="does not permit replay"):
        harness.run(RESUME, inputs, "interrupted", resume=True)
    assert harness.resume_calls == 1
    harness.fail_resume = False
    harness.run(RESUME, inputs, "explicit-new-resume")
    assert harness.resume_calls == 2


@pytest.mark.parametrize("port", ["checkpoint", "dataset"])
def test_callback_cannot_substitute_another_verified_input(harness: Harness, port: str) -> None:
    checkpoint = harness.checkpoint()
    replacement = (
        harness.checkpoint(label="other-checkpoint")
        if port == "checkpoint"
        else harness.publish(DATASET, {"data": b"different dataset\n"}, "other-dataset")
    )
    harness.runner.store.read(replacement)
    original = checkpoint if port == "checkpoint" else harness.dataset
    assert replacement.identity() != original.identity()
    harness.replacement_refs = {port: replacement}
    harness.register_resume()
    with pytest.raises(ValueError, match="changed the accepted input references"):
        harness.run(RESUME, {"dataset": harness.dataset, "checkpoint": checkpoint}, "substituted")
    task = harness.runner.state.task("substituted", "train")
    assert harness.resume_calls == 1
    assert task["status"] == "failed"
    assert task["outputs_json"] is None
    output = harness.runner.store.root / "attempts" / task["attempt_id"] / "model"
    assert not (output / "artifact.json").exists()


def test_resume_requires_checkpoint_input(harness: Harness) -> None:
    harness.register_resume()
    with pytest.raises(ValueError, match="Input ports"):
        harness.run(RESUME, {"dataset": harness.dataset}, "missing-checkpoint")
    assert harness.resume_calls == 0


def test_reader_cannot_bypass_nested_model_validation(harness: Harness) -> None:
    checkpoint = harness.checkpoint()
    harness.register_resume()
    invalid_trainer = TrainerIdentity.model_construct(
        operation="unversioned", code_sha256=CODE, environment_sha256=ENVIRONMENT
    )
    harness.reader_result = TrainingCheckpointBinding.model_construct(
        training=harness.binding.training, trainer=invalid_trainer
    )
    with pytest.raises(ValidationError, match="operation"):
        harness.run(RESUME, {"dataset": harness.dataset, "checkpoint": checkpoint}, "rejected")
    assert harness.resume_calls == 0


def test_resume_identity_includes_expected_logical_trainer(harness: Harness) -> None:
    original = harness.resume_operation()
    changed = harness.binding.trainer.model_copy(update={"code_sha256": "0" * 64})
    assert harness.resume_operation(trainer=changed).code_sha256 != original.code_sha256


@pytest.mark.parametrize("field", ["operation", "code_sha256", "environment_sha256"])
def test_trainer_identity_is_strict_and_frozen(field: str) -> None:
    values = {"operation": TRAIN, "code_sha256": CODE, "environment_sha256": ENVIRONMENT}
    invalid: dict[str, object] = {**values, field: 1}
    with pytest.raises(ValidationError):
        TrainerIdentity.model_validate(invalid, strict=True)
    identity = TrainerIdentity(**values)
    with pytest.raises(ValidationError, match="frozen"):
        setattr(identity, field, values[field])
