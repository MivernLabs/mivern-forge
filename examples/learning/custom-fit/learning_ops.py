from pathlib import Path

import scoring
import training

from mivern_forge.pipeline.artifacts import ContractRegistry
from mivern_forge.pipeline.learning import (
    make_evaluation_operation,
    make_training_operation,
    register_learning_contracts,
)
from mivern_forge.pipeline.operations import (
    Operation,
    OperationRegistry,
    code_identity,
    environment_identity,
)


def learning_operations(root: Path) -> tuple[Operation, Operation, OperationRegistry]:
    contracts = ContractRegistry()
    contracts.register(training.MODEL.contract, training.validate_model)
    register_learning_contracts(contracts)
    env = environment_identity("mivern-forge", "pydantic", "pyyaml")
    trainer = make_training_operation(
        name="example.train_constant@1",
        dataset=training.TARGETS,
        model=training.MODEL,
        model_capability=training.CAPABILITY,
        train=training.train,
        code_sha256=code_identity(root / "training.py"),
        environment_sha256=env,
    )
    evaluator = make_evaluation_operation(
        name="example.evaluate_constant@1",
        model=training.MODEL,
        benchmark=training.TARGETS,
        model_capability=training.CAPABILITY,
        evaluate=scoring.evaluate,
        code_sha256=code_identity(root / "training.py", root / "scoring.py"),
        environment_sha256=env,
    )
    return trainer, evaluator, OperationRegistry(contracts)
