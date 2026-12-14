from statistics import fmean

from training import read_prediction, read_targets

from mivern_forge.pipeline.learning import Coverage, EvaluationReport, ScopedMetric
from mivern_forge.pipeline.operations import TaskContext
from mivern_forge.resources.learning import BoundResource, EvaluationProtocol


def evaluate(context: TaskContext, protocol: BoundResource[EvaluationProtocol]) -> EvaluationReport:
    prediction = read_prediction(context.inputs["model"])
    targets = read_targets(context.inputs["benchmark"])
    errors = [abs(prediction - target) for target in targets]
    return EvaluationReport(
        model=context.input_refs["model"].identity(),
        benchmark=context.input_refs["benchmark"].identity(),
        protocol_key=protocol.key,
        protocol_snapshot=protocol.snapshot(),
        metrics=protocol.spec.metrics,
        values=(
            ScopedMetric(
                metric="mae",
                scope="all",
                value=fmean(errors),
                coverage=Coverage(expected=len(targets), observed=len(errors), status="evaluated"),
            ),
        ),
    )
