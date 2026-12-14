from pathlib import Path
from statistics import fmean

from pydantic import TypeAdapter

from mivern_forge.pipeline.artifacts import ArtifactDraft, ArtifactManifest
from mivern_forge.pipeline.operations import Port, TaskContext
from mivern_forge.resources.learning import BoundResource, ModelResource, TrainingRecipe

CAPABILITY = "example.constant/v1"
TARGETS = Port(kind="value", contract="mivern.forge.json/v1")
MODEL = Port(kind="model", contract="example.constant_model/v1")


def read_targets(root: Path) -> list[int]:
    return TypeAdapter(list[int]).validate_json((root / "value.json").read_bytes(), strict=True)


def read_prediction(root: Path) -> float:
    with (root / "prediction.txt").open(encoding="utf-8") as file:
        value = file.read(257)
    if len(value) > 256:
        raise ValueError("Constant prediction exceeds 256 characters")
    return TypeAdapter(float).validate_json(value, strict=True)


def validate_model(root: Path, manifest: ArtifactManifest) -> None:
    if {file.path for file in manifest.payloads} != {"prediction.txt"}:
        raise ValueError("Constant model requires prediction.txt")
    read_prediction(root)


def train(
    context: TaskContext, model: BoundResource[ModelResource], recipe: BoundResource[TrainingRecipe]
) -> ArtifactDraft:
    initial = float(model.input("initialization").payload)
    fraction = TypeAdapter(float).validate_python(recipe.spec.config["fraction"], strict=True)
    targets = read_targets(context.inputs["dataset"])
    prediction = initial + fraction * (fmean(targets) - initial)

    destination = context.workdir / "model"
    destination.mkdir()
    (destination / "prediction.txt").write_text(f"{prediction}\n", encoding="utf-8")
    return ArtifactDraft(
        kind=MODEL.kind,
        contract=MODEL.contract,
        files={"prediction.txt": "text/plain"},
    )
