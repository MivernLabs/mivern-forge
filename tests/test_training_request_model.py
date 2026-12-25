"""Train on a model from an earlier step, with size limits and checkpoints, without ML packages."""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from pandas import DataFrame
from pydantic import JsonValue
from test_forge_training_request import _context, _dataset, _inject_training, _model

from mivern_forge import Compute, DatasetBinding, Pipeline, Step
from mivern_forge.adapters.base import ModelExport, TrainingAdapter, task_context
from mivern_forge.adapters.training import SentenceTransformersAdapter, TrainingRequest
from mivern_forge.config import load_pipeline_document
from mivern_forge.pipeline.artifacts import ArtifactRef
from mivern_forge.pipeline.bindings import Resolve
from mivern_forge.pipeline.declarations import export_pipeline

FIELDS = {"query": "question", "positive": "answer"}
CHECKPOINTS: dict[str, JsonValue] = {"save_steps": 2}
NO_COMPUTE = r"save_steps needs a compute request on the step, for example compute: \{max_dur"


def base_model(content: str = "authored-model", metadata: str = "[]") -> ModelExport:
    """Write a model as a fetch from the Hub does."""
    from mivern_forge.adapters.base import current_task_context

    folder = current_task_context().workdir / "base"
    folder.mkdir()
    (folder / "modules.json").write_text(metadata)
    (folder / "model.safetensors").write_text(content)
    return ModelExport(folder)


def pairs() -> DataFrame:
    return DataFrame({"question": ["find sort", "find map"], "answer": ["sorted", "map"]})


def folder_name() -> str:
    return "base"


class OldTrainer(TrainingAdapter):
    """A trainer from before requests had a model."""

    def __init__(self) -> None:
        self.requests: list[TrainingRequest] = []

    @property
    def model_capability(self) -> str:
        return "test"

    def configuration(self) -> dict[str, JsonValue]:
        return {}

    def train(self, request: TrainingRequest) -> ModelExport:
        self.requests.append(request)
        return base_model()


class NewTrainer(OldTrainer):
    """A trainer that reads the model of the request."""

    def check_request(self, request: TrainingRequest, compute: Compute | None) -> None:
        pass


def _pipeline(
    train: Callable[..., ModelExport],
    model: object = None,
    *,
    recipe: dict[str, JsonValue] | None = None,
    compute: Compute | None = None,
    base: Step | None = None,
) -> Pipeline:
    rows = Step("pairs", pairs)
    request = TrainingRequest(
        DatasetBinding(rows.output, fields=FIELDS), recipe=recipe or {}, model=model
    )
    steps = [rows, Step("train", train, inputs={"request": request}, compute=compute)]
    if base is not None:
        steps.append(base)
    return Pipeline("request-model", steps, base_dir=Path(__file__).parent)


def _plan(pipeline: Pipeline, folder: Path) -> dict[str, Any]:
    step: dict[str, Any] = pipeline.plan(folder).snapshot["steps"]["train"]
    return step


def test_model_of_an_earlier_step_is_an_input(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    base = Step("base", base_model)
    calls = _inject_training(monkeypatch)
    pipeline = _pipeline(SentenceTransformersAdapter().train, base.output, base=base)
    planned = _plan(pipeline, tmp_path / "plan")
    assert planned["inputs"]["model"] == "step://base/result"
    assert "base" in planned["needs"]

    result = pipeline.run(tmp_path / "runs")
    assert (result["train"].path / "model.safetensors").read_bytes() == b"trained-model"
    # Forge compared the input with its manifest, so the trainer loads it without a second copy.
    load = calls["load"]
    assert isinstance(load, dict)
    assert load["local_files_only"] is True and load["trust_remote_code"] is False
    assert "model-input" not in str(load["path"])

    # The saved output of that run is a model too, in Python and in a document.
    saved = result["base"].ref
    direct = _pipeline(SentenceTransformersAdapter().train, saved)
    loaded = load_pipeline_document(export_pipeline(direct), base_dir=Path(__file__).parent)
    for number, again in enumerate((direct, loaded)):
        assert again.run(tmp_path / "runs", run_id=f"again-{number}").status == "succeeded"
        assert calls["load"] == load


def test_yaml_and_python_give_the_same_plan(tmp_path: Path) -> None:
    base = Step("base", base_model)
    adapter = SentenceTransformersAdapter(max_model_bytes=10**9, max_model_files=100)
    authored = _pipeline(
        adapter.train, base.output, recipe=CHECKPOINTS, compute=Compute(), base=base
    )
    document = export_pipeline(authored)
    assert isinstance(document["adapters"], dict) and isinstance(document["steps"], dict)
    (trainer,) = document["adapters"].values()
    assert isinstance(trainer, dict)
    assert trainer["config"] == {
        "model": None,
        "revision": None,
        "device": "cpu",
        "max_model_bytes": 10**9,
        "max_model_files": 100,
    }
    train = document["steps"]["train"]
    assert isinstance(train, dict) and isinstance(train["inputs"], dict)
    request = train["inputs"]["request"]
    assert isinstance(request, dict) and request["model"] == "step://base/result"

    loaded = load_pipeline_document(document, base_dir=Path(__file__).parent)
    assert export_pipeline(loaded) == loaded.document
    assert _plan(loaded, tmp_path / "yaml") == _plan(authored, tmp_path / "python")


def test_helper_of_the_dataset_is_read_again_beside_a_model(tmp_path: Path) -> None:
    helper = tmp_path / "question_column.py"
    helper.write_text('QUESTION = "question"\n')
    (tmp_path / "operations.py").write_text(
        "from pandas import DataFrame\n"
        "from question_column import QUESTION\n"
        "from mivern_forge.adapters.base import ModelExport\n"
        "def base() -> ModelExport: ...\n"
        "def rows() -> DataFrame: ...\n"
        'def fields(info: object) -> dict[str, str]: return {"query": QUESTION}\n'
    )
    fields: JsonValue = {
        "resolve": {"python": "./operations.py:fields", "code_dependencies": [helper.name]}
    }
    request: JsonValue = {
        "model": "step://base/result",
        "dataset": {"from": "step://rows/result", "fields": fields},
    }
    document: dict[str, JsonValue] = {
        "apiVersion": "mivern.forge/v1",
        "kind": "Pipeline",
        "name": "x",
        "adapters": {"trainer": {"type": "sentence_transformers"}},
        "steps": {
            "base": {"operation": {"python": "./operations.py:base"}},
            "rows": {"operation": {"python": "./operations.py:rows"}},
            "train": {"operation": "trainer.train", "inputs": {"request": request}},
        },
    }

    def query() -> object:
        train = load_pipeline_document(document, base_dir=tmp_path).steps[-1]
        loaded = train.inputs["request"]
        assert isinstance(loaded, TrainingRequest) and isinstance(loaded.dataset, DatasetBinding)
        assert isinstance(loaded.dataset.fields, Resolve)
        return loaded.dataset.fields.operation(None)

    assert query() == {"query": "question"}
    helper.write_text('QUESTION = "title"\n')
    assert query() == {"query": "title"}


@pytest.mark.parametrize("both", [True, False])
def test_exactly_one_model(tmp_path: Path, both: bool) -> None:
    base = Step("base", base_model)
    adapter = SentenceTransformersAdapter(str(_model(tmp_path)) if both else None)
    pipeline = _pipeline(adapter.train, base.output if both else None, base=base)
    with pytest.raises(ValueError, match="needs exactly one model"):
        pipeline.plan(tmp_path / "runs")


def test_fine_tune_needs_a_local_directory(tmp_path: Path) -> None:
    rows = Step("pairs", pairs)
    train = Step("train", SentenceTransformersAdapter().fine_tune, inputs={"dataset": rows.output})
    with pytest.raises(ValueError, match="fine_tune needs a local model directory"):
        Pipeline("fine-tune", [rows, train]).plan(tmp_path / "runs")


def test_trainer_that_does_not_know_models_refuses_one(tmp_path: Path) -> None:
    base = Step("base", base_model)
    trainer = OldTrainer()
    with pytest.raises(ValueError, match="OldTrainer does not take a model from its training"):
        _pipeline(trainer.train, base.output, base=base).plan(tmp_path / "runs")
    # Without a model it works as before, and its call says nothing of models.
    pipeline = _pipeline(trainer.train)
    planned = _plan(pipeline, tmp_path / "runs")
    assert planned["params"]["callable"]["function"] == "TrainingCall.invoke"
    assert "model" not in planned["inputs"]
    assert pipeline.run(tmp_path / "runs").status == "succeeded"
    assert trainer.requests[0].model is None


def test_custom_trainer_gets_the_model(tmp_path: Path) -> None:
    base = Step("base", base_model)
    trainer = NewTrainer()
    _pipeline(trainer.train, base.output, base=base).run(tmp_path / "runs")
    model = trainer.requests[0].model
    assert isinstance(model, ModelExport)
    assert (model.path / "model.safetensors").read_text() == "authored-model"


def test_only_a_model_output_is_a_model(tmp_path: Path) -> None:
    text, rows = Step("text", folder_name), Step("rows", pairs)
    ref = ArtifactRef(
        artifact_id="a" * 64,
        manifest_sha256="a" * 64,
        kind="dataset",
        contract="mivern.forge.dataframe/v1",
        path="attempts/one/result",
    )
    folder = str(_model(tmp_path))
    for model, base in ((text.output, text), (rows.output, rows), (ref, None), (folder, None)):
        pipeline = _pipeline(NewTrainer().train, model, base=base)
        with pytest.raises(ValueError, match="has to be the output of a step that returns Model"):
            pipeline.plan(tmp_path / "runs")


@pytest.mark.parametrize(
    ("files", "error"),
    [
        ({"adapter_config.json": "{}"}, "PEFT adapter"),
        ({"config.json": '{"auto_map":{"AutoModel":"x.Model"}}'}, "loader overrides"),
        ({"modules.json": '[{"type":"custom.Module","path":""}]'}, "Only native"),
        ({"tokenizer_config.json": '{"vocab_file":"/etc/hosts"}'}, "file overrides"),
        ({"config.json": '{"configuration_files":["../config.1.json"]}'}, "stay inside"),
        ({"config.json": json.dumps({"x": "y" * 1024 * 1024})}, "1-MiB metadata limit"),
    ],
)
def test_input_model_that_can_run_code_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, files: dict[str, str], error: str
) -> None:
    adapter = SentenceTransformersAdapter()
    binding = adapter.bind("train", {}, tmp_path)
    source = _model(tmp_path)
    for name, content in files.items():
        (source / name).write_text(content)
    calls = _inject_training(monkeypatch)
    with task_context(_context(tmp_path / "work", binding), binding):
        with pytest.raises(ValueError, match=error):
            adapter.train(TrainingRequest(_dataset(), model=ModelExport(source)))
    assert calls == {}


def test_limits_of_a_local_model(tmp_path: Path) -> None:
    source = _model(tmp_path)
    size = sum(path.stat().st_size for path in source.iterdir())

    def bind(*, max_model_bytes: int = size, max_model_files: int = 2) -> object:
        adapter = SentenceTransformersAdapter(
            str(source), max_model_bytes=max_model_bytes, max_model_files=max_model_files
        )
        return adapter.bind("train", {}, tmp_path)

    exact = bind()
    with pytest.raises(ValueError, match=f"{size - 1}-byte limit; raise max_model_bytes"):
        bind(max_model_bytes=size - 1)
    with pytest.raises(ValueError, match="1-file limit; raise max_model_files"):
        bind(max_model_files=1)
    # A higher limit is no other training, so checkpoints of a failed attempt stay usable.
    assert bind(max_model_bytes=size + 1, max_model_files=3) == exact
    high = SentenceTransformersAdapter(str(source), max_model_bytes=10**12, max_model_files=10**4)
    assert high.configuration() == SentenceTransformersAdapter(str(source)).configuration()


def test_default_limits_of_a_local_model(tmp_path: Path) -> None:
    source = _model(tmp_path)
    with (source / "large.bin").open("wb") as stream:
        stream.truncate(256 * 1024**2)
    with pytest.raises(ValueError, match=f"{256 * 1024**2}-byte limit"):
        SentenceTransformersAdapter(str(source)).bind("train", {}, tmp_path)
    (source / "large.bin").unlink()
    for number in range(63):
        (source / f"{number}.txt").touch()
    with pytest.raises(ValueError, match="64-file limit"):
        SentenceTransformersAdapter(str(source)).bind("fine_tune", {}, tmp_path)


@pytest.mark.parametrize("limit", [0, -1, True, 1.5, "1"])
@pytest.mark.parametrize("name", ["max_model_bytes", "max_model_files"])
def test_invalid_limits(name: str, limit: object) -> None:
    with pytest.raises(ValueError, match=f"{name} must be a positive integer"):
        SentenceTransformersAdapter(**{name: limit})  # type: ignore[arg-type] # A wrong type is the case.


@pytest.mark.parametrize("save_steps", [0, -1, True, 1.5, "2"])
def test_invalid_save_steps(tmp_path: Path, save_steps: JsonValue) -> None:
    base = Step("base", base_model)
    pipeline = _pipeline(
        SentenceTransformersAdapter().train,
        base.output,
        recipe={"save_steps": save_steps},
        compute=Compute(),
        base=base,
    )
    with pytest.raises(ValueError, match="save_steps"):
        pipeline.plan(tmp_path / "runs")


def test_checkpoints_need_a_compute_request(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    base = Step("base", base_model)
    adapter = SentenceTransformersAdapter()
    pipeline = _pipeline(adapter.train, base.output, recipe=CHECKPOINTS, base=base)
    with pytest.raises(ValueError, match=NO_COMPUTE):
        pipeline.plan(tmp_path / "runs")

    # A caller that runs the adapter itself gets the same answer before any work.
    calls = _inject_training(monkeypatch)
    monkeypatch.delenv("FORGE_CHECKPOINT_DIR", raising=False)
    binding = adapter.bind("train", {"recipe": CHECKPOINTS}, tmp_path)
    with task_context(_context(tmp_path / "work", binding), binding):
        with pytest.raises(ValueError, match=NO_COMPUTE):
            adapter.train(TrainingRequest(_dataset(), CHECKPOINTS, ModelExport(_model(tmp_path))))
    assert calls == {}
