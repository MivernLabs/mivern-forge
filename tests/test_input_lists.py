"""One input takes the results of several steps, as ``inputs={"all": [a.output, b.output]}``."""

from __future__ import annotations

from collections.abc import Callable, Collection, Iterable, Sequence
from pathlib import Path
from typing import Any

import pandas as pd
import pytest
import yaml
from forge_number_fixture import fixture_registry, unexpected_execution
from remote_fakes import FakeFiles, FakeProvider
from test_remote_steps import Forge, Project, forge, project, remote

from mivern_forge import (
    Compute,
    DirectoryExport,
    Evaluation,
    FileExport,
    Metric,
    Pipeline,
    Score,
    Step,
    Workspace,
)
from mivern_forge.adapters.base import ModelExport, current_task_context
from mivern_forge.adapters.training import TrainingRequest
from mivern_forge.compute.remote import Note, ProviderUnavailable, RemoteJob, SaveId
from mivern_forge.compute.steps import LocalCompute, StepLaunch
from mivern_forge.config import load_pipeline, load_pipeline_document
from mivern_forge.datasets.table import DatasetInput
from mivern_forge.explanation import explain_step
from mivern_forge.pipeline.artifacts import ContractRegistry
from mivern_forge.pipeline.bindings import DatasetBinding, DatasetMetadata, Preparation
from mivern_forge.pipeline.carry import CarryNotConfirmed, CarryRequest
from mivern_forge.pipeline.declarations import export_pipeline
from mivern_forge.pipeline.identity_environment import SourceInventory
from mivern_forge.pipeline.runner import LocalRunner
from mivern_forge.pipeline.state import StateStore
from mivern_forge.pipeline.storage import FileArtifactStore
from mivern_forge.release_card import LocalSource

__all__ = ["forge", "project"]  # Fixtures of the remote tests.


def count(n: int = 0) -> dict[str, int]:
    return {"n": n}


def count_again(n: int = 0) -> dict[str, int]:
    return {"n": n}


def text(value: str) -> FileExport:
    path = current_task_context().workdir / "text.txt"
    path.write_text(value)
    return FileExport(path)


def folder(value: str) -> DirectoryExport:
    root = current_task_context().workdir / "folder"
    root.mkdir()
    (root / "text.txt").write_text(value)
    return DirectoryExport(root)


def frame(value: str) -> pd.DataFrame:
    return pd.DataFrame({"text": [value]})


def score(data: Path, value: str) -> Evaluation:
    scores = [Score(Metric("accuracy", "1", True), 0.5, evaluated=1, expected=1)]
    return Evaluation(benchmark="data", settings={"value": value}, scores=scores)


def numbers(all: list[dict[str, int]]) -> list[int]:
    return [item["n"] for item in all]


def anything(all) -> object:  # type: ignore[no-untyped-def]  # The test needs no annotation.
    assert type(all) is list
    return all


def any_sequence(all: Sequence[dict[str, int]]) -> int:
    return len(all)


def bare(all: list) -> int:  # type: ignore[type-arg]  # The test needs a list without a type.
    return len(all)


def read_files(all: list[Path]) -> list[str]:
    return [path.read_text() for path in all]


def read_exports(all: list[FileExport]) -> list[str]:
    return [item.path.read_text() for item in all]


def read_folders(all: list[Path]) -> list[str]:
    return [(path / "text.txt").read_text() for path in all]


def read_frames(all: list[pd.DataFrame]) -> list[str]:
    return [str(item["text"][0]) for item in all]


def read_datasets(all: list[DatasetInput]) -> list[str]:
    return [str(item.to_pandas()["text"][0]) for item in all]


def read_scores(all: list[Evaluation]) -> list[str]:
    return [str(item.settings["value"]) for item in all]


def one_path(all: Path) -> int:
    return 1


def pair(all: tuple[Path, ...]) -> int:
    return len(all)


def maybe(all: list[Path] | None) -> int:
    return 0


def words(all: list[str]) -> list[str]:
    return all


def path_names(all: list[Path]) -> list[str]:
    return [path.name for path in all]


def _makers(function: Callable[..., object], values: Sequence[object]) -> list[Step]:
    name = "n" if function in (count, count_again) else "value"
    return [
        Step(f"make{i}", function, inputs={name: value}, replay_safe=True)
        for i, value in enumerate(values)
    ]


def _gather(makers: Sequence[Step], function: Callable[..., object], **options: Any) -> Pipeline:
    inputs = {"all": [step.output for step in makers]}
    gather = Step("all", function, inputs=inputs, replay_safe=True, **options)
    return Pipeline("x", [*makers, gather])


@pytest.mark.parametrize("compute", [None, Compute()])
@pytest.mark.parametrize(
    ("maker", "reader"),
    [
        (text, read_files),
        (text, read_exports),
        (folder, read_folders),
        (frame, read_frames),
        (frame, read_datasets),
    ],
)
def test_entries_arrive_like_single_inputs(
    tmp_path: Path,
    maker: Callable[..., object],
    reader: Callable[..., object],
    compute: Compute | None,
) -> None:
    pipeline = _gather(_makers(maker, ["b", "a"]), reader, compute=compute)
    assert pipeline.run(tmp_path)["all"].value == ["b", "a"]


def test_evaluations_in_a_list(tmp_path: Path) -> None:
    data = Step("data", text, inputs={"value": "x"})
    makers = [Step(v, score, inputs={"data": data.output, "value": v}) for v in "ba"]
    gathered = _gather(makers, read_scores)
    result = Pipeline("x", [data, *gathered.steps]).run(tmp_path)
    assert result["all"].value == ["b", "a"]


def add_names(dataset: pd.DataFrame, all: list[Path]) -> pd.DataFrame:
    return dataset.assign(names=" ".join(read_files(all)))


def names_of(data: DatasetInput) -> str:
    return str(data.to_pandas()["names"][0])


def test_dataset_preparation_takes_a_list(tmp_path: Path) -> None:
    makers = _makers(text, ["b", "a"])
    rows = Step("rows", frame, inputs={"value": "x"})
    prepare = Preparation(add_names, inputs={"all": [step.output for step in makers]})
    binding = DatasetBinding(rows.output, fields={"names": "names"}, prepare=[prepare])
    use = Step("use", names_of, inputs={"data": binding})
    assert Pipeline("x", [rows, *makers, use]).run(tmp_path)["use"].value == "b a"


@pytest.mark.parametrize("concurrency", [1, 4])
def test_list_keeps_the_written_order(tmp_path: Path, concurrency: int) -> None:
    makers = _makers(count, range(12))
    order = [*reversed(makers), makers[3]]  # A result can be there twice.
    result = _gather(order, numbers)
    result.steps = (*makers, result.steps[-1])
    values = [*reversed(range(12)), 3]
    assert result.run(tmp_path, concurrency=concurrency)["all"].value == values


@pytest.mark.parametrize(
    ("reader", "value"),
    [(anything, [{"n": 1}, {"n": 2}]), (any_sequence, 2), (bare, 2)],
)
def test_list_annotations(tmp_path: Path, reader: Callable[..., object], value: object) -> None:
    assert _gather(_makers(count, [1, 2]), reader).run(tmp_path)["all"].value == value


def test_order_and_entries_count_for_the_key(tmp_path: Path) -> None:
    makers = _makers(count, [1, 2])

    def key(entries: Sequence[Step]) -> str | None:
        gather = Step("all", numbers, inputs={"all": [step.output for step in entries]})
        run = Pipeline("x", [*makers, gather]).run(tmp_path)
        return Workspace(tmp_path).run(run.run_id).steps["all"].task_key

    keys = [key(makers), key(makers[::-1]), key(makers[:1]), key([*makers, makers[0]])]
    assert len(set(keys)) == 4 and None not in keys


def test_python_yaml_and_export_agree(tmp_path: Path) -> None:
    (tmp_path / "steps.py").write_text(
        "def count(n: int) -> dict[str, int]:\n    return {'n': n}\n\n"
        "def numbers(all: list[dict[str, int]]) -> list[int]:\n    return [i['n'] for i in all]\n"
    )
    (tmp_path / "x.yaml").write_text("""
apiVersion: mivern.forge/v1
kind: Pipeline
name: x
steps:
  a: {operation: {python: "./steps.py:count"}, inputs: {n: 1}}
  b: {operation: {python: "./steps.py:count"}, inputs: {n: 2}}
  all:
    operation: {python: "./steps.py:numbers"}
    inputs:
      all: [step://b/result, step://a/result]
""")
    loaded = load_pipeline(tmp_path / "x.yaml")
    functions = {step.name: step.operation for step in loaded.steps}
    a = Step("a", functions["a"], inputs={"n": 1})
    b = Step("b", functions["b"], inputs={"n": 2})
    gather = Step("all", functions["all"], inputs={"all": (b.output, a.output)})
    written = Pipeline("x", [a, b, gather], base_dir=tmp_path)
    exported = export_pipeline(written)
    assert exported["steps"]["all"]["inputs"] == {  # type: ignore[index, call-overload]
        "all": ["step://b/result", "step://a/result"]
    }
    again = load_pipeline_document(exported, base_dir=tmp_path)
    export_pipeline(loaded)  # It compares the graph with the document.
    keys = {pipeline.plan(tmp_path / "runs").key for pipeline in (loaded, written, again)}
    assert len(keys) == 1
    assert loaded.run(tmp_path / "runs")["all"].value == [2, 1]


@pytest.mark.parametrize(
    ("value", "function", "message"),
    [
        (lambda a, f: [a, 1], numbers, "Entry 1 is a value of type int"),
        (lambda a, f: [[a], [a]], numbers, "Entry 0 is a value of type list"),
        (lambda a, f: {"x": a}, anything, "inside a mapping"),
        (lambda a, f: [1, {"x": a}], anything, "Entry 0 is a value of type int"),
        (lambda a, f: [a, f], anything, r"different types \(file, json\)"),
        (lambda a, f: [a], one_path, r"list annotation such as list\[Path\], .* It has .*Path"),
        (lambda a, f: [a], pair, "list annotation"),
        (lambda a, f: [a], maybe, r"such as list\[Path\], without None .* It has .* \| None"),
        (
            lambda a, f: [DatasetBinding(a)],
            anything,
            "Input all of step all .* Entry 0 .* DatasetBinding",
        ),
        (
            lambda a, f: [a, DatasetBinding(a)],
            anything,
            "Input all of step all .* Entry 1 .* DatasetBind",
        ),
        (
            lambda a, f: [DatasetMetadata(a)],
            anything,
            "Input all of step all .* Entry 0 .* DatasetMetadata",
        ),
        (
            lambda a, f: [TrainingRequest(a)],
            anything,
            "Input all of step all .* Entry 0 .* TrainingRequest",
        ),
        (
            lambda a, f: {"x": DatasetBinding(a)},
            anything,
            "Input all of step all .* binding inside a mapping",
        ),
        (lambda a, f: [Step("away", count).output], numbers, "outside the pipeline"),
    ],
)
def test_wrong_lists_fail_at_planning(
    tmp_path: Path, value: Callable[..., object], function: Callable[..., object], message: str
) -> None:
    a, file = Step("a", count), Step("file", text, inputs={"value": "x"})
    gather = Step("all", function, inputs={"all": value(a.output, file.output)})
    with pytest.raises(ValueError, match=message):
        Pipeline("x", [a, file, gather]).plan(tmp_path / "runs")
    assert not (tmp_path / "runs").exists()


def test_registered_operation_takes_no_list(tmp_path: Path) -> None:
    registry = fixture_registry(unexpected_execution)
    operation = registry.require("example.number@1")
    first = Step("a", operation, params={"value": 1})
    second = Step("all", operation, inputs={"number": [first.output]}, params={"value": 2})
    with pytest.raises(ValueError, match="registered operation cannot take one"):
        Pipeline("x", [first, second], registry=registry).plan(tmp_path)


def test_name_of_an_entry_is_taken(tmp_path: Path) -> None:
    a = Step("a", count)
    step = Step("all", numbers, inputs={"all": [a.output], "all.0": a.output})
    with pytest.raises(ValueError, match="all.0 names one of its entries"):
        Pipeline("x", [a, step]).plan(tmp_path)


def test_wrong_entry_is_named(tmp_path: Path) -> None:
    makers = _makers(count, [1, 2])
    with pytest.raises(ValueError, match=r"Input all\.0 of step all: "):
        _gather(makers, words).run(tmp_path)


def test_literal_lists_stay_values(tmp_path: Path) -> None:
    (tmp_path / "steps.py").write_text("def words(all: list[object]) -> object:\n    return all\n")
    operation = {"python": "./steps.py:words"}
    values: dict[str, Any] = {
        "empty": [],
        "text": ["step: stir", "steps", "step:x"],
        "mixed": [1, ["a", None], {"from": "step://empty/result"}, {"artifact": 1}],
    }
    steps = {name: {"operation": operation, "inputs": {"all": v}} for name, v in values.items()}
    document = {"apiVersion": "mivern.forge/v1", "kind": "Pipeline", "name": "x", "steps": steps}
    pipeline = load_pipeline_document(document, base_dir=tmp_path)
    plan = pipeline.plan(tmp_path / "runs")
    arguments = {name: step["params"]["binding"] for name, step in plan.snapshot["steps"].items()}
    assert arguments == {name: {"all": value} for name, value in values.items()}
    assert all(step["inputs"] == {} for step in plan.snapshot["steps"].values())
    result = pipeline.run(tmp_path / "runs")
    assert {name: result[name].value for name in values} == values
    # A list of files can be empty too.
    names = Pipeline("y", [Step("all", path_names, inputs={"all": []})]).run(tmp_path / "runs")
    assert names["all"].value == []


def _received(all: object) -> list[object]:
    assert isinstance(all, list)
    return all


def empty_frames(all: list[pd.DataFrame]) -> list[object]:
    return _received(all)


def empty_datasets(all: list[DatasetInput]) -> list[object]:
    return _received(all)


def empty_scores(all: list[Evaluation]) -> list[object]:
    return _received(all)


def empty_exports(all: list[FileExport]) -> list[object]:
    return _received(all)


def empty_paths(all: list[Path]) -> list[object]:
    return _received(all)


def empty_sequence(all: Sequence[pd.DataFrame]) -> list[object]:
    return _received(all)


def empty_collection(all: Collection[Path]) -> list[object]:
    return _received(all)


def empty_iterable(all: Iterable[int]) -> list[object]:
    return _received(all)


def empty_bare(all: list) -> list[object]:  # type: ignore[type-arg]  # The case under test.
    return _received(all)


def empty_unknown(all) -> list[object]:  # type: ignore[no-untyped-def]  # The case under test.
    return _received(all)


EMPTY = (
    empty_frames,
    empty_datasets,
    empty_scores,
    empty_exports,
    empty_paths,
    empty_sequence,
    empty_collection,
    empty_iterable,
    empty_bare,
    empty_unknown,
)


@pytest.mark.parametrize("empty", [[], ()])
def test_empty_list_reaches_the_function(tmp_path: Path, empty: Sequence[object]) -> None:
    steps = [Step(function.__name__, function, inputs={"all": empty}) for function in EMPTY]
    # One step has a process of its own, which gets the same value.
    steps.append(Step("job", empty_frames, inputs={"all": empty}, compute=Compute()))
    pipeline = Pipeline("x", steps)
    planned = pipeline.plan(tmp_path).snapshot["steps"]
    assert all(step["params"]["binding"] == {"all": []} for step in planned.values())
    assert all(step["inputs"] == {} for step in planned.values())
    result = pipeline.run(tmp_path, concurrency=4)
    assert {step.name: result[step].value for step in steps} == {step.name: [] for step in steps}


def test_literal_reference_text_is_not_exported(tmp_path: Path) -> None:
    step = Step("all", words, inputs={"all": ["step://a/result"]})
    assert Pipeline("x", [step]).run(tmp_path)["all"].value == ["step://a/result"]
    with pytest.raises(ValueError, match="strings in a list are ambiguous"):
        export_pipeline(Pipeline("x", [step]))


# A bad file marks only the result that owns it, and a resume repairs exactly that step.


def _spoil(store: Path, artifact: str, how: str) -> None:
    (payload,) = (store / artifact / "payload").iterdir()
    payload.unlink()  # A published file is read-only.
    if how == "corrupt":
        payload.write_text("other")


def _attempts(workspace: Path, run_id: str = "one") -> dict[str, int]:
    run = Workspace(workspace).run(run_id)
    return {name: len(step.attempts) for name, step in run.steps.items()}


def spoil_later(workspace: str, step: str, how: str) -> int:
    """Spoil the file of an earlier step once, after Forge accepted it."""
    mark = Path(workspace, "spoiled")
    if not mark.exists():
        mark.touch()
        result = Workspace(Path(workspace)).run("one").steps[step].result
        assert result is not None
        _spoil(Path(workspace, "artifacts"), result.outputs["result"].path, how)
    return 1


@pytest.mark.parametrize("how", ["corrupt", "missing"])
@pytest.mark.parametrize("compute", [None, Compute()])
def test_bad_entry_marks_only_its_step(tmp_path: Path, how: str, compute: Compute | None) -> None:
    makers = _makers(text, ["a", "b", "c"])
    spoil = Step(
        "spoil",
        spoil_later,
        inputs={"workspace": str(tmp_path), "step": "make1", "how": how},
        needs=makers,
    )
    inputs = {"all": [step.output for step in makers]}
    gather = Step(
        "all", read_files, inputs=inputs, needs=[spoil], replay_safe=True, compute=compute
    )
    pipeline = Pipeline("x", [*makers, spoil, gather])
    with pytest.raises(ValueError, match="The result of step make1 failed its check"):
        pipeline.run(tmp_path, run_id="one")
    steps = Workspace(tmp_path).run("one").steps
    assert [name for name, step in steps.items() if step.status == "invalid"] == ["make1"]
    result = pipeline.run(tmp_path, run_id="one", resume=True)
    assert result["all"].value == ["a", "b", "c"]
    assert _attempts(tmp_path) == {"make0": 1, "make1": 2, "make2": 1, "spoil": 1, "all": 1}


def test_entry_that_changes_during_a_local_job(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run = LocalCompute.run

    def corrupt(self: LocalCompute, launch: StepLaunch, *args: Any, **kwargs: Any) -> None:
        _spoil(launch.input_stores["all.2"], launch.inputs["all.2"].path, "corrupt")
        run(self, launch, *args, **kwargs)

    pipeline = _gather(_makers(text, ["a", "b", "c"]), read_files, compute=Compute())
    with monkeypatch.context() as patch:
        patch.setattr(LocalCompute, "run", corrupt)
        with pytest.raises(ValueError, match="The result of step make2 failed its check"):
            pipeline.run(tmp_path, run_id="one")
    steps = Workspace(tmp_path).run("one").steps
    outcome = steps["all"].attempts[0].outcome
    assert outcome is not None and outcome["input"] == "all.2"
    assert [name for name, step in steps.items() if step.status == "invalid"] == ["make2"]
    assert pipeline.run(tmp_path, run_id="one", resume=True)["all"].value == ["a", "b", "c"]
    assert _attempts(tmp_path) == {"make0": 1, "make1": 1, "make2": 2, "all": 2}


def one_value(value: int) -> int:
    return value


def spoil_file(store: str, artifact: str) -> int:
    _spoil(Path(store), artifact, "corrupt")
    return 1


@pytest.mark.parametrize("compute", [None, Compute()])
def test_bad_external_artifact_keeps_its_error(tmp_path: Path, compute: Compute | None) -> None:
    source = Step("source", one_value, inputs={"value": 3})
    ref = Pipeline("x", [source]).run(tmp_path)[source].ref
    store = tmp_path / "artifacts"
    # Planning reads an external artifact too, so the file has to change after it.
    spoil = Step("spoil", spoil_file, inputs={"store": str(store), "artifact": ref.path})
    use = Step("use", one_value, inputs={"value": ref}, needs=[spoil], compute=compute)
    with pytest.raises(ValueError) as found:
        Pipeline("y", [spoil, use]).run(tmp_path)
    with pytest.raises(ValueError) as original:
        FileArtifactStore(store, ContractRegistry()).read(ref)
    assert _chain(found.value) == _chain(original.value)


def _chain(error: BaseException | None) -> list[tuple[type[BaseException], str]]:
    errors = []
    while error is not None:
        errors.append((type(error), str(error)))
        error = error.__cause__
    return errors


_REMOTE = """
from pathlib import Path


def one(n: int) -> int:
    return n


def join(all: list[int], folder: str) -> list[int]:
    if not Path(folder, "ready").exists():
        raise ValueError("The gate is closed")
    return all
"""


def _remote_pipeline(project: Project, *, far: str, consumer: dict[str, Any]) -> None:
    """Join the numbers of four steps. The steps in ``far`` run at the provider."""
    (project.root / "steps.py").write_text(_REMOTE)
    makers: dict[str, Any] = {
        name: (remote if name in far else dict)(operation="one", inputs={"n": n}, replay_safe=True)
        for n, name in enumerate("abcd")
    }
    inputs = {"all": [f"step://{name}/result" for name in "dcba"], "folder": str(project.shared)}
    makers["join"] = {**consumer, "operation": "join", "inputs": inputs}
    project.pipeline(**makers)


FAR = {"compute": {"max_duration": 60}, "replay_safe": True}
NEAR = {"replay_safe": True}


@pytest.mark.parametrize("consumer", [FAR, NEAR])
def test_entries_are_moved_one_by_one(
    project: Project, forge: Forge, consumer: dict[str, Any]
) -> None:
    _remote_pipeline(project, far="b", consumer=consumer)
    (project.shared / "ready").touch()
    output = forge("plan", *project.command("one")[1:4], *project.command("one")[6:])
    forge.run()
    assert project.value("join") == [3, 2, 1, 0]
    copies = project.workspace / "artifacts/copies"
    if consumer is FAR:
        copies = project.provider.root / "volume/copies"
        assert "Forge uploads input all.1 of join" in output
    else:
        assert "Forge downloads input all.2 of join" in output
    moved = "acd" if consumer is FAR else "b"
    expected = {project.result(name).outputs["result"].artifact_id for name in moved}
    assert {folder.name for folder in copies.iterdir()} == expected


@pytest.mark.parametrize("how", ["corrupt", "missing"])
@pytest.mark.parametrize("consumer", [FAR, NEAR])
def test_bad_remote_entry_marks_only_its_step(
    project: Project, forge: Forge, consumer: dict[str, Any], how: str
) -> None:
    _remote_pipeline(project, far="b", consumer=consumer)
    forge.run(code=1)
    (project.shared / "ready").touch()
    payload = project.payload("b")
    payload.unlink() if how == "missing" else payload.write_text("7")
    for copy in (project.workspace / "artifacts/copies").glob("*/payload/*"):
        copy.write_text("8")  # A bad copy is made again from the original.
    if how == "corrupt":
        # Only the job or the download reads the content, so the first resume finds the problem.
        output = " ".join(forge.resume(code=1).split())
        assert "from step b" in output or "The result of step b failed its check" in output
        steps = Workspace(project.workspace).run("one").steps
        assert [name for name, step in steps.items() if step.status == "invalid"] == ["b"]
    forge.resume()
    assert project.value("join") == [3, 2, 1, 0]
    assert {name: len(project.attempts(name)) for name in "abcd"} == {
        "a": 1,
        "b": 2,
        "c": 1,
        "d": 1,
    }
    invalid = [
        item.step
        for item in Workspace(project.workspace).logs("one", limit=1000)
        if item.event == "invalidated"
    ]
    assert invalid == ["b"]


def test_bad_copy_at_the_provider_is_written_again(project: Project, forge: Forge) -> None:
    _remote_pipeline(project, far="", consumer=FAR)
    forge.run(code=1)
    (project.shared / "ready").touch()
    copies = project.provider.root / "volume/copies"
    artifact = project.result("c").outputs["result"].artifact_id
    (copy,) = (copies / artifact / "payload").iterdir()
    copy.write_text("7")
    assert "Input all.1 comes from step c" in " ".join(forge.resume(code=1).split())
    assert copy.read_text() == "2"
    forge.resume()
    assert project.value("join") == [3, 2, 1, 0]
    assert all(len(project.attempts(name)) == 1 for name in "abcd")


_REGISTRY = """
from collections.abc import Mapping
from dataclasses import replace
from pathlib import Path

from pydantic import BaseModel

from mivern_forge.pipeline.artifacts import ArtifactDraft, ContractRegistry, Record
from mivern_forge.pipeline.operations import (
    BoundParameters,
    Operation,
    OperationRegistry,
    TaskContext,
)
from mivern_forge.pipeline.values import PORTS, register_value_contracts


class Number(Record):
    n: int


def bind(raw: BaseModel, base: Path) -> BoundParameters:
    return BoundParameters(raw, raw.model_dump(mode="json"))


def execute(context: TaskContext, raw: BaseModel) -> Mapping[str, ArtifactDraft]:
    folder = context.workdir / "result"
    folder.mkdir()
    (folder / "value.json").write_text(str(raw.n))
    draft = ArtifactDraft(
        kind=PORTS["json"].kind,
        contract=PORTS["json"].contract,
        files={"value.json": "application/json"},
    )
    return {"result": draft}


def make() -> OperationRegistry:
    contracts = ContractRegistry()
    register_value_contracts(contracts)
    registry = OperationRegistry(contracts)
    registry.register(
        Operation(
            name="example.one@1",
            parameters=Number,
            bind=bind,
            execute=execute,
            inputs={},
            outputs={"result": PORTS["json"]},
            code_sha256="1" * 64,
            environment_sha256="2" * 64,
            replay_safe=True,
        )
    )
    return registry
"""


@pytest.mark.parametrize("first", ["a", "b"])
def test_bad_input_names_the_step_of_its_reference(
    project: Project, forge: Forge, first: str
) -> None:
    """Steps a and b are equal, so both have the same result."""
    _remote_pipeline(project, far="", consumer=FAR)
    (project.root / "registry.py").write_text(_REGISTRY)
    file = project.root / "x.yaml"
    document = yaml.safe_load(file.read_text())
    document["registry"] = "./registry.py:make"
    one = {"operation": "example.one@1", "params": {"n": 4}}
    document["steps"] |= {"a": one, "b": one}
    references = [f"step://{name}/result" for name in (first, "c")]
    document["steps"]["join"]["inputs"]["all"] = references
    file.write_text(yaml.safe_dump(document))
    forge.run(code=1)
    (project.shared / "ready").touch()
    assert project.result("a").outputs == project.result("b").outputs
    artifact = project.result("a").outputs["result"].artifact_id
    (copy,) = (project.provider.root / "volume/copies" / artifact / "payload").iterdir()
    copy.write_text("7")
    assert f"Input all.0 comes from step {first}." in " ".join(forge.resume(code=1).split())
    forge.resume()
    assert project.value("join") == [4, 2]


def test_input_that_is_invalid_already_names_its_step(
    project: Project, forge: Forge, monkeypatch: pytest.MonkeyPatch
) -> None:
    _remote_pipeline(project, far="b", consumer=FAR)
    forge.run(code=1)
    (project.shared / "ready").touch()
    submit = FakeProvider.submit

    def invalidate(self: FakeProvider, job: RemoteJob, save_id: SaveId, note: Note) -> None:
        """Do what another run does that finds the bad file first."""
        state = StateStore(project.workspace)
        result_id = state.task("one", "b")["result_id"]
        project.payload("b").write_text("7")
        state.mark_invalid(result_id, "corrupt", run_id="one", step="b", detail="Another run")
        submit(self, job, save_id, note)

    with monkeypatch.context() as patch:
        patch.setattr(FakeProvider, "submit", invalidate)
        assert "Input all.2 comes from step b." in " ".join(forge.resume(code=1).split())
    assert project.attempts("join")[-1].outcome_class == "input-corrupt"
    forge.resume()
    assert project.value("join") == [3, 2, 1, 0]
    assert {name: len(project.attempts(name)) for name in "abcd"} == {
        "a": 1,
        "b": 2,
        "c": 1,
        "d": 1,
    }


@pytest.mark.parametrize("answers", [True, False])
def test_cancel_during_the_copies_keeps_the_results(
    project: Project, forge: Forge, monkeypatch: pytest.MonkeyPatch, answers: bool
) -> None:
    _remote_pipeline(project, far="ab", consumer=NEAR)
    (project.shared / "ready").touch()
    download = FakeFiles.download
    started: list[str] = []

    def cancel(self: FakeFiles, path: str, target: Path) -> None:
        started.append(path)
        StateStore(project.workspace).cancel("one")
        if not answers:
            raise ProviderUnavailable("No answer")
        download(self, path, target)

    with monkeypatch.context() as patch:
        patch.setattr(FakeFiles, "download", cancel)
        forge.run(code=3)
    assert project.status() == "cancelled"
    assert len(started) == 1
    assert project.events("invalidated") == []
    forge.resume()
    assert project.value("join") == [3, 2, 1, 0]
    assert project.jobs() == 2


# The commands that look for consumers and lineage see the entries.


def changing(file: str) -> dict[str, int]:
    return {"n": int(Path(file).read_text())}


def test_new_result_of_an_entry_reaches_the_consumer(tmp_path: Path) -> None:
    file = tmp_path / "number"
    file.write_text("1")
    makers = [
        Step("a", count, replay_safe=True),
        Step("b", changing, inputs={"file": str(file)}, replay_safe=True),
    ]
    gathered = _gather(makers, numbers)
    values = {"values": gathered.steps[-1].output}
    last = Step("last", length, inputs=values, replay_safe=True)
    pipeline = Pipeline("x", [*gathered.steps, last])
    pipeline.run(tmp_path, run_id="one")
    result = Workspace(tmp_path).run("one").steps["b"].result
    assert result is not None
    _spoil(tmp_path / "artifacts", result.outputs["result"].path, "corrupt")
    file.write_text("5")
    assert pipeline.run(tmp_path, run_id="one", resume=True)["all"].value == [0, 5]
    assert _attempts(tmp_path) == {"a": 1, "b": 2, "all": 2, "last": 2}


def length(values: list[int]) -> int:
    return len(values)


@pytest.mark.parametrize("concurrency", [1, 4])
def test_changed_entry_takes_the_result_from_its_consumer(tmp_path: Path, concurrency: int) -> None:
    file, ready = tmp_path / "number", tmp_path / "ready"
    file.write_text("1")
    ready.touch()
    makers = _makers(count, [1, 2])
    makers[1] = Step("make1", changing, inputs={"file": str(file)}, replay_safe=True)
    inputs = {"all": [step.output for step in makers], "file": str(ready)}
    gather = Step("all", gated, inputs=inputs, replay_safe=True)
    pipeline = Pipeline("x", [*makers, gather], concurrency=concurrency)
    pipeline.run(tmp_path, run_id="one")
    state = StateStore(tmp_path)
    result = state.task("one", "make1")["result_id"]
    state.mark_invalid(result, "corrupt", run_id="one", step="make1", detail="test")
    # The same content gives the same key, so the consumer gets its own result back.
    assert pipeline.retry("make1", tmp_path, run_id="one")["all"].value == [1, 1]
    assert _attempts(tmp_path) == {"make0": 1, "make1": 2, "all": 1}

    result = state.task("one", "make1")["result_id"]
    state.mark_invalid(result, "corrupt", run_id="one", step="make1", detail="test")
    file.write_text("5")
    ready.unlink()
    with pytest.raises(ValueError, match="The gate is closed"):
        pipeline.retry("make1", tmp_path, run_id="one")
    # Its old result has the old entry, so the run and forge prune must not count it.
    assert state.task("one", "all")["result_id"] is None
    ready.touch()
    assert pipeline.run(tmp_path, run_id="one", resume=True)["all"].value == [1, 5]


def gated(all: list[dict[str, int]], file: str) -> list[int]:
    if not Path(file).exists():
        raise ValueError("The gate is closed")
    return numbers(all)


def merge(all: list[Path]) -> ModelExport:
    root = current_task_context().workdir / "model"
    root.mkdir()
    (root / "weights.bin").write_text("".join(path.read_text() for path in all))
    return ModelExport(root)


def test_release_names_every_entry_as_a_source(tmp_path: Path) -> None:
    makers = _makers(text, [f"{i}" for i in range(12)])  # Entry 10 sorts before entry 2.
    _gather(makers, merge).run(tmp_path / "runs", run_id="one")
    card = tmp_path / "card.md"
    card.write_text("---\nlicense: mit\n---\n# Model\n")
    body = Workspace(tmp_path / "runs").release("one", model="all", card=card).body
    steps = {source.step for source in body.sources if isinstance(source, LocalSource)}
    assert steps == {step.name for step in makers}


def test_explain_names_the_changed_entry(tmp_path: Path) -> None:
    def run(run_id: str, second: int) -> None:
        _gather(_makers(count, [1, second]), numbers).run(tmp_path, run_id=run_id)

    run("one", 2)
    run("two", 3)
    found = explain_step(Workspace(tmp_path), "two", "all", against="one")
    assert set(found.changed_parts) == {"upstream", "upstream_artifacts"}
    before, after = found.previous_parts, found.parts
    assert before is not None
    assert after["inputs"] == {"all.0": "step://make0/result", "all.1": "step://make1/result"}
    old, new = before["upstream_artifacts"], after["upstream_artifacts"]
    assert isinstance(old, dict) and isinstance(new, dict)
    assert old["all.0"] == new["all.0"] and old["all.1"] != new["all.1"]


def test_equal_entry_does_not_run_twice(tmp_path: Path) -> None:
    first = _gather(_makers(count, [1, 2]), numbers, cache="reuse")
    for step in first.steps:
        step.cache = "reuse"
    first.run(tmp_path, run_id="one")
    assert first.run(tmp_path, run_id="two")["all"].value == [1, 2]
    assert set(_attempts(tmp_path, "two").values()) == {0}


def test_carry_takes_every_step_of_a_list(tmp_path: Path) -> None:
    listed = tmp_path / "settings.txt"

    def run(run_id: str, setting: str, carry: CarryRequest | None = None) -> dict[str, Any]:
        listed.write_text(setting)
        parts = [Step(name, count, inputs={"n": n}) for n, name in enumerate(("a", "b"))]
        outputs = [part.output for part in parts]
        reader = Step("all", numbers, inputs={"all": outputs}, code_dependencies=[listed])
        last = Step("last", anything, inputs={"all": [reader.output]})
        pipeline = Pipeline("lists", [*parts, reader, last], base_dir=tmp_path)
        spec, registry = pipeline._compile(SourceInventory(tmp_path))
        runner = LocalRunner(tmp_path / "runs", registry)
        return runner.run_spec(spec, base_dir=tmp_path, run_id=run_id, carry=carry)

    first = run("one", "old")
    with pytest.raises(CarryNotConfirmed) as raised:
        run("two", "new", CarryRequest({"all": "one"}))
    preview = raised.value.preview
    assert [step.step for step in preview.steps] == ["a", "b", "all"]
    second = run("two", "new", CarryRequest({"all": "one"}, preview.code, "same numbers"))

    made = [{row["name"]: row["outputs"] for row in done["tasks"]} for done in (first, second)]
    assert all(made[0][name] == made[1][name] for name in ("a", "b", "all"))
    with StateStore(tmp_path / "runs").connection() as db:
        ran = db.execute("SELECT step FROM attempts WHERE run_id='two'").fetchall()
    assert [row["step"] for row in ran] == ["last"]
