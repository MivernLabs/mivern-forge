"""Callable authoring uses the same verified artifact engine as file specifications."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

import pytest
from pydantic import BaseModel, JsonValue

from mivern_forge import Pipeline, Step
from mivern_forge.adapters.base import (
    CallBinding,
    DatasetAdapter,
    ModelExport,
    current_task_context,
)
from mivern_forge.pipeline.artifacts import ContractRegistry
from mivern_forge.pipeline.operations import OperationRegistry
from mivern_forge.pipeline.runner import LocalRunner
from mivern_forge.pipeline.values import MAX_VALUE_BYTES, register_value_contracts


def add(left: int, right: int = 1) -> int:
    return left + right


def double(value: int) -> int:
    return value * 2


def read_ready(path: str) -> str:
    return Path(path).read_text()


def completed() -> None:
    return None


def explain(value: int) -> dict[str, int]:
    return {"value": value}


def oversized() -> str:
    return "x" * (MAX_VALUE_BYTES + 1)


def illegal_export() -> ModelExport:
    return ModelExport(Path("/"))


def private_export() -> ModelExport:
    root = current_task_context().workdir / "model"
    root.mkdir()
    (root / "weights.bin").write_bytes(b"authored bytes, not decoded model state")
    return ModelExport(root)


def test_plain_functions_values_needs_and_result_access(tmp_path: Path) -> None:
    one = Step("one", add, inputs={"left": 2})
    wait = Step("wait", completed, needs=[one])
    two = Step("two", double, inputs={"value": one.output}, needs=[wait])
    report = Step("report", explain, inputs={"value": two.output})
    pipeline = Pipeline("numbers", [report, two, wait, one])
    result = pipeline.run(tmp_path, concurrency=3, run_id="first")
    assert result.status == "succeeded"
    assert result[one].value == 3 and result["two"].value == 6
    assert result[wait].value is None and result[report].value == {"value": 6}
    assert json.loads((result[report].path / "value.json").read_text()) == {"value": 6}
    assert result.as_dict()["run_id"] == "first"
    result[report].path.joinpath("value.json").write_text('{"value":99}')
    with pytest.raises(ValueError, match="digest"):
        _ = result[report].value


@pytest.mark.parametrize("concurrency", [1, 2])
def test_python_run_propagates_keyboard_interrupt(tmp_path: Path, concurrency: int) -> None:
    def stop() -> int:
        raise KeyboardInterrupt("stop from Python")

    pipeline = Pipeline("interrupt", [Step("stop", stop)], base_dir=tmp_path)
    with pytest.raises(KeyboardInterrupt) as raised:
        pipeline.run(tmp_path / "runs", concurrency=concurrency)
    assert type(raised.value) is KeyboardInterrupt
    assert raised.value.args == ("stop from Python",)


class IntSubclass(int):
    pass


@pytest.mark.parametrize("invalid", [0, 65, False, True, 2.0, "2", IntSubclass(2)])
def test_python_concurrency_requires_exact_bounded_integers(tmp_path: Path, invalid: int) -> None:
    step = Step("sum", add, {"left": 2})
    workspace = tmp_path / "runs"
    with pytest.raises(ValueError, match="integer between 1 and 64"):
        Pipeline("numbers", [step], concurrency=invalid)
    pipeline = Pipeline("numbers", [step])
    with pytest.raises(ValueError, match="integer between 1 and 64"):
        pipeline.run(workspace, concurrency=invalid)
    with pytest.raises(ValueError, match="integer between 1 and 64"):
        pipeline.retry(step, workspace, concurrency=invalid)
    assert not workspace.exists()


def test_concurrency_of_a_call_replaces_the_pipeline_setting(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    used: list[int] = []
    run_spec = LocalRunner.run_spec

    def record(runner: LocalRunner, *args: Any, **options: Any) -> dict[str, Any]:
        used.append(runner.concurrency)
        return run_spec(runner, *args, **options)

    monkeypatch.setattr(LocalRunner, "run_spec", record)
    ready = tmp_path / "ready"
    step = Step("open", read_ready, {"path": str(ready)})
    pipeline = Pipeline("numbers", [step], concurrency=3)
    for concurrency in (None, 1, 5):
        with pytest.raises(FileNotFoundError):
            pipeline.run(tmp_path / f"runs-{concurrency}", concurrency=concurrency, run_id="one")
    ready.write_text("yes")
    for concurrency in (None, 1, 5):
        result = pipeline.retry(
            step, tmp_path / f"runs-{concurrency}", concurrency=concurrency, run_id="one"
        )
        assert result[step].value == "yes"
    assert used == [3, 1, 5, 3, 1, 5]
    assert pipeline.concurrency == 3


@pytest.mark.parametrize("concurrency", [1, 64])
def test_pipeline_default_concurrency_preserves_identity(tmp_path: Path, concurrency: int) -> None:
    step = Step("sum", add, {"left": 2})
    serial = Pipeline("numbers", [step])
    pipeline = Pipeline("numbers", [step], concurrency=concurrency)
    workspace = tmp_path / "runs"
    assert pipeline.plan(workspace).key == serial.plan(workspace).key
    assert pipeline.run(workspace, concurrency=None)[step].value == 3


def test_planning_has_no_filesystem_side_effects(tmp_path: Path) -> None:
    workspace = tmp_path / "not-created"
    pipeline = Pipeline("numbers", [Step("one", add, {"left": 1})])
    assert pipeline.plan(workspace).steps[0].parameters.semantic["binding"] == {"left": 1}
    assert not workspace.exists()


def test_reuse_and_changed_parameters(tmp_path: Path) -> None:
    source = Step("one", add, {"left": 4}, cache="reuse", replay_safe=True)
    pipeline = Pipeline("numbers", [source])
    first = pipeline.run(tmp_path, run_id="first")
    second = pipeline.run(tmp_path, run_id="second")
    assert second[source].ref == first[source].ref
    source.inputs = {"left": 10}
    with pytest.raises(ValueError, match="different semantic plan"):
        pipeline.run(tmp_path, run_id="first")
    assert pipeline.run(tmp_path, run_id="third")[source].value == 11


@pytest.mark.parametrize(
    "kind", ["duplicate", "outside", "cycle", "bad-name", "missing", "unknown"]
)
def test_invalid_graph_fails_before_state(tmp_path: Path, kind: str) -> None:
    one = Step("one", add, {"left": 1})
    two = Step("two", double, {"value": one.output})
    steps = [one, two]
    if kind == "duplicate":
        two.name = "one"
    elif kind == "outside":
        steps = [two]
    elif kind == "cycle":
        one.needs = [two]
    elif kind == "bad-name":
        two.name = "../two"
    elif kind == "missing":
        one.inputs = {}
    else:
        one.inputs = {"left": 1, "typo": 2}
    with pytest.raises((ValueError, TypeError)):
        Pipeline("bad", steps).run(tmp_path)
    assert not (tmp_path / "control.sqlite").exists()


def test_invalid_typed_literal_fails_before_state(tmp_path: Path) -> None:
    pipeline = Pipeline("invalid", [Step("one", add, {"left": "not-an-integer"})])
    with pytest.raises(ValueError):
        pipeline.run(tmp_path)
    assert not (tmp_path / "control.sqlite").exists()


def test_oversized_json_is_not_success(tmp_path: Path) -> None:
    pipeline = Pipeline("huge", [Step("huge", oversized)])
    with pytest.raises(ValueError, match="1 MiB"):
        pipeline.run(tmp_path)
    assert not list(tmp_path.glob("artifacts/attempts/*/result/artifact.json"))


def test_model_export_must_belong_to_attempt(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="private directory"):
        Pipeline("invalid", [Step("model", illegal_export)]).run(tmp_path)


def test_model_export_is_persisted_verified_and_reloaded(tmp_path: Path) -> None:
    step = Step("model", private_export)
    result = Pipeline("model", [step]).run(tmp_path)
    loaded = result[step].value
    assert isinstance(loaded, ModelExport)
    assert loaded.path == result[step].path
    assert (loaded.path / "weights.bin").read_bytes().startswith(b"authored")


def test_json_only_pipeline_needs_no_optional_dependencies(tmp_path: Path) -> None:
    script = tmp_path / "workflow.py"
    script.write_text("""
import importlib.abc, socket, sys
from pathlib import Path
from typing import Any
class Block(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] in {'mivern_embed','pandas','pyarrow','torch','modal','transformers','sentence_transformers'}:
            raise AssertionError(fullname)
sys.meta_path.insert(0, Block())
def deny(*args, **kwargs): raise AssertionError('network forbidden')
socket.socket.connect=deny
from mivern_forge import Pipeline, Step
def answer() -> int: return 42
step=Step('answer', answer)
result=Pipeline('isolated', [step]).run(Path(__file__).parent/'state')
assert result[step].value == 42
""")
    run = subprocess.run(
        [sys.executable, "-B", str(script)],
        cwd=tmp_path,
        env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1"},
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert run.returncode == 0, run.stderr


def first(value: int) -> int:
    return value + 1


def second(value: int) -> int:
    return value + 2


def test_selected_callable_is_part_of_identity(tmp_path: Path) -> None:
    one = Step("answer", first, {"value": 1}, cache="reuse", replay_safe=True)
    two = Step("answer", second, {"value": 1}, cache="reuse", replay_safe=True)
    a, b = Pipeline("a", [one]), Pipeline("b", [two])
    assert a.plan(tmp_path).key != b.plan(tmp_path).key
    assert a.run(tmp_path, run_id="a")[one].value == 2
    assert b.run(tmp_path, run_id="b")[two].value == 3


class Options(BaseModel):
    count: int


def count_options(options: Options) -> int:
    return options.count


def test_typed_literal_is_restored_before_call(tmp_path: Path) -> None:
    step = Step("options", count_options, {"options": {"count": 2}})
    assert Pipeline("options", [step]).run(tmp_path)[step].value == 2


class IncrementingAdapter(DatasetAdapter):
    @property
    def dataset_type(self) -> type[int]:
        return int

    def configuration(self) -> dict[str, JsonValue]:
        return {}

    def bind(self, method: str, arguments: Mapping[str, JsonValue], base_dir: Path) -> CallBinding:
        value = arguments["value"]
        if not isinstance(value, int):
            raise ValueError("Expected integer")
        return CallBinding({"value": value + 1}, {"value": value + 1})

    def answer(self, value: int) -> int:
        return value


def test_binding_transformation_is_not_applied_twice(tmp_path: Path) -> None:
    step = Step("answer", IncrementingAdapter().answer, {"value": 1})
    assert Pipeline("adapter", [step]).run(tmp_path)[step].value == 2


def test_existing_value_contract_registry_is_composable(tmp_path: Path) -> None:
    contracts = ContractRegistry()
    register_value_contracts(contracts)
    registry = OperationRegistry(contracts)
    step = Step("answer", first, {"value": 1})
    assert Pipeline("existing", [step], registry=registry).run(tmp_path)[step].value == 2


@pytest.mark.parametrize("target", ["main", "helper"])
def test_source_changes_after_loading_are_rejected_before_state(
    tmp_path: Path, target: str
) -> None:
    from mivern_forge.config import load_pipeline

    source, helper = tmp_path / "functions.py", tmp_path / "helper.py"
    source.write_text("import helper\ndef answer() -> int: return helper.answer()\n")
    helper.write_text("def answer() -> int: return 1\n")
    config = tmp_path / "pipeline.yaml"
    config.write_text("""apiVersion: mivern.forge/v1
kind: Pipeline
name: stale
steps:
  answer:
    operation: {python: './functions.py:answer'}
    code_dependencies: [helper.py]
""")
    pipeline = load_pipeline(config)
    if target == "main":
        source.write_text("import helper\ndef answer() -> int: return helper.answer() + 1\n")
    else:
        helper.write_text("def answer() -> int: return 2\n")
    workspace = tmp_path / "workspace"
    with pytest.raises(ValueError, match="source|stale|loaded|changed"):
        pipeline.run(workspace)
    assert not (workspace / "control.sqlite").exists()


def test_unchanged_source_with_a_nan_constant_is_accepted(tmp_path: Path) -> None:
    from mivern_forge.config import load_pipeline

    # The compiler folds this into a NaN constant, and NaN never equals itself.
    (tmp_path / "functions.py").write_text("def answer() -> bool: return bool(1e999 - 1e999)\n")
    config = tmp_path / "pipeline.yaml"
    config.write_text("""apiVersion: mivern.forge/v1
kind: Pipeline
name: nan
steps:
  answer:
    operation: {python: './functions.py:answer'}
""")
    assert load_pipeline(config).run(tmp_path / "workspace")["answer"].value is True


def test_dataframe_codec_preserves_named_index_and_bound_methods(tmp_path: Path) -> None:
    pd = pytest.importorskip("pandas")
    pytest.importorskip("pyarrow")
    from mivern_forge.adapters.datasets import PandasAdapter
    from mivern_forge.pipeline.values import dump_value, load_value

    frame = pd.DataFrame({"value": [10, 20]}, index=pd.Index(["a", "b"], name="row"))
    output = tmp_path / "frame"
    dump_value(frame, "dataframe", output, tmp_path)
    pd.testing.assert_frame_equal(load_value(output, "dataframe"), frame)
    frame.to_parquet(tmp_path / "source.parquet")
    tables = PandasAdapter()
    left = Step("left", tables.read_parquet, {"path": "source.parquet"})
    right = Step("right", tables.read_parquet, {"path": "source.parquet"})
    merged = Step("merged", tables.concat, {"left": left.output, "right": right.output})
    pipeline = Pipeline("frames", [left, right, merged], base_dir=tmp_path)
    result = pipeline.run(tmp_path / "state", concurrency=2, run_id="first")
    pd.testing.assert_frame_equal(result[left].value, frame)
    pd.testing.assert_frame_equal(
        result[merged].value, pd.concat([frame, frame], ignore_index=True)
    )
    again = pipeline.run(tmp_path / "state", run_id="second")
    assert again[left].ref == result[left].ref
    assert again[merged].ref == result[merged].ref


def answer_with_default(default: int) -> Callable[[int], int]:
    def answer(value: int = default) -> int:
        return value

    return answer


def test_callable_defaults_are_bound_to_identity(tmp_path: Path) -> None:
    one = Step("answer", answer_with_default(1), cache="reuse", replay_safe=True)
    two = Step("answer", answer_with_default(2), cache="reuse", replay_safe=True)
    a, b = Pipeline("a", [one]), Pipeline("b", [two])
    assert a.plan(tmp_path).key != b.plan(tmp_path).key
    assert a.run(tmp_path, run_id="a")[one].value == 1
    assert b.run(tmp_path, run_id="b")[two].value == 2


def count_nested(options: list[Options]) -> list[Options]:
    return options


def test_nested_models_are_serialized_and_rehydrated(tmp_path: Path) -> None:
    step = Step("nested", count_nested, {"options": [{"count": 2}]})
    assert Pipeline("nested", [step]).run(tmp_path)[step].value == [{"count": 2}]


@pytest.mark.parametrize("descriptor", ["staticmethod", "classmethod", "property"])
def test_stale_adapter_descriptors_are_rejected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, descriptor: str
) -> None:
    import importlib.util

    parameters = "" if descriptor == "staticmethod" else "self"
    call = "self.helper" if descriptor == "property" else "self.helper()"
    content = f"""from mivern_forge.adapters.base import DatasetAdapter
class Custom(DatasetAdapter):
    @property
    def dataset_type(self): return int
    def configuration(self): return {{}}
    @{descriptor}
    def helper({parameters}) -> int: return 1
    def answer(self) -> int: return {call}
"""
    path = tmp_path / "custom.py"
    path.write_text(content)
    spec = importlib.util.spec_from_file_location("test_adapter_descriptor", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, module)
    spec.loader.exec_module(module)
    path.write_text(content.replace("-> int: return 1", "-> int: return 2"))
    step = Step("answer", module.Custom().answer)
    with pytest.raises(ValueError, match="source"):
        Pipeline("stale", [step]).run(tmp_path / "state")


class ParentDatasetAdapter(IncrementingAdapter):
    def answer(self, value: int) -> int:
        return value


class ChildDatasetAdapter(ParentDatasetAdapter):
    def answer(self, value: int) -> int:
        return super().answer(value) + 1


def test_custom_adapter_can_extend_parent_behavior(tmp_path: Path) -> None:
    step = Step("child", ChildDatasetAdapter().answer, {"value": 1})
    assert Pipeline("inheritance", [step]).run(tmp_path)[step].value == 3


def test_replay_policy_changes_require_a_new_plan(tmp_path: Path) -> None:
    one = Step("answer", first, {"value": 1}, replay_safe=False)
    two = Step("answer", first, {"value": 1}, replay_safe=True)
    assert Pipeline("a", [one]).plan(tmp_path).key != Pipeline("b", [two]).plan(tmp_path).key
