"""Results that JSON cannot hold, and functions and types that Forge refuses in a plan."""

from __future__ import annotations

import asyncio
import dataclasses
import functools
import sys
from collections.abc import AsyncIterator, Callable, Iterable, Iterator
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any, NewType, TypedDict

import numpy as np
import pandas as pd
import pytest
from forge_project import ForgeProject
from pydantic import BaseModel, PlainSerializer
from typing_extensions import TypeAliasType

from mivern_forge import DirectoryExport, FileExport, Pipeline, Step
from mivern_forge.adapters.base import ModelExport, current_task_context
from mivern_forge.datasets.table import DatasetInput, TableExport
from mivern_forge.evaluation import Evaluation
from mivern_forge.pipeline.lowering import _recipe

if TYPE_CHECKING:
    from decimal import Decimal as OnlyChecked

Operation = Callable[..., Any]


def _run(function: Operation, folder: Path, **inputs: object) -> Any:
    return Pipeline("x", [Step("read", function, inputs=inputs)]).run(folder)["read"].value


def _refused(function: Operation, folder: Path, **inputs: object) -> str:
    """Return the message of a plan that Forge refuses."""
    with pytest.raises(ValueError) as error:
        Pipeline("x", [Step("read", function, inputs=inputs)]).plan(folder)
    return str(error.value)


def _file(name: str = "model.bin") -> Path:
    path = current_task_context().workdir / name
    path.write_text("weights")
    return path


# Exports that the result would hold only as a path.


class _Special(FileExport):
    pass


_Named = NewType("_Named", FileExport)


@pytest.mark.parametrize(
    ("annotation", "name"),
    [
        (FileExport | None, "FileExport"),
        (dict[str, list[DirectoryExport]], "DirectoryExport"),
        (ModelExport | None, "ModelExport"),
        (list[ModelExport], "ModelExport"),
        (TableExport | None, "TableExport"),
        (tuple[int, DatasetInput], "DatasetInput"),
        (dict[str, pd.DataFrame], "DataFrame"),
        (pd.DataFrame | None, "DataFrame"),
        (Evaluation | None, "Evaluation"),
        (list[_Special], "FileExport"),
        (list[_Named], "FileExport"),
    ],
)
def test_a_plan_refuses_an_export_inside_another_type(
    tmp_path: Path, annotation: object, name: str
) -> None:
    def save() -> object:
        raise AssertionError("The step ran")

    save.__annotations__["return"] = annotation
    message = _refused(save, tmp_path)
    assert f"{name} must be the whole return annotation, without None" in message


@pytest.mark.parametrize(
    ("annotation", "message"),
    [
        (DatasetInput, "returns a table as TableExport or DataFrame"),
        (_Special, "Annotate the function with FileExport itself"),
        (_Named, "must be the whole return annotation"),
    ],
)
def test_a_plan_refuses_a_return_type_that_forge_cannot_save(
    tmp_path: Path, annotation: object, message: str
) -> None:
    def save() -> object:
        raise AssertionError("The step ran")

    save.__annotations__["return"] = annotation
    assert message in _refused(save, tmp_path)


@dataclasses.dataclass
class _Trained:
    loss: float
    model: ModelExport


class _Files(TypedDict):
    weights: FileExport


def _unannotated():  # type: ignore[no-untyped-def]  # The missing annotation is what this tests.
    return FileExport(_file())


def _as_object() -> object:
    return ModelExport(_file().parent)


def _as_any() -> Any:
    return {"loss": 0.5, "models": [ModelExport(_file().parent)]}


def _in_a_dataclass() -> _Trained:
    return _Trained(0.5, ModelExport(_file().parent))


def _in_a_dataclass_without_a_type() -> object:
    return _Trained(0.5, ModelExport(_file().parent))


def _in_a_typed_dict() -> _Files:
    return {"weights": FileExport(_file())}


def _table() -> object:
    return pd.DataFrame({"a": [1]})


@pytest.mark.parametrize(
    ("function", "message"),
    [
        (_unannotated, "is a FileExport, and its function does not say so"),
        (_as_object, "is a ModelExport, and its function does not say so"),
        (_as_any, "has a ModelExport at models[0], and JSON would keep only its path"),
        (_in_a_dataclass, "has a ModelExport at model,"),
        (_in_a_dataclass_without_a_type, "has a ModelExport at model,"),
        (_in_a_typed_dict, "has a FileExport at weights,"),
        (_table, "is a DataFrame, and its function does not say so"),
    ],
)
def test_a_run_does_not_succeed_with_only_the_path_of_an_export(
    tmp_path: Path, function: Operation, message: str
) -> None:
    with pytest.raises(ValueError) as error:
        _run(function, tmp_path)
    assert f"The result of step read {message}" in str(error.value)


# Values that JSON does not have.


class _Metrics(BaseModel):
    loss: float


@dataclasses.dataclass
class _Point:
    x: int


def _nan() -> dict[str, float]:
    return {"loss": float("nan")}


def _nan_in_a_list() -> object:
    return {"epochs": [{"loss": 1.0}, {"loss": float("inf")}]}


def _nan_in_a_model() -> _Metrics:
    return _Metrics(loss=float("nan"))


def _only_nan() -> float:
    return float("nan")


def _tuple() -> object:
    return {"shape": (1, 2)}


def _dataclass() -> object:
    return _Point(1)


def _integer_keys() -> object:
    return {"per_class": {0: 0.5}}


def _number() -> object:
    return {"loss": np.float32(0.5)}


def _array() -> object:
    return {"losses": np.zeros(2)}


def _set() -> object:
    return {"a"}


def _other() -> object:
    return {"model": object()}


@pytest.mark.parametrize(
    ("function", "message"),
    [
        (_nan, "loss is nan, and JSON has no such number. Use None"),
        (_nan_in_a_list, "epochs[1].loss is inf, and JSON has no such number"),
        (_nan_in_a_model, "loss is nan, and JSON has no such number"),
        (_only_nan, "The value is nan, and JSON has no such number"),
        (_tuple, "shape has the type tuple, which JSON cannot hold without a return annotation"),
        (_dataclass, "The value has the type _Point, which JSON cannot hold without a return"),
        (_integer_keys, "per_class has the key 0 of type int, and JSON has only text keys"),
        (_number, "loss is a NumPy float32, which JSON cannot hold. Return the plain Python value"),
        (_array, "losses is a NumPy ndarray"),
        (_set, "The value has the type set, which JSON cannot hold without a return annotation"),
        (_other, "model has the type object, which JSON cannot hold. Return numbers, text"),
    ],
)
def test_a_refused_result_names_the_place_and_what_to_return(
    tmp_path: Path, function: Operation, message: str
) -> None:
    with pytest.raises(ValueError) as error:
        _run(function, tmp_path)
    assert f"The result of step read cannot be saved. {message}" in str(error.value)


def test_a_nan_input_names_the_input(tmp_path: Path) -> None:
    def read(rates: dict[str, float]) -> int:
        return 1

    message = _refused(read, tmp_path, rates={"high": float("nan")})
    assert "rates['high'] is nan, and JSON has no such number" in message


def test_the_command_shows_the_place_of_a_nan(tmp_path: Path) -> None:
    files = ForgeProject(tmp_path, 'def fit():\n    return {"loss": float("nan")}\n')
    files.pipeline(fit={"operation": "fit"})
    assert "cannot be saved. loss is nan, and JSON has no such number" in files.run("one", code=1)


@pytest.mark.skipif(sys.platform == "win32", reason="Windows has no backslash in a name")
def test_a_file_name_with_a_backslash_is_named(tmp_path: Path) -> None:
    def save() -> FileExport:
        return FileExport(_file("a\\b.txt"))

    def folder() -> DirectoryExport:
        path = current_task_context().workdir / "out"
        path.mkdir()
        (path / "a\\b.txt").write_text("x")
        return DirectoryExport(path)

    for function in (save, folder):
        with pytest.raises(ValueError, match=r"a\\\\?\\?b.txt.*backslash.*[Rr]ename"):
            _run(function, tmp_path / function.__name__)


# The path of a model.


def _model() -> ModelExport:
    path = current_task_context().workdir / "model"
    path.mkdir()
    (path / "weights").write_text("7")
    return ModelExport(path)


def _read_weights(model: Path) -> str:
    return (model / "weights").read_text()


def test_a_path_parameter_gets_the_folder_of_a_model(tmp_path: Path) -> None:
    model = Step("model", _model)
    read = Step("read", _read_weights, {"model": model.output})
    assert Pipeline("x", [model, read]).run(tmp_path)["read"].value == "7"


# What a step gets, and the parameters that can take it.


def _saves_file() -> FileExport:
    return FileExport(_file())


def _saves_folder() -> DirectoryExport:
    return DirectoryExport(_model().path)


def _frame() -> pd.DataFrame:
    return pd.DataFrame({"a": [1, 2]})


def _text() -> str:
    return "a"


def _record() -> dict[str, object]:
    return {"x": 1}


def _numbers() -> list[int]:
    return [1, 2]


def _between(source: Operation, annotation: object) -> Pipeline:
    def read(value: object) -> str:
        return type(value).__name__

    read.__annotations__["value"] = annotation
    first = Step("first", source)
    return Pipeline("x", [first, Step("read", read, {"value": first.output})])


@pytest.mark.parametrize(
    ("source", "annotation", "message"),
    [
        (_model, str, "is a model, and its parameter has the type str"),
        (_numbers, Iterator[int], "which Pydantic cannot make from JSON"),
        (_model, FileExport, "Annotate the parameter with ModelExport or Path"),
        (_saves_file, bytes, "is a file, and its parameter has the type bytes"),
        (_saves_file, DirectoryExport, "Annotate the parameter with FileExport or Path"),
        (_saves_folder, dict[str, str], "is a folder"),
        (_frame, list[int], "is a DataFrame"),
        (_frame, Path, "is a DataFrame"),
        (_text, FileExport, "is a JSON value of type str"),
        (_text, pd.DataFrame, "is a JSON value of type str"),
    ],
)
def test_a_plan_refuses_a_parameter_that_cannot_take_its_input(
    tmp_path: Path, source: Operation, annotation: object, message: str
) -> None:
    pipeline = _between(source, annotation)
    with pytest.raises(ValueError, match="Input value of step read") as error:
        pipeline.plan(tmp_path)
    assert message in str(error.value)
    # The plan is right, because the step would fail with every value of this kind.
    assert not list(tmp_path.glob("*.sqlite"))


@pytest.mark.parametrize(
    ("source", "annotation", "given"),
    [
        (_model, ModelExport, "ModelExport"),
        (_model, ModelExport | None, "ModelExport"),
        (_model, object, "ModelExport"),
        (_saves_file, Path, type(Path()).__name__),
        (_saves_file, FileExport | str, "FileExport"),
        (_saves_folder, Path, type(Path()).__name__),
        (_frame, DatasetInput, "DatasetInput"),
        (_frame, pd.DataFrame, "DataFrame"),
        (_text, str, "str"),
        (_text, Path, type(Path()).__name__),
        (_record, _Point, "_Point"),
    ],
)
def test_a_plan_keeps_a_parameter_that_can_take_its_input(
    tmp_path: Path, source: Operation, annotation: object, given: str
) -> None:
    assert _between(source, annotation).run(tmp_path)["read"].value == given


# Functions whose code runs only after the call.


def _passes_on(function: Operation) -> Operation:
    @functools.wraps(function)
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        return function(*args, **kwargs)

    return wrapper


def _runs(function: Operation) -> Operation:
    @functools.wraps(function)
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        return asyncio.run(function(*args, **kwargs))

    return wrapper


def _collects(function: Operation) -> Operation:
    @functools.wraps(function)
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        return list(function(*args, **kwargs))

    return wrapper


async def _fetch() -> int:
    return 3


async def _stream() -> AsyncIterator[int]:
    yield 1


def _rows() -> Iterable[int]:
    yield 1


def _unannotated_rows():  # type: ignore[no-untyped-def]  # the missing annotation is the case
    yield 1


def _calls_run() -> int:
    return asyncio.run(_fetch())


def _comprehension() -> list[int]:
    return list(item for item in (1, 2))  # noqa: C400 - the generator inside is what this tests


@pytest.mark.parametrize(
    ("function", "message"),
    [
        (_fetch, "Step read is an async function, and Forge does not await it"),
        (_stream, "Step read is an async function"),
    ],
)
def test_a_plan_refuses_an_async_function(
    tmp_path: Path, function: Operation, message: str
) -> None:
    assert message in _refused(function, tmp_path)


@pytest.mark.parametrize(
    ("function", "value"),
    [
        (_calls_run, 3),
        (_runs(_fetch), 3),
        (_comprehension, [1, 2]),
        (_collects(_rows), [1]),
        (_rows, [1]),
    ],
)
def test_a_plain_function_can_use_asyncio_and_generators(
    tmp_path: Path, function: Operation, value: object
) -> None:
    assert _run(function, tmp_path) == value


def _forgot() -> object:
    return _fetch()


@pytest.mark.parametrize("function", [_forgot, _passes_on(_fetch)])
def test_a_returned_coroutine_is_no_result(tmp_path: Path, function: Operation) -> None:
    with pytest.raises(ValueError, match="Step read returned a coroutine, so its code did not run"):
        _run(function, tmp_path)


def test_a_generator_without_an_annotation_is_no_result(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="Collect its values in a list and return it"):
        _run(_unannotated_rows, tmp_path)


# Types that only a type checker knows.


def _needs_parameter(value: OnlyChecked) -> int:
    return 1


def _needs_result() -> OnlyChecked:
    raise AssertionError


def _unused(value: int, other: OnlyChecked | None = None) -> int:
    return value


@pytest.mark.parametrize(
    ("function", "inputs", "where"),
    [
        (_needs_parameter, {"value": 1}, "the parameter value"),
        (_needs_result, {}, "the return value"),
        (_unused, {"value": 1, "other": 2}, "the parameter other"),
    ],
)
def test_a_missing_type_names_the_step_and_the_type(
    tmp_path: Path, function: Operation, inputs: dict[str, object], where: str
) -> None:
    message = _refused(function, tmp_path, **inputs)
    assert f"Step read has the type OnlyChecked in the annotation of {where}" in message
    assert "outside if TYPE_CHECKING:" in message


def test_a_missing_type_that_forge_does_not_need_is_no_problem(tmp_path: Path) -> None:
    assert _run(_unused, tmp_path, value=4) == 4


_LAZY = """
from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from numpy import ndarray


def fit(data: ndarray) -> int:
    return 1

"""


def test_each_refuses_a_type_that_json_cannot_make(tmp_path: Path) -> None:
    def total(value: Iterator[int]) -> int:
        return sum(value)

    numbers = Step("numbers", _numbers)
    step = Step("total", total, each={"value": numbers.output}, replay_safe=True)
    with pytest.raises(ValueError, match="which Pydantic cannot make from JSON"):
        Pipeline("x", [numbers, step]).plan(tmp_path)


def test_the_commands_show_a_missing_type(tmp_path: Path) -> None:
    files = ForgeProject(tmp_path, _LAZY)
    files.pipeline(fit={"operation": "fit", "inputs": {"data": [1]}})
    for command in ("plan", "run"):
        assert "Step fit has the type ndarray in the annotation" in files.refused(command)


def test_an_iterable_annotation_still_takes_a_generator_expression(tmp_path: Path) -> None:
    def squares() -> Iterable[int]:
        return (item * item for item in (1, 2))

    assert _run(squares, tmp_path) == [1, 4]


def test_a_generator_with_an_annotation_is_checked_like_a_list(tmp_path: Path) -> None:
    def sets() -> Iterable[set[str]]:
        yield set("hgfedcba")

    def files() -> list[Any]:  # type: ignore[misc]  # Forge makes the list
        yield FileExport(_file())

    assert _run(sets, tmp_path / "sets") == [sorted("abcdefgh")]
    with pytest.raises(ValueError, match=r"has a FileExport at \[0\]"):
        _run(files, tmp_path / "files")


def test_each_value_of_a_generator_is_written_before_the_next_one_is_made(tmp_path: Path) -> None:
    def counts() -> Iterable[dict[str, int]]:
        row = {"count": 0}
        for count in range(3):
            row["count"] = count
            yield row

    def anything() -> Iterable[Any]:
        yield from counts()

    def wrong_first() -> Iterable[int]:
        yield "text"  # type: ignore[misc]  # Forge finds it
        raise AssertionError("Forge read a value after a wrong one")

    def has_folder() -> Iterable[bool]:
        yield current_task_context().workdir.is_dir()

    rows = [{"count": 0}, {"count": 1}, {"count": 2}]
    assert _run(counts, tmp_path / "counts") == rows
    assert _run(anything, tmp_path / "anything") == rows
    assert _run(has_folder, tmp_path / "context") == [True]
    with pytest.raises(ValueError, match="valid integer"):
        _run(wrong_first, tmp_path / "wrong")


_Large = TypeAliasType(
    "_Large",
    Annotated[Iterable[int], PlainSerializer(lambda values: [n for n in values if n > 1])],
)
_Total = TypeAliasType("_Total", Annotated[Iterable[int], PlainSerializer(sum)])


def test_a_serializer_of_an_iterable_gets_all_values(tmp_path: Path) -> None:
    def large() -> _Large:
        return [1, 2]

    def large_later() -> _Large:
        yield from (1, 2)

    def total() -> _Total:
        yield from (1, 2)

    assert _run(large, tmp_path / "list") == [2]
    assert _run(large_later, tmp_path / "generator") == [2]
    assert _run(total, tmp_path / "total") == 3


def test_an_iterator_hides_no_export(tmp_path: Path) -> None:
    def files() -> Iterable[Any]:
        return iter([1, {"file": FileExport(_file())}])

    def view() -> list[Any]:
        return {"file": FileExport(_file())}.values()  # type: ignore[return-value]  # the case

    def unknown() -> Iterable[Any]:
        yield 1
        yield {"value": object()}

    with pytest.raises(ValueError, match=r"has a FileExport at \[1\].file"):
        _run(files, tmp_path / "files")
    with pytest.raises(ValueError, match=r"has a FileExport at \[0\]"):
        _run(view, tmp_path / "view")
    with pytest.raises(ValueError, match=r"\[1\].value has the type object"):
        _run(unknown, tmp_path / "unknown")


_RECURSIVE = """
type Document = str | list[Document]


def read() -> Document:
    return ["ready", ["done"]]
"""


@pytest.mark.skipif(sys.version_info < (3, 12), reason="The type statement is new in Python 3.12")
def test_a_recursive_type_is_a_return_annotation(tmp_path: Path) -> None:
    files = ForgeProject(tmp_path, _RECURSIVE)
    files.pipeline(read={"operation": "read"})
    files.run("one")
    assert files.value("one", "read") == ["ready", ["done"]]


@pytest.mark.skipif(
    sys.version_info < (3, 14), reason="Older versions fail when they load the file"
)
def test_a_missing_type_without_the_future_import(tmp_path: Path) -> None:
    files = ForgeProject(tmp_path, _LAZY.replace("from __future__ import annotations\n", ""))
    files.pipeline(fit={"operation": "fit", "inputs": {"data": [1]}})
    assert "Step fit has the type ndarray in the annotation" in files.refused()


def test_a_set_with_a_number_that_json_cannot_hold_names_its_place(tmp_path: Path) -> None:
    def rates() -> set[float]:
        return {float("nan")}

    with pytest.raises(ValueError, match=r"\[0\] is nan, and JSON has no such number"):
        _run(rates, tmp_path)


def test_the_sets_of_a_recipe_have_one_order() -> None:
    class Recipe(BaseModel):
        tags: set[str]

    assert _recipe(Recipe(tags=set("hgfedcba"))) == {"tags": sorted("abcdefgh")}
