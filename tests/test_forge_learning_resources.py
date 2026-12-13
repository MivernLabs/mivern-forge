"""Independent learning-resource identities and bounded offline resolution."""

from __future__ import annotations

import hashlib
import json
from dataclasses import FrozenInstanceError
from datetime import date
from pathlib import Path

import pytest
import yaml
from pydantic import JsonValue, ValidationError

from mivern_forge.resources.dataset import LocalInput, ResolvedInput
from mivern_forge.resources.learning import (
    BoundResource,
    ContentPin,
    EvaluationProtocol,
    ModelResource,
    TrainingRecipe,
    bind_protocol,
    bind_recipe,
    load_evaluation_protocol,
    load_model_resource,
    load_training_recipe,
    resolve_model,
)

INITIALIZATION = b'{"factor":1,"bias":0}\n'
INPUT_SHA = hashlib.sha256(INITIALIZATION).hexdigest()
SOURCE_SHA = "a" * 64


def model_definition() -> dict[str, JsonValue]:
    return {
        "apiVersion": "mivern.forge.learning/v1",
        "kind": "Model",
        "name": "authored scalar",
        "adapter": "example.fixture.scalar@1",
        "source": {"id": "authored:initialization", "sha256": SOURCE_SHA},
        "capability": "example.scalar_predictor/v1",
        "inputs": {"initialization": {"path": "initialization.json", "sha256": INPUT_SHA}},
        "config": {"label": "é", "precision": 32},
    }


def recipe_definition() -> dict[str, JsonValue]:
    return {
        "apiVersion": "mivern.forge.learning/v1",
        "kind": "TrainingRecipe",
        "name": "authored recipe",
        "adapter": "example.fixture.train@1",
        "dataset_contract": "example.number_rows/v1",
        "model_capability": "example.scalar_predictor/v1",
        "config": {"factor": 2},
    }


def protocol_definition() -> dict[str, JsonValue]:
    return {
        "apiVersion": "mivern.forge.learning/v1",
        "kind": "EvaluationProtocol",
        "name": "authored protocol",
        "adapter": "example.fixture.evaluate@1",
        "benchmark_contract": "example.number_rows/v1",
        "model_capability": "example.scalar_predictor/v1",
        "metrics": [
            {
                "id": "mae",
                "definition": "example.mean_absolute_error/v1",
                "unit": "scalar",
                "direction": "minimize",
                "aggregation": "mean",
            }
        ],
        "required_scopes": ["authored-benchmark"],
        "config": {"target_factor": 2},
    }


def write_definition(path: Path, value: dict[str, JsonValue]) -> Path:
    path.write_text(yaml.safe_dump(value, allow_unicode=True), encoding="utf-8")
    return path


def test_model_snapshot_and_key_exclude_display_and_placement(tmp_path: Path) -> None:
    spec = load_model_resource(write_definition(tmp_path / "model.yaml", model_definition()))
    (tmp_path / "initialization.json").write_bytes(INITIALIZATION)
    bound = resolve_model(spec, tmp_path, max_input_bytes=len(INITIALIZATION))
    expected: dict[str, JsonValue] = {
        "apiVersion": "mivern.forge.learning/v1",
        "kind": "Model",
        "adapter": "example.fixture.scalar@1",
        "source": {"id": "authored:initialization", "sha256": SOURCE_SHA},
        "capability": "example.scalar_predictor/v1",
        "inputs": {"initialization": INPUT_SHA},
        "config": {"label": "é", "precision": 32},
    }
    expected_json = json.dumps(expected, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    assert bound.snapshot() == expected
    assert bound.semantic_json == expected_json
    assert bound.key == "model-" + hashlib.sha256(expected_json.encode()).hexdigest()
    assert isinstance(bound.input("initialization"), ResolvedInput)
    assert bound.input("initialization").payload == INITIALIZATION
    assert isinstance(bound.spec.inputs["initialization"], LocalInput)

    relocated = tmp_path / "relocated"
    relocated.mkdir()
    (relocated / "different.json").write_bytes(INITIALIZATION)
    moved_definition = model_definition()
    moved_definition["name"] = "different display name"
    moved_definition["inputs"] = {"initialization": {"path": "different.json", "sha256": INPUT_SHA}}
    moved = load_model_resource(write_definition(relocated / "other.yaml", moved_definition))
    assert resolve_model(moved, relocated, max_input_bytes=100).key == bound.key
    assert bound.spec.source.sha256 != bound.input("initialization").sha256
    snapshot = bound.snapshot()
    snapshot["config"] = {}
    assert bound.snapshot() == expected
    with pytest.raises(ValueError, match="Missing local input: absent"):
        bound.input("absent")


def test_recipe_and_protocol_bind_independently_without_model_or_dataset(tmp_path: Path) -> None:
    recipe = load_training_recipe(write_definition(tmp_path / "recipe.yaml", recipe_definition()))
    protocol = load_evaluation_protocol(
        write_definition(tmp_path / "protocol.yaml", protocol_definition())
    )
    recipe_bound = bind_recipe(recipe)
    protocol_bound = bind_protocol(protocol)
    assert recipe_bound.key.startswith("recipe-")
    assert protocol_bound.key.startswith("protocol-")
    assert recipe_bound.inputs == protocol_bound.inputs == ()
    assert "name" not in recipe_bound.snapshot()
    assert "name" not in protocol_bound.snapshot()
    assert "model" not in protocol_bound.snapshot()
    assert "recipe" not in protocol_bound.snapshot()
    assert protocol_bound.snapshot()["required_scopes"] == ["authored-benchmark"]
    assert bind_recipe(recipe.model_copy(update={"name": "renamed"})).key == recipe_bound.key
    assert bind_protocol(protocol.model_copy(update={"name": "renamed"})).key == protocol_bound.key

    changed_recipe = recipe.model_copy(update={"config": {"factor": 3}})
    changed_protocol = protocol.model_copy(update={"config": {"target_factor": 3}})
    assert bind_recipe(changed_recipe).key != recipe_bound.key
    assert bind_protocol(changed_protocol).key != protocol_bound.key
    assert bind_protocol(protocol).key == protocol_bound.key


@pytest.mark.parametrize("field", ["source", "capability", "adapter", "config", "inputs"])
def test_model_semantic_changes_change_identity(field: str, tmp_path: Path) -> None:
    (tmp_path / "initialization.json").write_bytes(INITIALIZATION)
    original = ModelResource.model_validate_json(json.dumps(model_definition()))
    definition = model_definition()
    alternatives: dict[str, JsonValue] = {
        "source": {"id": "authored:another-source", "sha256": "b" * 64},
        "capability": "example.scalar_predictor/v2",
        "adapter": "example.fixture.scalar@2",
        "config": {"precision": 64},
        "inputs": {"renamed": {"path": "initialization.json", "sha256": INPUT_SHA}},
    }
    definition[field] = alternatives[field]
    changed = ModelResource.model_validate_json(json.dumps(definition))
    assert (
        resolve_model(original, tmp_path, max_input_bytes=100).key
        != resolve_model(changed, tmp_path, max_input_bytes=100).key
    )


def test_local_bytes_are_verified_and_captured(tmp_path: Path) -> None:
    spec = load_model_resource(write_definition(tmp_path / "model.yaml", model_definition()))
    path = tmp_path / "initialization.json"
    with pytest.raises(FileNotFoundError):
        resolve_model(spec, tmp_path, max_input_bytes=100)
    path.write_bytes(INITIALIZATION)
    with pytest.raises(ValueError, match="Local input exceeds"):
        resolve_model(spec, tmp_path, max_input_bytes=len(INITIALIZATION) - 1)
    bound = resolve_model(spec, tmp_path, max_input_bytes=100)
    path.write_bytes(b"different")
    assert bound.input("initialization").payload == INITIALIZATION
    with pytest.raises(ValueError, match="Local input digest mismatch"):
        resolve_model(spec, tmp_path, max_input_bytes=100)


@pytest.mark.parametrize("limit", [0, -1, True, 1.5])
def test_invalid_bounds_fail_before_opening_files(limit: int, tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="positive integers"):
        load_model_resource(tmp_path / "absent", max_definition_bytes=limit)
    spec = ModelResource.model_validate_json(json.dumps(model_definition()))
    with pytest.raises(ValueError, match="positive integers"):
        resolve_model(spec, tmp_path, max_input_bytes=limit)


def test_definition_byte_bound_and_yaml_safety(tmp_path: Path) -> None:
    path = write_definition(tmp_path / "model.yaml", model_definition())
    size = len(path.read_bytes())
    load_model_resource(path, max_definition_bytes=size)
    with pytest.raises(ValueError, match="Resource definition exceeds"):
        load_model_resource(path, max_definition_bytes=size - 1)
    path.write_text("!!python/object/apply:os.system ['false']", encoding="utf-8")
    with pytest.raises(ValueError, match="Invalid learning resource YAML") as caught:
        load_model_resource(path)
    assert isinstance(caught.value.__cause__, yaml.YAMLError)
    path.write_text("config: &config {}\ncopy: *config\n", encoding="utf-8")
    with pytest.raises(ValueError, match="YAML aliases"):
        load_model_resource(path)


@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
def test_nonfinite_configuration_is_rejected_at_load_and_bind(value: float, tmp_path: Path) -> None:
    definition = recipe_definition()
    definition["config"] = {"nested": [{"value": value}]}
    with pytest.raises(ValueError, match="Out of range float"):
        load_training_recipe(write_definition(tmp_path / "recipe.yaml", definition))
    recipe = TrainingRecipe.model_validate_json(json.dumps(recipe_definition()))
    recipe.config["late_mutation"] = value
    with pytest.raises(ValueError, match="Out of range float"):
        bind_recipe(recipe)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("apiVersion", "mivern.resources/v1"),
        ("kind", "Dataset"),
        ("adapter", "example.fixture.train"),
        ("dataset_contract", "example.number_rows"),
        ("model_capability", "example.scalar_predictor/v0"),
        ("name", 123),
        ("unexpected", True),
    ],
)
def test_resource_versions_fields_and_scalars_are_strict(field: str, value: JsonValue) -> None:
    definition = recipe_definition()
    definition[field] = value
    with pytest.raises(ValidationError):
        TrainingRecipe.model_validate_json(json.dumps(definition))


@pytest.mark.parametrize("sha256", ["main", "A" * 64, "a" * 63, "a" * 64 + "\n"])
def test_source_content_pin_is_exact_without_forcing_git_revision(sha256: str) -> None:
    with pytest.raises(ValidationError):
        ContentPin(id="authored:source", sha256=sha256)
    pin = ContentPin(id="external:model:opaque-version", sha256=SOURCE_SHA)
    assert pin.id == "external:model:opaque-version"


@pytest.mark.parametrize("field", ["metrics", "required_scopes"])
def test_duplicate_metric_ids_and_scopes_are_rejected(field: str) -> None:
    definition = protocol_definition()
    values = definition[field]
    assert isinstance(values, list)
    definition[field] = values + values
    with pytest.raises(ValidationError, match="Duplicate"):
        EvaluationProtocol.model_validate_json(json.dumps(definition))


@pytest.mark.parametrize("field", ["metrics", "required_scopes"])
@pytest.mark.parametrize("count", [0, 65])
def test_protocol_categories_are_bounded(field: str, count: int) -> None:
    definition = protocol_definition()
    if field == "required_scopes":
        definition[field] = [f"scope-{index}" for index in range(count)]
    else:
        definition[field] = [
            {
                "id": f"metric-{index}",
                "definition": "example.metric/v1",
                "unit": "scalar",
                "direction": "maximize",
                "aggregation": "mean",
            }
            for index in range(count)
        ]
    with pytest.raises(ValidationError):
        EvaluationProtocol.model_validate_json(json.dumps(definition))


@pytest.mark.parametrize("count", [0, 65])
def test_model_input_count_is_bounded(count: int) -> None:
    definition = model_definition()
    definition["inputs"] = {
        f"input-{index}": {"path": f"{index}.json", "sha256": INPUT_SHA} for index in range(count)
    }
    with pytest.raises(ValidationError):
        ModelResource.model_validate_json(json.dumps(definition))


def test_records_and_bindings_are_frozen_and_rebinding_revalidates() -> None:
    recipe = TrainingRecipe.model_validate_json(json.dumps(recipe_definition()))
    bound = bind_recipe(recipe)
    cases: tuple[tuple[object, str, type[Exception]], ...] = (
        (recipe, "name", ValidationError),
        (bound, "semantic_json", FrozenInstanceError),
    )
    for record, attribute, error in cases:
        with pytest.raises(error):
            setattr(record, attribute, "changed")
    recipe.config["factor"] = 3
    assert bind_recipe(recipe).key != bound.key
    assert bound.snapshot()["config"] == {"factor": 2}
    assert isinstance(bound, BoundResource)


@pytest.mark.parametrize("path", ["https://example.invalid/model", "file:///tmp/model"])
def test_model_inputs_reuse_local_only_contract(path: str) -> None:
    definition = model_definition()
    definition["inputs"] = {"initialization": {"path": path, "sha256": INPUT_SHA}}
    with pytest.raises(ValidationError, match="filesystem paths"):
        ModelResource.model_validate_json(json.dumps(definition))


def test_bound_resource_owns_spec_and_returns_independent_copies(tmp_path: Path) -> None:
    (tmp_path / "initialization.json").write_bytes(INITIALIZATION)
    original = ModelResource.model_validate_json(json.dumps(model_definition()))
    resolved = resolve_model(original, tmp_path, max_input_bytes=100)
    owned = BoundResource(original, resolved.semantic_json, resolved.inputs)
    key = owned.key
    original.config["precision"] = 16
    original.inputs.clear()
    assert owned.spec.config == {"label": "é", "precision": 32}
    assert set(owned.spec.inputs) == {"initialization"}
    exposed = owned.spec
    exposed.config["precision"] = 8
    exposed.inputs.clear()
    assert owned.spec.config == {"label": "é", "precision": 32}
    assert set(owned.spec.inputs) == {"initialization"}
    assert owned.spec is not owned.spec
    assert owned.snapshot()["config"] == {"label": "é", "precision": 32}
    assert owned.key == key

    recipe = TrainingRecipe.model_validate_json(json.dumps(recipe_definition()))
    recipe.config["nested"] = {"values": [1, 2]}
    bound_recipe = bind_recipe(recipe)
    exposed_config = bound_recipe.spec.config["nested"]
    assert isinstance(exposed_config, dict)
    exposed_values = exposed_config["values"]
    assert isinstance(exposed_values, list)
    exposed_values.append(3)
    assert bound_recipe.spec.config["nested"] == {"values": [1, 2]}


@pytest.mark.parametrize(
    "config",
    [{1: "key"}, {"nested": {1: "key"}}, {"value": (1, 2)}, {"value": date(2026, 10, 27)}],
)
def test_binding_rejects_invalid_python_configuration_before_json_conversion(
    config: object,
) -> None:
    valid = TrainingRecipe.model_validate_json(json.dumps(recipe_definition()))
    invalid = valid.model_copy(update={"config": config})
    with pytest.raises(ValueError):
        bind_recipe(invalid)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("inputs", {1: LocalInput(path="initialization.json", sha256=INPUT_SHA)}),
        (
            "inputs",
            {"initialization": {1: "bad", "path": "initialization.json", "sha256": INPUT_SHA}},
        ),
        ("source", {1: "bad", "id": "authored:source", "sha256": SOURCE_SHA}),
        ("source", ContentPin.model_construct(id=123, sha256=SOURCE_SHA)),
        ("capability", b"example.scalar_predictor/v1"),
    ],
)
def test_model_binding_rejects_invalid_constructed_python_fields(
    field: str, value: object, tmp_path: Path
) -> None:
    (tmp_path / "initialization.json").write_bytes(INITIALIZATION)
    spec = ModelResource.model_validate_json(json.dumps(model_definition()))
    invalid = spec.model_copy(update={field: value})
    with pytest.raises(ValueError):
        resolve_model(invalid, tmp_path, max_input_bytes=100)


@pytest.mark.parametrize("duplicate", ["root", "config", "inputs", "input-pin", "source"])
def test_yaml_duplicate_mapping_keys_are_rejected(duplicate: str, tmp_path: Path) -> None:
    text = yaml.safe_dump(model_definition(), allow_unicode=True)
    additions = {
        "root": "name: another display name\n",
        "config": "  precision: 64\n",
        "inputs": "  initialization: {path: other.json, sha256: '" + INPUT_SHA + "'}\n",
        "input-pin": "    sha256: '" + "b" * 64 + "'\n",
        "source": "  sha256: '" + "b" * 64 + "'\n",
    }
    if duplicate == "root":
        text += additions[duplicate]
    elif duplicate == "config":
        text = text.replace("  precision: 32\n", "  precision: 32\n" + additions[duplicate])
    elif duplicate == "inputs":
        text = text.replace("inputs:\n", "inputs:\n" + additions[duplicate])
    elif duplicate == "input-pin":
        text = text.replace(
            "    path: initialization.json\n",
            additions[duplicate] + "    path: initialization.json\n",
        )
    else:
        text = text.replace("source:\n", "source:\n" + additions[duplicate])
    path = tmp_path / "duplicate.yaml"
    path.write_text(text, encoding="utf-8")
    with pytest.raises(ValueError, match="Duplicate YAML mapping key"):
        load_model_resource(path)


@pytest.mark.parametrize("key", ["1", "true", "[one, two]", "<<"])
def test_yaml_mapping_keys_must_be_json_strings(key: str, tmp_path: Path) -> None:
    text = yaml.safe_dump(recipe_definition())
    text = text.replace("  factor: 2", f"  {key}: 2")
    path = tmp_path / "bad-key.yaml"
    path.write_text(text, encoding="utf-8")
    with pytest.raises(ValueError, match="mapping keys must be strings"):
        load_training_recipe(path)
