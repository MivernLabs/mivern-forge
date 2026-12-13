"""Dataset contracts pinned before extraction, independent of Harmonics adapters."""

from __future__ import annotations

from dataclasses import FrozenInstanceError
from pathlib import Path
from types import ModuleType

import pytest
import yaml
from pydantic import BaseModel, ValidationError

from mivern_forge import resources
from mivern_forge.pipeline.artifacts import canonical_bytes
from mivern_forge.resources import dataset

FIXTURES = Path(__file__).resolve().parent / "fixtures/forge/resources"
RESOURCE = FIXTURES / "dataset.yaml"
PUBLIC_API = (
    "DatasetResource",
    "LocalInput",
    "PinnedSource",
    "ResolvedInput",
    "ResolvedLocalDataset",
    "canonical_json",
    "load_dataset_resource",
    "resolve_local_inputs",
)


class Baseline(BaseModel):
    captured_from: str
    semantic_snapshot: dict[str, object]
    semantic_json: str
    key: str
    model_json: str
    input_names: list[str]
    input_sizes: dict[str, int]
    relocated_model_json: str
    relocated_semantic_json: str
    nonfinite_json: str


@pytest.fixture
def baseline() -> Baseline:
    return Baseline.model_validate_json((FIXTURES / "baseline.json").read_bytes())


@pytest.fixture
def api() -> ModuleType:
    return dataset


def test_package_exports_are_the_canonical_objects() -> None:
    assert set(resources.__all__) == set(PUBLIC_API)
    for name in PUBLIC_API:
        implementation = getattr(dataset, name)
        assert getattr(resources, name) is implementation
        assert implementation.__module__ == "mivern_forge.resources.dataset"


def test_authored_pre_move_identity_and_serialization(api: ModuleType, baseline: Baseline) -> None:
    spec = api.load_dataset_resource(RESOURCE)
    resolved = api.resolve_local_inputs(spec, FIXTURES, max_input_bytes=10)

    assert spec.semantic_snapshot() == baseline.semantic_snapshot
    assert spec.model_dump_json(by_alias=True) == baseline.model_json
    assert api.DatasetResource.model_validate_json(baseline.model_json) == spec
    assert resolved.semantic_json == baseline.semantic_json
    assert resolved.key == baseline.key
    assert resolved.snapshot() == baseline.semantic_snapshot
    assert [item.name for item in resolved.inputs] == baseline.input_names
    assert {item.name: len(item.payload) for item in resolved.inputs} == baseline.input_sizes
    # Both inputs fit individually; their combined size exceeds the limit of ten.
    assert sum(baseline.input_sizes.values()) == 19
    for item in resolved.inputs:
        assert item.path == (FIXTURES / f"{item.name}.txt").resolve()
        assert item.payload == (FIXTURES / f"{item.name}.txt").read_bytes()
        assert resolved.input(item.name) is item
    with pytest.raises(ValueError, match="Missing local input: absent"):
        resolved.input("absent")

    snapshot = resolved.snapshot()
    snapshot["config"] = {}
    assert resolved.snapshot() == baseline.semantic_snapshot
    assert resolved.key == baseline.key


def test_authored_relocation_preserves_semantics(
    api: ModuleType, baseline: Baseline, tmp_path: Path
) -> None:
    spec = api.DatasetResource.model_validate_json(baseline.relocated_model_json)
    for name, item in spec.inputs.items():
        target = tmp_path / item.path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes((FIXTURES / f"{name}.txt").read_bytes())
    resolved = api.resolve_local_inputs(spec, tmp_path, max_input_bytes=10)

    assert spec.name == "Moved 雪 label"
    assert resolved.semantic_json == baseline.relocated_semantic_json == baseline.semantic_json
    assert resolved.key == baseline.key
    assert [item.name for item in resolved.inputs] == baseline.input_names
    assert all(item.path.is_relative_to(tmp_path) for item in resolved.inputs)


def test_dataset_encoding_retains_nonfinite_values_separately_from_artifacts(
    api: ModuleType, baseline: Baseline
) -> None:
    value = {"word": "雪", "nan": float("nan"), "inf": float("inf"), "negative_inf": -float("inf")}
    assert api.canonical_json(value) == baseline.nonfinite_json
    with pytest.raises(ValueError, match="Out of range float values"):
        canonical_bytes(value)


@pytest.mark.parametrize("field", ["adapter", "subset", "config", "input_name"])
def test_semantic_changes_do_change_the_fixed_key(field: str, baseline: Baseline) -> None:
    spec = dataset.load_dataset_resource(RESOURCE)
    if field == "adapter":
        changed = spec.model_copy(update={"adapter": "example.authored@2"})
    elif field == "subset":
        changed = spec.model_copy(update={"source": spec.source.model_copy(update={"subset": "β"})})
    elif field == "config":
        changed = spec.model_copy(update={"config": {"limit": 3}})
    else:
        changed = spec.model_copy(
            update={"inputs": {"renamed": spec.inputs["rows"], "notes": spec.inputs["notes"]}}
        )
    resolved = dataset.resolve_local_inputs(changed, FIXTURES, max_input_bytes=10)
    assert resolved.key != baseline.key


def test_resource_and_resolved_records_remain_frozen(api: ModuleType) -> None:
    spec = api.load_dataset_resource(RESOURCE)
    resolved = api.resolve_local_inputs(spec, FIXTURES, max_input_bytes=10)
    for record, field, value in (
        (spec, "name", "changed"),
        (spec.source, "revision", "a" * 40),
        (spec.inputs["rows"], "path", "changed.txt"),
    ):
        with pytest.raises(ValidationError, match="frozen_instance"):
            setattr(record, field, value)
    for record, field, resolved_value in (
        (resolved, "semantic_json", "{}"),
        (resolved.input("rows"), "payload", b"changed"),
    ):
        with pytest.raises(FrozenInstanceError):
            setattr(record, field, resolved_value)


def test_verified_payload_survives_tampering_but_reresolution_rejects_it(
    api: ModuleType, baseline: Baseline, tmp_path: Path
) -> None:
    spec = api.DatasetResource.model_validate_json(baseline.relocated_model_json)
    for name, item in spec.inputs.items():
        target = tmp_path / item.path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes((FIXTURES / f"{name}.txt").read_bytes())
    resolved = api.resolve_local_inputs(spec, tmp_path, max_input_bytes=10)
    resolved.input("rows").path.write_bytes(b"tampered\n")

    assert resolved.input("rows").payload == "alpha β\n".encode()
    assert resolved.key == baseline.key
    with pytest.raises(ValueError, match="Local input digest mismatch: rows"):
        api.resolve_local_inputs(spec, tmp_path, max_input_bytes=10)


def test_size_limit_is_enforced_before_digest_check(api: ModuleType) -> None:
    spec = api.load_dataset_resource(RESOURCE)
    inputs = dict(spec.inputs)
    inputs["notes"] = inputs["notes"].model_copy(update={"sha256": "0" * 64})
    spec = spec.model_copy(update={"inputs": inputs})
    with pytest.raises(ValueError, match="Local input exceeds 9 bytes: notes"):
        api.resolve_local_inputs(spec, FIXTURES, max_input_bytes=9)


@pytest.mark.parametrize("placement", ["relative", "absolute", "home", "symlink"])
def test_filesystem_resolution_preserves_supported_placements(
    placement: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, baseline: Baseline
) -> None:
    spec = dataset.load_dataset_resource(RESOURCE)
    resource_dir = tmp_path / "resource"
    resource_dir.mkdir()
    inputs_dir = tmp_path / "inputs"
    inputs_dir.mkdir()
    monkeypatch.setenv("HOME", str(tmp_path))
    if placement == "symlink":
        (resource_dir / "linked").symlink_to(inputs_dir, target_is_directory=True)
    inputs: dict[str, dataset.LocalInput] = {}
    for name, item in spec.inputs.items():
        target = inputs_dir / f"{name}.txt"
        target.write_bytes((FIXTURES / f"{name}.txt").read_bytes())
        paths = {
            "relative": f"../inputs/{name}.txt",
            "absolute": str(target),
            "home": f"~/inputs/{name}.txt",
            "symlink": f"linked/{name}.txt",
        }
        inputs[name] = dataset.LocalInput(path=paths[placement], sha256=item.sha256)
    resolved = dataset.resolve_local_inputs(
        spec.model_copy(update={"inputs": inputs}), resource_dir, max_input_bytes=10
    )
    assert resolved.key == baseline.key
    assert all(item.path == inputs_dir / f"{item.name}.txt" for item in resolved.inputs)


@pytest.mark.parametrize("revision", ["A" * 40, "0" * 39, "0" * 41, "a" * 40 + "\n", 1234])
def test_standalone_source_requires_an_exact_lowercase_revision(revision: object) -> None:
    with pytest.raises(ValidationError, match="revision"):
        dataset.PinnedSource.model_validate({"id": "authored", "revision": revision})


def test_standalone_source_forbids_unknown_fields() -> None:
    with pytest.raises(ValidationError, match="extra_forbidden"):
        dataset.PinnedSource.model_validate(
            {"id": "authored", "revision": "a" * 40, "branch": "main"}
        )


@pytest.mark.parametrize(
    "path", ["file:///tmp/rows.txt", "s3://authored/rows", "ftp://invalid/rows"]
)
def test_non_http_schemes_are_not_local_inputs(path: str) -> None:
    with pytest.raises(ValidationError, match="filesystem paths"):
        dataset.LocalInput(path=path, sha256="0" * 64)


def test_loading_does_not_access_inputs(
    api: ModuleType, baseline: Baseline, tmp_path: Path
) -> None:
    resource = tmp_path / "dataset.yaml"
    resource.write_bytes(RESOURCE.read_bytes())
    spec = api.load_dataset_resource(resource)
    assert spec.model_dump_json(by_alias=True) == baseline.model_json
    with pytest.raises(FileNotFoundError):
        api.resolve_local_inputs(spec, tmp_path, max_input_bytes=10)


def test_malformed_yaml_keeps_its_cause(api: ModuleType, tmp_path: Path) -> None:
    resource = tmp_path / "invalid.yaml"
    resource.write_text("inputs: [", encoding="utf-8")
    with pytest.raises(ValueError, match="Invalid dataset resource YAML") as caught:
        api.load_dataset_resource(resource)
    assert isinstance(caught.value.__cause__, yaml.YAMLError)
