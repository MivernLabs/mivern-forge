from __future__ import annotations

import textwrap
from pathlib import Path

import pytest
import yaml

from mivern_forge.adapters.training.request import TrainingRequest
from mivern_forge.config import load_pipeline, load_pipeline_document
from mivern_forge.pipeline.artifacts import ArtifactRef
from mivern_forge.pipeline.authoring import Pipeline, Step
from mivern_forge.pipeline.bindings import DatasetBinding, DatasetMetadata, Preparation, Resolve


def _code(tmp_path: Path) -> None:
    (tmp_path / "helper.py").write_text('POSITIVE = "answer"\n', encoding="utf-8")
    (tmp_path / "operations.py").write_text(
        textwrap.dedent(
            """\
            from pathlib import Path
            from pydantic import JsonValue
            from mivern_forge.adapters.base import TrainingAdapter, ModelExport
            from mivern_forge.adapters.training.request import TrainingRequest
            from mivern_forge.datasets.contracts import DatasetDescription
            from mivern_forge.datasets.table import DatasetInput
            from helper import POSITIVE

            def source() -> dict[str, str]:
                return {"question": "query", "answer": "positive"}

            def consume(dataset: DatasetInput) -> int:
                return sum(batch.num_rows for batch in dataset.scan())

            def preserve(value: dict[str, JsonValue]) -> dict[str, JsonValue]:
                return value

            def prepare(dataset: DatasetInput, pool: object, language: str = "en") -> DatasetInput:
                return dataset

            def choose(info: DatasetDescription, policy: str) -> dict[str, str]:
                return {"query": "question", "positive": POSITIVE}

            class Trainer(TrainingAdapter):
                @property
                def model_capability(self) -> str:
                    return "test"

                def configuration(self) -> dict[str, JsonValue]:
                    return {}

                def train(self, request: TrainingRequest) -> ModelExport:
                    raise AssertionError("loading must never execute training")
            """
        ),
        encoding="utf-8",
    )


def _write(tmp_path: Path, steps: dict[str, object], **updates: object) -> Path:
    _code(tmp_path)
    document: dict[str, object] = {
        "apiVersion": "mivern.forge/v1",
        "kind": "Pipeline",
        "name": "dataset-binding",
        "steps": steps,
    }
    document.update(updates)
    path = tmp_path / "pipeline.yaml"
    path.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")
    return path


def _steps(pipeline: Pipeline) -> dict[str, Step]:
    return {step.name: step for step in pipeline.steps}


def _source() -> dict[str, object]:
    return {
        "operation": {"python": "./operations.py:source"},
        "code_dependencies": ["helper.py"],
    }


def test_nested_metadata_collects_preparation_helper_dependencies(tmp_path: Path) -> None:
    nested = {
        "from": "step://source/result",
        "fields": {
            "resolve": {
                "python": "./operations.py:choose",
                "inputs": {"policy": "explicit"},
                "code_dependencies": ["helper.py"],
            }
        },
    }
    path = _write(
        tmp_path,
        {
            "source": {"operation": {"python": "./operations.py:source"}},
            "consume": {
                "operation": {"python": "./operations.py:consume"},
                "inputs": {
                    "dataset": {
                        "from": "step://source/result",
                        "prepare": [
                            {
                                "operation": {"python": "./operations.py:prepare"},
                                "inputs": {"pool": {"metadata_of": nested}},
                            }
                        ],
                    }
                },
            },
        },
    )

    def mapping() -> object:
        outer = _steps(load_pipeline(path))["consume"].inputs["dataset"]
        assert isinstance(outer, DatasetBinding)
        metadata = outer.prepare[0].inputs["pool"]
        assert isinstance(metadata, DatasetMetadata)
        assert isinstance(metadata.source, DatasetBinding)
        assert isinstance(metadata.source.fields, Resolve)
        return metadata.source.fields.operation(None, "explicit")

    assert mapping() == {"query": "question", "positive": "answer"}
    (tmp_path / "helper.py").write_text('POSITIVE = "changed"\n', encoding="utf-8")
    assert mapping() == {"query": "question", "positive": "changed"}


def _consumer(dataset: object) -> dict[str, object]:
    return {
        "operation": {"python": "./operations.py:consume"},
        "inputs": {"dataset": dataset},
        "code_dependencies": ["helper.py"],
    }


def test_binding_forward_references_and_strict_requirements(tmp_path: Path) -> None:
    path = _write(
        tmp_path,
        {
            "consume": _consumer(
                {
                    "from": "step://source/result",
                    "fields": {"query": "question", "positive": "answer"},
                    "requirement": {
                        "roles": {"query": {"kind": "text"}, "positive": {"kind": "text"}},
                        "required_splits": ["train"],
                    },
                }
            ),
            "source": _source(),
        },
    )
    pipeline = load_pipeline(path)
    steps = _steps(pipeline)
    binding = steps["consume"].inputs["dataset"]
    assert isinstance(binding, DatasetBinding)
    assert binding.source == steps["source"].output
    assert binding.fields == {"query": "question", "positive": "answer"}
    assert binding.requirement is not None
    assert binding.requirement.required_splits == ("train",)
    assert not (tmp_path / ".forge").exists()


def test_preparation_and_runtime_resolver_preserve_references_and_policy(tmp_path: Path) -> None:
    path = _write(
        tmp_path,
        {
            "consume": _consumer(
                {
                    "from": "step://source/result",
                    "prepare": [
                        {
                            "operation": {"python": "./operations.py:prepare"},
                            "inputs": {"pool": "step://pool/result", "language": "fr"},
                            "input_name": "dataset",
                            "cache": "reuse",
                            "replay_safe": True,
                            "code_dependencies": ["helper.py"],
                            "packages": ["pydantic"],
                        }
                    ],
                    "fields": {
                        "resolve": {
                            "python": "./operations.py:choose",
                            "inputs": {"policy": "step://policy/result"},
                            "input_name": "info",
                            "cache": "reuse",
                            "replay_safe": True,
                            "code_dependencies": ["helper.py"],
                        }
                    },
                }
            ),
            "source": _source(),
            "pool": _source(),
            "policy": _source(),
        },
    )
    steps = _steps(load_pipeline(path))
    binding = steps["consume"].inputs["dataset"]
    assert isinstance(binding, DatasetBinding)
    preparation = binding.prepare[0]
    assert isinstance(preparation, Preparation)
    assert preparation.inputs == {"pool": steps["pool"].output, "language": "fr"}
    assert preparation.cache == "reuse" and preparation.replay_safe
    assert preparation.packages == ("pydantic",)
    assert preparation.code_dependencies == (tmp_path / "helper.py",)
    resolver = binding.fields
    assert isinstance(resolver, Resolve)
    assert resolver.inputs == {"policy": steps["policy"].output}
    assert resolver.code_dependencies == (tmp_path / "helper.py",)
    assert resolver.cache == "reuse" and resolver.replay_safe


def test_runtime_mapping_artifact_and_metadata_tags(tmp_path: Path) -> None:
    path = _write(
        tmp_path,
        {
            "source": _source(),
            "mapping": _source(),
            "consume": _consumer(
                {"from": "step://source/result", "fields": "step://mapping/result"}
            ),
            "describe": {
                **_source(),
                "inputs": {"info": {"metadata_of": "step://source/result"}},
            },
        },
    )
    steps = _steps(load_pipeline(path))
    binding = steps["consume"].inputs["dataset"]
    assert isinstance(binding, DatasetBinding)
    assert binding.fields == steps["mapping"].output
    metadata = steps["describe"].inputs["info"]
    assert isinstance(metadata, DatasetMetadata)
    assert metadata.source == steps["source"].output


def test_training_request_is_contextual_and_source_only_binding_is_supported(
    tmp_path: Path,
) -> None:
    path = _write(
        tmp_path,
        {
            "source": _source(),
            "train": {
                "operation": "trainer.train",
                "inputs": {
                    "request": {
                        "dataset": {"from": "step://source/result"},
                        "recipe": {"objective": "mnrl", "batch_size": 2},
                    }
                },
            },
            "ordinary": {
                **_source(),
                "inputs": {"request": {"dataset": {"from": "literal-name"}, "recipe": {}}},
            },
        },
        adapters={"trainer": {"python": "./operations.py:Trainer"}},
    )
    steps = _steps(load_pipeline(path))
    request = steps["train"].inputs["request"]
    assert isinstance(request, TrainingRequest)
    assert isinstance(request.dataset, DatasetBinding)
    assert request.dataset.source == steps["source"].output
    assert request.recipe == {"objective": "mnrl", "batch_size": 2}
    assert steps["ordinary"].inputs["request"] == {
        "dataset": {"from": "literal-name"},
        "recipe": {},
    }


def test_plain_json_is_not_recursively_interpreted(tmp_path: Path) -> None:
    literal = {
        "from": "somewhere",
        "nested": {"metadata_of": "step://missing/result"},
        "request": {"dataset": {"from": "not-a-binding"}},
    }
    path = _write(tmp_path, {"source": {**_source(), "inputs": {"value": literal}}})
    assert _steps(load_pipeline(path))["source"].inputs["value"] == literal


def test_external_dataset_artifact_is_typed(tmp_path: Path) -> None:
    ref = ArtifactRef(
        artifact_id="a" * 64,
        manifest_sha256="a" * 64,
        kind="dataset",
        contract="demo.dataset/v1",
        path="attempts/fixture/dataset",
    )
    path = _write(tmp_path, {"consume": _consumer({"from": ref.model_dump(), "fields": {}})})
    binding = _steps(load_pipeline(path))["consume"].inputs["dataset"]
    assert isinstance(binding, DatasetBinding)
    assert binding.source == ref


@pytest.mark.parametrize(
    "binding",
    [
        {"from": "step://source/result", "fields": {}, "extra": True},
        {"from": "step://source/result", "fields": "query"},
        {"from": "step://source/result", "fields": {"query": 3}},
        {
            "from": "step://source/result",
            "prepare": [{"operation": {"python": "./operations.py:prepare"}, "unknown": True}],
        },
        {
            "from": "step://source/result",
            "fields": {"resolve": {"python": "./operations.py:choose", "unknown": True}},
        },
        {
            "from": "step://source/result",
            "fields": {
                "resolve": {"python": "./operations.py:choose", "operation": "trainer.train"}
            },
        },
        {
            "from": "step://source/result",
            "requirement": {"roles": {"query": {"kind": "text", "unknown": True}}},
        },
        {
            "from": "step://source/result",
            "requirement": {"roles": {"query": {"kind": "text"}}, "disjoint_groups": "yes"},
        },
    ],
)
def test_nested_unknown_fields_and_invalid_types_rejected(tmp_path: Path, binding: object) -> None:
    path = _write(tmp_path, {"source": _source(), "consume": _consumer(binding)})
    with pytest.raises(ValueError):
        load_pipeline(path)


@pytest.mark.parametrize(
    "binding",
    [
        {"from": "step://missing/result", "fields": {}},
        {"from": "step://source/missing", "fields": {}},
        {"from": "step://source/result", "fields": "step://missing/result"},
        {
            "from": "step://source/result",
            "prepare": [
                {
                    "operation": {"python": "./operations.py:prepare"},
                    "inputs": {"pool": "step://missing/result"},
                }
            ],
        },
        {
            "from": "step://source/result",
            "fields": {
                "resolve": {
                    "python": "./operations.py:choose",
                    "inputs": {"policy": "step://missing/result"},
                }
            },
        },
    ],
)
def test_nested_unknown_step_references_rejected(tmp_path: Path, binding: object) -> None:
    path = _write(tmp_path, {"source": _source(), "consume": _consumer(binding)})
    with pytest.raises(ValueError, match="Unknown"):
        load_pipeline(path)


def test_duplicate_mapping_keys_still_rejected(tmp_path: Path) -> None:
    path = tmp_path / "pipeline.yaml"
    path.write_text(
        "apiVersion: mivern.forge/v1\nkind: Pipeline\nname: x\nsteps:\n"
        "  source:\n    operation: missing\n    inputs:\n      dataset:\n"
        "        from: source\n        fields:\n          query: a\n          query: b\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="Duplicate YAML"):
        load_pipeline(path)


def test_nested_helper_sources_are_fresh_and_pinned(tmp_path: Path) -> None:
    path = _write(
        tmp_path,
        {
            "source": _source(),
            "consume": _consumer(
                {
                    "from": "step://source/result",
                    "fields": {
                        "resolve": {
                            "python": "./operations.py:choose",
                            "inputs": {"policy": "explicit"},
                            "code_dependencies": ["helper.py"],
                        }
                    },
                }
            ),
        },
    )
    first = _steps(load_pipeline(path))["consume"].inputs["dataset"]
    assert isinstance(first, DatasetBinding) and isinstance(first.fields, Resolve)
    first_mapping = first.fields.operation(None, "explicit")
    assert isinstance(first_mapping, dict) and first_mapping["positive"] == "answer"
    (tmp_path / "helper.py").write_text('POSITIVE = "changed"\n', encoding="utf-8")
    second = _steps(load_pipeline(path))["consume"].inputs["dataset"]
    assert isinstance(second, DatasetBinding) and isinstance(second.fields, Resolve)
    second_mapping = second.fields.operation(None, "explicit")
    assert isinstance(second_mapping, dict) and second_mapping["positive"] == "changed"


def test_python_and_yaml_bindings_compile_and_execute_equivalently(tmp_path: Path) -> None:
    from mivern_forge.datasets.contracts import DatasetRequirement, RoleRequirement

    (tmp_path / "rows.csv").write_text(
        "question,answer,ignored\nq1,a1,x\nq2,a2,y\n", encoding="utf-8"
    )
    path = _write(
        tmp_path,
        {
            "count": _consumer(
                {
                    "from": "step://read/result",
                    "fields": {
                        "resolve": {
                            "python": "./operations.py:choose",
                            "inputs": {"policy": "explicit"},
                            "code_dependencies": ["helper.py"],
                        }
                    },
                    "requirement": {
                        "roles": {"query": {"kind": "text"}, "positive": {"kind": "text"}}
                    },
                }
            ),
            "read": {"operation": "tables.read_csv", "inputs": {"path": "rows.csv"}},
        },
        adapters={"tables": {"type": "pandas"}},
    )
    yaml_pipeline = load_pipeline(path)
    loaded = _steps(yaml_pipeline)
    yaml_binding = loaded["count"].inputs["dataset"]
    assert isinstance(yaml_binding, DatasetBinding) and isinstance(yaml_binding.fields, Resolve)
    read = Step("read", loaded["read"].operation, inputs={"path": "rows.csv"})
    count = Step(
        "count",
        loaded["count"].operation,
        inputs={
            "dataset": DatasetBinding(
                read.output,
                fields=Resolve(
                    yaml_binding.fields.operation,
                    inputs={"policy": "explicit"},
                    code_dependencies=(tmp_path / "helper.py",),
                ),
                requirement=DatasetRequirement(
                    roles={
                        "query": RoleRequirement(kind="text"),
                        "positive": RoleRequirement(kind="text"),
                    }
                ),
            )
        },
        code_dependencies=(tmp_path / "helper.py",),
    )
    python_pipeline = Pipeline("dataset-binding", [count, read], base_dir=tmp_path)
    yaml_plan = yaml_pipeline.plan(tmp_path / "yaml-state")
    python_plan = python_pipeline.plan(tmp_path / "python-state")
    assert yaml_plan.key == python_plan.key
    assert [step.name for step in yaml_plan.steps] == [step.name for step in python_plan.steps]
    assert yaml_pipeline.run(tmp_path / "yaml-state")["count"].value == 2
    assert python_pipeline.run(tmp_path / "python-state")["count"].value == 2


def test_request_shaped_plain_json_does_not_activate_dataset_schema(tmp_path: Path) -> None:
    literal = {"dataset": {"from": "literal", "prepare": "ordinary-data"}, "recipe": {}}
    path = _write(tmp_path, {"source": {**_source(), "inputs": {"request": literal}}})
    assert _steps(load_pipeline(path))["source"].inputs["request"] == literal


def test_in_memory_document_matches_file_without_retaining_yaml_dependency(tmp_path: Path) -> None:
    path = _write(tmp_path, {"source": _source()})
    raw: object = yaml.safe_load(path.read_text(encoding="utf-8"))
    file_pipeline = load_pipeline(path)
    path.unlink()
    memory_pipeline = load_pipeline_document(raw, base_dir=tmp_path)
    assert (
        file_pipeline.plan(tmp_path / "file").key == memory_pipeline.plan(tmp_path / "memory").key
    )
    assert memory_pipeline.document is not None
    assert memory_pipeline.document["executor"] == {"type": "local", "concurrency": 1}
    assert memory_pipeline.run(tmp_path / "memory")["source"].value == {
        "question": "query",
        "answer": "positive",
    }


def test_in_memory_document_preserves_normalized_inputs_and_sees_edits(tmp_path: Path) -> None:
    path = _write(
        tmp_path,
        {"source": {**_source(), "cache": "reuse", "replay_safe": True}},
        executor={"type": "local", "concurrency": 2},
    )
    raw: object = yaml.safe_load(path.read_text(encoding="utf-8"))
    pipeline = load_pipeline_document(raw, base_dir=str(tmp_path))
    assert pipeline.document is not None
    assert pipeline.document["executor"] == {"type": "local", "concurrency": 2}
    assert _steps(pipeline)["source"].replay_safe
    replay = load_pipeline_document(pipeline.document, base_dir=tmp_path)
    assert pipeline.plan(tmp_path / "first").key == replay.plan(tmp_path / "second").key
    (tmp_path / "helper.py").write_text('POSITIVE = "changed"\n', encoding="utf-8")
    (step,) = pipeline.plan(tmp_path / "after-edit").steps
    assert step.no_reuse == "code_uncertain"
    assert (
        "helper.py changed after Python started. Restart Python to enable reuse." in step.problems
    )


def test_in_memory_document_retains_strict_unknown_field_validation(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        load_pipeline_document(
            {
                "apiVersion": "mivern.forge/v1",
                "kind": "Pipeline",
                "name": "x",
                "steps": {},
                "unknown": True,
            },
            base_dir=tmp_path,
        )
