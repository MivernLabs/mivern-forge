"""Offline planning for individual compute steps on Modal."""

import re
from pathlib import Path
from typing import Any

import pytest
from forge_number_fixture import FIXTURES, fixture_registry, unexpected_execution
from pydantic import JsonValue, ValidationError

from mivern_forge import Compute, ModelExport, Pipeline, Step
from mivern_forge.adapters.base import TrainingAdapter
from mivern_forge.adapters.training.request import TrainingRequest
from mivern_forge.compute.inventory import Inventory, parse_nvidia_smi
from mivern_forge.compute.modal_limits import FINISH_MARGIN_SECONDS, check_modal_request, modal_gpu
from mivern_forge.compute.profile import ModalPlacement, ModalProfile, load_profile
from mivern_forge.compute.records import ComputeRequest, StepSource
from mivern_forge.config import load_pipeline
from mivern_forge.datasets.table import TableExport
from mivern_forge.pipeline import planning
from mivern_forge.pipeline.artifacts import digest
from mivern_forge.pipeline.identity_environment import SourceInventory
from mivern_forge.pipeline.planning import (
    CompiledPlan,
    ComputeSource,
    PipelineSpec,
    compile_pipeline_spec,
)

_IMAGE = "registry.example/worker@sha256:" + "a" * 64
_OTHER_IMAGE = "registry.example/worker@sha256:" + "b" * 64
_REGISTERED = StepSource(
    document={},
    code_dependencies=(),
    arguments={},
    dataset_checks={},
    input_lists={},
    training=False,
)


def score() -> int:
    return 1


def table() -> TableExport:
    raise AssertionError("This test only plans")


def test_profile_loads_strict_frozen_settings(tmp_path: Path) -> None:
    path = tmp_path / "modal.yaml"
    path.write_text(
        f"provider: modal\nvolume: train-files\nenvironment: main\nimage: {_IMAGE}\n"
        "registry_secret: registry-login\nplacement: {region: us-east}\n"
        "preemptible: false\nmax_queue_time: 20m\n"
    )
    profile = load_profile(path)
    assert isinstance(profile, ModalProfile)
    assert profile.max_queue_time == 1200
    assert profile.registry_secret == "registry-login"
    assert profile.placement == ModalPlacement(region="us-east")
    assert not profile.preemptible
    with pytest.raises(ValidationError, match="frozen"):
        profile.volume = "other"

    path.write_text(
        "provider: other\nimage: registry.example/image:latest\n"
        "placement: {region: us, instance: small}\ntimeout: 1h\n"
    )
    with pytest.raises(ValueError) as raised:
        load_profile(path)
    message = str(raised.value)
    assert str(path) in message
    for field in ("provider", "volume", "image", "placement.instance", "timeout"):
        assert f"{field}:" in message
    assert "64 lowercase hex digits" in message

    path.write_text(f"provider: modal\nvolume: train-files\nregistry_secret: ap-{'a' * 22}\n")
    with pytest.raises(ValueError, match="registry_secret: .*conflict with an App ID"):
        load_profile(path)

    path.write_text("provider: modal\nvolume: train-files\nsecrets: [wandb, huggingface]\n")
    profile = load_profile(path)
    assert isinstance(profile, ModalProfile) and profile.secrets == ("wandb", "huggingface")
    advice = "secrets: Write a list of Modal Secret names, each once"
    for written, message in {
        "wandb": advice,
        "": advice,
        "{wandb: 1}": advice,
        "[wandb, wandb]": advice,
        "[1]": "secrets.0: ",
        "[my secret]": "secrets.0: Write the Modal name",
        f"[ap-{'a' * 22}]": "secrets.0: Write a Modal object name that does not conflict",
    }.items():
        path.write_text(f"provider: modal\nvolume: train-files\nsecrets: {written}\n")
        with pytest.raises(ValueError, match=re.escape(message)):
            load_profile(path)

    for name in ("en-main", ".main"):
        path.write_text(f"provider: modal\nvolume: train-files\nenvironment: {name}\n")
        with pytest.raises(ValueError, match="environment: Write"):
            load_profile(path)

    path.write_text("provider: modal\nvolume: one\nvolume: two\n")
    with pytest.raises(ValueError, match="modal.yaml.*Duplicate YAML mapping key: 'volume'"):
        load_profile(path)


@pytest.mark.parametrize(
    ("name", "count", "expected"),
    [
        ("h100", 8, "H100!:8"),
        ("a100-40gb", 1, "A100-40GB"),
        ("b300", 8, "B300:8"),
        ("rtx-pro-6000", 1, "RTX-PRO-6000"),
        (None, 0, None),
    ],
)
def test_modal_resolves_exact_gpu(name: str | None, count: int, expected: str | None) -> None:
    profile = ModalProfile(provider="modal", volume="files", image=_IMAGE)
    check = check_modal_request(
        ComputeRequest(device_type=name, gpus_per_node=count, max_duration=3600), profile
    )
    assert check.request is not None and check.device is not None
    assert check.device.device_type == (name or "cpu")
    assert check.device.world_size == (count or 1)
    assert modal_gpu(check.request) == expected


@pytest.mark.parametrize(
    ("card", "device"),
    [
        ("NVIDIA H100 80GB HBM3", "h100"),
        ("NVIDIA B200", "b200"),
        ("NVIDIA B300 SXM6 AC", "b300"),
        ("NVIDIA RTX PRO 6000 Blackwell Server Edition", "rtx-pro-6000"),
        ("NVIDIA RTX 6000 Ada Generation", None),
    ],
)
def test_worker_recognizes_the_card_that_the_plan_names(card: str, device: str | None) -> None:
    (gpu,) = parse_nvidia_smi(f"0, GPU-1, {card}\n")
    assert gpu.device_type == device
    if device is not None:
        request = ComputeRequest(
            device_type=device, gpus_per_node=1, precision="bf16", max_duration=3600
        )
        profile = ModalProfile(provider="modal", volume="files", image=_IMAGE)
        assert check_modal_request(request, profile).supported


def test_modal_rejections_name_each_field() -> None:
    request = ComputeRequest(
        nodes=33,
        gpus_per_node=5,
        device_type="a10",
        precision="fp64",
        local_disk=3073,
        max_duration=86400,
    )
    profile = ModalProfile(
        provider="modal",
        volume="files",
        preemptible=False,
        max_queue_time=6 * 86400,
        placement=ModalPlacement(provider="aws", instance_type="p4d", region="us-east-1"),
    )
    check = check_modal_request(request, profile)
    fields = dict(check.reasons)
    assert len(fields) == len(check.reasons)
    assert set(fields) == {
        "nodes",
        "gpus_per_node",
        "precision",
        "local_disk",
        "image",
        "max_duration",
        "profile.max_queue_time",
        "profile.preemptible",
        "profile.placement.region",
        "profile.placement.provider",
        "profile.placement.instance_type",
    }
    assert "us-east, " in fields["profile.placement.region"]
    assert "4 GPUs" in fields["gpus_per_node"]
    assert check.request is None and check.device is None


@pytest.mark.parametrize(
    ("nodes", "device_type", "gpus", "problem"),
    [
        (2, "a10", 4, None),
        (32, "h100", 8, None),
        (33, "h100", 8, ("nodes", "Write at most 32 nodes for Modal")),
        (2, None, 0, ("nodes", "Set gpus or remove nodes")),
        (2, "h100", 4, ("gpus_per_node", "Write 8, because")),
        (2, "a10", 1, ("gpus_per_node", "Write 4, because")),
        (2, "a10", 8, ("gpus_per_node", "at most 4 GPUs")),
        (2, "rtx-pro-6000", 8, ("device_type", "Choose another model or remove nodes")),
        (2, "h1000", 1, ("device_type", "Choose a Modal GPU model from")),
        (2, None, 8, ("device_type", "Choose an exact GPU model for Modal")),
    ],
)
def test_modal_limits_of_several_nodes(
    nodes: int, device_type: str | None, gpus: int, problem: tuple[str, str] | None
) -> None:
    request = ComputeRequest(
        nodes=nodes, device_type=device_type, gpus_per_node=gpus, max_duration=3600
    )
    profile = ModalProfile(provider="modal", volume="files", image=_IMAGE)
    check = check_modal_request(request, profile)
    if problem is None:
        assert check.request is not None and check.device is not None
        assert check.request.nodes == nodes
        assert check.device.count == gpus and check.device.world_size == nodes * gpus <= 256
        return
    ((field, reason),) = check.reasons
    assert field == problem[0] and problem[1] in reason


def test_each_field_of_a_cluster_request_has_one_problem() -> None:
    profile = ModalProfile(provider="modal", volume="files", image=_IMAGE)
    request = ComputeRequest(nodes=2, device_type="rtx-pro-6000", max_duration=3600)
    fields = [field for field, _ in check_modal_request(request, profile).reasons]
    assert sorted(fields) == ["device_type", "nodes"]


def test_modal_cpu_bounds_and_time_margin() -> None:
    duration = 86400 - FINISH_MARGIN_SECONDS
    queue = 6 * 86400
    profile = ModalProfile(provider="modal", volume="files", image=_IMAGE, max_queue_time=queue)
    request = ComputeRequest(cpu=64, memory=336 * 1024, local_disk=3072, max_duration=duration)
    assert dict(check_modal_request(request, profile).reasons).keys() == {"profile.max_queue_time"}
    earlier = profile.model_copy(update={"max_queue_time": queue - 1})
    assert check_modal_request(request, earlier).supported
    invalid = ComputeRequest(cpu=65, memory=127, max_duration=duration + 1)
    assert dict(check_modal_request(invalid, earlier).reasons).keys() == {
        "cpu",
        "memory",
        "max_duration",
        "profile.max_queue_time",
    }


def test_modal_floors_apply_to_a_gpu_step_and_leave_time_to_run() -> None:
    profile = ModalProfile(provider="modal", volume="files", image=_IMAGE)
    low = ComputeRequest(
        gpus_per_node=1,
        device_type="h100",
        cpu=0.1,
        memory=127,
        max_duration=FINISH_MARGIN_SECONDS,
    )
    assert dict(check_modal_request(low, profile).reasons).keys() == {
        "cpu",
        "memory",
        "max_duration",
    }
    enough = {"cpu": 0.125, "memory": 128, "max_duration": FINISH_MARGIN_SECONDS + 1}
    assert check_modal_request(low.model_copy(update=enough), profile).supported


def test_g4_placement_does_not_change_result_key(tmp_path: Path) -> None:
    workspace = tmp_path / "workspace"
    east = ModalProfile(
        provider="modal", volume="files", image=_IMAGE, placement=ModalPlacement(region="us-east")
    )
    west = ModalProfile(
        provider="modal",
        volume="other-files",
        image=_IMAGE,
        placement=ModalPlacement(region="us-west"),
    )

    def key(compute: Compute, profile: ModalProfile | None) -> str:
        pipeline = Pipeline("training", [Step("score", score, compute=compute)])
        return pipeline.plan(workspace, profile=profile).steps[0].task_key({})

    base = Compute(gpus=1, device_type="h100", precision="bf16", max_duration="1h")
    found = key(base, east)
    assert found == key(base, west)
    assert found == key(base, east.model_copy(update={"secrets": ("wandb",)}))
    mirror = "registry.other.example/worker@sha256:" + "a" * 64
    assert found == key(base.model_copy(update={"image": mirror}), east)
    changes = {"gpus": 2, "device_type": "h200", "precision": "fp16", "image": _OTHER_IMAGE}
    assert (
        len(
            {
                found,
                *(
                    key(base.model_copy(update={field: value}), east)
                    for field, value in changes.items()
                ),
            }
        )
        == 5
    )

    cpu = Compute(max_duration="1h")
    assert key(cpu, east) != key(cpu, None)


def test_one_node_keeps_its_keys(tmp_path: Path) -> None:
    """The number of processes is in the keys, and the number of nodes is not."""
    profile = ModalProfile(provider="modal", volume="files", image=_IMAGE)

    def plan(compute: Compute) -> CompiledPlan:
        return Pipeline("training", [Step("score", score, compute=compute)]).plan(
            tmp_path, profile=profile
        )

    settings: dict[str, Any] = {"device_type": "a10", "max_duration": "1h"}
    one = plan(Compute(gpus=4, **settings))
    assert one.snapshot["steps"]["score"]["compute"] == {
        "device_type": "a10",
        "precision": None,
        "world_size": 4,
    }
    same = plan(Compute(nodes=1, gpus=4, **settings))
    assert same.key == one.key
    assert same.steps[0].task_key({}) == one.steps[0].task_key({})
    two = plan(Compute(nodes=2, gpus=4, **settings))
    assert two.snapshot["steps"]["score"]["compute"]["world_size"] == 8
    assert two.steps[0].task_key({}) != one.steps[0].task_key({})


class _Trainer(TrainingAdapter):
    @property
    def model_capability(self) -> str:
        return "embedding"

    def configuration(self) -> dict[str, JsonValue]:
        return {}

    def declaration(self) -> dict[str, JsonValue]:
        return {"python": f"{__file__}:_Trainer", "config": {}}

    def train(self, request: TrainingRequest) -> ModelExport:
        raise AssertionError("This test only plans")

    def fine_tune(self, epochs: int) -> int:
        raise AssertionError("This test only plans")


def test_kinds_of_steps_that_run_on_one_node(tmp_path: Path) -> None:
    profile = ModalProfile(provider="modal", volume="files", image=_IMAGE)
    compute = Compute(nodes=2, gpus=4, device_type="a10", max_duration="1h")
    registry = fixture_registry(unexpected_execution)
    spec = PipelineSpec.model_validate_json((FIXTURES / "pipeline.json").read_bytes())
    spec._compute = {"number": ComputeSource(compute.request(), _REGISTERED)}
    data = Step("data", table)
    request = TrainingRequest(dataset=data.output, recipe={})
    training = Step("train", _Trainer().train, inputs={"request": request}, compute=compute)
    pipeline = Pipeline("training", [data, training])
    tuning = Step("tune", _Trainer().fine_tune, inputs={"epochs": 1}, compute=compute)
    for target in (profile, None):
        with pytest.raises(ValueError, match="nodes: A registered operation runs on one") as error:
            compile_pipeline_spec(spec, tmp_path, registry, profile=target)
        assert str(error.value).count("nodes:") == 1
        for training_pipeline in (pipeline, Pipeline("tuning", [tuning])):
            with pytest.raises(ValueError, match="nodes: A training adapter runs on one") as error:
                training_pipeline.plan(tmp_path, profile=target)
            assert str(error.value).count("nodes:") == 1

    here = Pipeline("training", [Step("score", score, compute=Compute(nodes=2))])
    with pytest.raises(ValueError, match="nodes: This machine is one node. Remove nodes or plan"):
        here.plan(tmp_path)


def test_profile_checks_all_steps_without_local_inventory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def unexpected_probe(folder: Path) -> Inventory:
        pytest.fail(f"Unexpected machine probe in {folder}")

    monkeypatch.setattr(planning, "probe_machine", unexpected_probe)
    pipeline = Pipeline(
        "training",
        [
            Step("one", score, compute=Compute(gpus=1)),
            Step("two", score, compute=Compute(device_type="h100", local_disk=5000)),
        ],
    )
    with pytest.raises(ValueError, match="Modal cannot meet") as raised:
        pipeline.plan(tmp_path, profile=ModalProfile(provider="modal", volume="files"))
    for step, field in [
        ("one", "device_type"),
        ("one", "max_duration"),
        ("one", "image"),
        ("two", "device_type"),
        ("two", "local_disk"),
        ("two", "image"),
    ]:
        assert f"{step}  {field}:" in str(raised.value)

    # One wrong setting in the profile is one problem, although it stops two steps.
    profile = ModalProfile(
        provider="modal", volume="files", image=_IMAGE, placement=ModalPlacement(region="us-east-1")
    )
    compute = Compute(max_duration="1h")
    steps = [Step(name, score, compute=compute) for name in ("one", "two")]
    with pytest.raises(ValueError, match="Modal cannot meet") as raised:
        Pipeline("training", steps).plan(tmp_path, profile=profile)
    assert str(raised.value).count("placement.region") == 1
    assert "one" not in str(raised.value).partition("Use one of")[0]

    with pytest.raises(ValidationError, match="Write a registry image pinned with @sha256:"):
        Compute(image="registry.example/worker:latest")


def test_yaml_image_override_and_replay_note(tmp_path: Path) -> None:
    (tmp_path / "steps.py").write_text("def score() -> int:\n    return 1\n")
    path = tmp_path / "pipeline.yaml"
    path.write_text(f"""
apiVersion: mivern.forge/v1
kind: Pipeline
name: training
steps:
  train:
    operation: {{python: ./steps.py:score}}
    packages: [only-in-the-worker-image]
    compute: {{gpus: 1, device_type: h100, max_duration: 1h, image: '{_OTHER_IMAGE}'}}
  local:
    operation: {{python: ./steps.py:score}}
""")
    pipeline = load_pipeline(path)
    profile = ModalProfile(provider="modal", volume="data", image=_IMAGE)
    local, train = pipeline.plan(tmp_path / "workspace", profile=profile).steps
    assert not local.notes
    assert local.compute is None
    assert train.compute is not None
    assert train.compute.request.image == _OTHER_IMAGE
    assert train.compute.target == "modal"
    assert train.compute.device.device_type == "h100"
    assert any("replay-refused" in note for note in train.notes)
    with pytest.raises(ValueError, match="image: A compute image requires a profile"):
        pipeline.plan(tmp_path / "workspace")


def test_registered_environment_includes_operation_digest(tmp_path: Path) -> None:
    registry = fixture_registry(unexpected_execution)
    spec = PipelineSpec.model_validate_json((FIXTURES / "pipeline.json").read_bytes())
    spec._compute = {"number": ComputeSource(ComputeRequest(max_duration=3600), _REGISTERED)}
    profile = ModalProfile(provider="modal", volume="files", image=_IMAGE)
    plan = compile_pipeline_spec(spec, tmp_path, registry, profile=profile)
    (step,) = plan.steps
    entry = next(
        [pkg.name, pkg.version, pkg.origin]
        for pkg in SourceInventory(tmp_path).environment.packages
        if pkg.name == "mivern-forge"
    )
    assert step.operation.environment_sha256 == digest(
        {
            "image": _IMAGE.split("@")[1],
            "forge": entry,
            "operation": "2" * 64,
        }
    )
    assert step.operation.replay_safe
    assert step.notes == ()
    assert plan.profile == profile
