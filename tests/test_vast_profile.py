"""The profile of Vast.ai, what a plan says about it, and the checks that need no server."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml
from vast_standin import KEY

from mivern_forge import Compute, Pipeline, Step
from mivern_forge.cli_approval import cost_lines
from mivern_forge.compute.profile import (
    ComputeProfile,
    ModalProfile,
    VastPlacement,
    VastProfile,
    VastStorage,
    load_profile,
)
from mivern_forge.compute.provider_rules import (
    PROVIDER_NAMES,
    VAST_RULES,
    named_storage,
    require_location_rules,
    require_provider_rules,
)
from mivern_forge.compute.r2 import R2Location
from mivern_forge.compute.r2_objects import R2Bucket
from mivern_forge.compute.records import ComputeRequest, Placement
from mivern_forge.compute.vast_limits import check_vast_request, rental_terms, vast_costs
from mivern_forge.compute.vast_offers import RentalTerms

IMAGE = "registry.example/worker@sha256:" + "a" * 64
ACCOUNT = "0123456789abcdef0123456789abcdef"
STORAGE = VastStorage(kind="r2", account=ACCOUNT, bucket="forge-files", root="training")
PROFILE = VastProfile(
    provider="vast", max_price_per_hour=0.15, max_price_per_gb=0.02, storage=STORAGE, image=IMAGE
)
DOCUMENT: dict[str, object] = {
    "provider": "vast",
    "max_price_per_hour": 0.15,
    "max_price_per_gb": 0,
    "storage": {"kind": "r2", "account": ACCOUNT, "bucket": "forge-files"},
}
GPU = ComputeRequest(gpus_per_node=1, device_type="t4", max_duration=1800)


def number(value: int = 1) -> int:
    return value


def write(folder: Path, document: object) -> Path:
    path = folder / "vast.yaml"
    path.write_text(yaml.safe_dump(document))
    return path


def test_a_profile_has_its_limits_and_defaults(tmp_path: Path) -> None:
    profile = load_profile(write(tmp_path, DOCUMENT))
    assert isinstance(profile, VastProfile)
    assert profile.max_queue_time == 1200 and profile.datacenter and not profile.preemptible
    assert profile.storage.location == R2Bucket(account=ACCOUNT, bucket="forge-files")
    assert rental_terms(profile) == RentalTerms(max_price_per_hour=0.15, max_price_per_gb=0)

    settings = {"datacenter": False, "min_cuda": 12.4, "placement": {"region": "EU"}}
    profile = load_profile(write(tmp_path, {**DOCUMENT, **settings, "max_queue_time": "5m"}))
    assert isinstance(profile, VastProfile) and profile.max_queue_time == 300
    assert rental_terms(profile) == RentalTerms(0.15, 0, False, "EU", 12.4)


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("max_price_per_hour", None, "max_price_per_hour: Write the most you pay per hour in USD"),
        ("max_price_per_hour", 0, "max_price_per_hour: Write the most you pay per hour in USD"),
        ("max_price_per_hour", float("inf"), "max_price_per_hour: Write the most you pay"),
        ("max_price_per_hour", "0.15", "max_price_per_hour: Write the most you pay"),
        ("max_price_per_gb", None, "max_price_per_gb: Write the most you pay per GB"),
        ("max_price_per_gb", -0.01, "max_price_per_gb: Write the most you pay per GB"),
        ("storage", None, "storage: Write kind: r2"),
        ("storage", {"kind": "s3"}, "storage.kind: Write r2"),
        ("storage", {"kind": "r2", "account": "me"}, "storage.account: Write the ID of your Cl"),
        ("storage", {"kind": "r2", "bucket": "A"}, "storage.bucket: Write a bucket name"),
        ("storage", {"kind": "r2", "root": "../up"}, "storage.root: Write a folder inside"),
        ("storage", {"kind": "r2", "jurisdiction": "mars"}, "storage.jurisdiction: Write default"),
        ("storage", {"kind": "r2", "key": KEY}, "storage.key: Remove this unknown field"),
        ("image", "python:3.12", "image: Write a registry image pinned with @sha256:"),
        ("max_queue_time", "soon", "max_queue_time: Use a duration such as 30m or 4h"),
        ("datacenter", "yes", "datacenter: Write true or false"),
        ("min_cuda", "twelve", "min_cuda: Write a version such as 12.4"),
        ("preemptible", True, "Forge does not use interruptible instances"),
        ("placement", "US", "placement: Write a mapping such as {region: US}"),
        ("placement", {"instance_type": "x"}, "placement.instance_type: Remove this unknown"),
        ("volume", "files", "volume: Remove this unknown field"),
        ("secrets", ["wandb"], "secrets: Remove this field. A machine at Vast.ai belongs to"),
    ],
)
def test_a_wrong_field_says_what_to_write(
    tmp_path: Path, field: str, value: object, message: str
) -> None:
    document = {name: old for name, old in DOCUMENT.items() if name != field}
    if value is not None:
        document[field] = value
    path = write(tmp_path, document)
    with pytest.raises(ValueError, match="invalid Vast.ai profile") as error:
        load_profile(path)
    assert message in str(error.value) and str(path) in str(error.value)
    assert "Modal" not in str(error.value) and KEY not in str(error.value)


def test_a_profile_without_a_known_provider_names_the_choices(tmp_path: Path) -> None:
    for document in ({}, {"provider": "aws"}, {"provider": ["vast"]}):
        with pytest.raises(ValueError, match="invalid profile\n  provider: Write modal or vast"):
            load_profile(write(tmp_path, document))


def test_a_request_takes_what_the_profile_adds() -> None:
    profile = PROFILE.model_copy(update={"placement": VastPlacement(region="US")})
    check = check_vast_request(GPU, profile)
    assert check.request == GPU.model_copy(
        update={
            "image": IMAGE,
            "placement": Placement(region="US"),
            "preemptible": False,
            "max_queue_time": 1200.0,
        }
    )
    assert check.device is not None and check.device.count == 1
    own = "registry.example/own@sha256:" + "b" * 64
    check = check_vast_request(GPU.model_copy(update={"image": own}), PROFILE)
    assert check.request is not None and check.request.image == own
    assert check.request.placement is None


WEEK = 7 * 24 * 3600


@pytest.mark.parametrize(
    ("request_changes", "profile_changes", "field", "message"),
    [
        ({"nodes": 2}, {}, "nodes", "one node"),
        ({"gpus_per_node": 0, "device_type": None}, {}, "gpus_per_node", "Write 1 or more"),
        ({"device_type": None}, {}, "device_type", "Choose a GPU model for Vast.ai from t4,"),
        ({"device_type": "b300"}, {}, "device_type", "Choose a GPU model for Vast.ai from t4,"),
        ({"precision": "bf16"}, {}, "precision", "bf16 is unsupported for t4"),
        ({}, {"image": None}, "image", "digest-pinned image in the step or profile"),
        (
            {},
            {"placement": VastPlacement(region="Mars")},
            "profile.placement.region",
            "country code such as US, or one of AF, AS, EU, LC, NA, OC",
        ),
        ({"max_duration": None}, {}, "max_duration", "Write a duration such as 30m"),
        ({"max_duration": 300}, {}, "max_duration", "Write more than 5m"),
        ({"max_duration": WEEK - 1200 - 599}, {}, "profile.max_queue_time", "at most 7d"),
    ],
)
def test_a_request_that_cannot_run_names_its_field(
    request_changes: dict[str, object],
    profile_changes: dict[str, object],
    field: str,
    message: str,
) -> None:
    check = check_vast_request(
        GPU.model_copy(update=request_changes), PROFILE.model_copy(update=profile_changes)
    )
    assert check.request is None
    ((name, reason),) = check.reasons
    assert name == field and message in reason


@pytest.mark.parametrize("seconds", [301, WEEK - 1200 - 600])
def test_the_shortest_and_the_longest_duration_fit(seconds: int) -> None:
    assert check_vast_request(GPU.model_copy(update={"max_duration": seconds}), PROFILE).supported


def costs(*, tries: int = 2, values: int | None = 1, **changes: object) -> tuple[str, ...]:
    request = GPU.model_copy(update={"max_queue_time": 1200.0, **changes})
    return vast_costs("fit", request, PROFILE, tries=tries, values=values)


def test_the_cost_covers_every_machine() -> None:
    # The queue time, the duration and 10 minutes to end are 1 hour.
    (line,) = costs(tries=1)
    assert line == (
        "fit can cost at most $0.15 on one machine with a 32 GiB disk. That is $0.15/h for 30m of "
        "work, 20m of queue time and 10m to end the machine"
    )
    assert "at most $0.16" in costs(tries=1, max_duration=1801.0)[0]
    assert "a 100 GiB disk" in costs(tries=1, local_disk=100)[0]
    again = costs()
    assert again[0] == line
    assert again[1:] == (
        "If machines fail, Forge rents up to 2 one after the other for fit, for at most $0.30 "
        "together",
    )


def test_the_cost_of_a_list_covers_every_value() -> None:
    assert costs(values=4)[1:] == (
        "fit rents a machine for each of its 4 values, for at most $0.60 together",
        "If machines fail, Forge rents up to 2 one after the other for a value. fit then costs at "
        "most $1.20",
    )
    assert costs(values=None)[1:] == (
        "fit rents a machine for each value of its list",
        "If machines fail, Forge rents up to 2 one after the other for a value, for at most $0.30 "
        "per value",
    )


def plan_lines(profile: ComputeProfile | None, folder: Path) -> list[str]:
    remote = Compute(gpus=1, device_type="t4", max_duration="30m")
    steps = [
        Step("one", number, compute=remote, replay_safe=False),
        Step("three", number, each={"value": [1, 2, 2, 3]}, compute=remote, replay_safe=True),
        Step("here", number),
    ]
    plan = Pipeline("x", steps, base_dir=folder).plan(folder / "runs", profile=profile)
    assert not (folder / "runs").exists()
    return list(cost_lines(plan, {"nothing"}))


def test_a_plan_names_the_cost_of_its_remote_steps(tmp_path: Path) -> None:
    lines = plan_lines(PROFILE, tmp_path)
    assert [line.split()[0] for line in lines] == ["one", "three", "three", "If", "Transfer"]
    assert "each of its 3 values, for at most $0.45" in lines[2]
    assert lines[4] == "Transfer can cost up to $0.02 more for each GB"
    modal = ModalProfile(provider="modal", volume="files", image=IMAGE)
    assert plan_lines(modal, tmp_path) == []


def triple(value: int) -> int:
    return value * 3


def numbers() -> list[int]:
    return [1, 2]


def test_a_plan_names_the_cost_of_a_chain(tmp_path: Path) -> None:
    def lines(values: object, *steps: Step) -> list[str]:
        remote = Compute(gpus=1, device_type="t4", max_duration="30m")
        one = Step("one", number, each={"value": values}, replay_safe=True)
        two = Step("two", triple, each={"value": one.output}, replay_safe=True)
        three = Step("three", triple, each={"value": two.output}, compute=remote, replay_safe=True)
        plan = Pipeline("x", [*steps, one, two, three], base_dir=tmp_path).plan(profile=PROFILE)
        return list(cost_lines(plan))

    # Equal values share one part in every step of the chain.
    known = lines([1, 2, 2, 3])
    assert "three rents a machine for each of its 3 values, for at most $0.45" in known[1]
    assert known[2].endswith("three then costs at most $0.90")
    assert lines([]) == []
    listed = Step("numbers", numbers)
    unknown = lines(listed.output, listed)
    assert unknown[1] == "three rents a machine for each value of its list"
    assert unknown[2].endswith("for at most $0.30 per value")


def test_the_provider_is_no_part_of_a_key(tmp_path: Path) -> None:
    """A step keeps its result when only the provider changes, because its image is the same."""
    remote = Compute(gpus=1, device_type="t4", max_duration="30m")
    pipeline = Pipeline("x", [Step("one", number, compute=remote)], base_dir=tmp_path)
    modal = pipeline.plan(profile=ModalProfile(provider="modal", volume="files", image=IMAGE))
    vast = pipeline.plan(profile=PROFILE)
    assert modal.key == vast.key and modal.snapshot == vast.snapshot
    compute = vast.steps[0].compute
    assert compute is not None and compute.target == "vast"


def test_a_saved_bucket_matches_only_its_own_profile() -> None:
    rules = require_location_rules(R2Location.kind)
    assert rules.provider is VAST_RULES is require_provider_rules("vast")
    saved = STORAGE.location.model_dump()
    assert rules.matches(saved, named_storage(PROFILE))
    assert rules.display_label(saved) == "R2 bucket forge-files/training"
    for change in (
        {"account": "f" * 32},
        {"bucket": "other"},
        {"root": ""},
        {"jurisdiction": "eu"},
    ):
        storage = STORAGE.model_copy(update=change)
        other = PROFILE.model_copy(update={"storage": storage})
        assert not rules.matches(saved, named_storage(other))
        assert f"with another {next(iter(change))}" in rules.profile_mismatch(
            saved, named_storage(other).fields
        )


def test_each_provider_has_its_own_limit_of_retries() -> None:
    limits = {name: require_provider_rules(name).infrastructure_retries for name in PROVIDER_NAMES}
    assert limits == {"modal": 2, "vast": 1}
