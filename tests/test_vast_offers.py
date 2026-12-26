"""Which machines of Vast.ai a step may rent, against a loopback server that ignores each filter."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import replace
from datetime import timedelta
from typing import Any

import pytest
from vast_standin import KEY, VastStandIn, offer, serve_vast

from mivern_forge.compute.records import ComputeRequest
from mivern_forge.compute.vast_client import VastClient, VastKey
from mivern_forge.compute.vast_offers import RentalTerms, find_offers

TERMS = RentalTerms(max_price_per_hour=0.15, max_price_per_gb=0.02)
REQUEST = ComputeRequest(gpus_per_node=1, device_type="t4", max_duration=5400.0)
LIFETIME = timedelta(minutes=112)


@pytest.fixture
def vast() -> Iterator[VastStandIn]:
    with serve_vast() as server:
        yield server


def find(
    vast: VastStandIn,
    terms: RentalTerms = TERMS,
    request: ComputeRequest = REQUEST,
    *,
    input_bytes: int = 0,
) -> list[int]:
    client = VastClient(VastKey(KEY), endpoint=vast.endpoint)
    found = find_offers(client, request, terms, lifetime=LIFETIME, input_bytes=input_bytes)
    return [item.id for item in found]


def test_the_search_asks_for_what_the_step_needs(vast: VastStandIn) -> None:
    vast.offers = [offer(1)]
    assert find(vast) == [1]
    least: dict[str, Any] = {
        "type": "on-demand",
        "limit": 64,
        "order": [["dph_total", "asc"]],
        "allocated_storage": 32,
        "verified": {"eq": True},
        "rentable": {"eq": True},
        "rented": {"eq": False},
        "external": {"eq": False},
        "cpu_arch": {"eq": "amd64"},
        "reliability": {"gte": 0.98},
        "gpu_name": {"in": ["Tesla T4"]},
        "num_gpus": {"eq": 1},
        "disk_space": {"gte": 32},
        "duration": {"gte": 6720.0},
        "dph_total": {"lte": 0.15},
        "inet_up_cost": {"lte": 0.02},
        "inet_down_cost": {"lte": 0.02},
        "datacenter": {"eq": True},
    }
    assert vast.requests[-1].body == least

    request = REQUEST.model_copy(update={"cpu": 4.0, "memory": 16384, "local_disk": 100})
    terms = replace(TERMS, datacenter=False, region="CA", min_cuda=12.4)
    assert find(vast, terms, request) == [1]
    del least["datacenter"]
    assert vast.requests[-1].body == {
        **least,
        "allocated_storage": 100,
        "disk_space": {"gte": 100},
        "cpu_cores_effective": {"gte": 4.0},
        "cpu_ram": {"gte": 16384},
        "geolocation": {"in": ["CA"]},
        "cuda_max_good": {"gte": 12.4},
    }


@pytest.mark.parametrize(
    "change",
    [
        {"dph_total": 0.1501},
        {"dph_total": -1.0},
        {"inet_up_cost": 0.021},
        {"inet_down_cost": 0.021},
        {"num_gpus": 2},
        {"gpu_name": "Tesla P4"},
        {"duration": 6719.0},
        {"geolocation": "Ontario, US"},
        {"geolocation": "CA, US"},
        {"geolocation": None},
        {"verification": "unverified"},
        {"verification": "deverified"},
        {"verification": None},
        {"hosting_type": 0},
        {"hosting_type": None},
    ],
)
def test_an_ignored_filter_rents_nothing(vast: VastStandIn, change: dict[str, object]) -> None:
    terms = replace(TERMS, region="CA")
    vast.offers = [offer(1, **change), offer(2, dph_total=0.15, inet_up_cost=0.02, duration=6720.0)]
    assert find(vast, terms) == [2]


def test_a_community_machine_has_to_be_verified_too(vast: VastStandIn) -> None:
    vast.offers = [offer(1, hosting_type=0), offer(2, hosting_type=0, verification="unverified")]
    assert find(vast, replace(TERMS, datacenter=False)) == [1]


def test_the_cheapest_whole_run_comes_first(vast: VastStandIn) -> None:
    vast.offers = [
        offer(3, dph_total=0.10, inet_down_cost=0.02),
        offer(4, dph_total=0.12, inet_down_cost=0.0),
        offer(2, dph_total=0.10, inet_down_cost=0.02),
    ]
    # For an hour and a half, the slower price wins back 3 cents only if 2 GB or more arrive.
    assert find(vast) == [2, 3, 4]
    assert find(vast, input_bytes=1_400_000_000) == [2, 3, 4]
    assert find(vast, input_bytes=1_600_000_000) == [4, 2, 3]


def test_the_memory_tells_two_models_apart(vast: VastStandIn) -> None:
    vast.offers = [
        offer(1, gpu_name="A100 SXM4", gpu_ram=40960),
        offer(2, gpu_name="A100 PCIE", gpu_ram=81920),
        offer(3, gpu_name="A100 SXM4", gpu_ram=65536),
    ]
    small = REQUEST.model_copy(update={"device_type": "a100-40gb"})
    assert find(vast, request=small) == [1]
    assert vast.requests[-1].body["gpu_ram"] == {"lt": 60000}
    large = REQUEST.model_copy(update={"device_type": "a100-80gb"})
    assert find(vast, request=large) == [2]
    assert vast.requests[-1].body["gpu_ram"] == {"gte": 75000}


def test_a_region_is_a_list_of_countries(vast: VastStandIn) -> None:
    vast.offers = [offer(1, geolocation="Germany, DE"), offer(2, geolocation="US")]
    assert find(vast, replace(TERMS, region="EU")) == [1]
    countries = vast.requests[-1].body["geolocation"]["in"]
    assert {"DE", "FR", "GB"} <= set(countries) and not {"US", "TR", "KZ"} & set(countries)
    assert find(vast, replace(TERMS, region="NA")) == [2]
    for region in ("Europe", "us", "EUR", ""):
        with pytest.raises(ValueError, match="is no region of Vast.ai. Use a country code such as"):
            find(vast, replace(TERMS, region=region))


@pytest.mark.parametrize("change", [{"device_type": "b300"}, {"device_type": "cpu"}, {}])
def test_a_step_needs_a_gpu_that_vast_has(vast: VastStandIn, change: dict[str, object]) -> None:
    request = REQUEST.model_copy(update=change or {"gpus_per_node": 0})
    with pytest.raises(ValueError, match="Choose a GPU model for Vast.ai from t4, l4, a10, "):
        find(vast, request=request)
    assert not vast.requests


def test_no_offer_says_what_to_change(vast: VastStandIn) -> None:
    with pytest.raises(ValueError) as error:
        find(vast, replace(TERMS, region="US"))
    assert str(error.value) == (
        "No Vast.ai offer fits: 1 t4 GPU, at most $0.15/h with 32 GiB disk, at most $0.02 per GB, "
        "US, verified datacenter, free for 1h 52m. Raise a price limit, remove the region or set "
        "datacenter: false. Nothing was rented"
    )
    request = REQUEST.model_copy(update={"gpus_per_node": 2, "cpu": 8.0, "memory": 1024})
    with pytest.raises(ValueError) as error:
        find(vast, replace(TERMS, datacenter=False), request)
    assert str(error.value) == (
        "No Vast.ai offer fits: 2 t4 GPUs, at most $0.15/h with 32 GiB disk, at most $0.02 per GB, "
        "8 CPU cores, 1024 MiB memory, free for 1h 52m. Raise a price limit. Nothing was rented"
    )
