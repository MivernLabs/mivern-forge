"""Find the machines of Vast.ai that a step may rent, and put the cheapest first."""

from __future__ import annotations

import math
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import timedelta

from pydantic import JsonValue

from mivern_forge.compute.records import ComputeRequest
from mivern_forge.compute.vast_client import VastClient, VastOffer

# Vast.ai's own default is 8 GB, and an image for training takes more.
DEFAULT_DISK_GIB = 32
_RELIABILITY = 0.98
_SEARCH_LIMIT = 64
# Vast.ai has one name for all sizes of the A100, so its memory in MB tells them apart. One with
# 64 GB counts as neither model.
_A100_RAM: Mapping[str, tuple[str, int]] = {
    "a100-40gb": ("lt", 60_000),
    "a100-80gb": ("gte", 75_000),
}
_A100 = ("A100 PCIE", "A100 SXM", "A100 SXM4")
# From the list of names in the source of Vast.ai's command line. It has no name for a B300.
_GPU_NAMES: Mapping[str, tuple[str, ...]] = {
    "t4": ("Tesla T4",),
    "l4": ("L4",),
    "a10": ("A10",),
    "l40s": ("L40S",),
    "a100-40gb": _A100,
    "a100-80gb": _A100,
    "h100": ("H100 PCIE", "H100 SXM", "H100 NVL"),
    "h200": ("H200", "H200 NVL"),
    "b200": ("B200",),
    "rtx-pro-6000": ("RTX PRO 6000", "RTX PRO 6000 S", "RTX PRO 6000 WS"),
    "rtx-3090": ("RTX 3090",),
    "rtx-4090": ("RTX 4090",),
}
# The codes of Vast.ai's command line, but each country is in one region only.
_REGIONS: Mapping[str, str] = {
    "AF": "DZ AO BJ BW BF BI CM CV CF TD KM CD CG CI DJ EG GQ ER ET GA GM GH GN GW KE LS LR LY MG "
    "MW ML MR MU MA MZ NA NE NG RW SH ST SN SC SL SO ZA SS SD SZ TZ TG TN UG YT ZM ZW",
    "AS": "AE AF AM AZ BD BH BN BT CN HK ID IL IN IQ IR JO JP KG KH KP KR KW KZ LA LB LK MM MN MO "
    "MV MY NP OM PH PK PS QA SA SG SY TH TJ TL TM TR TW UZ VN YE",
    "EU": "AD AL AT BA BE BG BY CH CY CZ DE DK EE ES FI FR GB GE GR HR HU IE IS IT LI LT LU LV MC "
    "MD ME MK MT NL NO PL PT RO RS RU SE SI SK SM UA VA",
    "LC": "AG AR BB BO BR BS BZ CL CO CR CU DO EC GT GY HN HT JM MX NI PA PE PR PY SR SV TT UY VE",
    "NA": "CA US",
    "OC": "AU FJ FM GU KI MH NR NZ PG PW SB TO TV VU WS",
}


@dataclass(frozen=True)
class RentalTerms:
    """What the user allows Forge to rent. Prices are in USD.

    ``region`` is a country code such as ``US`` or one of AF, AS, EU, LC, NA and OC.
    """

    # For the GPUs and the disk together.
    max_price_per_hour: float
    # For the transfer in each direction.
    max_price_per_gb: float
    datacenter: bool = True
    region: str | None = None
    min_cuda: float | None = None


def find_offers(
    client: VastClient,
    request: ComputeRequest,
    terms: RentalTerms,
    *,
    lifetime: timedelta,
    input_bytes: int,
) -> tuple[VastOffer, ...]:
    """Return the offers that a step may rent for ``lifetime``, the cheapest first.

    Raise ValueError if the request cannot be searched for, or if no offer fits.
    """
    query = _query(request, terms, lifetime)
    # Vast.ai may ignore a filter that it does not know, and a wrong offer costs money.
    fitting = [
        offer
        for offer in client.search_offers(query)
        if _fits(offer, request, terms, lifetime.total_seconds())
    ]
    if not fitting:
        raise ValueError(_no_offer(request, terms, lifetime))
    hours = (request.max_duration or 0) / 3600

    def cost(offer: VastOffer) -> float:
        return offer.dph_total * hours + offer.inet_down_cost * input_bytes / 1e9

    return tuple(sorted(fitting, key=lambda offer: (cost(offer), offer.id)))


def rented_disk(request: ComputeRequest) -> int:
    return DEFAULT_DISK_GIB if request.local_disk is None else request.local_disk


def _query(
    request: ComputeRequest, terms: RentalTerms, lifetime: timedelta
) -> dict[str, JsonValue]:
    """Return a search as Vast.ai's REST API expects it, with memory in MB and time in seconds."""
    names = _GPU_NAMES.get(request.device_type or "")
    if names is None or request.gpus_per_node < 1:
        raise ValueError(f"Choose a GPU model for Vast.ai from {', '.join(_GPU_NAMES)}")
    disk = rented_disk(request)
    query: dict[str, JsonValue] = {
        "type": "on-demand",
        "limit": _SEARCH_LIMIT,
        "order": [["dph_total", "asc"]],
        # Makes dph_total include the disk.
        "allocated_storage": disk,
        "verified": {"eq": True},
        "rentable": {"eq": True},
        "rented": {"eq": False},
        "external": {"eq": False},
        "cpu_arch": {"eq": "amd64"},
        "reliability": {"gte": _RELIABILITY},
        "gpu_name": {"in": list(names)},
        "num_gpus": {"eq": request.gpus_per_node},
        "disk_space": {"gte": disk},
        "duration": {"gte": lifetime.total_seconds()},
        "dph_total": {"lte": terms.max_price_per_hour},
        "inet_up_cost": {"lte": terms.max_price_per_gb},
        "inet_down_cost": {"lte": terms.max_price_per_gb},
    }
    if (ram := _A100_RAM.get(request.device_type or "")) is not None:
        query["gpu_ram"] = {ram[0]: ram[1]}
    if request.cpu is not None:
        query["cpu_cores_effective"] = {"gte": request.cpu}
    if request.memory is not None:
        query["cpu_ram"] = {"gte": request.memory}
    if terms.datacenter:
        query["datacenter"] = {"eq": True}
    if terms.region is not None:
        query["geolocation"] = {"in": list(_countries(terms.region))}
    if terms.min_cuda is not None:
        query["cuda_max_good"] = {"gte": terms.min_cuda}
    return query


def _countries(region: str) -> tuple[str, ...]:
    # NA is also the country Namibia, which Vast.ai's command line reads as North America too.
    if region in _REGIONS:
        return tuple(_REGIONS[region].split())
    if re.fullmatch("[A-Z]{2}", region) is None:
        raise ValueError(
            f"{region} is no region of Vast.ai. Use a country code such as US, or one of "
            f"{', '.join(_REGIONS)}"
        )
    return (region,)


def _fits(offer: VastOffer, request: ComputeRequest, terms: RentalTerms, seconds: float) -> bool:
    """Check again what costs money or changes the result."""
    assert request.device_type is not None
    if offer.gpu_name not in _GPU_NAMES[request.device_type]:
        return False
    if (ram := _A100_RAM.get(request.device_type)) is not None:
        operator, limit = ram
        if (offer.gpu_ram >= limit) != (operator == "gte"):
            return False
    # The answer has other names for these two than the search.
    if offer.verification != "verified" or (terms.datacenter and offer.hosting_type != 1):
        return False
    if terms.region is not None:
        # Such as "Quebec, CA", or only "CA".
        country = (offer.geolocation or "").rpartition(",")[2].strip()
        if country not in _countries(terms.region):
            return False
    return (
        offer.num_gpus == request.gpus_per_node
        and 0 <= offer.dph_total <= terms.max_price_per_hour
        and max(offer.inet_up_cost, offer.inet_down_cost) <= terms.max_price_per_gb
        and offer.duration >= seconds
    )


def _no_offer(request: ComputeRequest, terms: RentalTerms, lifetime: timedelta) -> str:
    count = request.gpus_per_node
    parts = [
        f"{count} {request.device_type} GPU{'s' if count > 1 else ''}",
        f"at most ${terms.max_price_per_hour:g}/h with {rented_disk(request)} GiB disk",
        f"at most ${terms.max_price_per_gb:g} per GB",
    ]
    changes = ["raise a price limit"]
    if request.cpu is not None:
        parts.append(f"{request.cpu:g} CPU cores")
    if request.memory is not None:
        parts.append(f"{request.memory} MiB memory")
    if terms.region is not None:
        parts.append(terms.region)
        changes.append("remove the region")
    if terms.min_cuda is not None:
        parts.append(f"CUDA {terms.min_cuda:g}")
        changes.append("lower min_cuda")
    if terms.datacenter:
        parts.append("verified datacenter")
        changes.append("set datacenter: false")
    parts.append(f"free for {_duration(lifetime)}")
    advice = changes[0] if len(changes) == 1 else f"{', '.join(changes[:-1])} or {changes[-1]}"
    return (
        f"No Vast.ai offer fits: {', '.join(parts)}. {advice[0].upper()}{advice[1:]}. "
        "Nothing was rented"
    )


def _duration(time: timedelta) -> str:
    hours, minutes = divmod(math.ceil(time.total_seconds() / 60), 60)
    if not hours:
        return f"{minutes}m"
    return f"{hours}h {minutes}m" if minutes else f"{hours}h"
