"""Check a compute request for Vast.ai, and say what it can cost, without a request to Vast.ai."""

from __future__ import annotations

import math
from collections.abc import Mapping
from datetime import timedelta

from mivern_forge.compute.inventory import RequestCheck, supports_precision
from mivern_forge.compute.profile import VastProfile
from mivern_forge.compute.records import ComputeRequest, Device, Placement
from mivern_forge.compute.vast import _AFTER_DEADLINE, FINISH_MARGIN_SECONDS
from mivern_forge.compute.vast_offers import (
    _GPU_NAMES,
    _REGIONS,
    RentalTerms,
    _countries,
    _duration,
    rented_disk,
)

# The keys and addresses for R2 work until the deadline and 10 minutes, and for at most 7 days.
_LONGEST_SECONDS = 7 * 24 * 3600 - _AFTER_DEADLINE.total_seconds()

FIELD_ADVICE: Mapping[str, str] = {
    "max_price_per_hour": "Write the most you pay per hour in USD, for the GPUs and the disk "
    "together, such as 0.15",
    "max_price_per_gb": "Write the most you pay per GB of transfer in USD, such as 0.02",
    "storage": "Write kind: r2 with the account and the bucket for the files of the steps",
    "storage.kind": "Write r2",
    "storage.account": "Write the ID of your Cloudflare account. It has 32 characters, 0 to 9 "
    "and lowercase a to f",
    "storage.bucket": "Write a bucket name of 3 to 63 lowercase letters, digits and hyphens",
    "storage.root": "Write a folder inside the bucket, such as training, without / at the start",
    "storage.jurisdiction": "Write default, eu, us or fedramp",
    "placement": "Write a mapping such as {region: US}",
    "datacenter": "Write true or false",
    "min_cuda": "Write a version such as 12.4",
    "preemptible": "Write false or omit this field. Forge does not use interruptible instances",
    # A field that only another provider has.
    "secrets": "Remove this field. A machine at Vast.ai belongs to another person, who could read "
    "the values of the secrets",
}


def rental_terms(profile: VastProfile) -> RentalTerms:
    return RentalTerms(
        max_price_per_hour=profile.max_price_per_hour,
        max_price_per_gb=profile.max_price_per_gb,
        datacenter=profile.datacenter,
        region=None if profile.placement is None else profile.placement.region,
        min_cuda=profile.min_cuda,
    )


def check_vast_request(request: ComputeRequest, profile: VastProfile) -> RequestCheck:
    """Resolve profile defaults and collect one problem per field.

    A field that the user sets in the profile starts with ``profile.``.
    """
    reasons: list[tuple[str, str]] = []
    if request.nodes != 1:
        reasons.append(("nodes", "Vast.ai compute supports one node"))

    device_type = request.device_type
    if request.gpus_per_node < 1:
        reasons.append(("gpus_per_node", "Write 1 or more, because Vast.ai rents GPU machines"))
    elif device_type is None or device_type not in _GPU_NAMES:
        reasons.append(("device_type", f"Choose a GPU model for Vast.ai from {_names(_GPU_NAMES)}"))
    elif request.precision is not None and not supports_precision(device_type, request.precision):
        reasons.append(
            ("precision", f"Precision {request.precision} is unsupported for {device_type}")
        )

    image = request.image if request.image is not None else profile.image
    if image is None:
        reasons.append(("image", "Write a digest-pinned image in the step or profile"))
    region = None if profile.placement is None else profile.placement.region
    if region is not None:
        try:
            _countries(region)
        except ValueError:
            advice = f"Use a country code such as US, or one of {_names(_REGIONS)}"
            reasons.append(("profile.placement.region", advice))

    duration = request.max_duration
    if duration is None:
        reasons.append(("max_duration", "Write a duration such as 30m for Vast.ai"))
    elif duration <= FINISH_MARGIN_SECONDS:
        minutes = FINISH_MARGIN_SECONDS // 60
        reasons.append(
            ("max_duration", f"Write more than {minutes}m, the time kept to upload the results")
        )
    if profile.max_queue_time + (duration or 0) > _LONGEST_SECONDS:
        reasons.append(
            (
                "profile.max_queue_time",
                "The queue time, the step's max_duration and 10m can be at most 7d together, "
                "because the temporary keys for its files expire then",
            )
        )

    if reasons:
        return RequestCheck(None, None, (), tuple(reasons))
    assert device_type is not None
    resolved = request.model_copy(
        update={
            "image": image,
            "placement": None if region is None else Placement(region=region),
            "preemptible": False,
            "max_queue_time": profile.max_queue_time,
        }
    )
    device = Device(
        device_type=device_type, count=request.gpus_per_node, world_size=request.world_size
    )
    return RequestCheck(resolved, device, (), ())


def vast_costs(
    step: str,
    request: ComputeRequest,
    profile: VastProfile,
    *,
    tries: int,
    values: int | None,
    carries: bool = False,
) -> tuple[str, ...]:
    """Say the most that a step with a checked request can cost, without the transfer.

    ``tries`` is how often Forge starts it by itself, the first time included. A step with ``each``
    is always replay-safe, so it has more than one. ``values`` is how many values it has, or None if
    nobody knows it yet. Each value can need a machine of its own. If the step ``carries`` results of
    parts, ``values`` counts only the others.
    """
    assert request.max_duration is not None and request.max_queue_time is not None
    work, queue = timedelta(seconds=request.max_duration), timedelta(seconds=request.max_queue_time)
    rate = profile.max_price_per_hour
    machine = rate * ((work + queue + _AFTER_DEADLINE) / timedelta(hours=1))
    lines = [
        f"{step} can cost at most {_dollars(machine)} on one machine with a "
        f"{rented_disk(request)} GiB disk. That is ${rate:g}/h for {_duration(work)} of work, "
        f"{_duration(queue)} of queue time and {_duration(_AFTER_DEADLINE)} to end the machine"
    ]
    if tries == 1:
        return tuple(lines)
    again = f"If machines fail, Forge rents up to {tries} one after the other"
    most = _dollars(machine * tries * (values or 1))
    without = " without a carried result" if carries else ""
    if values is None:
        lines.append(f"{step} rents a machine for each value of its list{without}")
        lines.append(f"{again} for a value, for at most {most} per value")
    elif values > 1:
        together = _dollars(machine * values)
        lines.append(
            f"{step} rents a machine for each of its {values} values{without}, for at most "
            f"{together} together"
        )
        lines.append(f"{again} for a value. {step} then costs at most {most}")
    else:
        lines.append(f"{again} for {step}, for at most {most} together")
    return tuple(lines)


def transfer_cost(profile: VastProfile) -> str:
    return f"Transfer can cost up to ${profile.max_price_per_gb:g} more for each GB"


def _dollars(amount: float) -> str:
    """Round up to a cent, so that the number stays a limit."""
    return f"${math.ceil(round(amount * 100, 6)) / 100:.2f}"


def _names(values: Mapping[str, object]) -> str:
    return ", ".join(values)
