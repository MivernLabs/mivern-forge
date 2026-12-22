"""Resolve and check a Modal compute request before contacting the provider."""

from mivern_forge.compute.inventory import RequestCheck, supports_precision
from mivern_forge.compute.profile import ModalProfile
from mivern_forge.compute.records import ComputeRequest, Device

FINISH_MARGIN_SECONDS = 30
_TIMEOUT_SECONDS = 24 * 3600
_MARKER_LIFETIME_SECONDS = 7 * 24 * 3600
_GPU_NAMES = {
    "t4": "T4",
    "l4": "L4",
    "a10": "A10",
    "l40s": "L40S",
    "a100-40gb": "A100-40GB",
    "a100-80gb": "A100-80GB",
    "h100": "H100!",
    "h200": "H200",
    "b200": "B200",
    "b300": "B300",
    "rtx-pro-6000": "RTX-PRO-6000",
}
_REGIONS = (
    "us",
    "us-east",
    "us-central",
    "us-south",
    "us-west",
    "eu",
    "eu-west",
    "eu-north",
    "eu-south",
    "ap",
    "ap-northeast",
    "ap-southeast",
    "ap-south",
    "jp",
    "kr",
    "au",
    "in",
    "uk",
    "ca",
    "me",
    "sa",
    "af",
    "mx",
)


def modal_gpu(request: ComputeRequest) -> str | None:
    """Translate a resolved request to the exact Modal GPU option."""
    if request.gpus_per_node == 0:
        return None
    device = _GPU_NAMES.get(request.device_type or "")
    if device is None:
        raise ValueError("Resolve the Modal GPU model before launch")
    return f"{device}:{request.gpus_per_node}" if request.gpus_per_node > 1 else device


def check_modal_request(request: ComputeRequest, profile: ModalProfile) -> RequestCheck:
    """Resolve profile defaults and collect one feasibility problem per field.

    A field that the user sets in the profile starts with ``profile.``.
    """
    reasons: list[tuple[str, str]] = []
    if request.nodes != 1:
        reasons.append(("nodes", "Modal compute supports one node"))
    if request.resume_checkpoint is not None:
        reasons.append(("resume_checkpoint", "Modal compute cannot resume a checkpoint yet"))

    device_type = request.device_type
    if request.gpus_per_node:
        if device_type is None:
            reasons.append(("device_type", "Choose an exact GPU model for Modal"))
        elif device_type not in _GPU_NAMES:
            reasons.append(
                ("device_type", f"Choose a Modal GPU model from {', '.join(_GPU_NAMES)}")
            )
        limit = 4 if device_type == "a10" else 8
        if request.gpus_per_node > limit:
            reasons.append(
                ("gpus_per_node", f"Modal supports at most {limit} GPUs for this request")
            )
        if not profile.preemptible:
            reasons.append(
                ("profile.preemptible", "Write true, because Modal can preempt every GPU step")
            )
    else:
        device_type = device_type or "cpu"
        if device_type != "cpu":
            reasons.append(("device_type", "A CPU step requires device_type cpu"))
        if request.cpu is not None and request.cpu > 64:
            reasons.append(("cpu", "Write at most 64 cores for a Modal step without a GPU"))
        if request.memory is not None and request.memory > 336 * 1024:
            reasons.append(("memory", "Write at most 344064 MiB for a Modal step without a GPU"))
    if request.cpu is not None and request.cpu < 0.125:
        reasons.append(("cpu", "Write at least 0.125 cores for Modal"))
    if request.memory is not None and request.memory < 128:
        reasons.append(("memory", "Write at least 128 MiB for Modal"))
    if (
        request.precision is not None
        and device_type is not None
        and not supports_precision(device_type, request.precision)
    ):
        reasons.append(
            ("precision", f"Precision {request.precision} is unsupported for {device_type}")
        )
    if request.local_disk is not None and request.local_disk > 3 * 1024:
        reasons.append(("local_disk", "Write at most 3072 GiB for Modal ephemeral disk"))

    image = request.image if request.image is not None else profile.image
    if image is None:
        reasons.append(("image", "Write a digest-pinned image in the step or profile"))
    placement = profile.placement
    if placement is not None:
        if placement.provider not in (None, "modal"):
            reasons.append(("profile.placement.provider", "Use modal or omit this field"))
        if placement.instance_type is not None:
            reasons.append(("profile.placement.instance_type", "Omit this field for Modal"))
        if placement.region is not None and placement.region not in _REGIONS:
            reasons.append(("profile.placement.region", f"Use one of {', '.join(_REGIONS)}"))

    duration = request.max_duration
    if duration is None:
        reasons.append(("max_duration", "Write a duration such as 30m for Modal"))
    elif duration <= FINISH_MARGIN_SECONDS:
        reasons.append(
            (
                "max_duration",
                f"Write more than {FINISH_MARGIN_SECONDS}s, the time kept to upload the results",
            )
        )
    elif duration + FINISH_MARGIN_SECONDS > _TIMEOUT_SECONDS:
        reasons.append(
            (
                "max_duration",
                f"The duration plus the {FINISH_MARGIN_SECONDS}s finish margin must fit in 24h",
            )
        )
    if profile.max_queue_time + (duration or 0) + FINISH_MARGIN_SECONDS >= _MARKER_LIFETIME_SECONDS:
        reasons.append(
            (
                "profile.max_queue_time",
                "Queue time plus the step's duration and the finish margin must be below 7d",
            )
        )

    if reasons:
        return RequestCheck(None, None, (), tuple(reasons))
    assert device_type is not None
    resolved = request.model_copy(
        update={
            "device_type": device_type,
            "image": image,
            "placement": placement,
            "preemptible": profile.preemptible,
            "max_queue_time": profile.max_queue_time,
        }
    )
    return RequestCheck(
        resolved,
        Device(device_type=device_type, count=request.gpus_per_node, world_size=request.world_size),
        (),
        (),
    )
