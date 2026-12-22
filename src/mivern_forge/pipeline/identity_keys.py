"""The compute part of a result key. Only a step with a compute request has one."""

from __future__ import annotations

from typing import TypedDict

from mivern_forge.compute.records import ComputeRequest


class ComputeIdentity(TypedDict):
    world_size: int
    device_type: str
    precision: str | None


def compute_identity(request: ComputeRequest) -> ComputeIdentity:
    device = request.device_type
    if device is None:
        if request.gpus_per_node:
            raise ValueError("Resolve the GPU model before computing step identity.")
        device = "cpu"
    return {
        "world_size": request.world_size,
        "device_type": device,
        "precision": request.precision,
    }
