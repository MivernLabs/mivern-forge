from __future__ import annotations

from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from threading import Event

import pytest

from mivern_forge.compute.inventory import (
    GPU,
    GPUAllocator,
    Inventory,
    check_request,
    parse_nvidia_smi,
    probe_machine,
    visible_gpus,
)
from mivern_forge.compute.records import ComputeRequest

_RECORDED_QUERY = """0, GPU-aaaaaaaa-0000-0000-0000-000000000000, NVIDIA A100-SXM4-80GB
1, GPU-bbbbbbbb-0000-0000-0000-000000000000, NVIDIA H100 80GB HBM3
2, GPU-cccccccc-0000-0000-0000-000000000000, Tesla T4
3, GPU-dddddddd-0000-0000-0000-000000000000, NVIDIA H100 PCIe
4, GPU-eeeeeeee-0000-0000-0000-000000000000, NVIDIA A100-PCIE-40GB
"""
_GPUS = parse_nvidia_smi(_RECORDED_QUERY)


def _inventory(_: Path) -> Inventory:
    return Inventory(_GPUS, cpu=4, memory_mib=4096, disk_gib=5)


def test_visible_gpu_inventory(tmp_path: Path) -> None:
    assert [gpu.device_type for gpu in _GPUS] == ["a100-80gb", "h100", "t4", "h100", "a100-40gb"]
    assert visible_gpus(_GPUS, "GPU-ddd,1,-1,2") == (_GPUS[3], _GPUS[1])
    assert visible_gpus(_GPUS, "1, 0") == (_GPUS[1], _GPUS[0])
    assert visible_gpus(_GPUS, "") == ()
    assert visible_gpus(_GPUS, "MIG-GPU-ddd/1/2") == ()
    request = ComputeRequest(gpus_per_node=2, precision="bf16")
    result = check_request(
        request, tmp_path, probe=_inventory, environment={"CUDA_VISIBLE_DEVICES": "3,1"}
    )
    assert result.supported and result.device is not None
    assert result.device.device_type == "h100"
    assert result.request == request.model_copy(update={"device_type": "h100"})
    assert result.candidates == (_GPUS[3], _GPUS[1])
    assert dict(
        check_request(request, tmp_path, probe=_inventory, environment={}).reasons
    ).keys() == {"device_type"}


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("NVIDIA A100 80GB PCIe", "a100-80gb"),
        ("NVIDIA A100-SXM4-40GB", "a100-40gb"),
        ("NVIDIA H100-SXM5-80GB", "h100"),
        ("NVIDIA A100-PG509-200", None),
        ("NVIDIA GeForce RTX 4090", "rtx-4090"),
        ("GeForce RTX 3090", "rtx-3090"),
        ("NVIDIA GeForce RTX 4090 D", None),
        ("NVIDIA GeForce RTX 3090 Ti", None),
        ("NVIDIA GeForce RTX 5090", None),
        ("cpu", None),
    ],
)
def test_gpu_models(name: str, expected: str | None) -> None:
    (gpu,) = parse_nvidia_smi(f"0, GPU-a, {name}\n\n")
    assert gpu.device_type == expected


def test_check_reasons_per_field(tmp_path: Path) -> None:
    request = ComputeRequest(
        nodes=2,
        gpus_per_node=2,
        device_type="h100",
        cpu=5,
        memory=4097,
        local_disk=6,
        image="container",
        max_queue_time=5,
        preemptible=False,
    )
    result = check_request(
        request, tmp_path, probe=_inventory, environment={"CUDA_VISIBLE_DEVICES": "0"}
    )
    assert not result.supported
    assert result.device is None
    assert dict(result.reasons).keys() == {
        "nodes",
        "device_type",
        "cpu",
        "memory",
        "local_disk",
        "image",
        "max_queue_time",
        "preemptible",
    }


def test_native_cpu_inventory(tmp_path: Path) -> None:
    inventory = probe_machine(tmp_path)
    assert inventory.cpu is not None and inventory.cpu > 0
    assert inventory.memory_mib is not None and inventory.memory_mib > 0
    assert inventory.disk_gib is not None and inventory.disk_gib >= 0


def test_gpu_reservations_wait_and_survive_allocator(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    allocator = GPUAllocator(tmp_path)
    other_allocator = GPUAllocator(tmp_path)
    check = check_request(
        ComputeRequest(gpus_per_node=2, device_type="h100"),
        tmp_path,
        probe=_inventory,
        environment={},
    )
    reserved = allocator.acquire("first", check)
    assert reserved == (_GPUS[1], _GPUS[3])
    waiting = Event()
    reservations = other_allocator._reservations

    @contextmanager
    def observe_contention() -> Iterator[dict[str, tuple[str, ...]]]:
        with reservations() as current:
            yield current
            waiting.set()

    monkeypatch.setattr(other_allocator, "_reservations", observe_contention)
    with ThreadPoolExecutor(max_workers=1) as pool:
        result = pool.submit(other_allocator.acquire, "second", check, timeout=5)
        assert waiting.wait(3)
        assert not result.done()
        allocator.release("first")
        second: tuple[GPU, ...] = result.result(timeout=3)
        assert second == reserved
    # A new allocator sees the persisted reservation by physical UUID, even when
    # the CUDA visibility mask orders those devices differently.
    reverse_check = check_request(
        ComputeRequest(gpus_per_node=1, device_type="h100"),
        tmp_path,
        probe=_inventory,
        environment={"CUDA_VISIBLE_DEVICES": "3,1"},
    )
    with pytest.raises(TimeoutError, match="workspace GPUs"):
        GPUAllocator(tmp_path).acquire("third", reverse_check, timeout=0)
    allocator.release("second")
    assert GPUAllocator(tmp_path).acquire("third", reverse_check, timeout=0) == (_GPUS[3],)
    assert allocator.acquire("fourth", reverse_check, timeout=0) == (_GPUS[1],)
    allocator.release("third")
    assert allocator.acquire("fifth", reverse_check, timeout=0) == (_GPUS[3],)
