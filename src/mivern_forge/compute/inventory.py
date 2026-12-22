"""Local compute inventory, feasibility checks and workspace GPU reservations."""

from __future__ import annotations

import csv
import fcntl
import os
import re
import shutil
import subprocess
import sys
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

from pydantic import TypeAdapter

from mivern_forge.compute.records import ComputeRequest, Device, write_atomic
from mivern_forge.pipeline.artifacts import canonical_bytes


@dataclass(frozen=True)
class GPU:
    index: int
    uuid: str
    name: str
    device_type: str | None


@dataclass(frozen=True)
class Inventory:
    gpus: tuple[GPU, ...]
    cpu: int | None
    memory_mib: int | None
    disk_gib: int | None


InventoryProbe = Callable[[Path], Inventory]
_PRECISIONS: Mapping[str, frozenset[str]] = {
    "cpu": frozenset(("fp32", "fp64")),
    "t4": frozenset(("fp32", "fp16")),
    **{
        name: frozenset(("fp32", "fp16", "bf16", "tf32"))
        for name in (
            *("a10", "a10g", "a100-40gb", "a100-80gb", "l4", "l40", "l40s", "h100", "h200"),
            *("b200", "b300", "rtx-pro-6000"),
        )
    },
}


def supports_precision(device_type: str, precision: str) -> bool:
    return precision in _PRECISIONS.get(device_type, frozenset())


def parse_nvidia_smi(output: str) -> tuple[GPU, ...]:
    devices = []
    for index, uuid, name in csv.reader(output.strip().splitlines(), skipinitialspace=True):
        model = re.sub(r"^(NVIDIA|Tesla) +", "", name, flags=re.IGNORECASE).lower()
        family, *variant = re.split(r"[- ]", model)
        if family == "a100":
            family = next((f"a100-{size}" for size in variant if size in ("40gb", "80gb")), family)
        elif family == "rtx":
            family = "-".join((family, *variant[:2]))
        device_type = family if family != "cpu" and family in _PRECISIONS else None
        devices.append(GPU(int(index), uuid, name, device_type))
    if len({gpu.index for gpu in devices}) != len(devices) or len(
        {gpu.uuid for gpu in devices}
    ) != len(devices):
        raise ValueError("Duplicate GPU in nvidia-smi inventory")
    return tuple(devices)


def visible_gpus(gpus: Sequence[GPU], mask: str | None) -> tuple[GPU, ...]:
    if mask is None:
        return tuple(gpus)
    visible: list[GPU] = []
    for token in map(str.strip, mask.split(",")):
        matches = [
            gpu
            for gpu in gpus
            if token == str(gpu.index) or (token.startswith("GPU-") and gpu.uuid.startswith(token))
        ]
        if len(matches) != 1 or matches[0] in visible:
            break
        visible.append(matches[0])
    return tuple(visible)


def _machine_memory() -> int | None:
    try:
        if sys.platform == "darwin":
            return int(subprocess.check_output(("/usr/sbin/sysctl", "-n", "hw.memsize"), timeout=5))
        return os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE")
    except (OSError, ValueError, subprocess.SubprocessError):
        return None


def probe_machine(folder: Path) -> Inventory:
    try:
        gpu_output = subprocess.check_output(
            ("nvidia-smi", "--query-gpu=index,uuid,name", "--format=csv,noheader"),
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=5,
        )
        gpus = parse_nvidia_smi(gpu_output)
    except (OSError, ValueError, subprocess.SubprocessError):
        gpus = ()
    memory = _machine_memory()
    if sys.platform == "linux":
        cpu = len(os.sched_getaffinity(0))
    else:
        cpu = os.cpu_count()
    try:
        disk = shutil.disk_usage(folder).free // 2**30
    except OSError:
        disk = None
    return Inventory(gpus, cpu, memory // 2**20 if memory and memory > 0 else None, disk)


@dataclass(frozen=True)
class RequestCheck:
    """A supported check has the request with its GPU model filled in, for keys and launches."""

    request: ComputeRequest | None
    device: Device | None
    candidates: tuple[GPU, ...]
    reasons: tuple[tuple[str, str], ...]

    @property
    def supported(self) -> bool:
        return not self.reasons


def check_request(
    request: ComputeRequest,
    folder: Path,
    *,
    probe: InventoryProbe = probe_machine,
    environment: Mapping[str, str] = os.environ,
) -> RequestCheck:
    inventory = probe(folder)
    gpus = visible_gpus(inventory.gpus, environment.get("CUDA_VISIBLE_DEVICES"))
    reasons: list[tuple[str, str]] = []
    if request.nodes != 1:
        reasons.append(("nodes", "Local compute supports one node"))
    if request.gpus_per_node > 8:
        reasons.append(("gpus_per_node", "The compute contract supports at most eight GPUs"))
    if request.image is not None:
        reasons.append(("image", "A compute image requires a profile"))
    for field in ("max_queue_time", "placement", "preemptible"):
        if getattr(request, field) is not None:
            reasons.append((field, "This setting does not apply to local compute"))
    if request.resume_checkpoint is not None:
        reasons.append(("resume_checkpoint", "Local compute cannot resume a checkpoint yet"))
    for field, floor, capacity, unit in (
        ("cpu", request.cpu, inventory.cpu, "cores"),
        ("memory", request.memory, inventory.memory_mib, "MiB"),
        ("local_disk", request.local_disk, inventory.disk_gib, "GiB"),
    ):
        if floor is not None and (capacity is None or floor > capacity):
            message = (
                f"Available capacity is {capacity} {unit}"
                if capacity is not None
                else ("Machine capacity could not be measured")
            )
            reasons.append((field, message))

    device_type = request.device_type
    candidates: tuple[GPU, ...] = ()
    if request.gpus_per_node == 0:
        device_type = device_type or "cpu"
        if device_type != "cpu":
            reasons.append(("device_type", "A CPU step requires device_type cpu"))
    elif not gpus:
        reasons.append(("gpus_per_node", "No GPUs are visible"))
    else:
        models = {gpu.device_type for gpu in gpus}
        if device_type is None and len(models) == 1:
            device_type = next(iter(models))
        if device_type is None:
            reasons.append(("device_type", "Choose a recognized model from the visible GPUs"))
        else:
            candidates = tuple(gpu for gpu in gpus if gpu.device_type == device_type)
            if not candidates:
                reasons.append(("device_type", f"No visible GPU has model {device_type}"))
            elif len(candidates) < request.gpus_per_node:
                reasons.append(
                    ("gpus_per_node", f"Only {len(candidates)} visible GPUs match {device_type}")
                )
    if (
        request.precision is not None
        and device_type is not None
        and not supports_precision(device_type, request.precision)
    ):
        reasons.append(
            ("precision", f"Precision {request.precision} is unsupported for this device")
        )

    if device_type is None or reasons:
        return RequestCheck(None, None, candidates, tuple(reasons))
    device = Device(
        device_type=device_type, count=request.gpus_per_node, world_size=request.world_size
    )
    resolved = request.model_copy(update={"device_type": device_type})
    return RequestCheck(resolved, device, candidates, ())


class GPUAllocator:
    """Reserve physical GPU UUIDs until the caller proves the attempt has ended."""

    def __init__(self, workspace: Path) -> None:
        self._lock = workspace / "compute-gpus.lock"
        self._file = workspace / "compute-gpus.json"
        self._schema = TypeAdapter(dict[str, tuple[str, ...]])

    @contextmanager
    def _reservations(self) -> Iterator[dict[str, tuple[str, ...]]]:
        # The lock file has a stable inode. Only the reservations file is replaced.
        with self._lock.open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            try:
                reservations = self._schema.validate_json(self._file.read_bytes())
            except FileNotFoundError:
                reservations = {}
            yield reservations

    def acquire(
        self, execution_key: str, check: RequestCheck, *, timeout: float | None = None
    ) -> tuple[GPU, ...]:
        if not check.supported or check.device is None:
            raise ValueError("Check the compute request before reserving GPUs")
        count = check.device.count
        if count == 0:
            return ()
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            with self._reservations() as reservations:
                if execution_key in reservations:
                    raise ValueError("This execution key already reserves GPUs")
                reserved = {uuid for uuids in reservations.values() for uuid in uuids}
                free = tuple(gpu for gpu in check.candidates if gpu.uuid not in reserved)
                if len(free) >= count:
                    selected = free[:count]
                    reservations[execution_key] = tuple(gpu.uuid for gpu in selected)
                    write_atomic(self._file, canonical_bytes(reservations))
                    return selected
            remaining = None if deadline is None else deadline - time.monotonic()
            if remaining is not None and remaining <= 0:
                raise TimeoutError("Waiting for workspace GPUs")
            time.sleep(0.05 if remaining is None else min(0.05, remaining))

    def release(self, execution_key: str) -> None:
        """Call only after the attempt could not start or its processes are gone."""
        with self._reservations() as reservations:
            if execution_key in reservations:
                del reservations[execution_key]
                write_atomic(self._file, canonical_bytes(reservations))

    def release_all_except(self, execution_keys: set[str]) -> None:
        """Drop what a stopped Forge process left. The caller holds the workspace lock."""
        if not self._file.exists():
            return
        with self._reservations() as reservations:
            kept = {key: uuids for key, uuids in reservations.items() if key in execution_keys}
            if kept != reservations:
                write_atomic(self._file, canonical_bytes(kept))
