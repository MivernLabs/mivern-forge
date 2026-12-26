"""The user example for several machines, with the real torchrun on this machine."""

from __future__ import annotations

import json
import os
import shutil
from pathlib import Path

import pytest
import yaml
from test_remote_steps import Forge, Project, until
from test_remote_steps import forge as forge
from test_remote_steps import project as project

_EXAMPLE = Path(__file__).parents[1] / "examples/how-to/train-on-several-machines"
_GPU = """    device = torch.device("cuda", local_rank)
    torch.cuda.set_device(device)
    dist.init_process_group("nccl", device_id=device)
"""
_CPU = """    device = torch.device("cpu")
    dist.init_process_group("gloo")
"""


def _example(project: Project, changes: dict[str, str], max_duration: str) -> Path:
    """Copy the example. The nodes have no GPU for torch, so its loop uses the CPU."""
    folder = shutil.copytree(_EXAMPLE, project.root / "example")
    text = (folder / "loop.py").read_text()
    for old, new in {_GPU: _CPU, **changes}.items():
        assert text.count(old) == 1
        text = text.replace(old, new)
    (folder / "loop.py").write_text(text)
    project.provider.gpus(*["A10"] * 4)
    pipeline = folder / "train.yaml"
    document = yaml.safe_load(pipeline.read_text())
    document["steps"]["model"]["compute"]["max_duration"] = max_duration
    pipeline.write_text(yaml.safe_dump(document))
    return pipeline


def test_plan_of_the_example(project: Project, forge: Forge) -> None:
    folder = shutil.copytree(_EXAMPLE, project.root / "example")
    shown = forge("plan", str(folder / "train.yaml"), "--profile", str(folder / "modal.yaml"))
    *notes, plan = shown.splitlines()[1:] + shown.splitlines()[:1]
    assert notes == [
        "forge: model runs on Modal, with its files in Volume my-forge-files "
        "(2 nodes with 4 a10 GPUs each)",
        "forge: Forge uploads input values of model to the Volume, unless it is there",
    ]
    assert json.loads(plan)["steps"]["model"]["compute"]["world_size"] == 8


def test_train_and_resume_on_two_nodes(project: Project, forge: Forge) -> None:
    torch = pytest.importorskip("torch")
    start = "        optimizer.zero_grad()\n"
    failure = '        if start == 0 and step == 60:\n            raise ValueError("Stop here")\n'
    pipeline = _example(project, {start: failure + start}, "2m")

    place = ("--workspace", str(project.workspace))
    profile = ("--profile", str(project.root / "profile.yaml"), "--allow-modal")
    failed = forge("run", str(pipeline), "--run-id", "one", *place, *profile, code=1)
    assert "Step model failed" in failed
    (record,) = project.provider.root.glob("volume/attempts/*/gen-*/checkpoints/*/checkpoint.json")
    assert record.parent.name == "step-50"
    saved = sorted(path.name for path in (record.parent / "files").iterdir())
    assert saved == [f"rank-{rank}.pt" for rank in range(8)]

    forge("retry", "one", "model", "--allow-modal", *place)
    model = torch.load(project.payload("model"))
    assert model["weight"].item() == pytest.approx(3.0, abs=0.01)
    call = max((project.provider.root / "jobs").iterdir(), key=lambda path: path.stat().st_mtime)
    output = project.provider.output(call.name)
    assert "Process 0 of 8 starts after step 50" in output
    assert "[node 1] Process 7 of 8 starts after step 50" in output


def test_a_time_limit_ends_every_process_of_torchrun(project: Project, forge: Forge) -> None:
    pytest.importorskip("torch")
    pids = project.root / "pids"
    pids.mkdir()
    start = "    values = json.loads("
    sleep = (
        f"    Path({str(pids)!r}, str(os.getpid())).touch()\n    __import__('time').sleep(300)\n"
    )
    pipeline = _example(project, {start: sleep + start}, "50s")
    profile = ("--profile", str(project.root / "profile.yaml"), "--allow-modal")
    place = ("--workspace", str(project.workspace))
    forge("run", str(pipeline), "--run-id", "one", *place, *profile, code=1)
    assert project.causes("model") == [("first", "failed")]
    started = [int(path.name) for path in pids.iterdir()]
    assert len(started) == 8
    until(lambda: not any(map(_alive, started)))


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True
