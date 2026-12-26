"""The user example for several machines, with the real torchrun on this machine."""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest
import yaml
from test_remote_steps import Forge, Project
from test_remote_steps import forge as forge
from test_remote_steps import project as project

_EXAMPLE = Path(__file__).parents[1] / "examples/how-to/train-on-several-machines"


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
    folder = shutil.copytree(_EXAMPLE, project.root / "example")
    loop = folder / "loop.py"
    start = "        optimizer.zero_grad()\n"
    failure = '        if start == 0 and step == 60:\n            raise ValueError("Stop here")\n'
    text = loop.read_text()
    assert text.count(start) == 1
    loop.write_text(text.replace(start, failure + start))
    # The nodes have no GPU for torch, so the loop uses the CPU.
    project.provider.gpus(*["A10"] * 4)
    pipeline = folder / "train.yaml"
    document = yaml.safe_load(pipeline.read_text())
    document["steps"]["model"]["compute"]["max_duration"] = "2m"
    pipeline.write_text(yaml.safe_dump(document))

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
