import json
import os
import subprocess
import sys
from pathlib import Path

from mivern_forge import FileExport, current_task_context


def load() -> list[float]:
    return [1.0, 2.0, 3.0, 6.0]


def fit(values: list[float], steps: int) -> FileExport:
    """Train on every node. Forge calls this once on each of them."""
    env = os.environ
    workdir = current_task_context().workdir
    data, model = workdir / "values.json", workdir / "model.pt"
    data.write_text(json.dumps(values), encoding="utf-8")
    launcher = [
        *(sys.executable, "-m", "torch.distributed.run"),
        f"--nnodes={env['FORGE_NUM_NODES']}",
        f"--node-rank={env['FORGE_NODE_RANK']}",
        f"--nproc-per-node={env['FORGE_PROCS_PER_NODE']}",
        f"--master-addr={env['FORGE_MAIN_ADDR']}",
        f"--master-port={env['FORGE_MAIN_PORT']}",
        "--run-path",  # Keeps the processes in the group that Forge stops.
    ]
    loop = str(Path(__file__).with_name("loop.py"))
    subprocess.run([*launcher, loop, str(data), str(model), str(steps)], check=True)
    # Only node 0 has the file, and Forge keeps only what node 0 returns.
    return FileExport(model)
