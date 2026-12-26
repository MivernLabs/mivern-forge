"""The training loop. torchrun starts one process of it for each GPU of each node."""

import json
import os
import sys
from pathlib import Path

import torch
import torch.distributed as dist
from torch.nn.parallel import DistributedDataParallel

from mivern_forge import complete_checkpoint


def main(data: Path, model_file: Path, steps: int) -> None:
    local_rank = int(os.environ["LOCAL_RANK"])
    if torch.cuda.is_available():
        device = torch.device("cuda", local_rank)
        torch.cuda.set_device(device)
        dist.init_process_group("nccl", device_id=device)
    else:
        device = torch.device("cpu")
        dist.init_process_group("gloo")
    rank, world_size = dist.get_rank(), dist.get_world_size()
    values = json.loads(data.read_text(encoding="utf-8"))
    target = torch.tensor([values[rank % len(values)]], device=device)

    model = DistributedDataParallel(torch.nn.Linear(1, 1, bias=False).to(device))
    optimizer = torch.optim.SGD(model.parameters(), lr=0.1)
    start = 0
    if resume := os.environ.get("FORGE_RESUME_DIR"):
        state = torch.load(Path(resume, f"rank-{rank}.pt"), map_location=device)
        model.module.load_state_dict(state["model"])
        optimizer.load_state_dict(state["optimizer"])
        start = state["step"]
    print(f"Process {rank} of {world_size} starts after step {start}")

    for step in range(start + 1, steps + 1):
        optimizer.zero_grad()
        loss = (model(torch.ones(1, device=device)) - target).square().mean()
        loss.backward()
        optimizer.step()
        if step % 50 == 0:
            state = {"model": model.module.state_dict(), "optimizer": optimizer.state_dict()}
            save({**state, "step": step}, rank, local_rank)

    if rank == 0:
        torch.save(model.module.state_dict(), model_file)
    dist.destroy_process_group()


def save(state: dict[str, object], rank: int, local_rank: int) -> None:
    """Write one file for each process, then complete the checkpoint once on each node."""
    folder = Path(os.environ["FORGE_CHECKPOINT_DIR"], f"step-{state['step']}")
    folder.mkdir(exist_ok=True)
    torch.save(state, folder / f"rank-{rank}.pt")
    dist.barrier()  # Every process on every node has written its file.
    if local_rank == 0:
        complete_checkpoint(folder)


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]), int(sys.argv[3]))
