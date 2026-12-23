import json
import os
from pathlib import Path

from mivern_forge import complete_checkpoint

READY = Path(__file__).with_name("ready.txt")


def train(values: list[float], steps: int) -> float:
    weight, start = 0.0, 0
    if resume := os.environ.get("FORGE_RESUME_DIR"):
        state = json.loads(Path(resume, "state.json").read_text(encoding="utf-8"))
        weight, start = state["weight"], state["step"]
    print(f"Training starts after step {start}")
    for step in range(start + 1, steps + 1):
        if step == 60 and not READY.exists():
            raise RuntimeError("Waiting for ready.txt")
        weight -= 0.1 * (weight - sum(values) / len(values))
        if step % 25 == 0:
            save(step, weight)
    return round(weight, 3)


def save(step: int, weight: float) -> None:
    folder = Path(os.environ["FORGE_CHECKPOINT_DIR"], f"step-{step}")
    folder.mkdir()
    state = {"step": step, "weight": weight}
    (folder / "state.json").write_text(json.dumps(state), encoding="utf-8")
    complete_checkpoint(folder)
