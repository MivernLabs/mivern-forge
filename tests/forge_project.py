"""A project whose Forge commands run in processes of their own, as those of a user do."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import yaml

from mivern_forge import Workspace
from mivern_forge.workspace import RunRecord


class ForgeProject:
    def __init__(self, folder: Path, steps: str) -> None:
        self.root = folder / "project"
        self.workspace = folder / "runs"
        self.root.mkdir()
        self.write(steps)

    def write(self, steps: str) -> None:
        (self.root / "steps.py").write_text(steps, encoding="utf-8")

    def pipeline(self, **steps: dict[str, Any]) -> None:
        """Write the pipeline. YAML keeps the order that a dictionary has here."""
        document = {
            "apiVersion": "mivern.forge/v1",
            "kind": "Pipeline",
            "name": "x",
            "steps": {
                name: {**step, "operation": {"python": f"./steps.py:{step['operation']}"}}
                for name, step in steps.items()
            },
        }
        text = yaml.safe_dump(document, sort_keys=False)
        (self.root / "pipeline.yaml").write_text(text, encoding="utf-8")

    def forge(self, command: str, *arguments: str, code: int = 0, seed: int = 0) -> str:
        """Return the output, and the errors after it. ``seed`` gives sets another order."""
        ended = subprocess.run(
            (sys.executable, "-m", "mivern_forge", command, *arguments)
            + ("--workspace", str(self.workspace)),
            cwd=self.root,
            env={**os.environ, "PYTHONHASHSEED": str(seed)},
            capture_output=True,
            text=True,
            timeout=100,
        )
        assert ended.returncode == code, (ended.stdout, ended.stderr)
        return ended.stdout + ended.stderr

    def run(self, run_id: str, *options: str, code: int = 0, seed: int = 0) -> str:
        return self.forge(
            "run", "pipeline.yaml", "--run-id", run_id, *options, code=code, seed=seed
        )

    def refused(self, command: str = "plan") -> str:
        """Return the message of a command that starts nothing."""
        output = self.forge(command, "pipeline.yaml", code=1)
        assert "Traceback" not in output
        return output

    def record(self, run_id: str) -> RunRecord:
        return Workspace(self.workspace).run(run_id)

    def value(self, run_id: str, step: str) -> Any:
        result = self.record(run_id).steps[step].result
        assert result is not None
        folder = self.workspace / "artifacts" / result.outputs["result"].path / "payload"
        (payload,) = folder.iterdir()
        return json.loads(payload.read_text(encoding="utf-8"))

    def ran(self, run_id: str) -> set[str]:
        """Name the steps that started in this run."""
        steps = self.record(run_id).steps
        return {name for name, step in steps.items() if step.attempts}
