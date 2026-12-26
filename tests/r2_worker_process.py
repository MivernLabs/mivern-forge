"""Run the wrapper of one job against the loopback server, as a worker does."""

from __future__ import annotations

import os
import sys
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch

import mivern_forge
from mivern_forge.compute import r2_objects
from mivern_forge.compute.r2_access import WorkerAccess
from mivern_forge.compute.r2_objects import R2Bucket
from mivern_forge.compute.r2_worker import R2StartMarkers, R2WorkerFiles
from mivern_forge.compute.remote import FORGE_FOLDER
from mivern_forge.compute.remote_worker import run_attempt

if __name__ == "__main__":
    # The worker has the files of the job and, next to them, its task and its keys.
    worker, endpoint, part_bytes = Path(sys.argv[1]), sys.argv[2], int(sys.argv[3])
    forge = worker / "job" / FORGE_FOLDER
    assert Path(mivern_forge.__file__).is_relative_to(forge), "The worker runs another Forge"
    patch.object(R2Bucket, "endpoint", endpoint).start()
    patch.object(r2_objects, "_PART_BYTES", part_bytes).start()
    access = WorkerAccess.model_validate_json((worker / "access.json").read_bytes())
    run_attempt(
        (worker / "task.json").read_text(encoding="utf-8"),
        R2WorkerFiles(access, worker),
        R2StartMarkers(access),
        "instance-1",
        clock=lambda: datetime.now(UTC),
        environment=dict(os.environ),
    )
