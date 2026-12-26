---
title: Process data with Ray Data
description: Transform batches across local input files and save a Parquet summary from a Forge step.
---

Use [`each`](https://docs.mivern.ai/forge/guides/run-a-step-for-each-file) when each input can be processed and reused independently. Use [datatrove](https://docs.mivern.ai/forge/guides/clean-text-with-datatrove) for text filtering and corpus deduplication. Use Ray Data when you need batch processing with worker-local setup and an operation across files, such as grouping all rows by site.

## What you need

[Install Forge](https://docs.mivern.ai/forge/getting-started/install), then add Ray Data to the same environment. The Ray Data dependencies include NumPy and PyArrow.

```bash
uv pip install 'ray[data]==2.61.0'
```

Copy the example from your [copy of the repository](https://docs.mivern.ai/forge/getting-started/install#get-the-examples). Run the commands below from the copied folder.

```bash
cp -R examples/how-to/process-data-with-ray my-ray-summary
cd my-ray-summary
```

The two JSONL files hold six readings from three sites. Each file has readings from some of the same sites.

## Write the step and pipeline

Ray Data reads both shards and passes NumPy batches to the `Calibrate` actor. Each actor loads its calibration array once. The array stands in for model weights and requires no download. Ray Data then sums the calibrated readings across both files by site.

[`examples/how-to/process-data-with-ray/steps.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/process-data-with-ray/steps.py)
```python
"""Calibrate sensor readings and sum them by site with Ray Data."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from mivern_forge import DirectoryExport, current_task_context

if TYPE_CHECKING:
    import numpy as np
    from numpy.typing import NDArray


def summarize(shards: list[str], cpus: int) -> DirectoryExport:
    import numpy as np
    import pyarrow as pa
    import pyarrow.parquet as pq
    import ray
    import ray.data

    sources = [str(Path(__file__).resolve().parent / name) for name in shards]
    output = current_task_context().workdir / "summary"
    if ray.is_initialized():
        raise RuntimeError("This step needs its own local Ray cluster")

    # A function-local class travels by value to workers that cannot import this YAML step.
    class Calibrate:
        def __init__(self) -> None:
            self.scales = np.array([2, 3], dtype=np.int64)

        def __call__(self, batch: dict[str, NDArray[np.generic]]) -> dict[str, NDArray[np.generic]]:
            channels = batch["channel"]
            if ((channels < 0) | (channels >= len(self.scales))).any():
                raise ValueError("Unknown sensor channel")
            return {"site": batch["site"], "calibrated": self.scales[channels] * batch["reading"]}

    try:
        ray.init(
            address="local", include_dashboard=False, num_cpus=cpus, object_store_memory=96 << 20
        )
        readings = ray.data.read_json(sources)
        calibrated = readings.map_batches(
            Calibrate, batch_format="numpy", compute=ray.data.ActorPoolStrategy(size=1)
        )
        totals = calibrated.groupby("site").sum("calibrated")
        # The summary is small enough to collect and write as one ordered file.
        rows = sorted(totals.take_all(), key=lambda row: row["site"])
        output.mkdir()
        pq.write_table(pa.Table.from_pylist(rows), output / "by-site.parquet")
    finally:
        ray.shutdown()

    return DirectoryExport(output)
```

Forge checks the files named in `code_dependencies` and records the installed packages. The `compute` block requests a local process and sets a five-minute time limit. The `cpus` input fixes the number of CPUs Ray schedules on this machine.

[`examples/how-to/process-data-with-ray/summarize.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/process-data-with-ray/summarize.yaml)
```yaml
apiVersion: mivern.forge/v1
kind: Pipeline
name: process-data-with-ray
steps:
  summarize:
    operation: {python: ./steps.py:summarize}
    inputs: {shards: [raw/readings-00.jsonl, raw/readings-01.jsonl], cpus: 2}
    code_dependencies: [raw/readings-00.jsonl, raw/readings-01.jsonl]
    packages: [ray, numpy, pyarrow]
    cache: reuse
    replay_safe: true
    compute: {cpu: 2, max_duration: 5m}
```

## Plan, run, and verify reuse

```bash
forge plan summarize.yaml
forge run summarize.yaml --run-id first
forge run summarize.yaml --run-id second
```

The plan places `summarize` in its own local process. The first run creates a directory artifact containing `by-site.parquet`. Forge records a hash for that file. The second run verifies and reuses the artifact. A change to either input shard changes the step's identity.

This command prints the result from the first run.

```bash
python -c '
from pathlib import Path
import pyarrow.parquet as pq
from mivern_forge import Workspace

step = Workspace(".forge").run("first").steps["summarize"]
path = Path(".forge/artifacts", step.result.outputs["result"].path, "payload/by-site.parquet")
print(pq.read_table(path).to_pylist())
'
```

```text
[{'site': 'east', 'sum(calibrated)': 21}, {'site': 'north', 'sum(calibrated)': 18}, {'site': 'west', 'sum(calibrated)': 28}]
```

Ray can emit rows out of order, and its default Parquet filenames contain a generated ID. This step collects the three totals, sorts them by site and uses PyArrow to write one file with a fixed name. With the same installed packages and inputs, fresh runs of this example produced identical Parquet bytes. Reuse verifies the saved artifact and skips the Ray job entirely.

## Local processes and files

- `ray.init(address="local", include_dashboard=False)` starts a new cluster on this machine even when `RAY_ADDRESS` is set. The step calls `ray.shutdown()` in `finally`. On macOS, all observed Ray processes exited after success or a worker exception.
- Keep the [local compute block](https://docs.mivern.ai/forge/guides/local-compute) to give the step a Forge time limit. Forge stops the process group and any detached processes whose `FORGE_EXECUTION_KEY` it can read. On macOS, the Ray worker and raylet exited after Ctrl-C and after a time limit. Ray's dashboard and runtime environment agents sometimes outlived Forge. After one time limit, both agents took about 60 seconds to exit.
- The Parquet output stays in the Forge step's working directory until Forge publishes it. Ray creates its session directory and logs under `/tmp/ray` by default and leaves them after shutdown. Keep Ray's temporary path short on macOS. Ray rejects Unix socket paths over 103 bytes there. [Ray configuration](https://docs.ray.io/en/latest/core/configure.html).
- Ray 2.61 enables token authentication by default. A new local cluster creates `~/.ray/auth_token` if a token is missing and no alternate source is configured. The Ray 2.61 release wheel disables usage-statistics reporting when `ray.init()` starts a local cluster. [Ray token authentication](https://docs.ray.io/en/latest/core/internals/token-authentication.html).

## Limits

The example collects the grouped result in driver memory. Keep that result small if you adapt the step to more input rows. `object_store_memory` gives Ray 96 MiB of shared memory, which fits these six rows. Remove that argument for real data, and Ray sizes its object store from the memory of the machine. Forge defaults to 512 MiB and 4,096 files per directory export.

This example uses one machine. Forge supports steps on several machines only on Modal with GPUs. Ray across those machines is untested. [Forge limits](https://docs.mivern.ai/forge/reference/limits).
