---
title: Process data with Ray Data
description: Transform batches across local input files and save a Parquet summary from a Forge step.
---

Run Ray Data inside a Forge step to transform batches across local input files and save a Parquet summary. Forge tracks your inputs, hashes the output file, and reuses the result on later runs.

Choose Ray Data when you need batch processing with worker-local setup and an operation across files, such as grouping all rows by site. If you can process and reuse each file on its own, use `each` as shown in [Run a step for each file](https://docs.mivern.ai/forge/guides/run-a-step-for-each-file). For text filtering and corpus deduplication, see [Clean and deduplicate text with datatrove](https://docs.mivern.ai/forge/guides/clean-text-with-datatrove).

## What you need

[Install Forge](https://docs.mivern.ai/forge/getting-started/install), then add Ray Data to the same environment:

```bash
uv pip install 'ray[data]==2.61.0'
```

The Ray Data dependencies include NumPy and PyArrow.

From your [copy of the repository](https://docs.mivern.ai/forge/getting-started/install#get-the-examples), copy `examples/how-to/process-data-with-ray` to a working folder. Run the commands below from that folder:

```bash
cp -R examples/how-to/process-data-with-ray my-ray-summary
cd my-ray-summary
```

The two JSONL files hold six readings from three sites. Each file has readings from some of the same sites.

## Write the step and pipeline

Ray Data reads both shards and passes NumPy batches to the `Calibrate` actor. Each actor loads its calibration array once. The array stands in for model weights and needs no download. Ray Data then sums the calibrated readings across both files by site.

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
        # Ray's default of 200 partitions is far more than three groups on two CPUs need.
        totals = calibrated.groupby("site", num_partitions=cpus).sum("calibrated")
        # The summary is small enough to collect and write as one ordered file.
        rows = sorted(totals.take_all(), key=lambda row: row["site"])
        output.mkdir()
        pq.write_table(pa.Table.from_pylist(rows), output / "by-site.parquet")
    finally:
        ray.shutdown()

    return DirectoryExport(output)
```

Forge checks the content of the files named in `code_dependencies` and records the installed packages. The `shards` input holds only file names, so name every shard in both lists. If a file is only in `shards`, Forge does not see a change to its content and reuses the old result.

The `compute` block requests a local process and sets a five-minute time limit. Its `cpu` value is the minimum the machine must have, and Forge does not cap what the step uses. The `cpus` input sets the number of CPUs Ray schedules, so keep the two numbers equal.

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

Plan the pipeline, run it, and run it again with a new run ID to verify reuse:

```bash
forge plan summarize.yaml
forge run summarize.yaml --run-id first
forge run summarize.yaml --run-id second
```

The plan places `summarize` in its own local process. The first run creates a directory artifact containing `by-site.parquet`. Forge records a hash for that file. The second run verifies and reuses the artifact. Changing either of the two shards changes the step's identity.

Print the result from the first run:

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

Ray can emit rows out of order. Its default Parquet filenames also contain a generated ID. This step collects the three totals, sorts them by site, and uses PyArrow to write one file with a fixed name. With the same installed packages and inputs, fresh runs of this example produced identical Parquet bytes. Reuse verifies the saved artifact and skips the Ray job entirely.

## Local processes and files

- Start Ray with `ray.init(address="local", include_dashboard=False)` so the step creates a new cluster on this machine even when `RAY_ADDRESS` is set.
- Call `ray.shutdown()` in a `finally` block so Ray shuts down after success or an error. On macOS and Linux, all observed Ray processes exited after success.
- Keep the [local compute block](https://docs.mivern.ai/forge/guides/local-compute) to give the step a Forge time limit. Forge stops the process group and any detached processes whose `FORGE_EXECUTION_KEY` it can read. On macOS, the Ray worker and raylet exited after Ctrl-C and after a time limit. Two small helper processes, Ray's dashboard and runtime environment agents, sometimes stayed. In one measured run they exited on their own after about 60 seconds. On Linux, one run of each case left no process.
- Keep the compute block also when you run the pipeline from your own script or notebook. Importing Ray adds two bundled packages to the list of installed packages that Forge checks. With a compute block, the step imports Ray in its own process. Without one, the next run in the same Python process repeats the step instead of reusing its result.
- Keep Ray's temporary path short. Ray rejects Unix socket paths over 103 bytes on macOS and 107 bytes on Linux. By default, Ray creates its session directory and logs under `/tmp/ray` and leaves them after shutdown. On Linux, it uses the `ray` folder in `TMPDIR` when that variable is set. See [Ray configuration](https://docs.ray.io/en/latest/core/configure.html) for details.
- Write step outputs inside the Forge step's working directory. Forge keeps the Parquet output there until Forge publishes it.
- Ray 2.61 uses token authentication for local clusters by default. If a token is missing and you configure no alternate source, a new local cluster creates `~/.ray/auth_token`. See [Ray token authentication](https://docs.ray.io/en/latest/core/internals/token-authentication.html) for details.
- The Ray 2.61 release wheel disables usage-statistics reporting when `ray.init()` starts a local cluster.

## Limits

This example collects the grouped result in driver memory. Keep that result small if you process more input rows. Two settings fit only this small example:

- `object_store_memory` sets 96 MiB of shared memory. Remove it for real data so Ray chooses a size from the machine's memory. On macOS, Ray chooses at most 2 GiB.
- `num_partitions` splits the grouping into as many parts as there are CPUs. Raise it when one part no longer fits in the memory of one worker.

Use `code_dependencies` only for small local files. For larger data, fetch pinned files with [`HubAdapter`](https://docs.mivern.ai/forge/guides/fetch-from-the-hub) or read Parquet shards with [`ParquetAdapter`](https://docs.mivern.ai/forge/guides/bind-a-dataset).

Forge defaults to 512 MiB and 4,096 files per directory export. This example uses one machine. Forge supports steps on several machines only on Modal with GPUs. Ray across those machines is untested. See [Forge limits](https://docs.mivern.ai/forge/reference/limits) for the full reference.
