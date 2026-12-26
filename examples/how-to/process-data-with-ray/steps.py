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
