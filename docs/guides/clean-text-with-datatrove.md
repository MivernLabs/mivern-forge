# Clean and deduplicate text with datatrove

Use this guide when you want to filter or deduplicate text files with Hugging Face
[datatrove](https://github.com/huggingface/datatrove) inside a Forge step. Record-level filtering
and whole-corpus deduplication belong in a data engine such as datatrove. Forge runs that engine
inside a step, checks every output file, and reuses the verified directory on later runs.

The example runs locally in a few seconds on 12 short JSONL notes with no downloads and no Hub
token.

## What you need

- Install the base Forge package by following [Installation](../getting-started/installation.md) on
  macOS or Linux with Python 3.11 or later. Forge does not include datatrove in its base install or
  in an extra.
- Install datatrove and the packages that its JSONL and deduplication modules import into the same
  virtual environment:

  ```bash
  uv pip install --exclude-newer '7 days' --python .venv/bin/python \
    'datatrove==0.11.0' 'orjson==3.13.0' 'regex==2026.12.10' 'tokenizers==0.23.3'
  source .venv/bin/activate
  ```

  `JsonlReader` and `JsonlWriter` require `orjson`. Importing from `datatrove.pipeline.dedup` loads
  `regex` and `tokenizers`. The example uses SHA-1 hashing (`HashConfig(hash_fc="sha1")`), so it
  does not need `xxhash`.

## Copy the example folder

Copy `examples/how-to/clean-text-with-datatrove/` to a new folder outside the Forge checkout so
`.forge` stays out of the repository:

```bash
cp -R examples/how-to/clean-text-with-datatrove my-datatrove-clean
cd my-datatrove-clean
```

The folder holds four files:

- [`clean.yaml`](../../examples/how-to/clean-text-with-datatrove/clean.yaml) declares the two-step
  pipeline.
- [`steps.py`](../../examples/how-to/clean-text-with-datatrove/steps.py) defines `clean` and
  `report`.
- [`raw/notes-00.jsonl`](../../examples/how-to/clean-text-with-datatrove/raw/notes-00.jsonl) and
  [`raw/notes-01.jsonl`](../../examples/how-to/clean-text-with-datatrove/raw/notes-01.jsonl) hold
  12 fictional garden notes across two shards. Four notes fail the length or draft filters, and two
  are exact duplicates (one within a shard and one across shards).

The commands in this guide ran on an Apple silicon Mac with Python 3.11.15, `mivern-forge` 0.1.0,
`datatrove` 0.11.0, `orjson` 3.13.0, `regex` 2026.12.10, and `tokenizers` 0.23.3.

## Step 1. Inspect the step functions and pipeline

Open [`examples/how-to/clean-text-with-datatrove/steps.py`](../../examples/how-to/clean-text-with-datatrove/steps.py):

```python title="examples/how-to/clean-text-with-datatrove/steps.py"
"""Filter and deduplicate local JSONL notes with datatrove inside a Forge step."""

from __future__ import annotations

import json
from operator import attrgetter
from pathlib import Path

from mivern_forge import DirectoryExport, current_task_context


def clean(raw_dir: str, start_method: str = "forkserver") -> DirectoryExport:
    from datatrove.executor.local import LocalPipelineExecutor
    from datatrove.pipeline.dedup.exact_dedup import (
        ExactDedupConfig,
        ExactDedupFilter,
        ExactDedupSignature,
        ExactFindDedups,
    )
    from datatrove.pipeline.filters import RegexFilter
    from datatrove.pipeline.readers import JsonlReader
    from datatrove.pipeline.writers import JsonlWriter
    from datatrove.utils.hashing import HashConfig

    source = Path(raw_dir)
    if not source.is_absolute():
        source = Path(__file__).resolve().parent / source

    workdir = current_task_context().workdir
    filtered_dir = workdir / "filtered"
    signatures_dir = workdir / "signatures"
    duplicates_dir = workdir / "duplicates"
    output_dir = workdir / "cleaned"
    logs_dir = workdir / "datatrove-logs"

    LocalPipelineExecutor(
        pipeline=[
            JsonlReader(str(source), add_file_path=False),
            RegexFilter(r"^\s*(?:\S+\s+){0,4}\S*\s*$"),
            RegexFilter(r"^DRAFT:"),
            JsonlWriter(str(filtered_dir), compression=None),
        ],
        tasks=2,
        workers=2,
        logging_dir=str(logs_dir / "filter"),
        start_method=start_method,
    ).run()

    dedup = ExactDedupConfig(
        content_getter=attrgetter("text"),
        hash_config=HashConfig(hash_fc="sha1"),
    )
    LocalPipelineExecutor(
        pipeline=[
            JsonlReader(str(filtered_dir), add_file_path=False),
            ExactDedupSignature(output_folder=str(signatures_dir), config=dedup),
        ],
        tasks=2,
        workers=2,
        logging_dir=str(logs_dir / "signatures"),
        start_method=start_method,
    ).run()
    LocalPipelineExecutor(
        pipeline=[
            ExactFindDedups(
                data_folder=str(signatures_dir),
                output_folder=str(duplicates_dir),
                config=dedup,
            ),
        ],
        tasks=1,
        workers=1,
        logging_dir=str(logs_dir / "find-duplicates"),
        start_method=start_method,
    ).run()
    LocalPipelineExecutor(
        pipeline=[
            JsonlReader(str(filtered_dir), add_file_path=False),
            ExactDedupFilter(data_folder=str(duplicates_dir), config=dedup),
            JsonlWriter(str(output_dir), compression=None),
        ],
        tasks=2,
        workers=2,
        logging_dir=str(logs_dir / "deduplicate"),
        start_method=start_method,
    ).run()
    return DirectoryExport(output_dir)


def report(cleaned: Path) -> dict[str, int]:
    files = sorted(cleaned.glob("*.jsonl"))
    documents = 0
    duplicates_removed = 0
    words = 0
    for path in files:
        for line in path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            record = json.loads(line)
            documents += 1
            duplicates_removed += int(record.get("metadata", {}).get("duplicate_count", 0))
            words += len(record["text"].split())
    return {
        "files": len(files),
        "documents": documents,
        "duplicates_removed": duplicates_removed,
        "words": words,
    }
```

Open [`examples/how-to/clean-text-with-datatrove/clean.yaml`](../../examples/how-to/clean-text-with-datatrove/clean.yaml):

```yaml title="examples/how-to/clean-text-with-datatrove/clean.yaml"
apiVersion: mivern.forge/v1
kind: Pipeline
name: clean-text-with-datatrove
steps:
  clean:
    operation: {python: ./steps.py:clean}
    inputs: {raw_dir: raw}
    packages: [datatrove, orjson, regex, tokenizers]
    code_dependencies: [raw/notes-00.jsonl, raw/notes-01.jsonl]
    cache: reuse
    replay_safe: true
    compute: {cpu: 1, max_duration: 10m}
  report:
    operation: {python: ./steps.py:report}
    inputs: {cleaned: step://clean/result}
    cache: reuse
```

Key design choices in `steps.py` and `clean.yaml`:

- `clean` imports datatrove inside the function and lists `[datatrove, orjson, regex, tokenizers]`
  under `packages`. Forge then refuses to plan if any of those packages is missing.
- `clean` writes every intermediate directory, its final `cleaned` directory, and every
  `logging_dir` under `current_task_context().workdir`. It returns `DirectoryExport(output_dir)` so
  Forge hashes and verifies every JSONL shard before `report` reads it.
- `JsonlReader` sets `add_file_path=False` so local absolute paths do not leak into the exported
  JSONL records.
- `clean.yaml` lists both local input files in `code_dependencies`. Editing either JSONL file
  changes the code digest of `clean` and forces a fresh run. Forge does not watch the `raw` folder
  itself. If you add a third file, add it to the list too, or Forge reuses the old result. For larger
  datasets, fetch pinned files in an earlier step with `HubAdapter.fetch_dataset` or read Parquet
  shards with `ParquetAdapter` instead of putting large files in `code_dependencies`.
- Both steps set `cache: reuse`, because plain Python steps default to `cache: never`.
- `clean` sets `replay_safe: true` and `compute: {cpu: 1, max_duration: 10m}` so Forge runs it in
  its own process group, enforces the time limit, and lets `--resume` start a fresh attempt after
  an interruption.

## Step 2. Plan, run, and inspect reuse

Plan the pipeline first without running any step:

```bash
forge plan clean.yaml
```

Stderr confirms that `clean` runs locally in its own process:

```text
forge: clean runs on this machine in its own process (CPU only)
```

Run the pipeline:

```bash
forge run clean.yaml --run-id first
```

On an Apple silicon Mac, `first` finished in 7 seconds. To print the verified `report` payload from
the workspace, run:

```bash
python -c '
import json
from pathlib import Path
from mivern_forge import Workspace

run = Workspace(".forge").run("first")
payload = Path(".forge/artifacts", run.steps["report"].result.outputs["result"].path, "payload/value.json")
print(json.loads(payload.read_text(encoding="utf-8")))
'
```

The command prints the counts from the two cleaned shards:

```text
{'documents': 6, 'duplicates_removed': 2, 'files': 2, 'words': 84}
```

Run the same pipeline under a new run ID to verify reuse:

```bash
forge run clean.yaml --run-id second
```

Stderr shows that Forge verified and reused both outputs in less than a second without starting
datatrove again:

```text
forge: 23:31:44Z Run second of pipeline clean-text-with-datatrove, 2 steps
forge: 23:31:44Z ✓ clean   reused    from run first
forge: 23:31:44Z ✓ report  reused    from run first
forge: 23:31:44Z ✓ Run second succeeded in 0.02s, 2 steps reused
```

If you append a new clean note to `raw/notes-01.jsonl` and run with `--run-id third`, Forge sees
the changed file in `code_dependencies`, runs `clean` and `report` again, and records 7 documents.

Run `forge show first --all` to find the verified artifact directory and the attempt log file. When
you finish with a workspace, run `forge prune` to list the step working copies (including
datatrove's intermediate folders and logs) that you can delete without touching the verified
artifacts.

## Why `logging_dir` must stay inside `workdir`

datatrove writes an empty marker file in `logging_dir/completions/<rank>` when a task finishes
(`src/datatrove/executor/base.py` in `huggingface/datatrove`). By default (`skip_completed=True`),
datatrove skips any rank that has a marker file without checking whether your inputs or pipeline
code changed.

Never point `logging_dir` at a shared folder outside `current_task_context().workdir`. Inside
`workdir`, Forge creates a fresh empty folder for every attempt of a step. A new attempt never
reads stale completion markers from an earlier attempt or from changed inputs.

Because every attempt starts with an empty `workdir`, a failed or interrupted `clean` step starts
again from the beginning. If your datatrove job has expensive stages and you want to keep completed
stages after a later failure, split those stages into separate Forge steps that pass a
`DirectoryExport` (or `TableExport` with `ParquetWriter` and the `pandas` extra) between them.

## Worker processes, start methods, and Ctrl-C

`LocalPipelineExecutor` spawns a `multiprocess` worker pool when `workers > 1`. Three rules keep
those workers reliable inside Forge:

- Use built-in datatrove stages and installed or standard-library callables when `workers > 1` with
  `start_method="forkserver"` or `start_method="spawn"`. Forge loads `./steps.py` under a synthetic
  module name and removes the YAML folder from `sys.path` after import. A lambda or helper defined
  in `steps.py` (or in an uninstalled sibling `.py` file) cannot be imported by `dill` inside a
  `forkserver` or `spawn` worker, which causes the pool to hang. That is why `steps.py` uses
  `RegexFilter` and `operator.attrgetter("text")` instead of `LambdaFilter(lambda ...)`. If you
  need custom Python callables with multiple workers, install them in a package (for example with
  `uv pip install -e .`), or set `workers=1`.
- Both in-process steps (without `compute`) and compute steps (with `compute: {cpu: 1, ...}`) work
  with `start_method` set to `"forkserver"`, `"spawn"`, or `"fork"`. On macOS, `"forkserver"`
  (datatrove's default) and `"spawn"` avoid `fork` safety issues with multithreaded libraries.
- Pressing Ctrl-C exits with code `130` and leaves no datatrove worker process behind, both with
  and without `compute`. Adding `compute: {cpu: 1, max_duration: ...}` is still recommended for
  long jobs because Forge runs the step in its own process group and kills the whole group on
  timeout or cancellation even if a worker ignores `SIGINT`.

## Common errors

### Missing datatrove package when planning

If `datatrove` (or another package listed under `packages`) is not installed in the active
environment, `forge plan clean.yaml` exits with status `1` and prints:

```text
forge: Install required package 'datatrove' before planning this step.
```

Install the four packages listed in [What you need](#what-you-need) into the same virtual
environment as Forge.

### Pool hangs with a lambda or helper function in `steps.py`

If you pass `LambdaFilter(lambda doc: ...)` or a function defined in `steps.py` to
`LocalPipelineExecutor` with `workers > 1` and `start_method="forkserver"` or `"spawn"`, the worker
process raises `ModuleNotFoundError: No module named '_mivern_forge_user_...'` while unpickling the
task and the pool hangs. Replace the lambda with a built-in datatrove stage or standard-library
callable, move custom stages into an installed package, or set `workers=1`.

## Limits

- The 12-note fixture runs in seconds on one laptop and shows only how Forge wraps datatrove. It
  does not measure throughput on large corpora.
- This example stores local raw files in `code_dependencies`, which is suitable only for small
  local fixtures. For larger inputs, fetch pinned files with `HubAdapter` or read Parquet shards
  with `ParquetAdapter`.
- `DirectoryExport` defaults to 512 MiB and 4,096 files. Raise `limits` on `clean` when your
  cleaned shards exceed those bounds. See [Limits](../reference/limits.md).
- A failed or interrupted single-step datatrove run starts again from the beginning.

## Related pages

- [Pass files between steps](pass-files-between-steps.md)
- [Run a step on a GPU or with a time limit](request-compute.md)
- [Wrap a library in an adapter](wrap-a-library.md)
- [Identity](../concepts/identity.md)
- [Reuse and recovery](../concepts/reuse-and-recovery.md)
- [YAML schema reference](../reference/yaml-schema.md)
- [Limits](../reference/limits.md)
