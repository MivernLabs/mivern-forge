---
title: Clean and deduplicate text with datatrove
description: Filter and deduplicate local JSONL files inside a Forge step with datatrove.
---

Record-level text filtering and whole-corpus deduplication belong in a data engine like Hugging Face [datatrove](https://github.com/huggingface/datatrove). Run datatrove inside a Forge step so Forge tracks your inputs, hashes every cleaned shard, and reuses the result on later runs. If each file can be cleaned on its own without comparing across files, see [Run a step for each file](https://docs.mivern.ai/forge/guides/run-a-step-for-each-file) to save and reuse each file separately.

## What you need

Install Forge (see [Install Forge](https://docs.mivern.ai/forge/getting-started/install)), then add datatrove and its JSONL and deduplication dependencies to the same virtual environment:

```bash
uv pip install 'datatrove==0.11.0' 'orjson==3.13.0' 'regex==2026.12.10' 'tokenizers==0.23.3'
```

`JsonlReader` and `JsonlWriter` need `orjson`. Importing deduplication stages loads `regex` and `tokenizers`.

From your [copy of the repository](https://docs.mivern.ai/forge/getting-started/install#get-the-examples), copy `examples/how-to/clean-text-with-datatrove` to a working folder and run every command below from there:

```bash
cp -R examples/how-to/clean-text-with-datatrove my-datatrove-clean
cd my-datatrove-clean
```

The folder contains two JSONL shards with 12 short notes (4 fail the filters, and 2 are exact duplicates).

## Write the step and pipeline

[`examples/how-to/clean-text-with-datatrove/steps.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/clean-text-with-datatrove/steps.py)
```python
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

[`examples/how-to/clean-text-with-datatrove/clean.yaml`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/how-to/clean-text-with-datatrove/clean.yaml)
```yaml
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

## Plan, run, and verify reuse

Plan first, then run the pipeline:

```bash
forge plan clean.yaml
forge run clean.yaml --run-id first
```

`forge plan` confirms `clean` runs in its own local process. On an Apple silicon Mac, `first` finishes in about 10 seconds (datatrove logs trimmed):

```text
forge: 19:47:23 Run first of pipeline clean-text-with-datatrove, 2 steps
forge: 19:47:23 · clean   started   on this machine in its own process, at most 10m
...
forge: 19:47:33 ✓ clean   done      in 10s
forge: 19:47:33 · report  started   in this process
forge: 19:47:33 ✓ report  done      in 0.04s
forge: 19:47:33 ✓ Run first succeeded in 10s, 2 steps done
```

Read the `report` result from `.forge`:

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

```text
{'documents': 6, 'duplicates_removed': 2, 'files': 2, 'words': 84}
```

Run again with a new run ID to confirm reuse (timestamps vary):

```bash
forge run clean.yaml --run-id second
```

```text
forge: 19:47:36 Run second of pipeline clean-text-with-datatrove, 2 steps
forge: 19:47:36 ✓ clean   reused    from run first
forge: 19:47:36 ✓ report  reused    from run first
forge: 19:47:36 ✓ Run second succeeded in 0.04s, 2 steps reused
```

Run `forge prune` later to delete datatrove's intermediate folders while keeping the verified outputs.

## Pitfalls to avoid

- Keep `logging_dir` inside `current_task_context().workdir`. datatrove skips ranks that already have completion markers without checking whether inputs changed. Starting every attempt in an empty `workdir` prevents stale skips.
- Split long datatrove jobs into separate Forge steps if you want to keep early stages after a late failure. Pass `DirectoryExport` between them.
- Avoid lambdas or helper functions from `./steps.py` when `workers > 1`. Worker pools using `forkserver` or `spawn` cannot import them and will hang. Use built-in datatrove stages, standard-library callables like `operator.attrgetter`, installed package functions, or `workers=1`.
- Keep `compute` with `max_duration` on long jobs. Forge then runs datatrove in its own process group and kills every worker on timeout, `forge cancel`, or Ctrl-C.
- Use `code_dependencies` only for small local fixtures. For larger corpora, fetch pinned files with `HubAdapter` or read Parquet shards with `ParquetAdapter`.

## Limits

This 12-note fixture checks wiring only and does not measure large-corpus throughput. `DirectoryExport` caps outputs at 512 MiB and 4,096 files by default, so raise `limits` on `clean` for larger shards. See [Identity](https://docs.mivern.ai/forge/concepts/identity), [Limits](https://docs.mivern.ai/forge/reference/limits), and [Troubleshoot Forge](https://docs.mivern.ai/forge/troubleshooting) for details.
