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
