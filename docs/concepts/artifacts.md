---
title: Artifacts
description: Learn how Forge writes, verifies and decodes immutable artifact manifests and payloads across local and remote stores.
---

Forge stores every step output as an immutable, verified artifact rather than an unchecked file path. Forge checks the artifact manifest and payload bytes before any downstream step reads it and before any run reuses it.

## Anatomy of an artifact

A local artifact lives under `<workspace>/artifacts/attempts/<attempt-id>/<port>/` and has two parts:

- `payload/` contains the output files that the step codec produces (for example, `value.json` for JSON values, `data.parquet` for a Pandas DataFrame, Parquet shards plus `table.json` for a sharded table, the file or tree of a `FileExport` or `DirectoryExport`, or model files for a `ModelExport`).
- `artifact.json` is the completion manifest that Forge writes only after validating the payload files.

The completion manifest records the artifact's `kind`, versioned `contract`, producer identity, task key, payload file paths, SHA-256 digests, byte counts, and ordered input lineage. An artifact manifest can also carry license records, provenance, dataset split summaries, and metadata.

An artifact reference (`ArtifactRef`) identifies a published artifact with five fields:

| Field | Meaning |
| --- | --- |
| `artifact_id` | Lowercase 64-character SHA-256 digest of the completion manifest. |
| `manifest_sha256` | Equal to `artifact_id`. |
| `kind` | Nonempty category name (such as `value`). |
| `contract` | Versioned contract name matching `[a-z][a-z0-9_.-]*/v[1-9][0-9]*` (such as `mivern.forge.json/v1`). |
| `path` | Normalized relative POSIX path from `<workspace>/artifacts/` to the parent of `payload/`. |

## Write-then-commit publication

Publication happens in two distinct stages:

1. A running step stages its output files inside its private working directory under `work/<attempt-id>/`.
2. The artifact store creates a fresh directory under `artifacts/attempts/<attempt-id>/<port>/`, copies the payload files into `payload/`, validates digests and the contract, flushes the payload files, and writes `artifact.json` last.

Because Forge writes the completion manifest last, it can distinguish a partial or interrupted directory from a completed artifact. A staged file in `work/` or a row in `control.sqlite` alone never counts as a valid output.

### Why the store copies files

Forge renames a file, directory or model export inside the step's work directory, where both paths are private scratch. It then copies the bytes into the store in 1 MiB chunks, so memory use does not grow with file size. The work directory keeps its own copy, so a published output takes about twice its size on disk. After the attempt has ended, [`forge prune`](https://docs.mivern.ai/forge/reference/cli/prune) can delete the work directory.

The store does not use a hard link or a rename in place of that copy, because either one would weaken immutability:

- A hard link gives the store and the work directory the same file. A later write to the work directory would change the committed bytes.
- A rename removes the old path, but a thread or child process that the step left running can still write through a descriptor it opened earlier.

Verification would detect either change, but only after the artifact was lost.

For the same reason, the stored files of a file, directory or model output have no write permission. A later step that tries to overwrite its input gets a `PermissionError`, and the stored output stays intact.

## Verification before read and reuse

Whenever Forge reads an artifact or checks whether a previous output can be reused, it verifies every layer:

1. The manifest exists at the referenced path and its SHA-256 matches `manifest_sha256` and `artifact_id`.
2. The manifest's `kind` and `contract` match the reference.
3. For every listed payload file, the generic artifact store verifies that the path is normalized, that the file itself is not a symlink, and that its resolved path stays inside the `payload/` root. Stricter directory-tree and inventory rules (such as rejecting symlinks anywhere in nested directories or rejecting unlisted files) belong to the file, directory, model and sharded-table codecs.
4. Every payload file's byte count and SHA-256 digest match the manifest.
5. Contract-specific validation passes for the artifact type.

For cache or run reuse, Forge checks additional guarantees:

- Every expected output port of the step is present and verified.
- The recorded producer identity and task key match the current step.
- The ordered input lineage matches the exact immutable input identities of this step.

If any check fails, Forge treats the artifact as invalid. Reading a missing or corrupt payload raises `ValueError`. Forge marks the saved result as invalid and runs a fresh attempt when the step allows execution.

## Built-in codecs and Python access

Forge does not pickle arbitrary Python objects. Callable steps use explicit codecs based on the value type and annotation:

| Codec | Stored payload | Python `.value` result |
| --- | --- | --- |
| JSON (`mivern.forge.json/v1`) | `value.json` (canonical JSON, max 1 MiB) | Decoded JSON value |
| Evaluation (`mivern.forge.evaluation/v1`) | `evaluation.json` (canonical JSON, max 1 MiB) | `Evaluation` |
| DataFrame (requires `pandas` extra) | `data.parquet` | `pandas.DataFrame` |
| Sharded table (requires `pandas` extra) | `table.json` and 1 to 4,095 Parquet shards | `DatasetInput` |
| File (`mivern.forge.file/v1`) | One file under its own name (max 512 MiB by default) | `FileExport` |
| Directory (`mivern.forge.directory/v1`) | Closed directory tree (max 4,096 files and 512 MiB by default) | `DirectoryExport` |
| Model export | Closed ordinary directory (max 4,096 files and 512 MiB by default) | `ModelExport` |
| Application-owned contract | Custom payload tree | Raises `ValueError` (use `.path` or `.ref`) |

### Evaluations

Forge takes the benchmark identity from the named artifact input of the
evaluation step and checks that it appears in the evaluation artifact's
lineage. Forge also saves a digest of the benchmark's content for comparisons.
For a single file, that is the digest of its bytes, so its name does not count.
For a directory or another artifact, the digest covers the path and the bytes of
each file. The contract of the artifact is part of the digest. Times, producer details and attempt IDs do not enter it.

### Files and directories

A step returns `FileExport(path)` or `DirectoryExport(path)` for output that it wrote under `current_task_context().workdir`. A downstream parameter annotated `Path` receives the verified file or directory. A parameter annotated `FileExport` or `DirectoryExport` receives the wrapper instead.

A plain `Path` return annotation keeps its earlier meaning. Forge stores the path text as a JSON value and does not store the file.

Forge records file names, sizes and SHA-256 digests. It does not keep file modes, timestamps or empty subdirectories, and it records every media type as `application/octet-stream`.

To raise the size or file count that a step may publish, set [limits on the step](https://docs.mivern.ai/forge/reference/limits#raise-a-limit).

On a local `PipelineResult`, `result[step].path` verifies the manifest and payload and returns the `payload/` directory directly. By contrast, `result.as_dict()` and `forge run` JSON emit `ArtifactRef` records whose `path` points one level above `payload/`, relative to `<workspace>/artifacts/`.

## Remote artifacts

A step that runs on Modal writes its artifacts to the profile's Volume.
`result[step].ref` provides the artifact reference. Reading `.path` or `.value`
downloads and verifies the files in the local artifact store first. See
[Read the outputs](https://docs.mivern.ai/forge/guides/run-on-modal#read-the-output-on-this-machine).

## Related pages

- [Identity](https://docs.mivern.ai/forge/concepts/identity)
- [Reuse and recovery](https://docs.mivern.ai/forge/concepts/reuse-and-recovery)
- [Limits](https://docs.mivern.ai/forge/reference/limits)
- [Pass files between steps](https://docs.mivern.ai/forge/guides/files-and-models)
