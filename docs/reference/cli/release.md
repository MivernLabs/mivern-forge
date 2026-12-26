---
title: forge release
description: Build a checked local release bundle with a generated card, license checks and secret scan.
---

Build a verified local release bundle for a model or dataset output from a run that succeeded, generating its card and running license and secret checks.

```bash
forge release <run> (--model STEP | --dataset STEP) --card FILE [--evaluation STEP] [--include GLOB | --card-only] [--workspace DIR] [--profile FILE] [--allow-modal] [--allow-vast]
```

## Arguments and options

| Argument or option | Description |
| --- | --- |
| `<run>` | ID of a run that succeeded. The outputs to release must still verify. |
| `--model STEP` | Step whose model output (`ModelExport`) to release. Cannot be used with `--dataset`. |
| `--dataset STEP` | Step whose directory, file, table, or DataFrame output to release. Cannot be used with `--model`. |
| `--evaluation STEP` | Evaluation step with scores for the released model. Requires `--model`. |
| `--card FILE` | Path to a Markdown card file with optional YAML front matter. Required. |
| `--include GLOB` | Keep only payload files matching `GLOB`. Repeat for multiple patterns. Cannot be used with `--card-only`. |
| `--card-only` | Build a bundle containing only the generated `README.md` card. Cannot be used with `--include`. |
| `--workspace DIR` | Folder with the saved run state and releases directory. |
| `--profile FILE` | YAML profile of the remote artifact store. Needs `--allow-modal` or `--allow-vast`. |
| `--allow-modal` | Allow downloading and verifying remote outputs from Modal when no local copy exists. Needs `--profile`. |
| `--allow-vast` | Allow downloading and verifying outputs of Vast.ai steps from their R2 bucket when no local copy exists. Needs `--profile`. |

The default for `--workspace` is `.forge`.

This command also accepts the [general options](https://docs.mivern.ai/forge/reference/cli#general-options).

## Examples

Build a model release bundle from a succeeded run in a copy of `examples/how-to/publish-step-files/` with a local `card.md` (card path shortened here):

```bash
forge release run-1b49fb93b5de33e0b351fca0 --model model --card card.md --workspace model-runs
```

Output:

```text
Release 1f9776cf671e  model  from run run-1b49fb93b5de33e0b351fca0, step model
Files       1 payload files, 9 bytes
Card        .../model-runs/releases/1f9776cf671ed7cf418aa2bbe76736a03cf7763e39eaad017ece6689e79352bd/README.md
Licence     apache-2.0
```

## Release bundles

Forge saves the release metadata and generated `README.md` under `<workspace>/releases/<release-id>/`, replaces any root `README.md` from the artifact payload, and excludes `.gitattributes` and `.gitignore` in every folder.

- For a `--model` release, Forge adds Hub datasets from the accepted result's lineage to the card front matter. If one Hub base model appears in the lineage, Forge sets `base_model`. If several Hub models appear, set `base_model` yourself in `--card`; Forge refuses a `base_model` that contradicts saved lineage.
- When you pass `--evaluation STEP`, the evaluation step must take exactly one model input matching the released model, and Forge adds each score with its coverage and reason to the card.
- For a `--dataset` release, Forge leaves your card front matter unchanged and lists lineage sources in the card's provenance section.
- Forge reads Hub card metadata at pinned revisions to check source licenses, even for local artifacts that came from the Hub. If the Hub cannot be reached or refuses the read, `forge release` fails and names the source.
- Forge scans selected payload files and the card for secrets with known prefixes and records license, secret, and unreadable-file findings in the bundle. Review the generated `Card` file before publishing with [`forge publish`](https://docs.mivern.ai/forge/reference/cli/publish).
- If the released step or `--evaluation` step was carried, `forge release` prints its source run and reason and records them in the local release metadata. When the released model or dataset used earlier code or packages than the rest of the run, the generated `README.md` adds one sentence under `## How this was made`. The card omits the run ID and reason.

## Exit codes and option rules

| Exit code | Meaning |
| --- | --- |
| `0` | Release bundle saved (even if it contains findings that will block `forge publish`). |
| `1` | Run did not succeed, invalid step or evaluation selection, Hub license lookup failure, unmatched `--include` pattern, or damaged artifact. |
| `2` | CLI usage error, including omitting `--card`, passing neither or both of `--model` and `--dataset`, or combining `--include` with `--card-only`. |
| `130` | Ctrl-C interrupted Forge. |

- Quote each `--include GLOB` pattern so your shell does not expand it. Every pattern must match at least one eligible file.
- When remote artifacts need downloading, pass `--profile FILE` with `--allow-modal` for a Modal profile or `--allow-vast` for a Vast.ai profile. The command rents no machine. The released output and the `--evaluation` output must be in the storage that the profile names, or have a verified local copy.
- See [Release bundle limits](https://docs.mivern.ai/forge/reference/limits#release-bundle-limits) for file count limits and what the scanner checks.
