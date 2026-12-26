---
title: forge release
description: Build a checked local release bundle with a generated card, license checks and secret scan.
---

## Release bundles

```bash
forge release <run> (--model STEP | --dataset STEP) --card FILE [--evaluation STEP] [--include GLOB | --card-only] [--workspace DIR] [--profile FILE --allow-modal]
```

Choose a step from a successful run. Choose a model output with `--model`, or
a directory, file, table or DataFrame output with `--dataset`. An evaluation
must have exactly one model input and it must match the released model.

Pass a Markdown card with optional YAML front matter. For a model release,
Forge adds the Hub datasets from the accepted result's lineage. If there is one
Hub base model, Forge adds it to the card. If several Hub models appear in the lineage, set
`base_model` to the repository name used as the base. Forge refuses a
`base_model` that contradicts the saved lineage. When you supply an evaluation,
the card shows each score with its coverage and reason.
Forge keeps the user's card text and front matter, including any user-supplied
`datasets` or `model-index` entries. Forge cannot check whether those entries
are true. For a dataset release, Forge changes no
front matter and lists the sources in the card's provenance section.

| Option | Effect |
| --- | --- |
| `--include GLOB` | Keep matching artifact files. Quote the pattern to pass it to Forge. Repeat for more patterns. Each pattern must match an eligible file. |
| `--card-only` | Create a bundle with an empty payload selection. |
| `--profile FILE --allow-modal` | Download and verify remote outputs when Forge has no verified local copy. |

Forge replaces the root `README.md` and leaves out `.gitattributes` and
`.gitignore` in every folder. The bundle records the selected files and their digests. Forge
reads Hub card metadata at pinned revisions to check source licenses. If the
Hub refuses a read or cannot be reached, the release fails and names the
source. Forge also scans the selected files and the card for secrets. The bundle
holds the findings about licenses, secrets and files that the scan could not
read.

The default for `--workspace` is `.forge`.

See [general options](https://docs.mivern.ai/forge/reference/cli#general-options).
