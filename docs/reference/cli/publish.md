---
title: forge publish
description: Preview a release against a Hugging Face Hub repository, override findings and upload with confirmation.
---

```bash
forge publish <release> --to OWNER/NAME [--workspace DIR] [--public] [--files] [--confirm CODE] [--override FINDING --reason TEXT]
```

```bash
forge publish RELEASE --to OWNER/NAME [--public] [--files]
forge publish RELEASE --to OWNER/NAME [--public] --confirm CODE
forge publish RELEASE --to OWNER/NAME [--public] --override FINDING --reason TEXT
```

Publishing needs the [`hub` extra](https://docs.mivern.ai/forge/getting-started/install) and a login of the Hub client on
this machine whose token can write to the repository.

## Preview

Without `--confirm`, the command shows what it would change and sends nothing.
It names the repository, its visibility, the commit on `main`, the upload size,
the counts of added and replaced files, and each file that it would delete. The
last line has the code for `--confirm`.

A release of all files makes the repository equal to the release, so it deletes
every other file on `main`. `.gitattributes` always stays. A release that you
made with `--include` or `--card-only` deletes nothing.

If the repository does not exist, Forge creates it as a private one after you
confirm. Forge never creates a public repository and never changes who can see
one. For a repository that is public already, add `--public` to every command.

## Findings

Each finding of the release blocks the publish. The preview lists them and
exits with code `1`. Correct the cause and build a new release, or accept the
finding with `--override FINDING --reason TEXT`. `FINDING` is an ID from the
preview or its first characters.

An override holds for that finding in one repository with one visibility. If
the repository becomes public, you decide again. A later release with the same
finding uses the same override.

## Confirm

`--confirm CODE` sends exactly what the preview with that code showed. The code
stands for the release, the card, the repository and its visibility, the commit
on `main`, the changed files, and the overrides with their reasons. If one of
them is different now, Forge refuses the code and you preview again.

Forge uploads the files to a temporary branch and compares every file there with
the release. It then moves them to `main` in one commit, only if `main` did not
move since the preview. It reads that commit back, compares it again and saves a
receipt. Last, it deletes the temporary branch.

After an interruption or a network error, run the same command again. Forge
looks up what reached the repository and goes on from there. If the last step
may have reached the Hub, Forge waits up to two minutes for the commit.

If `main`, the name or the visibility of the repository changed during a
publish, Forge stops that publish. If the history cannot show whether the last
step reached `main`, Forge says so and writes no receipt. Preview the release
again to compare it with what is on `main` now. Confirming that preview ends the
earlier publish. If `main` already has exactly the files of the release, the
preview itself ends it.

Publish a release with the same version of the check rules that built it. If
the rules changed in a newer Forge, build the release again.

| Argument or flag | Effect |
| --- | --- |
| `RELEASE` | Full release ID or an unambiguous prefix. |
| `--to OWNER/NAME` | The Hub repository. Required. The release decides whether it is a model or a dataset. |
| `--public` | Allow a repository that is public already. |
| `--files` | List the added and replaced files in the preview too. |
| `--confirm CODE` | Send what the preview with this code showed. |
| `--override FINDING` | Accept one finding. Needs `--reason`. |
| `--reason TEXT` | Why you accept the finding. Forge saves it in the workspace and in the receipt. |

| Exit code | Meaning |
| --- | --- |
| `0` | The preview can be confirmed or has nothing to publish, the override is saved, or the release is on `main` with a receipt. |
| `1` | A finding blocks the publish, or Forge refused or could not finish it. |
| `130` | You pressed Ctrl-C. |

See [Publish limits](https://docs.mivern.ai/forge/reference/limits#publish-limits) for the limits, and
[Post-train a model and publish it](https://docs.mivern.ai/forge/guides/post-train-and-publish) for a
full walkthrough.

The default for `--workspace` is `.forge`.

See [general options](https://docs.mivern.ai/forge/reference/cli#general-options).
