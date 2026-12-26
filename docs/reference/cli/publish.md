---
title: forge publish
description: Preview a release against a Hugging Face Hub repository, override findings and upload with confirmation.
---

Preview a saved release bundle against a Hugging Face Hub repository, record finding overrides when needed, and upload the verified bundle after confirmation.

```bash
forge publish <release> --to OWNER/NAME [--workspace DIR] [--confirm CODE] [--public] [--files] [--override FINDING --reason TEXT]
```

## Arguments and options

| Argument or option | Description |
| --- | --- |
| `<release>` | Full 64-character release ID or an unambiguous prefix from `forge releases`. |
| `--to OWNER/NAME` | Target Hugging Face Hub repository. Required. The release type chooses model or dataset. |
| `--workspace DIR` | Folder with the saved release bundles and publish state. |
| `--confirm CODE` | Upload the exact change set shown by the preview that printed `CODE`. Cannot be used with `--override`. |
| `--public` | Allow targeting a repository that is already public. Required on preview, override, and confirm for public repositories. |
| `--files` | List every added and replaced file path during preview. |
| `--override FINDING` | Accept one blocking finding ID (or prefix) for this repository and visibility. Needs `--reason` and cannot combine with `--confirm`. |
| `--reason TEXT` | Explanation recorded in the workspace and receipt for `--override`. Needs `--override`. |

The default for `--workspace` is `.forge`.

This command also accepts the [general options](https://docs.mivern.ai/forge/reference/cli#general-options).

## Examples

Publishing requires the `hub` extra (`mivern-forge[hub]`) and a local Hub login or `HF_TOKEN` with write permission on the target repository. Preview a release without sending any files (output shape from Forge's Hub stand-in and private Hub check):

```bash
forge publish 1f9776cf671e --to acme/support-model
```

```text
Repository  https://huggingface.co/acme/support-model  (model, new)
Visibility  private
Release     1f9776cf671e, all files
Uploads     <bytes> bytes
Adds        2 files (list them with --files)
Replaces    0 files
Deletes     0 files
Unchanged   0 files
Scan        finds secrets with known prefixes. It cannot find passwords or personal data.
Nothing has been sent. To publish exactly this, add: --confirm a1b2c3d4e5f6
```

Run the same command with `--confirm` to stage the upload on a temporary branch, verify every file, promote to `main` in one commit, save a receipt, and delete the temporary branch:

```bash
forge publish 1f9776cf671e --to acme/support-model --confirm a1b2c3d4e5f6
```

```text
Published acme/support-model at 0123456789abcdef0123456789abcdef01234567  (private)
Receipt   publish 9f8e7d6c5b4a, verified 2 files
```

Automated tests run the real Hub client against a local stand-in; live Hub verification covers one private model upload.

## Exit codes and option rules

| Exit code | Meaning |
| --- | --- |
| `0` | Preview is ready to confirm or has nothing to publish, an override was recorded, or the publish reached `main` with a saved receipt. |
| `1` | Preview has changes and unresolved findings, option pairs are invalid, confirmation code is stale, Hub auth or network failed, or the upload could not be confirmed. |
| `2` | CLI usage error, including omitting `--to OWNER/NAME`. |
| `130` | Ctrl-C interrupted Forge. Rerun the exact same command to reconcile what reached the Hub. |

- `--override FINDING` and `--reason TEXT` must be passed together, and cannot combine with `--confirm`. Recording an override changes the preview and its confirmation code, so preview again afterward.
- Each override applies only to that finding in one repository at one visibility. If the repository later becomes public, you must override again with `--public`.
- If the repository does not exist, Forge creates a private repository after `--confirm`. Forge never creates a public repository and never changes repository visibility.
- A full release makes `main` equal to the bundle. It adds and replaces files, and deletes every other file except `.gitattributes`. A release built with `--include` or `--card-only` deletes nothing on `main`.
- The 12-character confirmation code commits to the release, card, repository, visibility, `main` revision, file changes, and overrides. If anything changes before `--confirm`, Forge refuses the code and asks you to preview again.
- After an interruption or network error, rerun the same `--confirm` command. Forge checks what reached the Hub and waits up to 2 minutes if the final promotion may already be in flight.
- See [Publish limits](https://docs.mivern.ai/forge/reference/limits#publish-limits) and [Post-train a model and publish it](https://docs.mivern.ai/forge/guides/post-train-and-publish).
