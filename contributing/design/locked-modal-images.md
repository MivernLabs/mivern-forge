# Update the locked Modal image pins

The pinned base table and uv image live in
[`compute/locked_image.py`](https://github.com/MivernLabs/mivern-forge/blob/main/src/mivern_forge/compute/locked_image.py).
For each supported Python minor, select a patch tag on the official Python
`slim-bookworm` image. Check the Docker Hub tag metadata at
`https://hub.docker.com/v2/repositories/library/python/tags/<tag>`.
Copy the digest from the `images` entry whose `os` is `linux` and whose
`architecture` is `amd64`. Use the platform manifest digest for `FROM`. Check
the platform entry's `last_pushed` timestamp. Debian bookworm uses glibc 2.36.
A base change to another distribution or release needs a matching wheel tag list.

For uv, check the version's upload date on PyPI at
`https://pypi.org/pypi/uv/<version>/json`. Read the public OCI index for
`ghcr.io/astral-sh/uv:<version>`, select the `linux/amd64` child manifest and
check its config blob's `created` timestamp. Pin that child manifest for
`COPY --from`. Use tags and manifests that have been available for at least
seven days.

The initial Python pins use platform manifests pushed on 2026-08-05. The uv
0.11.25 manifest config reports 2026-06-26 and PyPI reports 2026-06-27. The
installed Modal 1.7.0 SDK passed the digest references through in offline tests
against its native transport.

Name the uv image by its digest alone. Modal's builder refuses `COPY --from`
with a tag and a digest together. The
[live run](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-locked-image-run.md)
built images for Python 3.11, 3.12 and 3.14 from these pins. Python 3.13 is
`unverified` on Modal.

The release owner runs
[`locked_modal_live.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/standalone/locked_modal_live.py)
with a fresh workspace path, an existing Modal profile and Volume, and
`--try first --allow-modal` after obtaining approval. Use `--try second` for
the repeat. Create the Volume with `modal volume create --version=2`. To see the
cost, run `modal billing report --for today -r h`. It lists the builds under the
app `forge-image-build`.

## Offline verification

The example plan printed `Uses 6 locked packages on Python 3.12`. The command
below selected the same six package versions as Forge on each supported Python
minor. uv reported `Would install 6 packages` each time.

```sh
cd examples/how-to/locked-modal-image
for version in 3.11 3.12 3.13 3.14; do
    uv sync --dry-run --frozen --offline --no-default-groups \
        --python "$version" --python-platform x86_64-manylinux_2_36
done
```

With the same install arguments as the image recipe, uv accepted a local test
wheel with its correct hash and reported `Hash mismatch` when given a wrong
one, including when the package was already installed. The recipe uses
`--reinstall` to check the hash even when the base already has that version.
Forge selected 36 wheels from the GPU example, including
`torch==2.7.1+cu118`.

The 0.3.0 tag generated a registry plan and ran its example against the fake
provider. The registry plan JSON and stderr matched this implementation byte
for byte when both used the 0.3.0 Forge metadata. The current workspace reader
opened the saved run. Resuming with the same Forge identity reused the result
and the fake provider still had one job.
