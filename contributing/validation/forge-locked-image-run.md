# Build Modal images from uv.lock

Completed 2026-12-28 with Forge 0.4.0.dev0, before this feature was merged, and Modal SDK 1.7.0.
[`locked_modal_live.py`](https://github.com/MivernLabs/mivern-forge/blob/main/examples/standalone/locked_modal_live.py)
ran the `forge` command as a user runs it. The
[machine-readable result](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/validation/forge-locked-image-run-result.json)
holds the observations of the try that passed every check.

| Case | Result |
| --- | --- |
| A CPU step uses an image with 6 locked packages. Then a second run uses the same plan. | The step returned the right value. The second run reused it and asked for no image. |
| The project gets a comment, then a development dependency, and a new lock. | Both runs reused the result and asked for no image. |
| Three parts need the same new image. | One part asked Modal for the image and two waited for it. The wait took 13 seconds. |
| The lock has a wrong hash for one wheel. | The build failed before the first attempt. The message told the user to run `uv lock`. |
| `SIGKILL` ends Forge during the build of a GPU image. Then the run resumes. | The killed run had no attempt. The resume built the image in 67 seconds and finished with one attempt. |
| The GPU step runs on a T4. | PyTorch 2.7.1 for CUDA 11.8 reported `Tesla T4`. |

## Problems found

Two earlier tries failed, and each one led to a fix.

- Modal's builder refused `COPY --from` with a tag and a digest together, so every build failed.
  Forge now names the uv image by its digest alone.
- A resume right after the killed build failed, because Modal reported that the build was
  "terminated due to external shut-down". Forge now asks again after that answer. The log of the
  passing try has the same answer, followed by a finished build.

## Cost

Modal bills image builds under the app `forge-image-build`. On the day of the check, its hourly
report showed $0.006 for the builds and $0.005 for the steps of all tries. The limit was $2. The
report can add costs later. All apps are stopped, and the Volume of the check is deleted.

## Not checked

- A build that runs into the one-hour deadline.
- Python 3.13 on Modal. The tries built images for 3.11, 3.12 and 3.14.
- A project with an editable dependency.
