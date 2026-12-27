---
title: Identity
description: See how plan keys, task keys, source hashing and environment digests decide when a step reruns or reuses cached results.
---

You change one line in the evaluation script. Should Forge train the model again? It should not, and with `cache="reuse"` on the training step it does not.

Forge decides this per step. For a step with `cache="reuse"`, it looks at four things: the code the step calls, its parameters, its inputs and the installed packages. If a saved result with the same four exists in the workspace, Forge checks the files and uses them. If one of the four changed, the step runs again. A Python step without `cache="reuse"` runs again in every new run.

## Editing a step in practice

In the quickstart pipeline, `sum` and `doubled` succeeded in `first` and were reused in `second`. Change `return value * 2` to `return value * 3` in `quickstart_steps.py` and run under a new run ID from `examples/getting-started`:

```bash
forge run quickstart.yaml --workspace yaml-runs --run-id third
```

```text
forge: 19:47:43 Run third of pipeline quickstart, 2 steps
forge: 19:47:43 ✓ sum      reused    from run first
forge: 19:47:43 · doubled  started   in this process
Running double
forge: 19:47:43 ✓ doubled  done      in 0.02s
forge: 19:47:43 ✓ Run third succeeded in 0.06s, 1 step reused and 1 done
```

`sum` stayed cached, and only `doubled` ran again. `forge explain` shows why:

```bash
forge explain third doubled --workspace yaml-runs
```

```text
third  doubled  succeeded
No reusable saved result was available.
Changed since run second:
  code_sha256
    .../quickstart_steps.py  e835d38dfd22 to 929d075d277c
```

(The path above is shortened to fit.)

If you reuse `--run-id first` after changing the code, Forge stops so two different plans never mix under one ID:

```bash
forge run quickstart.yaml --workspace yaml-runs --run-id first
```

```text
forge: Run ID already belongs to a different semantic plan; use a new run ID
```

Omit `--run-id` to let Forge derive one from the plan automatically.

## What triggers a rerun

Forge parses your `.py` files and follows imports into your own code without running them. Two different pipelines in the same workspace can share any matching `cache="reuse"` step.

| Change | Effect on `cache="reuse"` |
| --- | --- |
| Edit the step function or a helper it calls | Runs again |
| Edit a class, constant, or decorated function in a reachable file | Runs again |
| Change a parameter, default argument, or upstream output | Runs again |
| Reorder dictionary entries in a parameter, default, or upstream output | Runs again |
| Rename the step | Runs again |
| Add, remove, or upgrade an installed package or Python version | Runs again |
| Change GPU type, GPU count, precision, or add `Compute` | Runs again |
| Edit a file in `code_dependencies` (including a comment) | Runs again |
| Edit any step in the script that you start with `python` | All its steps without `compute` run again, and the steps after them |
| Add a comment, blank line, or unused function in traced code | Reused |
| Rename the pipeline or move the project folder | Reused |
| Change `concurrency`, `cpu`, `memory`, `local_disk`, `max_duration`, or `limits` | Reused |
| Change `replay_safe` on a callable or compute step | Reused (needs new `run_id`) |

The row about the script surprises most people. Python runs a script from top to bottom, so Forge counts all of it. Keep your steps in their own file and import them, as the [Python quickstart](https://docs.mivern.ai/forge/getting-started/quickstart-python) does. Then an edit to one step leaves the others alone.

## What Forge cannot see

Some inputs sit outside static imports and package metadata. Tell Forge about them explicitly:

| What Forge misses | Fix |
| --- | --- |
| Dynamic imports (`import_module`, `exec`, `eval`, `runpy`) | List target files in `code_dependencies`. |
| Helper scripts or config files opened by path | List them in `code_dependencies`. |
| Data files passed as literal paths | Use [`FilesAdapter`](https://docs.mivern.ai/forge/guides/files-and-models#track-local-inputs), use `PandasAdapter` for CSV and Parquet, or pass a digest from a [listing step](https://docs.mivern.ai/forge/guides/run-a-step-for-each-file). |
| Mutable module globals or environment variables | Pass them in `inputs`. |
| System libraries, GPU drivers, or edited site-packages | Pass versions or flags in `inputs`. |
| Functions defined in a notebook cell or REPL | Move the function into a `.py` file. |

When a reusable step receives a literal path to an existing file, `forge plan` warns that edits to the file do not change the result key. Read the file in an earlier `FilesAdapter` step and pass its saved result to the step. Forge then hashes the tracked file's name and bytes, or the relative names and bytes of the tracked files in a folder, and leaves out the absolute path and modification times.

If your step reads the file itself, pass a 64-character lowercase hexadecimal digest beside the path in the same mapping or in the step inputs to silence the warning, and check that digest against the file in your step. Forge counts the digest as a step input. Ordinary local steps open relative literal paths from the current working directory. `FilesAdapter` resolves relative paths from the pipeline's declaring directory.

Without `code_dependencies` on dynamic imports, Forge disables cross-run sharing and flags the line in `forge plan`. Reopening the same `run_id` still keeps its verified output. If a compute step opens an unlisted local source file at runtime, it warns and withholds the result from the shared cache.

## Decorated functions and class methods

Class methods and decorators using `functools.wraps` work when their settings are plain values such as numbers, strings, functions, or containers. If a decorator holds an opaque object (such as a client or logger), wrap it in a plain top-level function. Do the same for `functools.partial`, `functools.lru_cache`, and callable class instances.

## Running Python sessions

In a notebook or long Python session, editing a file on disk can leave older code in memory. Forge stops with a reload error if a function changed, or skips shared reuse if a constant or listed file changed after Python started. Restart Python after editing code, upgrading packages, or changing symlinks to restore reuse.

Some libraries, such as Ray and Setuptools, carry copies of other packages and make them importable when Python loads the library. Forge leaves these copies out, since the version of the library already determines them. Importing such a library therefore keeps your saved results usable in the same session. If a copy replaces a package you installed with another version or from another source, Forge counts the copy instead, and your steps run again.

For the exact hashing specification, see [the maintainer identity design](https://github.com/MivernLabs/mivern-forge/blob/main/contributing/design/identity.md). Next, read [Reuse and recovery](https://docs.mivern.ai/forge/concepts/reuse-and-recovery) to see how Forge handles failures and interruptions.
