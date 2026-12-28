---
title: forge explain
description: Explain why a step ran or reused a cached result by comparing its task key against an earlier run.
---

Explain why a step ran or reused a saved result by comparing its task key and recorded provenance against an earlier run.

```bash
forge explain <run> <step> [--workspace DIR] [--json] [--part N] [--against RUN]
```

For two runs with [locked Modal images](https://docs.mivern.ai/forge/guides/build-a-modal-image), Forge lists the package versions and wheel hashes that changed.

## Arguments and options

| Argument or option | Description |
| --- | --- |
| `<run>` | Saved run ID to inspect. |
| `<step>` | Step name in `<run>` to explain. |
| `--workspace DIR` | Folder with the saved run state. |
| `--json` | Print the full explanation record, including every part of both task keys. |
| `--part N` | Explain only one part of a step with `each`. `N` is its position in the list, from `0`. |
| `--against RUN` | Earlier run ID to compare against. Defaults to the run that made the saved result for a carried step or part, the run named with `--carry` for a step whose parts were carried, or the newest earlier run of the same pipeline containing `<step>`. |

The default for `--workspace` is `.forge`.

This command also accepts the [general options](https://docs.mivern.ai/forge/reference/cli#general-options).

## Examples

Explain why step `doubled` in run `second` reused a cached result from run `first` in a copy of `examples/getting-started/`:

```bash
forge explain second doubled --against first
```

Output:

```text
second  doubled  succeeded
Forge reused a verified saved result.
The result key is the same as in run first.
```

After changing `right: 3` to `right: 4` in `quickstart.yaml` and running as `third`, explain why `sum` ran again:

```bash
forge explain third sum --against first
```

Output (abridged to the parameter change):

```text
third  sum  succeeded
No reusable saved result was available.
Changed since run first:
  params
    binding.right  3 to 4
```

Explain part `0` of step `clean` in run `two` of `examples/how-to/run-a-step-for-each-file/`, after run `one` made its result:

```bash
forge explain two clean --part 0
```

```text
two  clean:0  succeeded
Value: {"digest":"151880773c39a125","name":"a.txt"}
Forge reused a verified saved result.
The result comes from run one.
The result key is the same as in run one.
```

Explain a change to a tracked file from a step named `data`:

~~~bash
forge explain candidate data --against baseline --workspace runs
~~~

~~~text
candidate  data  succeeded
No reusable saved result was available.
Tracked files changed since run baseline
  data  ./private/rows.txt (7885008b4e76) to ./candidate/rows.txt (53002a13080a)
~~~

## Exit codes and option rules

| Exit code | Meaning |
| --- | --- |
| `0` | Explanation printed, including when no earlier run exists to compare against. |
| `1` | Missing workspace, unknown run ID, unknown step name in `<run>` or `--against`, a part that is not there, or unreadable SQLite state. |
| `2` | CLI usage error. |
| `130` | Ctrl-C interrupted Forge. |

- Text output lists changed parts of the task key and the saved paths of tracked files used by the step. A changed tracked file shows both paths with short digests, or only a digest for an older run.
- Pass `--json` to see `parts`, `previous_parts`, `changed_parts`, `decision`, `reason`, `source_files`, `packages`, `python`, `system`, `problems`, `warnings`, `identity_version`, and `previous_identity_version`. The `tracked_files` and `previous_tracked_files` fields map step names to records with `path` and `sha256`.
- When a changed value has the same entries in a different order, Forge notes the reorder. With `--json`, `reordered` lists those names under `params` or `each`.
- When `code_sha256` or `environment_sha256` changes, Forge uses saved provenance to list the changed source files, packages, Python version, or system. If provenance was not recorded for both runs, Forge says so.
- For traced Python files, comments do not change `code_sha256`. Files listed explicitly in `code_dependencies` are hashed as whole files, so comment edits there do change the digest.
- A step that ran and was later kept by `--resume` reports `decision: "ran"`. A step that shared the result of an equal step in the same run reports `decision: "reused"` and names that step.
- Without `--part`, the reason for a step with `each` says how many parts ran in the run and how many reused a saved result.
- `--part N` compares the part with the part that has the same value in the earlier run, even at another position. If that run has no such value, Forge says so. `--json` then has a `part` object with `position`, `first`, `value` and `made_in`. `first` is the position of the first equal value, whose part stands for all of them. `made_in` is the run that made the result.
- When a part reads a part's saved result from an earlier step with `each`, Forge shows the value from the first list and lists a changed upstream result under `upstream` and `upstream_artifacts`.
- A carried step reports `decision: "carried"`, prints the saved reason, and compares against the run that made the saved result by default. In `--json`, `carried` and `previous_carried` appear when either compared run carried the step.
- For a step with `each` whose parts were carried, `reason` counts carried and newly run parts, and `--json` adds `carried_parts` (`run_id`, `reason`, `taken` and list length `values`). When no part took a carried result, Forge omits the reason and `carried_parts`.
- With `--part N`, a carried part prints the same lines and JSON fields as a carried step. When the run named in `--carry` took that saved result from an older run, `against` names that older run.
- See [Identity](https://docs.mivern.ai/forge/concepts/identity) for what goes into a task key.
